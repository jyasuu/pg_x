#!/usr/bin/env bash
# Fault injection (S1): Elasticsearch outage mid-stream.
# The webhook outage script (fault_sink_outage.sh) covers a sink that
# answers with errors; a search cluster that disappears entirely
# exercises the transport-error path of the confirmed bulk push:
#
#   1. A row delivered before the outage is indexed.
#   2. With Elasticsearch stopped, two inserted rows are retried and
#      then dead-lettered — the second reaching the DLQ proves the
#      stream advanced past the first instead of wedging on it, and
#      pgx stays alive (no crash, no slot loss). The slot is acked
#      past a dead-lettered row only because the DLQ record is the
#      durable copy; nothing is silently dropped.
#   3. After Elasticsearch restarts, live delivery resumes on the
#      same pgx process (no pgx restart).
#   4. `dlq replay elasticsearch` indexes both outage rows under
#      _id == stable event_id and drains the DLQ, so every row ends
#      as exactly one document.
#
# Prerequisites:
#   PostgreSQL with wal_level=logical, user has REPLICATION + SELECT
#   Elasticsearch reachable at ES_URL, stoppable/startable
#   cargo build --release (or PGX_BINARY set)
#   psql, python3 on PATH
#
# Env:
#   DATABASE_URL        source PostgreSQL (required)
#   ES_URL              default http://localhost:9200
#   ES_CONTAINER        docker container to stop/start for the outage
#                       (CI passes the elasticsearch service id)
#   ES_STOP_CMD         override outage stop command (local runs)
#   ES_START_CMD        override outage start command (local runs)
#   PGX_FAULT_WAIT_SECS per-marker wait budget, default 60
#
# Used by the integration CI job (.github/workflows/ci.yml).
# Elasticsearch is restarted on exit even on failure, so later CI
# steps still see it. Table, publication, slot and index names are
# unique per run and dropped on exit.

set -euo pipefail

PGURL="${DATABASE_URL:?DATABASE_URL is required}"
PGX="${PGX_BINARY:-./target/release/pgx}"
ES_URL="${ES_URL:-http://localhost:9200}"
WAIT_SECS="${PGX_FAULT_WAIT_SECS:-60}"
SUFFIX="$$_$(date +%s)"
TABLE="pgx_fault_es_out_${SUFFIX}"
PUB="pgx_fault_es_out_pub_${SUFFIX}"
SLOT="pgx_fault_es_out_slot_${SUFFIX}"
INDEX="pgx-fault-es-out-${SUFFIX}"
MARK_A="fault_es_out_a_${SUFFIX}"
MARK_B="fault_es_out_b_${SUFFIX}"
MARK_C="fault_es_out_c_${SUFFIX}"
MARK_D="fault_es_out_d_${SUFFIX}"
DLQ="$(mktemp)"
ES_STOPPED=""
LOG="$(mktemp)"
REPL_PID=""

export ES_URL INDEX

# Elasticsearch helper: seen <marker>, assert <markers...>, teardown.
es() {
  python3 - "$@" <<'PYEOF'
import json, os, sys, urllib.request, urllib.error

base = os.environ["ES_URL"].rstrip("/")
index = os.environ["INDEX"]


def call(method, path, body=None):
    req = urllib.request.Request(
        base + path,
        method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, {}


def hits():
    call("POST", f"/{index}/_refresh")
    status, body = call(
        "POST", f"/{index}/_search", {"size": 1000, "query": {"match_all": {}}}
    )
    if status == 404:
        return []
    if status != 200:
        raise SystemExit(f"ES search failed: HTTP {status}")
    return body.get("hits", {}).get("hits", [])


cmd = sys.argv[1]
if cmd == "seen":
    marker = sys.argv[2]
    for hit in hits():
        if marker in json.dumps(hit.get("_source", {})):
            sys.exit(0)
    sys.exit(1)
elif cmd == "assert":
    markers = sys.argv[2:]
    all_hits = hits()
    for marker in markers:
        docs = [
            h for h in all_hits if marker in json.dumps(h.get("_source", {}))
        ]
        if not docs:
            print(f"{marker} never indexed", file=sys.stderr)
            sys.exit(1)
        if len(docs) != 1:
            print(
                f"{marker}: {len(docs)} documents, redelivery appended "
                f"instead of overwriting (ids {[d['_id'] for d in docs]})",
                file=sys.stderr,
            )
            sys.exit(1)
        doc = docs[0]
        event_id = doc.get("_source", {}).get("event_id")
        if not event_id:
            print(f"{marker}: document has no event_id", file=sys.stderr)
            sys.exit(1)
        if doc["_id"] != event_id:
            print(
                f"{marker}: _id {doc['_id']!r} != event_id {event_id!r}",
                file=sys.stderr,
            )
            sys.exit(1)
        print(f"    {marker}: 1 document, _id == event_id {event_id}")
elif cmd == "teardown":
    call("DELETE", f"/{index}")
else:
    print(f"unknown es command {cmd}", file=sys.stderr)
    sys.exit(2)
PYEOF
}

stop_repl() {
  if [ -n "$REPL_PID" ]; then
    kill "$REPL_PID" 2>/dev/null || true
    wait "$REPL_PID" 2>/dev/null || true
    REPL_PID=""
  fi
}

cleanup() {
  stop_repl
  if [ -n "$ES_STOPPED" ]; then
    start_es >/dev/null 2>&1 || true
  fi
  es teardown >/dev/null 2>&1 || true
  psql "$PGURL" -v ON_ERROR_STOP=0 -q \
    -c "SELECT pg_drop_replication_slot('$SLOT') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '$SLOT' AND NOT active);" \
    -c "DROP PUBLICATION IF EXISTS $PUB;" \
    -c "DROP TABLE IF EXISTS $TABLE;" >/dev/null 2>&1 || true
  rm -f "$LOG" "$DLQ"
}
trap cleanup EXIT

fail() {
  echo "==> fault es-outage: FAIL ($1)" >&2
  echo "--- dlq" >&2
  cat "$DLQ" >&2 || true
  echo "--- pgx log" >&2
  cat "$LOG" >&2 || true
  exit 1
}

start_repl() {
  # Persistent slot on purpose: --temporary would drop the checkpoint
  # with the session and could not prove restart recovery.
  "$PGX" -U "$PGURL" replicate \
    --slot "$SLOT" \
    --publication "$PUB" \
    --dlq-path "$DLQ" --dlq-max-retries 1 \
    --dlq-retry-base-ms 100 --dlq-retry-max-ms 500 \
    elasticsearch \
    --es-url "$ES_URL" \
    --index "$INDEX" >>"$LOG" 2>&1 &
  REPL_PID=$!
}

stop_es() {
  if [ -n "${ES_STOP_CMD:-}" ]; then
    eval "$ES_STOP_CMD"
  else
    docker stop "${ES_CONTAINER:?ES_CONTAINER or ES_STOP_CMD is required}" >/dev/null
  fi
  ES_STOPPED=1
}

start_es() {
  if [ -n "${ES_START_CMD:-}" ]; then
    eval "$ES_START_CMD"
  else
    docker start "${ES_CONTAINER:?ES_CONTAINER or ES_START_CMD is required}" >/dev/null
  fi
  ES_STOPPED=""
  # Wait until Elasticsearch answers again (a restarted single node
  # needs to elect itself and reopen indices; allow two minutes).
  python3 - <<'PYEOF2'
import os, time, urllib.request
url = os.environ["ES_URL"].rstrip("/") + "/"
deadline = time.time() + 120
while time.time() < deadline:
    try:
        with urllib.request.urlopen(url, timeout=5) as resp:
            if resp.status == 200:
                break
    except Exception:
        time.sleep(2)
else:
    raise SystemExit("Elasticsearch did not come back within 120s")
PYEOF2
}

wait_for_dlq() {
  for _ in $(seq 1 "$WAIT_SECS"); do
    if grep -q "$1" "$DLQ" 2>/dev/null; then
      return 0
    fi
    if [ -n "$REPL_PID" ] && ! kill -0 "$REPL_PID" 2>/dev/null; then
      fail "pgx exited early waiting for $1 to dead-letter"
    fi
    sleep 1
  done
  fail "$1 not dead-lettered within ${WAIT_SECS}s"
}

wait_for_marker() {
  for _ in $(seq 1 "$WAIT_SECS"); do
    if es seen "$1"; then
      return 0
    fi
    if [ -n "$REPL_PID" ] && ! kill -0 "$REPL_PID" 2>/dev/null; then
      fail "pgx exited early waiting for $1"
    fi
    sleep 1
  done
  fail "no indexed event for $1 within ${WAIT_SECS}s"
}

insert_marker() {
  psql "$PGURL" -v ON_ERROR_STOP=1 -q \
    -c "INSERT INTO $TABLE (marker) VALUES ('$1');"
}

echo "==> fault es-outage: setup table/publication"
psql "$PGURL" -v ON_ERROR_STOP=1 -q \
  -c "CREATE TABLE $TABLE (id SERIAL PRIMARY KEY, marker TEXT NOT NULL);" \
  -c "CREATE PUBLICATION $PUB FOR TABLE $TABLE;"

echo "==> fault es-outage: insert A, confirm indexed"
start_repl
sleep 3
insert_marker "$MARK_A"
wait_for_marker "$MARK_A"

echo "==> fault es-outage: stop Elasticsearch, insert B and C"
stop_es || fail "could not stop Elasticsearch"
insert_marker "$MARK_B"
wait_for_dlq "$MARK_B"
insert_marker "$MARK_C"
wait_for_dlq "$MARK_C"
kill -0 "$REPL_PID" 2>/dev/null || fail "pgx died during ES outage"

echo "==> fault es-outage: restart Elasticsearch, insert D live"
start_es || fail "could not restart Elasticsearch"
insert_marker "$MARK_D"
wait_for_marker "$MARK_D"

echo "==> fault es-outage: replay DLQ"
"$PGX" dlq --path "$DLQ" replay elasticsearch \
  --es-url "$ES_URL" --index "$INDEX" >>"$LOG" 2>&1 \
  || fail "dlq replay exited non-zero"
grep -q "Replayed 2 record(s): 2 delivered" "$LOG" \
  || fail "dlq replay did not report 2 delivered"
wait_for_marker "$MARK_B"
wait_for_marker "$MARK_C"
stop_repl

es assert "$MARK_A" "$MARK_B" "$MARK_C" "$MARK_D" \
  || fail "delivery assertions failed"
"$PGX" dlq --path "$DLQ" list >"$LOG.list" 2>&1 || fail "dlq list failed"
if grep -q "$MARK_B\|$MARK_C" "$LOG.list"; then
  fail "DLQ still holds replayed records"
fi
rm -f "$LOG.list"

echo "==> fault es-outage: PASS (outage dead-lettered without wedging, live delivery resumed on same process, replay indexed with _id == event_id, DLQ drained)"
