#!/usr/bin/env bash
# Fault injection (S1): kill -9 mid-delivery on the Elasticsearch
# replicate sink, then restart on the same persistent slot and assert
# the at-least-once contract against a real Elasticsearch:
#
#   1. A row delivered before the kill is indexed (the slot is only
#      acked after Elasticsearch confirms the bulk write).
#   2. A row inserted while pgx is down is indexed after restart.
#   3. A row inserted immediately before a second kill -9 is indexed
#      in either run (no loss in the unacked window).
#   4. Exactly one document per row, with _id == the event's stable
#      event_id: a redelivery overwrites the same document instead of
#      appending a copy.
#
# Prerequisites:
#   PostgreSQL with wal_level=logical, user has REPLICATION + SELECT
#   Elasticsearch reachable at ES_URL (default http://localhost:9200)
#   cargo build --release (or PGX_BINARY set)
#   psql, python3 on PATH
#
# Env:
#   DATABASE_URL        source PostgreSQL (required)
#   ES_URL              default http://localhost:9200
#   PGX_FAULT_WAIT_SECS per-marker wait budget, default 30
#
# Used by the integration CI job (.github/workflows/ci.yml). Table,
# publication, slot and index names are unique per run and dropped
# on exit.

set -euo pipefail

PGURL="${DATABASE_URL:?DATABASE_URL is required}"
PGX="${PGX_BINARY:-./target/release/pgx}"
ES_URL="${ES_URL:-http://localhost:9200}"
WAIT_SECS="${PGX_FAULT_WAIT_SECS:-30}"
SUFFIX="$$_$(date +%s)"
TABLE="pgx_fault_es_${SUFFIX}"
PUB="pgx_fault_es_pub_${SUFFIX}"
SLOT="pgx_fault_es_slot_${SUFFIX}"
INDEX="pgx-fault-es-${SUFFIX}"
MARK_A="fault_es_a_${SUFFIX}"
MARK_B="fault_es_b_${SUFFIX}"
MARK_C="fault_es_c_${SUFFIX}"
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
            print(f"marker {marker} never indexed", file=sys.stderr)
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
  es teardown >/dev/null 2>&1 || true
  psql "$PGURL" -v ON_ERROR_STOP=0 -q \
    -c "SELECT pg_drop_replication_slot('$SLOT') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '$SLOT' AND NOT active);" \
    -c "DROP PUBLICATION IF EXISTS $PUB;" \
    -c "DROP TABLE IF EXISTS $TABLE;" >/dev/null 2>&1 || true
  rm -f "$LOG"
}
trap cleanup EXIT

fail() {
  echo "==> fault kill-9 elasticsearch: FAIL ($1)" >&2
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
    elasticsearch \
    --es-url "$ES_URL" \
    --index "$INDEX" >>"$LOG" 2>&1 &
  REPL_PID=$!
}

kill9_repl() {
  kill -9 "$REPL_PID"
  wait "$REPL_PID" 2>/dev/null || true
  REPL_PID=""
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

echo "==> fault kill-9 elasticsearch: setup table/publication"
psql "$PGURL" -v ON_ERROR_STOP=1 -q \
  -c "CREATE TABLE $TABLE (id SERIAL PRIMARY KEY, marker TEXT NOT NULL);" \
  -c "CREATE PUBLICATION $PUB FOR TABLE $TABLE;"

echo "==> fault kill-9 elasticsearch: run 1, insert A, confirm indexed, kill -9"
start_repl
sleep 3
insert_marker "$MARK_A"
wait_for_marker "$MARK_A"
kill9_repl

echo "==> fault kill-9 elasticsearch: insert B while pgx is down"
insert_marker "$MARK_B"

echo "==> fault kill-9 elasticsearch: run 2 on same slot, B must arrive"
start_repl
wait_for_marker "$MARK_B"

echo "==> fault kill-9 elasticsearch: insert C and kill -9 immediately"
insert_marker "$MARK_C"
kill9_repl
# C may already be indexed (bulk confirmed before the kill) or still
# only in the slot; run 3 must deliver it if absent.
if ! es seen "$MARK_C"; then
  echo "==> fault kill-9 elasticsearch: run 3, C must arrive"
  start_repl
  wait_for_marker "$MARK_C"
fi
stop_repl

es assert "$MARK_A" "$MARK_B" "$MARK_C" \
  || fail "delivery assertions failed"

echo "==> fault kill-9 elasticsearch: PASS (no loss across kill -9; one document per row, _id == stable event_id)"
