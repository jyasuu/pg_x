#!/usr/bin/env bash
# Fault injection (S1): kill -9 mid-delivery on the RabbitMQ sink, then
# restart on the same persistent slot and assert the at-least-once
# contract against a real broker:
#
#   1. A row delivered and broker-confirmed before the kill is in the
#      queue (publisher confirms + mandatory routing: the slot is only
#      acked after the broker confirms a routed message).
#   2. A row inserted while pgx is down is delivered after restart.
#   3. A row inserted immediately before a second kill -9 is delivered
#      in either run (no loss in the unacked window).
#   4. Every copy of a row carries the same event_id, the AMQP
#      message_id equals that event_id, and delivery_mode is
#      persistent (2) — so downstream dedupe on message_id converges
#      and queued messages survive a broker restart.
#
# A redelivery is allowed but not required (the slot may have advanced
# before the kill). Loss, a duplicate with a different id, a
# message_id mismatch, or a non-persistent delivery must never happen.
#
# The queue is drained through the RabbitMQ management HTTP API
# (ack_requeue_false), so no AMQP client tool is needed.
#
# Prerequisites:
#   PostgreSQL with wal_level=logical, user has REPLICATION + SELECT
#   RabbitMQ with the management plugin
#   cargo build --release (or PGX_BINARY set)
#   psql, python3 on PATH
#
# Env:
#   DATABASE_URL        source PostgreSQL (required)
#   AMQP_URL            default amqp://guest:guest@localhost:5672/%2F
#   RABBITMQ_MGMT_URL   default http://guest:guest@localhost:15672
#   PGX_FAULT_WAIT_SECS per-marker wait budget, default 30
#
# Used by the integration CI job (.github/workflows/ci.yml). Table,
# publication, slot, exchange and queue names are unique per run and
# dropped on exit.

set -euo pipefail

PGURL="${DATABASE_URL:?DATABASE_URL must point at the source PostgreSQL}"
PGX="${PGX_BINARY:-./target/release/pgx}"
AMQP_URL="${AMQP_URL:-amqp://guest:guest@localhost:5672/%2F}"
MGMT_URL="${RABBITMQ_MGMT_URL:-http://guest:guest@localhost:15672}"
WAIT_SECS="${PGX_FAULT_WAIT_SECS:-30}"
SUFFIX="$$_$(date +%s)"
TABLE="pgx_fault_rmq_${SUFFIX}"
PUB="pgx_fault_rmq_pub_${SUFFIX}"
SLOT="pgx_fault_rmq_slot_${SUFFIX}"
EXCHANGE="pgx_fault_rmq_ex_${SUFFIX}"
QUEUE="pgx_fault_rmq_q_${SUFFIX}"
ROUTING_KEY="pgx.fault.${SUFFIX}"
MARK_A="fault_rmq_a_${SUFFIX}"
MARK_B="fault_rmq_b_${SUFFIX}"
MARK_C="fault_rmq_c_${SUFFIX}"
LOG="$(mktemp)"
DRAINED="$(mktemp)"
REPL_PID=""

export MGMT_URL QUEUE EXCHANGE ROUTING_KEY DRAINED

# Management-API helper: declare/bind/drain/delete plus assertions over
# the drained messages (one JSON object per line in $DRAINED).
mgmt() {
  python3 - "$@" <<'PYEOF'
import base64, json, os, sys, urllib.parse, urllib.request

# urllib does not extract userinfo from the URL — it would resolve
# "guest:guest@localhost" as a hostname and fail DNS (seen in CI).
# Strip it and send a Basic Authorization header instead.
_parsed = urllib.parse.urlparse(os.environ["MGMT_URL"])
base = urllib.parse.urlunparse(
    _parsed._replace(netloc=_parsed.hostname
                     + (f":{_parsed.port}" if _parsed.port else ""))
).rstrip("/")
_auth = None
if _parsed.username:
    _auth = "Basic " + base64.b64encode(
        f"{urllib.parse.unquote(_parsed.username)}:"
        f"{urllib.parse.unquote(_parsed.password or '')}".encode()
    ).decode()
queue = os.environ["QUEUE"]
exchange = os.environ["EXCHANGE"]
routing_key = os.environ["ROUTING_KEY"]
drained_path = os.environ["DRAINED"]
vhost = urllib.parse.quote("/", safe="")

def call(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(base + path, data=data, method=method)
    if _auth:
        req.add_header("Authorization", _auth)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req, timeout=10) as resp:
        raw = resp.read()
    return json.loads(raw) if raw else None

cmd = sys.argv[1]
if cmd == "setup":
    call("PUT", f"/api/exchanges/{vhost}/{exchange}",
         {"type": "topic", "durable": True})
    call("PUT", f"/api/queues/{vhost}/{queue}", {"durable": True})
    call("POST", f"/api/bindings/{vhost}/e/{exchange}/q/{queue}",
         {"routing_key": routing_key})
elif cmd == "drain":
    msgs = call("POST", f"/api/queues/{vhost}/{queue}/get",
                {"count": 100, "ackmode": "ack_requeue_false",
                 "encoding": "auto"}) or []
    with open(drained_path, "a") as f:
        for m in msgs:
            f.write(json.dumps(m) + "\n")
    print(len(msgs))
elif cmd == "seen":
    # Exit 0 iff some drained payload contains the marker.
    marker = sys.argv[2]
    try:
        lines = open(drained_path).read().splitlines()
    except FileNotFoundError:
        lines = []
    for line in lines:
        if marker in json.loads(line).get("payload", ""):
            sys.exit(0)
    sys.exit(1)
elif cmd == "assert":
    # Every marker present at least once; all copies share one
    # event_id; message_id == event_id; delivery_mode == 2.
    markers = sys.argv[2:]
    by_marker = {m: [] for m in markers}
    for line in open(drained_path).read().splitlines():
        msg = json.loads(line)
        payload = msg.get("payload", "")
        for marker in markers:
            if marker in payload:
                by_marker[marker].append(msg)
    for marker, copies in by_marker.items():
        if not copies:
            print(f"marker {marker} never delivered", file=sys.stderr)
            sys.exit(1)
        ids = set()
        for msg in copies:
            event = json.loads(msg["payload"])
            event_id = event.get("event_id")
            props = msg.get("properties", {})
            if not event_id:
                print(f"{marker}: payload has no event_id", file=sys.stderr)
                sys.exit(1)
            if props.get("message_id") != event_id:
                print(f"{marker}: message_id {props.get('message_id')!r} "
                      f"!= event_id {event_id!r}", file=sys.stderr)
                sys.exit(1)
            if props.get("delivery_mode") != 2:
                print(f"{marker}: delivery_mode "
                      f"{props.get('delivery_mode')!r} != 2 (persistent)",
                      file=sys.stderr)
                sys.exit(1)
            ids.add(event_id)
        if len(ids) != 1:
            print(f"{marker}: redelivered with different event_ids {ids}",
                  file=sys.stderr)
            sys.exit(1)
        print(f"    {marker}: {len(copies)} cop"
              f"{'y' if len(copies) == 1 else 'ies'}, "
              f"event_id {ids.pop()}")
elif cmd == "teardown":
    for path in (f"/api/queues/{vhost}/{queue}",
                 f"/api/exchanges/{vhost}/{exchange}"):
        try:
            call("DELETE", path)
        except Exception:
            pass
else:
    print(f"unknown mgmt command {cmd}", file=sys.stderr)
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
  mgmt teardown >/dev/null 2>&1 || true
  psql "$PGURL" -v ON_ERROR_STOP=0 -q \
    -c "SELECT pg_drop_replication_slot('$SLOT') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '$SLOT' AND NOT active);" \
    -c "DROP PUBLICATION IF EXISTS $PUB;" \
    -c "DROP TABLE IF EXISTS $TABLE;" >/dev/null 2>&1 || true
  rm -f "$LOG" "$DRAINED"
}
trap cleanup EXIT

fail() {
  echo "==> fault kill-9 rabbitmq: FAIL ($1)" >&2
  echo "--- pgx log" >&2
  cat "$LOG" >&2 || true
  echo "--- drained messages" >&2
  cat "$DRAINED" >&2 || true
  exit 1
}

start_repl() {
  # Persistent slot on purpose: --temporary would drop the checkpoint
  # with the session and could not prove restart recovery.
  "$PGX" -U "$PGURL" replicate \
    --slot "$SLOT" \
    --publication "$PUB" \
    rabbitmq \
    --amqp-url "$AMQP_URL" \
    --exchange "$EXCHANGE" \
    --routing-key "$ROUTING_KEY" >>"$LOG" 2>&1 &
  REPL_PID=$!
}

kill9_repl() {
  kill -9 "$REPL_PID"
  wait "$REPL_PID" 2>/dev/null || true
  REPL_PID=""
}

wait_for_marker() {
  # Drain until the marker shows up in the queue, up to WAIT_SECS.
  for _ in $(seq 1 "$WAIT_SECS"); do
    mgmt drain >/dev/null || fail "management API drain failed"
    if mgmt seen "$1"; then
      return 0
    fi
    if [ -n "$REPL_PID" ] && ! kill -0 "$REPL_PID" 2>/dev/null; then
      fail "pgx exited early waiting for $1"
    fi
    sleep 1
  done
  fail "no queued event for $1 within ${WAIT_SECS}s"
}

insert_marker() {
  psql "$PGURL" -v ON_ERROR_STOP=1 -q \
    -c "INSERT INTO $TABLE (marker) VALUES ('$1');"
}

echo "==> fault kill-9 rabbitmq: setup table/publication/exchange/queue"
psql "$PGURL" -v ON_ERROR_STOP=1 -q \
  -c "CREATE TABLE $TABLE (id SERIAL PRIMARY KEY, marker TEXT NOT NULL);" \
  -c "CREATE PUBLICATION $PUB FOR TABLE $TABLE;"
mgmt setup || fail "management API setup failed"

echo "==> fault kill-9 rabbitmq: run 1, insert A, confirm queued, kill -9"
start_repl
sleep 3
insert_marker "$MARK_A"
wait_for_marker "$MARK_A"
kill9_repl

echo "==> fault kill-9 rabbitmq: insert B while pgx is down"
insert_marker "$MARK_B"

echo "==> fault kill-9 rabbitmq: run 2 on same slot, B must arrive"
start_repl
wait_for_marker "$MARK_B"

echo "==> fault kill-9 rabbitmq: insert C and kill -9 immediately"
insert_marker "$MARK_C"
kill9_repl
# C may already be queued (publish confirmed before the kill) or still
# only in the slot; drain once, then run 3 must deliver it if absent.
mgmt drain >/dev/null || fail "management API drain failed"
if ! mgmt seen "$MARK_C"; then
  echo "==> fault kill-9 rabbitmq: run 3, C must arrive"
  start_repl
  wait_for_marker "$MARK_C"
fi
stop_repl
# Final drain: catch any redelivery published just before shutdown so
# the duplicate-id assertion sees every copy.
mgmt drain >/dev/null || fail "management API drain failed"

mgmt assert "$MARK_A" "$MARK_B" "$MARK_C" \
  || fail "delivery assertions failed"

echo "==> fault kill-9 rabbitmq: PASS (no loss across kill -9; message_id == stable event_id; persistent delivery)"
