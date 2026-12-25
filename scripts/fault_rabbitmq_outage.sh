#!/usr/bin/env bash
# Fault injection (S1): RabbitMQ broker outage mid-stream. The webhook
# outage script covers a sink that answers with errors and the NATS one
# a client that reconnects by itself; lapin does not reconnect, so this
# exercises pgx's own reconnect path in the shared RabbitMQ delivery
# handle (drop the dead channel, reconnect, redeclare exchanges):
#
#   1. A row delivered before the outage is in the queue.
#   2. With the broker stopped, two inserted rows are retried and then
#      dead-lettered — the second reaching the DLQ proves the stream
#      advanced past the first instead of wedging on it, and pgx stays
#      alive. Publish/connect attempts are time-bounded (10 s), so a
#      broker that stops answering cannot hang the slot indefinitely.
#   3. After the broker restarts, live delivery resumes on the same
#      pgx process (the sink reconnects; no pgx restart). Before the
#      reconnect fix this step failed forever on the stale channel.
#   4. `dlq replay rabbitmq` reports both outage rows delivered and
#      drains the DLQ; every copy carries message_id == stable
#      event_id and persistent delivery, so downstream dedupe on
#      message_id converges even if a confirm was lost mid-outage and
#      a row was published twice.
#
# The queue is durable and drained through the RabbitMQ management
# HTTP API (ack_requeue_false), so no AMQP client tool is needed and
# queued messages survive the broker restart.
#
# Prerequisites:
#   PostgreSQL with wal_level=logical, user has REPLICATION + SELECT
#   RabbitMQ with the management plugin, stoppable/startable
#   cargo build --release (or PGX_BINARY set)
#   psql, python3 on PATH
#
# Env:
#   DATABASE_URL        source PostgreSQL (required)
#   AMQP_URL            default amqp://guest:guest@localhost:5672/%2F
#   RABBITMQ_MGMT_URL   default http://guest:guest@localhost:15672
#   RABBITMQ_CONTAINER  docker container to stop/start for the outage
#                       (CI passes the service container id)
#   RABBITMQ_STOP_CMD   override outage stop command (local runs)
#   RABBITMQ_START_CMD  override outage start command (local runs)
#   PGX_FAULT_WAIT_SECS per-marker wait budget, default 90 (a
#                       dead-lettered row can cost one publish timeout
#                       plus one connect timeout per attempt)
#
# Used by the integration CI job (.github/workflows/ci.yml). The
# broker is restarted on exit even on failure, so later CI steps
# still see it. Table, publication, slot, exchange and queue names
# are unique per run and dropped on exit.

set -euo pipefail

PGURL="${DATABASE_URL:?DATABASE_URL is required}"
PGX="${PGX_BINARY:-./target/release/pgx}"
AMQP_URL="${AMQP_URL:-amqp://guest:guest@localhost:5672/%2F}"
MGMT_URL="${RABBITMQ_MGMT_URL:-http://guest:guest@localhost:15672}"
WAIT_SECS="${PGX_FAULT_WAIT_SECS:-90}"
SUFFIX="$$_$(date +%s)"
TABLE="pgx_fault_rmq_out_${SUFFIX}"
PUB="pgx_fault_rmq_out_pub_${SUFFIX}"
SLOT="pgx_fault_rmq_out_slot_${SUFFIX}"
EXCHANGE="pgx_fault_rmq_out_ex_${SUFFIX}"
QUEUE="pgx_fault_rmq_out_q_${SUFFIX}"
ROUTING_KEY="pgx.fault.out.${SUFFIX}"
MARK_A="fault_rmq_out_a_${SUFFIX}"
MARK_B="fault_rmq_out_b_${SUFFIX}"
MARK_C="fault_rmq_out_c_${SUFFIX}"
MARK_D="fault_rmq_out_d_${SUFFIX}"
DLQ="$(mktemp)"
BROKER_STOPPED=""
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
  if [ -n "$BROKER_STOPPED" ]; then
    start_broker >/dev/null 2>&1 || true
  fi
  mgmt teardown >/dev/null 2>&1 || true
  psql "$PGURL" -v ON_ERROR_STOP=0 -q \
    -c "SELECT pg_drop_replication_slot('$SLOT') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '$SLOT' AND NOT active);" \
    -c "DROP PUBLICATION IF EXISTS $PUB;" \
    -c "DROP TABLE IF EXISTS $TABLE;" >/dev/null 2>&1 || true
  rm -f "$LOG" "$DRAINED" "$DLQ"
}
trap cleanup EXIT

fail() {
  echo "==> fault rabbitmq-outage: FAIL ($1)" >&2
  echo "--- dlq" >&2
  cat "$DLQ" >&2 || true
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
    --dlq-path "$DLQ" --dlq-max-retries 1 \
    --dlq-retry-base-ms 100 --dlq-retry-max-ms 500 \
    rabbitmq \
    --amqp-url "$AMQP_URL" \
    --exchange "$EXCHANGE" \
    --routing-key "$ROUTING_KEY" >>"$LOG" 2>&1 &
  REPL_PID=$!
}

stop_broker() {
  if [ -n "${RABBITMQ_STOP_CMD:-}" ]; then
    eval "$RABBITMQ_STOP_CMD"
  else
    docker stop "${RABBITMQ_CONTAINER:?RABBITMQ_CONTAINER or RABBITMQ_STOP_CMD is required}" >/dev/null
  fi
  BROKER_STOPPED=1
}

start_broker() {
  if [ -n "${RABBITMQ_START_CMD:-}" ]; then
    eval "$RABBITMQ_START_CMD"
  else
    docker start "${RABBITMQ_CONTAINER:?RABBITMQ_CONTAINER or RABBITMQ_START_CMD is required}" >/dev/null
  fi
  BROKER_STOPPED=""
  # Wait until the management API answers again: the AMQP listener and
  # the management plugin come up together, and the drain below needs
  # the API anyway. RabbitMQ can take a while to boot in CI.
  for _ in $(seq 1 60); do
    if python3 -c '
import base64, os, urllib.parse, urllib.request
parsed = urllib.parse.urlparse(os.environ["MGMT_URL"])
base = urllib.parse.urlunparse(
    parsed._replace(netloc=parsed.hostname
                    + (f":{parsed.port}" if parsed.port else ""))
).rstrip("/")
req = urllib.request.Request(base + "/api/overview", method="GET")
if parsed.username:
    req.add_header("Authorization", "Basic " + base64.b64encode(
        f"{urllib.parse.unquote(parsed.username)}:"
        f"{urllib.parse.unquote(parsed.password or str())}".encode()
    ).decode())
urllib.request.urlopen(req, timeout=5).read()
' 2>/dev/null; then
      return 0
    fi
    sleep 2
  done
  return 1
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

echo "==> fault rabbitmq-outage: setup table/publication/exchange/queue"
psql "$PGURL" -v ON_ERROR_STOP=1 -q \
  -c "CREATE TABLE $TABLE (id SERIAL PRIMARY KEY, marker TEXT NOT NULL);" \
  -c "CREATE PUBLICATION $PUB FOR TABLE $TABLE;"
mgmt setup || fail "management API setup failed"

echo "==> fault rabbitmq-outage: insert A, confirm queued"
start_repl
sleep 3
insert_marker "$MARK_A"
wait_for_marker "$MARK_A"

echo "==> fault rabbitmq-outage: stop broker, insert B and C"
stop_broker || fail "could not stop RabbitMQ"
insert_marker "$MARK_B"
wait_for_dlq "$MARK_B"
insert_marker "$MARK_C"
wait_for_dlq "$MARK_C"
kill -0 "$REPL_PID" 2>/dev/null || fail "pgx died during broker outage"

echo "==> fault rabbitmq-outage: restart broker, insert D live"
start_broker || fail "could not restart RabbitMQ"
insert_marker "$MARK_D"
wait_for_marker "$MARK_D"

echo "==> fault rabbitmq-outage: replay DLQ"
"$PGX" dlq --path "$DLQ" replay rabbitmq \
  --amqp-url "$AMQP_URL" --exchange "$EXCHANGE" \
  --routing-key "$ROUTING_KEY" >>"$LOG" 2>&1 \
  || fail "dlq replay exited non-zero"
grep -q "Replayed 2 record(s): 2 delivered" "$LOG" \
  || fail "dlq replay did not report 2 delivered"
wait_for_marker "$MARK_B"
wait_for_marker "$MARK_C"
stop_repl
mgmt drain >/dev/null || fail "management API drain failed"

mgmt assert "$MARK_A" "$MARK_B" "$MARK_C" "$MARK_D" \
  || fail "delivery assertions failed"
"$PGX" dlq --path "$DLQ" list >"$LOG.list" 2>&1 || fail "dlq list failed"
if grep -q "$MARK_B\|$MARK_C" "$LOG.list"; then
  fail "DLQ still holds replayed records"
fi
rm -f "$LOG.list"

echo "==> fault rabbitmq-outage: PASS (broker outage dead-lettered without wedging, live delivery resumed on same process after reconnect, replay delivered with message_id == event_id, DLQ drained)"
