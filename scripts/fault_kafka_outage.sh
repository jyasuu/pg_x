#!/usr/bin/env bash
# Fault injection (S1): Kafka broker outage mid-stream. Kafka differs
# from the webhook/NATS/ES/RabbitMQ outage scripts: the idempotent
# producer carries a 120 s delivery.timeout.ms, so a short outage is
# absorbed inside librdkafka (the slot is held, nothing dead-letters)
# and only an outage longer than that budget surfaces as a delivery
# error. Both regimes are exercised:
#
#   1. A row delivered before the outage is in the topic.
#   2. Short outage: broker stopped, B inserted, pgx stays alive and
#      B is NOT dead-lettered while the producer is still inside its
#      delivery budget; after the broker returns (well within
#      120 s), B arrives on the same pgx process and the DLQ is
#      still empty. This is the backpressure contract: slot lag
#      grows instead of events being dropped or dead-lettered early.
#   3. Long outage: broker stopped again, C inserted; after the
#      120 s delivery budget expires the send errors and C is
#      dead-lettered (retries set to 0 so one budget is the whole
#      wait), pgx stays alive.
#   4. Broker returns, D is delivered live on the same process,
#      `dlq replay kafka` delivers C and drains the DLQ. Every copy
#      carries pgx-event-id header == stable event_id and record
#      key == table name, so downstream dedupe converges even if a
#      producer retry appended a duplicate.
#
# The topic is read back from the beginning with
# kafka-console-consumer.sh (print.headers + print.key) on every
# drain; the topic is unique per run and holds only this run's rows.
#
# Prerequisites:
#   PostgreSQL with wal_level=logical, user has REPLICATION + SELECT
#   Kafka broker reachable at KAFKA_BROKERS, stoppable/startable
#   cargo build --release --features kafka (or PGX_BINARY set)
#   psql, python3 on PATH, plus one way to run the Kafka CLI tools:
#     KAFKA_CONTAINER  docker container name; tools run via docker
#                      exec and the outage is docker stop/start
#                      (CI: the apache/kafka container it starts)
#     KAFKA_HOME       unpacked Kafka tarball; tools run from
#                      $KAFKA_HOME/bin (local runs, with
#                      KAFKA_STOP_CMD / KAFKA_START_CMD overrides)
#     (otherwise kafka-console-consumer.sh must be on PATH)
#
# Env:
#   DATABASE_URL        source PostgreSQL (required)
#   KAFKA_BROKERS       default localhost:9092
#   KAFKA_STOP_CMD      override outage stop command (local runs)
#   KAFKA_START_CMD     override outage start command (local runs)
#   PGX_FAULT_WAIT_SECS per-marker drain attempts, default 8 (each
#                       drain waits up to ~8 s for a fresh consumer
#                       group rebalance)
#   PGX_FAULT_DLQ_WAIT_SECS  budget for C to dead-letter, default
#                       200 (one 120 s delivery budget plus slack)
#
# Used by the integration CI job (.github/workflows/ci.yml), after
# the kill -9 Kafka step. The broker is restarted on exit even on
# failure, so later CI steps still see it. Table, publication, slot
# and topic names are unique per run and dropped on exit (topic
# deletion is best-effort; delete.topic.enable may be off).

set -euo pipefail

PGURL="${DATABASE_URL:?DATABASE_URL is required}"
PGX="${PGX_BINARY:-./target/release/pgx}"
BROKERS="${KAFKA_BROKERS:-localhost:9092}"
WAIT_ATTEMPTS="${PGX_FAULT_WAIT_SECS:-8}"
DLQ_WAIT_SECS="${PGX_FAULT_DLQ_WAIT_SECS:-200}"
SUFFIX="$$_$(date +%s)"
TABLE="pgx_fault_kafka_out_${SUFFIX}"
PUB="pgx_fault_kafka_out_pub_${SUFFIX}"
SLOT="pgx_fault_kafka_out_slot_${SUFFIX}"
TOPIC="pgx-fault-kafka-out-${SUFFIX}"
MARK_A="fault_kafka_out_a_${SUFFIX}"
MARK_B="fault_kafka_out_b_${SUFFIX}"
MARK_C="fault_kafka_out_c_${SUFFIX}"
MARK_D="fault_kafka_out_d_${SUFFIX}"
DLQ="$(mktemp)"
BROKER_STOPPED=""
LOG="$(mktemp)"
DRAINED="$(mktemp)"
REPL_PID=""

export TOPIC TABLE DRAINED

# Run a Kafka CLI tool wherever this environment keeps them. Inside
# the container the broker is localhost:9092 regardless of the
# host-side KAFKA_BROKERS value.
kafka_tool() {
  local tool="$1"
  shift
  if [ -n "${KAFKA_CONTAINER:-}" ]; then
    docker exec "$KAFKA_CONTAINER" "/opt/kafka/bin/$tool" \
      --bootstrap-server localhost:9092 "$@"
  elif [ -n "${KAFKA_HOME:-}" ]; then
    "$KAFKA_HOME/bin/$tool" --bootstrap-server "$BROKERS" "$@"
  else
    "$tool" --bootstrap-server "$BROKERS" "$@"
  fi
}

# Drain = read the whole (tiny, run-unique) topic from the beginning.
drain() {
  local out
  out="$(mktemp)"
  kafka_tool kafka-console-consumer.sh \
    --topic "$TOPIC" \
    --from-beginning \
    --timeout-ms 8000 \
    --property print.headers=true \
    --property print.key=true \
    >"$out" 2>/dev/null || true
  if [ ! -s "$out" ] && [ -s "$DRAINED" ]; then
    rm -f "$out"
    return 1
  fi
  mv "$out" "$DRAINED"
}

seen() {
  grep -q "$1" "$DRAINED"
}

assert_markers() {
  python3 - "$@" <<'PYEOF'
import json, os, re, sys

markers = sys.argv[1:]
table = os.environ["TABLE"]
by_marker = {m: [] for m in markers}
for line in open(os.environ["DRAINED"]).read().splitlines():
    start = line.find("{")
    if start < 0:
        continue
    try:
        payload = json.loads(line[start:])
    except json.JSONDecodeError:
        continue
    prefix = line[:start]
    for marker in markers:
        if marker in line[start:]:
            by_marker[marker].append((prefix, payload))
for marker, copies in by_marker.items():
    if not copies:
        print(f"marker {marker} never delivered", file=sys.stderr)
        sys.exit(1)
    ids = set()
    for prefix, payload in copies:
        event_id = payload.get("event_id")
        if not event_id:
            print(f"{marker}: payload has no event_id", file=sys.stderr)
            sys.exit(1)
        header = re.search(r"pgx-event-id:([^\t, ]+)", prefix)
        if not header or header.group(1) != event_id:
            print(f"{marker}: pgx-event-id header "
                  f"{header.group(1) if header else None!r} "
                  f"!= event_id {event_id!r}", file=sys.stderr)
            sys.exit(1)
        if table not in prefix:
            print(f"{marker}: record key is not the table name: "
                  f"{prefix!r}", file=sys.stderr)
            sys.exit(1)
        ids.add(event_id)
    if len(ids) != 1:
        print(f"{marker}: redelivered with different event_ids {ids}",
              file=sys.stderr)
        sys.exit(1)
    print(f"    {marker}: {len(copies)} cop"
          f"{'y' if len(copies) == 1 else 'ies'}, "
          f"event_id {ids.pop()}")
PYEOF
}

stop_repl() {
  if [ -n "$REPL_PID" ]; then
    kill "$REPL_PID" 2>/dev/null || true
    wait "$REPL_PID" 2>/dev/null || true
    REPL_PID=""
  fi
}

stop_broker() {
  if [ -n "${KAFKA_STOP_CMD:-}" ]; then
    eval "$KAFKA_STOP_CMD"
  else
    docker stop "${KAFKA_CONTAINER:?KAFKA_CONTAINER or KAFKA_STOP_CMD is required}" >/dev/null
  fi
  BROKER_STOPPED=1
}

start_broker() {
  if [ -n "${KAFKA_START_CMD:-}" ]; then
    eval "$KAFKA_START_CMD"
  else
    docker start "${KAFKA_CONTAINER:?KAFKA_CONTAINER or KAFKA_START_CMD is required}" >/dev/null
  fi
  BROKER_STOPPED=""
  # Wait until the broker answers metadata again; a KRaft restart
  # takes a while, and the short-outage phase must land B inside
  # the producer's 120 s delivery budget.
  for _ in $(seq 1 45); do
    if kafka_tool kafka-topics.sh --list >/dev/null 2>&1; then
      return 0
    fi
    sleep 2
  done
  return 1
}

cleanup() {
  stop_repl
  if [ -n "$BROKER_STOPPED" ]; then
    start_broker >/dev/null 2>&1 || true
  fi
  kafka_tool kafka-topics.sh --delete --topic "$TOPIC" \
    >/dev/null 2>&1 || true
  psql "$PGURL" -v ON_ERROR_STOP=0 -q \
    -c "SELECT pg_drop_replication_slot('$SLOT') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '$SLOT' AND NOT active);" \
    -c "DROP PUBLICATION IF EXISTS $PUB;" \
    -c "DROP TABLE IF EXISTS $TABLE;" >/dev/null 2>&1 || true
  rm -f "$LOG" "$DRAINED" "$DLQ"
}
trap cleanup EXIT

fail() {
  echo "==> fault kafka-outage: FAIL ($1)" >&2
  echo "--- dlq" >&2
  cat "$DLQ" >&2 || true
  echo "--- pgx log" >&2
  cat "$LOG" >&2 || true
  echo "--- drained records" >&2
  cat "$DRAINED" >&2 || true
  exit 1
}

start_repl() {
  # Persistent slot on purpose; retries 0 so the long-outage phase
  # costs exactly one 120 s delivery budget before dead-lettering.
  "$PGX" -U "$PGURL" replicate \
    --slot "$SLOT" \
    --publication "$PUB" \
    --dlq-path "$DLQ" --dlq-max-retries 0 \
    kafka \
    --brokers "$BROKERS" \
    --topic "$TOPIC" >>"$LOG" 2>&1 &
  REPL_PID=$!
}

wait_for_marker() {
  for _ in $(seq 1 "$WAIT_ATTEMPTS"); do
    drain || fail "kafka-console-consumer drain failed"
    if seen "$1"; then
      return 0
    fi
    if [ -n "$REPL_PID" ] && ! kill -0 "$REPL_PID" 2>/dev/null; then
      fail "pgx exited early waiting for $1"
    fi
  done
  fail "no topic record for $1 after ${WAIT_ATTEMPTS} drains"
}

wait_for_dlq() {
  for _ in $(seq 1 "$DLQ_WAIT_SECS"); do
    if grep -q "$1" "$DLQ" 2>/dev/null; then
      return 0
    fi
    if [ -n "$REPL_PID" ] && ! kill -0 "$REPL_PID" 2>/dev/null; then
      fail "pgx exited early waiting for $1 to dead-letter"
    fi
    sleep 1
  done
  fail "$1 not dead-lettered within ${DLQ_WAIT_SECS}s"
}

insert_marker() {
  psql "$PGURL" -v ON_ERROR_STOP=1 -q \
    -c "INSERT INTO $TABLE (marker) VALUES ('$1');"
}

echo "==> fault kafka-outage: setup table/publication/topic"
psql "$PGURL" -v ON_ERROR_STOP=1 -q \
  -c "CREATE TABLE $TABLE (id SERIAL PRIMARY KEY, marker TEXT NOT NULL);" \
  -c "CREATE PUBLICATION $PUB FOR TABLE $TABLE;"
kafka_tool kafka-topics.sh --create --topic "$TOPIC" \
  --partitions 1 --replication-factor 1 >/dev/null \
  || fail "kafka-topics create failed"

echo "==> fault kafka-outage: insert A, confirm in topic"
start_repl
sleep 3
insert_marker "$MARK_A"
wait_for_marker "$MARK_A"

echo "==> fault kafka-outage: short outage, insert B (must not dead-letter)"
stop_broker || fail "could not stop Kafka"
insert_marker "$MARK_B"
sleep 15
kill -0 "$REPL_PID" 2>/dev/null || fail "pgx died during short broker outage"
if grep -q "$MARK_B" "$DLQ" 2>/dev/null; then
  fail "B dead-lettered inside the producer delivery budget"
fi
echo "==> fault kafka-outage: restart broker, B must arrive on same process"
start_broker || fail "could not restart Kafka"
wait_for_marker "$MARK_B"
if grep -q "$MARK_B" "$DLQ" 2>/dev/null; then
  fail "B dead-lettered despite arriving after short outage"
fi

echo "==> fault kafka-outage: long outage, insert C (must dead-letter after delivery budget)"
stop_broker || fail "could not stop Kafka"
insert_marker "$MARK_C"
wait_for_dlq "$MARK_C"
kill -0 "$REPL_PID" 2>/dev/null || fail "pgx died during long broker outage"

echo "==> fault kafka-outage: restart broker, insert D live"
start_broker || fail "could not restart Kafka"
insert_marker "$MARK_D"
wait_for_marker "$MARK_D"

echo "==> fault kafka-outage: replay DLQ"
"$PGX" dlq --path "$DLQ" replay kafka \
  --brokers "$BROKERS" --topic "$TOPIC" >>"$LOG" 2>&1 \
  || fail "dlq replay exited non-zero"
grep -q "Replayed 1 record(s): 1 delivered" "$LOG" \
  || fail "dlq replay did not report 1 delivered"
wait_for_marker "$MARK_C"
stop_repl
sleep 1
drain || fail "kafka-console-consumer drain failed"

assert_markers "$MARK_A" "$MARK_B" "$MARK_C" "$MARK_D" \
  || fail "delivery assertions failed"
"$PGX" dlq --path "$DLQ" list >"$LOG.list" 2>&1 || fail "dlq list failed"
if grep -q "$MARK_C" "$LOG.list"; then
  fail "DLQ still holds replayed record"
fi
rm -f "$LOG.list"

echo "==> fault kafka-outage: PASS (short outage absorbed by producer delivery budget without dead-lettering, long outage dead-lettered after budget, live delivery resumed on same process, replay delivered with pgx-event-id header == event_id, DLQ drained)"
