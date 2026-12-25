#!/usr/bin/env bash
# Fault injection (S1): kill -9 mid-delivery on the Kafka sink, then
# restart on the same persistent slot and assert the at-least-once
# contract against a real Kafka broker:
#
#   1. A row delivered before the kill is in the topic (the slot is
#      only acked after the idempotent producer's acks=all confirm).
#   2. A row inserted while pgx is down is delivered after restart.
#   3. A row inserted immediately before a second kill -9 is delivered
#      in either run (no loss in the unacked window).
#   4. Every copy of a row carries the same event_id, the
#      pgx-event-id header equals that event_id, and the record key
#      is the table name, so downstream dedupe on the header
#      converges on one id (producer-session idempotence does not
#      span a pgx restart, so a duplicate append is allowed).
#
# A redelivery is allowed but not required (the slot may have advanced
# before the kill). Loss, a duplicate with a different id, or a
# header/key mismatch must never happen.
#
# The topic is read back from the beginning with
# kafka-console-consumer.sh (print.headers + print.key) on every
# drain; the topic is unique per run and holds only this run's rows.
#
# Prerequisites:
#   PostgreSQL with wal_level=logical, user has REPLICATION + SELECT
#   Kafka broker reachable at KAFKA_BROKERS
#   cargo build --release --features kafka (or PGX_BINARY set)
#   psql, python3 on PATH, plus one way to run the Kafka CLI tools:
#     KAFKA_CONTAINER  docker container name; tools run via docker exec
#                      (CI: the apache/kafka container it starts)
#     KAFKA_HOME       unpacked Kafka tarball; tools run from $KAFKA_HOME/bin
#     (otherwise kafka-console-consumer.sh must be on PATH)
#
# Env:
#   DATABASE_URL        source PostgreSQL (required)
#   KAFKA_BROKERS       default localhost:9092
#   PGX_FAULT_WAIT_SECS per-marker wait budget in drain attempts,
#                       default 8 (each drain waits up to ~8s:
#                       a fresh console-consumer group needs a
#                       rebalance before its first fetch, which a
#                       shorter timeout misses entirely)
#
# Used by the integration CI job (.github/workflows/ci.yml), after the
# step that starts Kafka. Table, publication, slot and topic names
# are unique per run and dropped on exit (topic deletion is
# best-effort; delete.topic.enable may be off).

set -euo pipefail

PGURL="${DATABASE_URL:?DATABASE_URL is required}"
PGX="${PGX_BINARY:-./target/release/pgx}"
BROKERS="${KAFKA_BROKERS:-localhost:9092}"
WAIT_ATTEMPTS="${PGX_FAULT_WAIT_SECS:-8}"
SUFFIX="$$_$(date +%s)"
TABLE="pgx_fault_kafka_${SUFFIX}"
PUB="pgx_fault_kafka_pub_${SUFFIX}"
SLOT="pgx_fault_kafka_slot_${SUFFIX}"
TOPIC="pgx-fault-kafka-${SUFFIX}"
MARK_A="fault_kafka_a_${SUFFIX}"
MARK_B="fault_kafka_b_${SUFFIX}"
MARK_C="fault_kafka_c_${SUFFIX}"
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
# --timeout-ms bounds the wait for new records; the consumer exits
# non-zero on that timeout, which is the normal end of a drain, so
# only fail when it produced no output at all and the topic should
# already exist (created up front below).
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
    # A later drain seeing nothing after an earlier one saw records
    # means the read path broke, not that the topic emptied.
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

cleanup() {
  stop_repl
  kafka_tool kafka-topics.sh --delete --topic "$TOPIC" \
    >/dev/null 2>&1 || true
  psql "$PGURL" -v ON_ERROR_STOP=0 -q \
    -c "SELECT pg_drop_replication_slot('$SLOT') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '$SLOT' AND NOT active);" \
    -c "DROP PUBLICATION IF EXISTS $PUB;" \
    -c "DROP TABLE IF EXISTS $TABLE;" >/dev/null 2>&1 || true
  rm -f "$LOG" "$DRAINED"
}
trap cleanup EXIT

fail() {
  echo "==> fault kill-9 kafka: FAIL ($1)" >&2
  echo "--- pgx log" >&2
  cat "$LOG" >&2 || true
  echo "--- drained records" >&2
  cat "$DRAINED" >&2 || true
  exit 1
}

start_repl() {
  # Persistent slot on purpose: --temporary would drop the checkpoint
  # with the session and could not prove restart recovery.
  "$PGX" -U "$PGURL" replicate \
    --slot "$SLOT" \
    --publication "$PUB" \
    kafka \
    --brokers "$BROKERS" \
    --topic "$TOPIC" >>"$LOG" 2>&1 &
  REPL_PID=$!
}

kill9_repl() {
  kill -9 "$REPL_PID"
  wait "$REPL_PID" 2>/dev/null || true
  REPL_PID=""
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

insert_marker() {
  psql "$PGURL" -v ON_ERROR_STOP=1 -q \
    -c "INSERT INTO $TABLE (marker) VALUES ('$1');"
}

echo "==> fault kill-9 kafka: setup table/publication/topic"
psql "$PGURL" -v ON_ERROR_STOP=1 -q \
  -c "CREATE TABLE $TABLE (id SERIAL PRIMARY KEY, marker TEXT NOT NULL);" \
  -c "CREATE PUBLICATION $PUB FOR TABLE $TABLE;"
# Create the topic up front (1 partition: key order is then total)
# instead of relying on broker auto-creation.
kafka_tool kafka-topics.sh --create --topic "$TOPIC" \
  --partitions 1 --replication-factor 1 >/dev/null \
  || fail "kafka-topics create failed"

echo "==> fault kill-9 kafka: run 1, insert A, confirm in topic, kill -9"
start_repl
sleep 3
insert_marker "$MARK_A"
wait_for_marker "$MARK_A"
kill9_repl

echo "==> fault kill-9 kafka: insert B while pgx is down"
insert_marker "$MARK_B"

echo "==> fault kill-9 kafka: run 2 on same slot, B must arrive"
start_repl
wait_for_marker "$MARK_B"

echo "==> fault kill-9 kafka: insert C and kill -9 immediately"
insert_marker "$MARK_C"
kill9_repl
# C may already be appended (producer confirm before the kill) or
# still only in the slot; drain once, then run 3 must deliver it if
# absent.
drain || fail "kafka-console-consumer drain failed"
if ! seen "$MARK_C"; then
  echo "==> fault kill-9 kafka: run 3, C must arrive"
  start_repl
  wait_for_marker "$MARK_C"
fi
stop_repl
# Final drain: catch any redelivery appended just before shutdown so
# the duplicate-id assertion sees every copy.
sleep 1
drain || fail "kafka-console-consumer drain failed"

assert_markers "$MARK_A" "$MARK_B" "$MARK_C" \
  || fail "delivery assertions failed"

echo "==> fault kill-9 kafka: PASS (no loss across kill -9; pgx-event-id header == stable event_id)"
