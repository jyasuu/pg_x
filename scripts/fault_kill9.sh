#!/usr/bin/env bash
# Fault injection (S1): kill -9 mid-delivery, then restart on the same
# persistent slot and assert the at-least-once contract:
#
#   1. A row inserted while pgx is down is delivered after restart
#      (no loss across the crash).
#   2. A row inserted immediately before a second kill -9 is delivered
#      in either the pre-kill or the post-restart run (no loss in the
#      unacked window, whichever side of the race it lands on).
#   3. If a row is delivered twice, both deliveries carry the same
#      event_id (stable idempotency key, derived from WAL position),
#      so downstream dedupe on event_id converges.
#
# A redelivery is allowed but not required: if the standby feedback
# reached PostgreSQL before the kill, the slot has already advanced.
# What must never happen is loss, or a duplicate with a different id.
#
# Prerequisites:
#   PostgreSQL with wal_level=logical, user has REPLICATION + SELECT
#   cargo build --release (or PGX_BINARY set)
#   psql on PATH
#
# Used by the integration CI job (.github/workflows/ci.yml). Table,
# publication and slot names are unique per run and dropped on exit.

set -euo pipefail

PGURL="${DATABASE_URL:?DATABASE_URL must point at the source PostgreSQL}"
PGX="${PGX_BINARY:-./target/release/pgx}"
SUFFIX="$$_$(date +%s)"
TABLE="pgx_fault_kill9_${SUFFIX}"
PUB="pgx_fault_pub_${SUFFIX}"
SLOT="pgx_fault_slot_${SUFFIX}"
MARK_A="fault_a_${SUFFIX}"
MARK_B="fault_b_${SUFFIX}"
MARK_C="fault_c_${SUFFIX}"
LOG1="$(mktemp)"
LOG2="$(mktemp)"
LOG3="$(mktemp)"
REPL_PID=""

stop_repl() {
  if [ -n "$REPL_PID" ]; then
    kill "$REPL_PID" 2>/dev/null || true
    wait "$REPL_PID" 2>/dev/null || true
    REPL_PID=""
  fi
}

cleanup() {
  stop_repl
  # Best effort: drop the slot only once inactive, then pub/table.
  psql "$PGURL" -v ON_ERROR_STOP=0 -q \
    -c "SELECT pg_drop_replication_slot('$SLOT') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '$SLOT' AND NOT active);" \
    -c "DROP PUBLICATION IF EXISTS $PUB;" \
    -c "DROP TABLE IF EXISTS $TABLE;" >/dev/null 2>&1 || true
  rm -f "$LOG1" "$LOG2" "$LOG3"
}
trap cleanup EXIT

fail() {
  echo "==> fault kill-9: FAIL ($1)" >&2
  for f in "$LOG1" "$LOG2" "$LOG3"; do
    echo "--- $f" >&2
    cat "$f" >&2 || true
  done
  exit 1
}

start_repl() {
  # Persistent slot on purpose: --temporary would drop the checkpoint
  # with the session and could not prove restart recovery.
  "$PGX" -U "$PGURL" replicate \
    --slot "$SLOT" \
    --publication "$PUB" \
    stdout >"$1" 2>&1 &
  REPL_PID=$!
}

wait_for_marker() {
  # $1 = log file, $2 = marker; up to 30s, fail fast if pgx died.
  for _ in $(seq 1 30); do
    if grep -q "$2" "$1"; then
      return 0
    fi
    if ! kill -0 "$REPL_PID" 2>/dev/null; then
      fail "pgx exited early waiting for $2"
    fi
    sleep 1
  done
  fail "no event for $2 within 30s"
}

event_id_for() {
  # $1 = log file, $2 = marker; prints event_id or nothing.
  grep "$2" "$1" | head -n 1 \
    | sed -n 's/.*"event_id":"\([^"]*\)".*/\1/p' || true
}

assert_stable_id() {
  # $1 = marker, $2 = id from earlier run, $3 = id from later run.
  if [ -n "$2" ] && [ -n "$3" ] && [ "$2" != "$3" ]; then
    fail "$1 redelivered with different event_id ($2 vs $3)"
  fi
}

echo "==> fault kill-9: setup table/publication"
psql "$PGURL" -v ON_ERROR_STOP=1 -q \
  -c "CREATE TABLE $TABLE (id SERIAL PRIMARY KEY, marker TEXT NOT NULL);" \
  -c "CREATE PUBLICATION $PUB FOR TABLE $TABLE;"

echo "==> fault kill-9: run 1, insert A, then kill -9"
start_repl "$LOG1"
sleep 3
psql "$PGURL" -v ON_ERROR_STOP=1 -q \
  -c "INSERT INTO $TABLE (marker) VALUES ('$MARK_A');"
wait_for_marker "$LOG1" "$MARK_A"
ID_A1="$(event_id_for "$LOG1" "$MARK_A")"
[ -n "$ID_A1" ] || fail "event for A carries no event_id"
kill -9 "$REPL_PID"
wait "$REPL_PID" 2>/dev/null || true
REPL_PID=""

echo "==> fault kill-9: insert B while pgx is down"
psql "$PGURL" -v ON_ERROR_STOP=1 -q \
  -c "INSERT INTO $TABLE (marker) VALUES ('$MARK_B');"

echo "==> fault kill-9: run 2 on same slot, B must arrive"
start_repl "$LOG2"
wait_for_marker "$LOG2" "$MARK_B"
ID_B="$(event_id_for "$LOG2" "$MARK_B")"
[ -n "$ID_B" ] || fail "event for B carries no event_id"
ID_A2="$(event_id_for "$LOG2" "$MARK_A")"
assert_stable_id "A" "$ID_A1" "$ID_A2"
if [ -n "$ID_A2" ]; then
  echo "    A redelivered after kill -9 with stable event_id $ID_A1"
else
  echo "    A was acked before kill -9 (no redelivery needed)"
fi

echo "==> fault kill-9: insert C and kill -9 immediately (unacked window)"
psql "$PGURL" -v ON_ERROR_STOP=1 -q \
  -c "INSERT INTO $TABLE (marker) VALUES ('$MARK_C');"
kill -9 "$REPL_PID"
wait "$REPL_PID" 2>/dev/null || true
REPL_PID=""
ID_C2="$(event_id_for "$LOG2" "$MARK_C")"

echo "==> fault kill-9: run 3, C must arrive in run 2 or run 3"
start_repl "$LOG3"
if [ -z "$ID_C2" ]; then
  wait_for_marker "$LOG3" "$MARK_C"
fi
ID_C3="$(event_id_for "$LOG3" "$MARK_C")"
assert_stable_id "C" "$ID_C2" "$ID_C3"
if [ -z "$ID_C2" ] && [ -z "$ID_C3" ]; then
  fail "C lost across kill -9"
fi
stop_repl

echo "==> fault kill-9: PASS (no loss across kill -9; event_id stable on redelivery)"
