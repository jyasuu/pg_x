#!/usr/bin/env bash
# Fault injection (S1/M1): PostgreSQL connection drop mid-stream.
#
# A real server restart cannot be done against a CI service container
# from inside the job, so this terminates the walsender backend
# (pg_terminate_backend) — the same wire-level event pgx observes when
# PostgreSQL restarts or the network drops: the replication connection
# dies, the slot survives server-side. Asserts:
#
#   1. pgx does NOT exit; the same process reconnects on the same slot
#      (session-loop backoff, "Connection lost, reconnecting" in log).
#   2. Rows inserted after each of two consecutive drops are delivered
#      (no loss, no operator restart).
#   3. Any redelivery of a pre-drop row carries the same event_id.
#
# What this does not prove: recovery from a full server restart where
# the slot itself must survive on disk (that is PostgreSQL's own
# durability), or behaviour while PostgreSQL stays down for minutes
# (backoff cap is unit-tested in utils::backoff / session_loop).
#
# Prerequisites: PostgreSQL with wal_level=logical, REPLICATION+SELECT,
# psql on PATH, pgx binary built (PGX_BINARY or ./target/release/pgx).
# Used by the integration CI job. Names are unique per run, dropped on exit.

set -euo pipefail

PGURL="${DATABASE_URL:?DATABASE_URL is required}"
PGX="${PGX_BINARY:-./target/release/pgx}"
SUFFIX="$$_$(date +%s)"
TABLE="pgx_fault_disc_${SUFFIX}"
PUB="pgx_fault_disc_pub_${SUFFIX}"
SLOT="pgx_fault_disc_slot_${SUFFIX}"
MARK_A="disc_a_${SUFFIX}"
MARK_B="disc_b_${SUFFIX}"
MARK_C="disc_c_${SUFFIX}"
LOG="$(mktemp)"
REPL_PID=""

cleanup() {
  if [ -n "$REPL_PID" ]; then
    kill "$REPL_PID" 2>/dev/null || true
    wait "$REPL_PID" 2>/dev/null || true
  fi
  psql "$PGURL" -v ON_ERROR_STOP=0 -q \
    -c "SELECT pg_drop_replication_slot('$SLOT') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '$SLOT' AND NOT active);" \
    -c "DROP PUBLICATION IF EXISTS $PUB;" \
    -c "DROP TABLE IF EXISTS $TABLE;" >/dev/null 2>&1 || true
  rm -f "$LOG"
}
trap cleanup EXIT

fail() {
  echo "==> fault pg-disconnect: FAIL ($1)" >&2
  echo "--- pgx log" >&2
  cat "$LOG" >&2 || true
  exit 1
}

wait_for_marker() {
  for _ in $(seq 1 45); do
    if grep -q "$1" "$LOG"; then return 0; fi
    kill -0 "$REPL_PID" 2>/dev/null || fail "pgx exited waiting for $1 (no auto-reconnect)"
    sleep 1
  done
  fail "no event for $1 within 45s"
}

event_ids_for() {
  grep "$1" "$LOG" | sed -n 's/.*"event_id":"\([^"]*\)".*/\1/p' | sort -u || true
}

terminate_walsender() {
  # Only this run's stream: application_name is set by the replication
  # client (src/replication/client.rs). Fail if nothing was terminated,
  # otherwise the test would pass without injecting any fault.
  local n
  n="$(psql "$PGURL" -v ON_ERROR_STOP=1 -q -t -A -c \
    "SELECT count(*) FROM (SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE backend_type = 'walsender' AND application_name = 'pgx-replicate') t;")"
  [ "$n" -ge 1 ] || fail "no walsender backend terminated (fault not injected)"
  echo "    terminated $n walsender backend(s)"
}

echo "==> fault pg-disconnect: setup"
psql "$PGURL" -v ON_ERROR_STOP=1 -q \
  -c "CREATE TABLE $TABLE (id SERIAL PRIMARY KEY, marker TEXT NOT NULL);" \
  -c "CREATE PUBLICATION $PUB FOR TABLE $TABLE;"

"$PGX" -U "$PGURL" replicate \
  --slot "$SLOT" --publication "$PUB" \
  --reconnect-base-ms 200 --reconnect-max-ms 2000 \
  stdout >"$LOG" 2>&1 &
REPL_PID=$!
sleep 3
psql "$PGURL" -v ON_ERROR_STOP=1 -q -c "INSERT INTO $TABLE (marker) VALUES ('$MARK_A');"
wait_for_marker "$MARK_A"

for mark in "$MARK_B" "$MARK_C"; do
  echo "==> fault pg-disconnect: terminate walsender, then insert $mark"
  terminate_walsender
  # Insert immediately: it lands while pgx is in backoff/reconnect.
  psql "$PGURL" -v ON_ERROR_STOP=1 -q -c "INSERT INTO $TABLE (marker) VALUES ('$mark');"
  wait_for_marker "$mark"
  kill -0 "$REPL_PID" 2>/dev/null || fail "pgx process died after disconnect"
done

grep -q "Connection lost, reconnecting" "$LOG" \
  || fail "no reconnect log line (delivery may not have gone through reconnect path)"

for mark in "$MARK_A" "$MARK_B" "$MARK_C"; do
  ids="$(event_ids_for "$mark")"
  [ -n "$ids" ] || fail "$mark delivered without event_id"
  [ "$(printf '%s\n' "$ids" | wc -l)" -eq 1 ] \
    || fail "$mark redelivered with differing event_ids: $ids"
done

kill "$REPL_PID" 2>/dev/null || true
wait "$REPL_PID" 2>/dev/null || true
REPL_PID=""
echo "==> fault pg-disconnect: PASS (same process reconnected twice, no loss, event_id stable)"
