#!/usr/bin/env bash
# Fault injection (S1/M1): full PostgreSQL server restart mid-stream.
#
# The CI integration job cannot restart its PostgreSQL service
# container from inside the job, so fault_pg_disconnect.sh covers the
# wire-level equivalent (walsender termination) there. This script is
# the local counterpart: it creates its own throwaway cluster with
# initdb, streams from it, and restarts the actual server twice —
# once with `pg_ctl stop -m immediate` (crash: recovery on next start,
# the slot must survive on disk) and once with `-m fast` (clean
# restart). Asserts:
#
#   1. The postmaster start time changes across each restart, so the
#      script cannot pass without the server really restarting.
#   2. pgx does NOT exit; the same process reconnects on the same slot
#      ("Connection lost, reconnecting" in its log).
#   3. A row inserted immediately before the crash (delivery not yet
#      observed, ack possibly lost) and rows inserted after each
#      restart are all delivered; any redelivery keeps its event_id.
#
# What this does not prove: behaviour while PostgreSQL stays down for
# minutes (backoff cap is unit-tested), or managed-PostgreSQL restart
# semantics. Not wired into CI (needs initdb/pg_ctl for a cluster the
# script owns); run locally where PostgreSQL server binaries exist.
#
# Prerequisites: initdb/pg_ctl/psql (PGX_PGBIN dir, or on PATH;
# PGX_PGSHARE if initdb cannot find its share files from a relocated
# install), pgx
# binary built (PGX_BINARY or ./target/release/pgx), and a non-root
# user (initdb/postgres refuse to run as root).

set -euo pipefail

if [ "$(id -u)" = 0 ]; then
  echo "fault pg-restart: run as a non-root user (initdb refuses root)" >&2
  exit 1
fi

PGBIN="${PGX_PGBIN:-}"
if [ -n "$PGBIN" ]; then
  INITDB="$PGBIN/initdb"; PGCTL="$PGBIN/pg_ctl"; PSQL="$PGBIN/psql"
else
  INITDB="$(command -v initdb)"; PGCTL="$(command -v pg_ctl)"; PSQL="$(command -v psql)"
fi
PGX="${PGX_BINARY:-./target/release/pgx}"
SUFFIX="$$_$(date +%s)"
TABLE="pgx_fault_restart_${SUFFIX}"
PUB="pgx_fault_restart_pub_${SUFFIX}"
SLOT="pgx_fault_restart_slot_${SUFFIX}"
WORK="$(mktemp -d)"
DATA="$WORK/data"
LOG="$WORK/pgx.log"
PGLOG="$WORK/postgres.log"
PORT=$((20000 + $$ % 20000))
PGURL="postgresql://postgres@127.0.0.1:${PORT}/postgres"
REPL_PID=""
PG_RUNNING=0

cleanup() {
  if [ -n "$REPL_PID" ]; then
    kill "$REPL_PID" 2>/dev/null || true
    wait "$REPL_PID" 2>/dev/null || true
  fi
  if [ "$PG_RUNNING" = 1 ]; then
    "$PGCTL" -D "$DATA" -m immediate stop >/dev/null 2>&1 || true
  fi
  rm -rf "$WORK"
}
trap cleanup EXIT

fail() {
  echo "==> fault pg-restart: FAIL ($1)" >&2
  echo "--- pgx log" >&2; [ -f "$LOG" ] && cat "$LOG" >&2 || true
  echo "--- postgres log (tail)" >&2; [ -f "$PGLOG" ] && tail -n 30 "$PGLOG" >&2 || true
  exit 1
}

wait_for_marker() {
  for _ in $(seq 1 60); do
    if grep -q "$1" "$LOG"; then return 0; fi
    kill -0 "$REPL_PID" 2>/dev/null || fail "pgx exited waiting for $1 (no auto-reconnect)"
    sleep 1
  done
  fail "no event for $1 within 60s"
}

event_ids_for() {
  grep "$1" "$LOG" | sed -n 's/.*\"event_id\":\"\([^"]*\)".*/\1/p' | sort -u || true
}

postmaster_start() {
  "$PSQL" "$PGURL" -v ON_ERROR_STOP=1 -q -t -A \
    -c "SELECT pg_postmaster_start_time();"
}

start_pg() {
  "$PGCTL" -D "$DATA" -l "$PGLOG" -w -t 60 start >/dev/null \
    || fail "postgres failed to start"
  PG_RUNNING=1
}

restart_pg() {
  local mode="$1" before after
  before="$(postmaster_start)"
  "$PGCTL" -D "$DATA" -m "$mode" -w -t 60 stop >/dev/null \
    || fail "postgres failed to stop (-m $mode)"
  PG_RUNNING=0
  # pgx must survive the outage, not exit.
  sleep 2
  kill -0 "$REPL_PID" 2>/dev/null || fail "pgx exited while postgres was down (-m $mode)"
  start_pg
  after="$(postmaster_start)"
  [ "$before" != "$after" ] \
    || fail "postmaster start time unchanged ($before): server did not restart"
  echo "    postgres restarted (-m $mode): $before -> $after"
}

echo "==> fault pg-restart: initdb (port $PORT)"
"$INITDB" -D "$DATA" -U postgres -A trust --no-instructions \
  ${PGX_PGSHARE:+-L "$PGX_PGSHARE"} >/dev/null \
  || fail "initdb failed"
cat >>"$DATA/postgresql.conf" <<EOF
wal_level = logical
max_replication_slots = 4
max_wal_senders = 4
listen_addresses = '127.0.0.1'
port = $PORT
unix_socket_directories = '$WORK'
EOF
start_pg
"$PSQL" "$PGURL" -v ON_ERROR_STOP=1 -q \
  -c "CREATE TABLE $TABLE (id SERIAL PRIMARY KEY, marker TEXT NOT NULL);" \
  -c "CREATE PUBLICATION $PUB FOR TABLE $TABLE;"

"$PGX" -U "$PGURL" replicate \
  --slot "$SLOT" --publication "$PUB" \
  --reconnect-base-ms 200 --reconnect-max-ms 2000 \
  stdout >"$LOG" 2>&1 &
REPL_PID=$!
sleep 3
kill -0 "$REPL_PID" 2>/dev/null || fail "pgx exited during setup"

MARK_A="restart_a_${SUFFIX}"
MARK_B="restart_b_${SUFFIX}"
MARK_C="restart_c_${SUFFIX}"
MARK_D="restart_d_${SUFFIX}"

"$PSQL" "$PGURL" -v ON_ERROR_STOP=1 -q \
  -c "INSERT INTO $TABLE (marker) VALUES ('$MARK_A');"
wait_for_marker "$MARK_A"

echo "==> fault pg-restart: crash (immediate stop) with unobserved row"
# Insert B and crash before observing its delivery: its ack may or may
# not have reached the slot, so after recovery it must arrive (again)
# under the same event_id either way.
"$PSQL" "$PGURL" -v ON_ERROR_STOP=1 -q \
  -c "INSERT INTO $TABLE (marker) VALUES ('$MARK_B');"
restart_pg immediate
"$PSQL" "$PGURL" -v ON_ERROR_STOP=1 -q \
  -c "INSERT INTO $TABLE (marker) VALUES ('$MARK_C');"
wait_for_marker "$MARK_B"
wait_for_marker "$MARK_C"
kill -0 "$REPL_PID" 2>/dev/null || fail "pgx process died after crash restart"

echo "==> fault pg-restart: clean restart (fast stop)"
restart_pg fast
"$PSQL" "$PGURL" -v ON_ERROR_STOP=1 -q \
  -c "INSERT INTO $TABLE (marker) VALUES ('$MARK_D');"
wait_for_marker "$MARK_D"
kill -0 "$REPL_PID" 2>/dev/null || fail "pgx process died after clean restart"

grep -q "Connection lost, reconnecting" "$LOG" \
  || fail "no reconnect log line (delivery may not have gone through reconnect path)"

# The slot pgx reconnected on is the original one, still present.
slot_count="$("$PSQL" "$PGURL" -v ON_ERROR_STOP=1 -q -t -A \
  -c "SELECT count(*) FROM pg_replication_slots WHERE slot_name = '$SLOT';")"
[ "$slot_count" = 1 ] || fail "slot $SLOT missing after restarts (count=$slot_count)"

for mark in "$MARK_A" "$MARK_B" "$MARK_C" "$MARK_D"; do
  ids="$(event_ids_for "$mark")"
  [ -n "$ids" ] || fail "$mark delivered without event_id"
  [ "$(printf '%s\n' "$ids" | wc -l)" -eq 1 ] \
    || fail "$mark redelivered with differing event_ids: $ids"
done

kill "$REPL_PID" 2>/dev/null || true
wait "$REPL_PID" 2>/dev/null || true
REPL_PID=""
echo "==> fault pg-restart: PASS (same pgx process survived crash + clean server restarts, slot intact, no loss, event_id stable)"
