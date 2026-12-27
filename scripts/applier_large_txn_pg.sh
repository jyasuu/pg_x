#!/usr/bin/env bash
# Real-PostgreSQL Postgres-applier large-transaction assertions (M1/S1).
#
# scripts/large_txn_pg.sh proves the stdout sink under a 100k-row
# transaction; the Postgres applier sink buffers a source transaction
# whole and applies it as one target transaction, which that script
# explicitly does not cover. This script closes that gap:
#
#   1. 100,000 rows inserted in ONE source transaction must land on the
#      target complete (count/sum/min/max exact) and atomically: a
#      poller sampling the target count while pgx applies must never
#      observe a partial count (0 < count < ROWS) — the target
#      transaction either commits whole or not at all.
#   2. A large UPDATE transaction (every row) and a large DELETE
#      transaction (half the rows) must land exactly, in order, and
#      the stream must keep flowing afterwards (a following small
#      insert is applied).
#   3. Peak RSS of the pgx process is printed (not asserted: runner
#      variance; the number is evidence for the whole-transaction
#      buffering caveat in docs/backpressure.md).
#
# Source and target live in the same database (different tables via
# --schema-map); that exercises the same applier SQL/transaction path
# as a separate target database. What this does not prove: multi-GB
# transactions, or target-side lock contention behaviour.
#
# Prerequisites: PostgreSQL with wal_level=logical, REPLICATION+SELECT,
# psql on PATH, pgx binary (PGX_BINARY or ./target/release/pgx).
# Used by the integration CI job. Names are unique per run and dropped
# on exit.

set -euo pipefail

PGURL="${DATABASE_URL:-postgres://postgres:postgres@localhost:5432/postgres}"
PGX="${PGX_BINARY:-./target/release/pgx}"
ROWS="${PGX_APPLIER_LARGE_TXN_ROWS:-100000}"
SUFFIX="$$_$(date +%s)"
SRC="pgx_applier_src_${SUFFIX}"
TGT="pgx_applier_tgt_${SUFFIX}"
PUB="pgx_applier_pub_${SUFFIX}"
SLOT="pgx_applier_slot_${SUFFIX}"
LOG="$(mktemp)"
COUNTS="$(mktemp)"
REPL_PID=""
POLL_PID=""

stop_repl() {
  if [ -n "$REPL_PID" ]; then
    kill "$REPL_PID" 2>/dev/null || true
    wait "$REPL_PID" 2>/dev/null || true
    REPL_PID=""
  fi
}

cleanup() {
  [ -n "$POLL_PID" ] && kill "$POLL_PID" 2>/dev/null || true
  stop_repl
  psql "$PGURL" -v ON_ERROR_STOP=0 -q \
    -c "SELECT pg_drop_replication_slot('$SLOT') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '$SLOT' AND NOT active);" \
    -c "DROP PUBLICATION IF EXISTS $PUB;" \
    -c "DROP TABLE IF EXISTS $SRC;" \
    -c "DROP TABLE IF EXISTS $TGT;" >/dev/null 2>&1 || true
  rm -f "$LOG" "$COUNTS"
}
trap cleanup EXIT

fail() {
  echo "==> applier-large-txn: FAIL ($1)" >&2
  echo "--- pgx log (tail)" >&2
  tail -n 50 "$LOG" >&2 || true
  exit 1
}

sql() {
  psql "$PGURL" -v ON_ERROR_STOP=1 -q -c "$1"
}

scalar() {
  psql "$PGURL" -v ON_ERROR_STOP=1 -q -t -A -c "$1"
}

wait_count() { # expected, seconds
  local deadline=$((SECONDS + $2)) got=""
  while [ "$SECONDS" -lt "$deadline" ]; do
    got="$(scalar "SELECT count(*) FROM $TGT;")"
    [ "$got" = "$1" ] && return 0
    kill -0 "$REPL_PID" 2>/dev/null || fail "pgx exited waiting for target count $1 (at $got)"
    sleep 1
  done
  fail "timeout waiting for target count $1 (at $got)"
}

echo "==> applier-large-txn: setup"
sql "CREATE TABLE $SRC (id INT PRIMARY KEY, marker TEXT NOT NULL);"
sql "CREATE TABLE $TGT (id INT PRIMARY KEY, marker TEXT NOT NULL);"
sql "CREATE PUBLICATION $PUB FOR TABLE $SRC;"

"$PGX" -U "$PGURL" replicate \
  --slot "$SLOT" \
  --publication "$PUB" \
  postgres --target-url "$PGURL" \
  --schema-map "public.$SRC=public.$TGT" >"$LOG" 2>&1 &
REPL_PID=$!
sleep 3
kill -0 "$REPL_PID" 2>/dev/null || fail "pgx exited during startup"

sql "INSERT INTO $SRC VALUES (-1, 'warmup');"
wait_count 1 30
sql "DELETE FROM $SRC WHERE id = -1;"
wait_count 0 30

echo "==> applier-large-txn: $ROWS rows in one transaction (atomicity poll)"
# Poller: sample the target count as fast as psql allows; any partial
# count proves the target transaction is not atomic.
(
  while :; do
    psql "$PGURL" -q -t -A -c "SELECT count(*) FROM $TGT;" >>"$COUNTS" 2>/dev/null || true
  done
) &
POLL_PID=$!
START=$SECONDS
sql "INSERT INTO $SRC SELECT g, 'bulk' FROM generate_series(1, $ROWS) g;"
wait_count "$ROWS" 180
kill "$POLL_PID" 2>/dev/null || true
wait "$POLL_PID" 2>/dev/null || true
POLL_PID=""
echo "==> applier-large-txn: bulk applied in $((SECONDS - START))s (insert+apply)"
PARTIAL="$(awk -v rows="$ROWS" '$1 ~ /^[0-9]+$/ && $1 > 0 && $1 < rows {print $1; exit}' "$COUNTS")"
[ -z "$PARTIAL" ] || fail "partial target count $PARTIAL observed: apply is not atomic"
SAMPLES="$(grep -c '^[0-9]' "$COUNTS" || true)"
echo "==> applier-large-txn: $SAMPLES count samples, none partial"
[ "$(scalar "SELECT sum(id) || ':' || min(id) || ':' || max(id) FROM $TGT;")" = \
  "$((ROWS * (ROWS + 1) / 2)):1:$ROWS" ] || fail "bulk contents mismatch (sum/min/max)"

echo "==> applier-large-txn: large UPDATE then DELETE transactions"
sql "UPDATE $SRC SET marker = 'updated';"
deadline=$((SECONDS + 180))
while [ "$(scalar "SELECT count(*) FROM $TGT WHERE marker = 'updated';")" != "$ROWS" ]; do
  [ "$SECONDS" -lt "$deadline" ] || fail "timeout waiting for large UPDATE to land"
  kill -0 "$REPL_PID" 2>/dev/null || fail "pgx exited during large UPDATE"
  sleep 1
done
HALF=$((ROWS / 2))
sql "DELETE FROM $SRC WHERE id <= $HALF;"
wait_count $((ROWS - HALF)) 180
[ "$(scalar "SELECT min(id) FROM $TGT;")" = "$((HALF + 1))" ] \
  || fail "large DELETE left wrong rows"

sql "INSERT INTO $SRC VALUES (-2, 'after');"
wait_count $((ROWS - HALF + 1)) 30
[ "$(scalar "SELECT marker FROM $TGT WHERE id = -2;")" = "after" ] \
  || fail "stream did not keep flowing after large transactions"

if [ -r "/proc/$REPL_PID/status" ]; then
  grep VmHWM "/proc/$REPL_PID/status" | sed 's/^/==> applier-large-txn: pgx peak RSS /' || true
fi

echo "==> applier-large-txn: PASS ($ROWS rows atomic, update/delete exact)"
