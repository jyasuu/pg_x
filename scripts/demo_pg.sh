#!/usr/bin/env bash
# Five-minute demo, automated and timed (M5/S2): from an empty table
# to INSERT/UPDATE/DELETE events on stdout, using only PostgreSQL
# (wal_level=logical) and the pgx binary. No other service.
#
# Prerequisites:
#   PostgreSQL with wal_level=logical, user has REPLICATION + SELECT
#   cargo build --release (or PGX_BINARY set); psql on PATH
#
# Env: DATABASE_URL, PGX_BINARY
# Prints each step with elapsed seconds and the delivered events;
# exits non-zero if any expected event is missing.
set -euo pipefail

PGURL="${DATABASE_URL:-postgres://postgres@localhost:5432/postgres}"
PGX="${PGX_BINARY:-./target/release/pgx}"
SUFFIX="$$_$(date +%s)"
TABLE="pgx_demo_orders_${SUFFIX}"
PUB="pgx_demo_pub_${SUFFIX}"
SLOT="pgx_demo_slot_${SUFFIX}"
LOG="$(mktemp)"
REPL_PID=""
START="$(date +%s.%N)"

step() {
  local now
  now="$(date +%s.%N)"
  printf '[%5.1fs] %s\n' "$(awk -v a="$now" -v b="$START" 'BEGIN { print a - b }')" "$1"
}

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

step "create table + publication"
psql "$PGURL" -v ON_ERROR_STOP=1 -q \
  -c "CREATE TABLE $TABLE (id SERIAL PRIMARY KEY, item TEXT NOT NULL, qty INT NOT NULL);" \
  -c "CREATE PUBLICATION $PUB FOR TABLE $TABLE;"

step "start: pgx replicate stdout"
"$PGX" -U "$PGURL" replicate --slot "$SLOT" --publication "$PUB" \
  stdout >"$LOG" 2>&1 &
REPL_PID=$!

# Rows written before the slot's consistent point are correctly
# never delivered, so wait for the slot to be active first.
for _ in $(seq 1 50); do
  active="$(psql "$PGURL" -tAc \
    "SELECT active FROM pg_replication_slots WHERE slot_name = '$SLOT';" || true)"
  [ "$active" = "t" ] && break
  kill -0 "$REPL_PID" 2>/dev/null || { cat "$LOG" >&2; exit 1; }
  sleep 0.2
done
[ "$active" = "t" ] || { echo "slot never became active" >&2; cat "$LOG" >&2; exit 1; }
step "replication slot active"

step "INSERT / UPDATE / DELETE"
psql "$PGURL" -v ON_ERROR_STOP=1 -q \
  -c "INSERT INTO $TABLE (item, qty) VALUES ('widget', 3);" \
  -c "UPDATE $TABLE SET qty = 5 WHERE item = 'widget';" \
  -c "DELETE FROM $TABLE WHERE item = 'widget';"

for _ in $(seq 1 50); do
  grep -q '"op":"delete"' "$LOG" && break
  sleep 0.2
done
step "events delivered:"
grep -E '"op":"(insert|update|delete)"' "$LOG" || true
for op in insert update delete; do
  grep -q "\"op\":\"$op\"" "$LOG" || {
    echo "missing $op event" >&2; cat "$LOG" >&2; exit 1;
  }
done
grep -q '"event_id"' "$LOG" || { echo "events carry no event_id" >&2; exit 1; }
step "PASS: insert/update/delete delivered with stable event_id"
