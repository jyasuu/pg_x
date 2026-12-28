#!/usr/bin/env bash
# Deployment footprint (S2): idle and loaded RSS of a running
# `pgx replicate ... stdout` process against a live PostgreSQL.
#
#   idle   - streaming, no writes, sampled for IDLE_SECONDS
#   loaded - LOAD_ROWS inserted in batches while sampling; the run
#            only counts if every inserted row is delivered
#
# Prints median/max RSS (KiB, from /proc/<pid>/status VmRSS) for both
# phases. Linux only. This measures the pgx process alone, not
# PostgreSQL, and stdout-to-file delivery, not a broker sink.
#
# Prerequisites:
#   PostgreSQL with wal_level=logical, user has REPLICATION + SELECT
#   cargo build --release (or PGX_BINARY set)
#   psql on PATH
#
# Env: DATABASE_URL, PGX_BINARY, IDLE_SECONDS (default 5),
#      LOAD_ROWS (default 50000), BATCH_ROWS (default 1000)
set -euo pipefail

PGURL="${DATABASE_URL:-postgres://postgres@localhost:5432/postgres}"
PGX="${PGX_BINARY:-./target/release/pgx}"
IDLE_SECONDS="${IDLE_SECONDS:-5}"
LOAD_ROWS="${LOAD_ROWS:-50000}"
BATCH_ROWS="${BATCH_ROWS:-1000}"
SUFFIX="$$_$(date +%s)"
TABLE="pgx_rss_${SUFFIX}"
PUB="pgx_rss_pub_${SUFFIX}"
SLOT="pgx_rss_slot_${SUFFIX}"
LOG="$(mktemp)"
IDLE_SAMPLES="$(mktemp)"
LOAD_SAMPLES="$(mktemp)"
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
  rm -f "$LOG" "$IDLE_SAMPLES" "$LOAD_SAMPLES"
}
trap cleanup EXIT

sample_rss() { # $1 = output file, appends one VmRSS KiB value
  awk '/^VmRSS:/ {print $2}' "/proc/$REPL_PID/status" >>"$1" 2>/dev/null || true
}

report() { # $1 = label, $2 = samples file
  sort -n "$2" | awk -v label="$1" '
    { v[NR] = $1 }
    END {
      if (NR == 0) { printf "%s: no samples\n", label; exit 1 }
      med = (NR % 2) ? v[(NR + 1) / 2] : (v[NR / 2] + v[NR / 2 + 1]) / 2
      printf "%s: samples=%d median=%d KiB (%.1f MiB) max=%d KiB (%.1f MiB)\n", \
        label, NR, med, med / 1024, v[NR], v[NR] / 1024
    }'
}

echo "==> footprint RSS: binary $PGX ($(stat -c%s "$PGX") bytes)"
psql "$PGURL" -v ON_ERROR_STOP=1 -q \
  -c "CREATE TABLE $TABLE (id SERIAL PRIMARY KEY, payload TEXT NOT NULL);" \
  -c "CREATE PUBLICATION $PUB FOR TABLE $TABLE;"

"$PGX" -U "$PGURL" replicate --slot "$SLOT" --publication "$PUB" \
  stdout >"$LOG" 2>&1 &
REPL_PID=$!

# Wait for the slot to exist and be active before inserting: a row
# inserted before slot creation is before the consistent point and
# is correctly never delivered.
for _ in $(seq 1 30); do
  active="$(psql "$PGURL" -tAc \
    "SELECT active FROM pg_replication_slots WHERE slot_name = '$SLOT';" || true)"
  [ "$active" = "t" ] && break
  kill -0 "$REPL_PID" 2>/dev/null || { cat "$LOG" >&2; exit 1; }
  sleep 1
done
[ "$active" = "t" ] || { echo "slot never became active" >&2; cat "$LOG" >&2; exit 1; }

# Confirm streaming end to end with a probe row.
psql "$PGURL" -v ON_ERROR_STOP=1 -q \
  -c "INSERT INTO $TABLE (payload) VALUES ('probe_${SUFFIX}');"
for _ in $(seq 1 30); do
  grep -q "probe_${SUFFIX}" "$LOG" && break
  kill -0 "$REPL_PID" 2>/dev/null || { cat "$LOG" >&2; exit 1; }
  sleep 1
done
grep -q "probe_${SUFFIX}" "$LOG" || { echo "probe not delivered" >&2; exit 1; }

echo "==> idle phase (${IDLE_SECONDS}s, no writes)"
end=$((SECONDS + IDLE_SECONDS))
while [ "$SECONDS" -lt "$end" ]; do
  sample_rss "$IDLE_SAMPLES"
  sleep 0.2
done

echo "==> loaded phase (${LOAD_ROWS} rows in batches of ${BATCH_ROWS})"
inserted=0
while [ "$inserted" -lt "$LOAD_ROWS" ]; do
  psql "$PGURL" -v ON_ERROR_STOP=1 -q -c \
    "INSERT INTO $TABLE (payload) SELECT 'load_${SUFFIX}_' || g FROM generate_series(1, $BATCH_ROWS) g;"
  inserted=$((inserted + BATCH_ROWS))
  sample_rss "$LOAD_SAMPLES"
done
# Keep sampling until delivery catches up (bounded wait).
for _ in $(seq 1 120); do
  delivered="$(grep -c "load_${SUFFIX}_" "$LOG" || true)"
  [ "$delivered" -ge "$LOAD_ROWS" ] && break
  sample_rss "$LOAD_SAMPLES"
  sleep 0.5
done
delivered="$(grep -c "load_${SUFFIX}_" "$LOG" || true)"
echo "delivered load rows: $delivered / $LOAD_ROWS"
[ "$delivered" -ge "$LOAD_ROWS" ] || { echo "FAIL: delivery incomplete" >&2; exit 1; }

report "idle RSS" "$IDLE_SAMPLES"
report "loaded RSS" "$LOAD_SAMPLES"
echo "==> footprint RSS: PASS"
