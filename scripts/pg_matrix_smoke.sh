#!/usr/bin/env bash
# PostgreSQL version-matrix smoke test: prove the pgoutput streaming
# path (slot creation, publication, WAL decode, stdout delivery)
# works against the server DATABASE_URL points at, by inserting a row
# and asserting its event appears in pgx replicate output.
#
# Prerequisites:
#   PostgreSQL with wal_level=logical, user has REPLICATION + SELECT
#   cargo build --release (or PGX_BINARY set)
#   psql on PATH
#
# Used by the pg-matrix CI job (.github/workflows/ci.yml) once per
# PostgreSQL major version. Exits non-zero if the event never arrives;
# unlike a start-and-kill check, a silently broken decode path fails.

set -euo pipefail

PGURL="${DATABASE_URL:?DATABASE_URL must be set}"
PGX="${PGX_BINARY:-./target/release/pgx}"
MARKER="matrix_smoke_$$_$(date +%s)"
LOG="$(mktemp)"

cleanup() {
  if [ -n "${REPL_PID:-}" ]; then
    kill "$REPL_PID" 2>/dev/null || true
    wait "$REPL_PID" 2>/dev/null || true
  fi
  rm -f "$LOG"
}
trap cleanup EXIT

echo "==> pg-matrix smoke: server version"
psql "$PGURL" -tAc "SHOW server_version;"

psql "$PGURL" -v ON_ERROR_STOP=1 <<'SQL'
CREATE TABLE IF NOT EXISTS pgx_matrix_smoke (
  id SERIAL PRIMARY KEY,
  marker TEXT NOT NULL
);
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'pgx_matrix_pub') THEN
    CREATE PUBLICATION pgx_matrix_pub FOR TABLE pgx_matrix_smoke;
  END IF;
END $$;
SQL

echo "==> pg-matrix smoke: starting pgx replicate (stdout)"
"$PGX" -U "$PGURL" replicate \
  --slot pgx_matrix_slot \
  --publication pgx_matrix_pub \
  --temporary \
  stdout >"$LOG" 2>&1 &
REPL_PID=$!

# Give the slot time to be created before inserting, then poll for the
# event instead of sleeping a fixed amount: slow CI runners get up to
# 30s, fast ones finish as soon as the event lands.
sleep 3
psql "$PGURL" -v ON_ERROR_STOP=1 \
  -c "INSERT INTO pgx_matrix_smoke (marker) VALUES ('$MARKER');"

for _ in $(seq 1 30); do
  if grep -q "$MARKER" "$LOG"; then
    echo "==> pg-matrix smoke: PASS (event for $MARKER received)"
    exit 0
  fi
  if ! kill -0 "$REPL_PID" 2>/dev/null; then
    echo "==> pg-matrix smoke: FAIL (pgx exited early)" >&2
    cat "$LOG" >&2
    exit 1
  fi
  sleep 1
done

echo "==> pg-matrix smoke: FAIL (no event for $MARKER within 30s)" >&2
cat "$LOG" >&2
exit 1
