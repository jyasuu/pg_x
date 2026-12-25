#!/usr/bin/env bash
# MCP slot_status against real PostgreSQL (S4): the agent-facing
# operations tool must report the truth about a real replication
# slot, not just parse. Scenario:
#
#   1. Start `pgx replicate stdout` so the slot exists and is active;
#      slot_status (named) must say active=true.
#   2. Stop replicate, insert rows: the slot is now inactive and
#      behind the WAL head; slot_status must say active=false with
#      lag_bytes > 0 and retained_wal_bytes > 0.
#   3. slot_status for a nonexistent slot must say "(not found)",
#      not error or fabricate health.
#   4. slot_status with no slot_name must list the slot.
#
# Prerequisites:
#   PostgreSQL with wal_level=logical, user has REPLICATION + SELECT
#   cargo build --release --features mcp (or PGX_BINARY set to a
#   binary built with the mcp feature); psql and python3 on PATH
#
# Used by the integration CI job (.github/workflows/ci.yml). Table,
# publication and slot names are unique per run and dropped on exit.

set -euo pipefail

PGURL="${DATABASE_URL:-postgres://postgres:postgres@localhost:5432/postgres}"
PGX="${PGX_BINARY:-./target/release/pgx}"
SUFFIX="$$_$(date +%s)"
TABLE="pgx_mcp_slot_${SUFFIX}"
PUB="pgx_mcp_pub_${SUFFIX}"
SLOT="pgx_mcp_slot_${SUFFIX}"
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

fail() { echo "FAIL: $1" >&2; cat "$LOG" >&2 || true; exit 1; }

# One MCP stdio session per call: initialize, then tools/call
# slot_status with the given JSON arguments object. Prints the
# tool's text content.
mcp_slot_status() {
  python3 - "$PGX" "$PGURL" "$1" <<'PYEOF'
import json, subprocess, sys

pgx, pgurl, args = sys.argv[1], sys.argv[2], json.loads(sys.argv[3])
proc = subprocess.Popen(
    [pgx, "-U", pgurl, "mcp", "--transport", "stdio"],
    stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
)
def send(obj):
    proc.stdin.write(json.dumps(obj) + "\n")
    proc.stdin.flush()
def recv(want_id):
    while True:
        line = proc.stdout.readline()
        if not line:
            raise SystemExit("mcp server closed stdout before responding")
        msg = json.loads(line)
        if msg.get("id") == want_id:
            return msg

send({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
    "protocolVersion": "2024-11-05", "capabilities": {},
    "clientInfo": {"name": "mcp_slot_status_pg.sh", "version": "0"}}})
recv(1)
send({"jsonrpc": "2.0", "method": "notifications/initialized"})
send({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {
    "name": "slot_status", "arguments": args}})
resp = recv(2)
proc.stdin.close()
proc.wait(timeout=10)
if "error" in resp:
    raise SystemExit(f"slot_status returned error: {resp['error']}")
print(resp["result"]["content"][0]["text"])
PYEOF
}

psql "$PGURL" -v ON_ERROR_STOP=1 -q \
  -c "CREATE TABLE $TABLE (id SERIAL PRIMARY KEY, v TEXT NOT NULL);" \
  -c "CREATE PUBLICATION $PUB FOR TABLE $TABLE;"

"$PGX" -U "$PGURL" replicate --slot "$SLOT" --publication "$PUB" \
  stdout >"$LOG" 2>&1 &
REPL_PID=$!

active=""
for _ in $(seq 1 50); do
  active="$(psql "$PGURL" -tAc \
    "SELECT active FROM pg_replication_slots WHERE slot_name = '$SLOT';" || true)"
  [ "$active" = "t" ] && break
  kill -0 "$REPL_PID" 2>/dev/null || fail "replicate exited early"
  sleep 0.2
done
[ "$active" = "t" ] || fail "slot never became active"

out="$(mcp_slot_status "{\"slot_name\": \"$SLOT\"}")"
echo "active: $out"
case "$out" in
  *"slot=$SLOT active=true"*) ;;
  *) fail "slot_status did not report active=true for a live slot" ;;
esac

kill "$REPL_PID"
wait "$REPL_PID" 2>/dev/null || true
REPL_PID=""

# Rows written while nobody consumes: lag and retained WAL must grow.
psql "$PGURL" -v ON_ERROR_STOP=1 -q \
  -c "INSERT INTO $TABLE (v) SELECT repeat('x', 200) FROM generate_series(1, 200);"

out="$(mcp_slot_status "{\"slot_name\": \"$SLOT\"}")"
echo "inactive: $out"
case "$out" in
  *"slot=$SLOT active=false"*) ;;
  *) fail "slot_status did not report active=false after stop" ;;
esac
lag="$(printf '%s' "$out" | sed -n 's/.*lag_bytes=\([0-9]*\).*/\1/p')"
retained="$(printf '%s' "$out" | sed -n 's/.*retained_wal_bytes=\([0-9]*\).*/\1/p')"
[ -n "$lag" ] && [ "$lag" -gt 0 ] || fail "lag_bytes not > 0 after unconsumed inserts"
[ -n "$retained" ] && [ "$retained" -gt 0 ] \
  || fail "retained_wal_bytes not > 0 after unconsumed inserts"

out="$(mcp_slot_status "{\"slot_name\": \"pgx_no_such_slot_${SUFFIX}\"}")"
echo "missing: $out"
case "$out" in
  *"(not found)"*) ;;
  *) fail "slot_status did not report (not found) for a missing slot" ;;
esac

out="$(mcp_slot_status '{}')"
echo "all: $out"
case "$out" in
  *"slot=$SLOT "*) ;;
  *) fail "slot_status with no name did not list the slot" ;;
esac

echo "PASS: mcp slot_status against real PostgreSQL (active/inactive+lag/not-found/list)"
