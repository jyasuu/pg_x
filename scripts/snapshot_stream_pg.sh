#!/usr/bin/env bash
# Real-PostgreSQL snapshot+stream consistency under concurrent writes
# (M1/S1).
#
# Seeds SEED rows, starts `pgx replicate --snapshot` on stdout, and
# immediately runs a concurrent writer that inserts NEW rows, updates
# the first UPD seeded rows, and deletes the last DEL seeded rows in
# interleaved batches while the snapshot copy is (intended to be)
# running. A final marker row is inserted after the writer finishes.
#
# Assertions are timing-independent -- they must hold whether a given
# write lands before the slot's consistent point (visible in the
# snapshot copy, absent from WAL) or after it (absent from the copy,
# delivered as a WAL event):
#
#   1. Applying the delivered events in order (insert/update upsert,
#      delete removes) reconstructs exactly the final table state:
#      no gaps, whatever the interleaving was.
#   2. No (op, id) pair is delivered twice and every event_id is
#      unique: the snapshot/stream seam does not duplicate a write
#      that raced the copy. (A seeded row updated after the
#      consistent point legitimately arrives as snapshot insert +
#      WAL update -- different ops, one each.)
#   3. Snapshot-flagged events are inserts only, each id at most once.
#   4. The final marker (inserted after the writer, hence after the
#      copy) arrives exactly once as a non-snapshot WAL insert,
#      proving streaming took over from the copy.
#
# The snapshot/WAL split is printed, not asserted: on a fast runner
# the copy may finish before the writer gets going, in which case
# this proves the seam only for the writes that did race it. The
# seed is sized so the copy normally overlaps the writer.
#
# What this does not prove: multi-table snapshot ordering, DDL during
# the copy, or a crash mid-copy (graceful-shutdown copy interruption
# is unit-tested; kill -9 mid-copy is not covered).
#
# Prerequisites: PostgreSQL with wal_level=logical, REPLICATION+SELECT,
# psql and python3 on PATH, pgx binary (PGX_BINARY or
# ./target/release/pgx). Used by the integration CI job. Names are
# unique per run and dropped on exit.

set -euo pipefail

PGURL="${DATABASE_URL:-postgres://postgres:postgres@localhost:5432/postgres}"
PGX="${PGX_BINARY:-./target/release/pgx}"
SEED="${PGX_SNAP_SEED:-50000}"
NEW="${PGX_SNAP_NEW:-2000}"
UPD="${PGX_SNAP_UPD:-1000}"
DEL="${PGX_SNAP_DEL:-1000}"
SUFFIX="$$_$(date +%s)"
TABLE="pgx_snap_stream_${SUFFIX}"
PUB="pgx_snap_stream_pub_${SUFFIX}"
SLOT="pgx_snap_stream_slot_${SUFFIX}"
LOG="$(mktemp)"
REPL_PID=""
WRITER_PID=""
export TABLE SUFFIX SEED NEW UPD DEL LOG

stop_repl() {
  if [ -n "$REPL_PID" ]; then
    kill "$REPL_PID" 2>/dev/null || true
    wait "$REPL_PID" 2>/dev/null || true
    REPL_PID=""
  fi
}

cleanup() {
  [ -n "$WRITER_PID" ] && kill "$WRITER_PID" 2>/dev/null || true
  stop_repl
  psql "$PGURL" -v ON_ERROR_STOP=0 -q \
    -c "SELECT pg_drop_replication_slot('$SLOT') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '$SLOT' AND NOT active);" \
    -c "DROP PUBLICATION IF EXISTS $PUB;" \
    -c "DROP TABLE IF EXISTS $TABLE;" >/dev/null 2>&1 || true
  rm -f "$LOG"
}
trap cleanup EXIT

fail() {
  echo "==> snapshot-stream: FAIL ($1)" >&2
  echo "--- pgx log (tail)" >&2
  tail -n 50 "$LOG" >&2 || true
  exit 1
}

sql() {
  psql "$PGURL" -v ON_ERROR_STOP=1 -q -c "$1"
}

wait_for() { # pattern, seconds
  local deadline=$((SECONDS + $2))
  while [ "$SECONDS" -lt "$deadline" ]; do
    grep -q "$1" "$LOG" 2>/dev/null && return 0
    kill -0 "$REPL_PID" 2>/dev/null || fail "pgx exited waiting for $1"
    sleep 1
  done
  fail "timeout waiting for $1"
}

# Concurrent writer: 20 interleaved batches of inserts/updates/deletes
# with small sleeps, spanning the snapshot copy. NEW/UPD/DEL must be
# divisible by 20 (defaults are).
writer() {
  local batches=20 i
  local per_new=$((NEW / batches)) per_upd=$((UPD / batches)) per_del=$((DEL / batches))
  for i in $(seq 0 $((batches - 1))); do
    sql "INSERT INTO $TABLE SELECT $SEED + g, 'new_${SUFFIX}' FROM generate_series($((i * per_new + 1)), $(((i + 1) * per_new))) g;"
    sql "UPDATE $TABLE SET marker = 'upd_${SUFFIX}' WHERE id BETWEEN $((i * per_upd + 1)) AND $(((i + 1) * per_upd));"
    sql "DELETE FROM $TABLE WHERE id BETWEEN $((SEED - (i + 1) * per_del + 1)) AND $((SEED - i * per_del));"
    sleep 0.1
  done
}

echo "==> snapshot-stream: seeding $SEED rows"
sql "CREATE TABLE $TABLE (id INT PRIMARY KEY, marker TEXT NOT NULL);"
sql "INSERT INTO $TABLE SELECT g, 'seed_${SUFFIX}' FROM generate_series(1, $SEED) g;"
sql "CREATE PUBLICATION $PUB FOR TABLE $TABLE;"

"$PGX" -U "$PGURL" replicate \
  --snapshot \
  --slot "$SLOT" \
  --publication "$PUB" \
  stdout >"$LOG" 2>&1 &
REPL_PID=$!

writer &
WRITER_PID=$!
wait "$WRITER_PID" || fail "concurrent writer failed"
WRITER_PID=""
kill -0 "$REPL_PID" 2>/dev/null || fail "pgx exited during snapshot/writer phase"

sql "INSERT INTO $TABLE VALUES (-1, 'final_${SUFFIX}');"
wait_for "final_${SUFFIX}" 120
stop_repl

echo "==> snapshot-stream: asserting reconstruction, no seam duplicates"
python3 - <<'PY'
import json, os, sys
from collections import Counter

log, suffix = os.environ["LOG"], os.environ["SUFFIX"]
seed, new, upd, dele = (int(os.environ[k]) for k in ("SEED", "NEW", "UPD", "DEL"))
table = os.environ["TABLE"]

events = []
for line in open(log):
    line = line.strip()
    if line.startswith("{"):
        try:
            e = json.loads(line)
        except json.JSONDecodeError:
            continue
        if e.get("table") == table and e.get("op") in ("insert", "update", "delete"):
            events.append(e)
if not events:
    sys.exit("FAIL: no events delivered")

def row_id(e):
    row = e.get("new") if e["op"] in ("insert", "update") else e.get("old")
    return int(row["id"])

# 2. No (op, id) twice; event_ids present and unique.
pairs = Counter((e["op"], row_id(e)) for e in events)
dups = [p for p, c in pairs.items() if c > 1]
if dups:
    sys.exit(f"FAIL: duplicate (op,id) deliveries at snapshot/stream seam: {dups[:5]}")
event_ids = [e.get("event_id") for e in events]
if None in event_ids or len(set(event_ids)) != len(event_ids):
    sys.exit("FAIL: event_ids must be present and unique")

# 3. Snapshot events: inserts only, each id once (implied by 2, stated
#    for the failure message).
snap = [e for e in events if e.get("snapshot") is True]
if any(e["op"] != "insert" for e in snap):
    sys.exit("FAIL: snapshot-flagged event that is not an insert")

# 4. Final marker: exactly one non-snapshot insert, and it is last.
final = [e for e in events if e["op"] == "insert"
         and e.get("new", {}).get("marker") == f"final_{suffix}"]
if len(final) != 1 or final[0].get("snapshot") is True:
    sys.exit(f"FAIL: final marker must arrive once via WAL, got {final}")
if events[-1] is not final[0]:
    sys.exit("FAIL: events delivered after the final marker")

# 1. Ordered application reconstructs the exact final state.
state = {}
for e in events:
    if e["op"] in ("insert", "update"):
        state[row_id(e)] = e["new"]["marker"]
    else:
        state.pop(row_id(e), None)

expected = {}
for i in range(1, seed - dele + 1):
    expected[i] = f"upd_{suffix}" if i <= upd else f"seed_{suffix}"
for i in range(seed + 1, seed + new + 1):
    expected[i] = f"new_{suffix}"
expected[-1] = f"final_{suffix}"

if state != expected:
    missing = sorted(set(expected) - set(state))[:5]
    extra = sorted(set(state) - set(expected))[:5]
    wrong = [i for i in expected if i in state and state[i] != expected[i]][:5]
    sys.exit(f"FAIL: reconstructed state != final state; "
             f"missing={missing} extra={extra} wrong-marker={wrong}")

wal = len(events) - len(snap)
print(f"==> snapshot-stream: PASS ({len(events)} events: {len(snap)} snapshot "
      f"+ {wal} WAL; final state {len(state)} rows reconstructed exactly)")
PY
