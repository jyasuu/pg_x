#!/usr/bin/env bash
# Real-PostgreSQL large/long transaction assertions (M1/S1).
#
#   1. Long transaction: session A BEGINs and inserts, session B inserts
#      and COMMITs while A is still open. B's event must be delivered
#      while A is open (logical decoding is commit-ordered, an open
#      transaction must not wedge the stream), A's event must NOT appear
#      before A commits, and after A commits A arrives after B even
#      though A started first.
#   2. Large transaction: 100,000 rows in one transaction must arrive
#      complete, in row order, with unique event_ids, bracketed by
#      exactly one BEGIN/COMMIT pair (--emit-txn-boundaries) with no
#      other transaction interleaved, and the stream must keep flowing
#      afterwards (a following small transaction is delivered).
#   3. Peak RSS of the pgx process is printed (not asserted: CI runner
#      variance makes a hard bound flaky; the number is evidence for
#      docs/backpressure.md's whole-transaction caveat on the Postgres
#      sink, while stdout delivery here is per-event).
#
# What this does not prove: the Postgres applier sink under a huge
# transaction (it buffers the transaction whole by design), or
# multi-GB transactions / streaming of in-progress transactions
# (pgoutput streaming mode is not enabled; PostgreSQL buffers an
# uncommitted transaction server-side until commit).
#
# Prerequisites: PostgreSQL with wal_level=logical, REPLICATION+SELECT,
# psql and python3 on PATH, pgx binary (PGX_BINARY or
# ./target/release/pgx). Used by the integration CI job. Names are
# unique per run and dropped on exit.

set -euo pipefail

PGURL="${DATABASE_URL:-postgres://postgres:postgres@localhost:5432/postgres}"
PGX="${PGX_BINARY:-./target/release/pgx}"
ROWS="${PGX_LARGE_TXN_ROWS:-100000}"
SUFFIX="$$_$(date +%s)"
TABLE="pgx_large_txn_${SUFFIX}"
PUB="pgx_large_txn_pub_${SUFFIX}"
SLOT="pgx_large_txn_slot_${SUFFIX}"
LOG="$(mktemp)"
REPL_PID=""
LONG_PID=""

stop_repl() {
  if [ -n "$REPL_PID" ]; then
    kill "$REPL_PID" 2>/dev/null || true
    wait "$REPL_PID" 2>/dev/null || true
    REPL_PID=""
  fi
}

cleanup() {
  [ -n "$LONG_PID" ] && kill "$LONG_PID" 2>/dev/null || true
  stop_repl
  psql "$PGURL" -v ON_ERROR_STOP=0 -q \
    -c "SELECT pg_drop_replication_slot('$SLOT') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '$SLOT' AND NOT active);" \
    -c "DROP PUBLICATION IF EXISTS $PUB;" \
    -c "DROP TABLE IF EXISTS $TABLE;" >/dev/null 2>&1 || true
  rm -f "$LOG"
}
trap cleanup EXIT

fail() {
  echo "==> large-txn: FAIL ($1)" >&2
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

echo "==> large-txn: setup"
sql "CREATE TABLE $TABLE (id INT PRIMARY KEY, marker TEXT NOT NULL);"
sql "CREATE PUBLICATION $PUB FOR TABLE $TABLE;"

"$PGX" -U "$PGURL" replicate \
  --slot "$SLOT" \
  --publication "$PUB" \
  --emit-txn-boundaries \
  stdout >"$LOG" 2>&1 &
REPL_PID=$!
sleep 3
kill -0 "$REPL_PID" 2>/dev/null || fail "pgx exited during startup"

sql "INSERT INTO $TABLE VALUES (-1, 'warmup_${SUFFIX}');"
wait_for "warmup_${SUFFIX}" 30

echo "==> large-txn: long transaction vs concurrent commit"
# Session A: open transaction, insert, hold ~20s (or until killed).
psql "$PGURL" -v ON_ERROR_STOP=1 -q \
  -c "BEGIN; INSERT INTO $TABLE VALUES (-2, 'long_a_${SUFFIX}'); SELECT pg_sleep(20); COMMIT;" \
  >/dev/null 2>&1 &
LONG_PID=$!
sleep 2
sql "INSERT INTO $TABLE VALUES (-3, 'concurrent_b_${SUFFIX}');"
wait_for "concurrent_b_${SUFFIX}" 30
if grep -q "long_a_${SUFFIX}" "$LOG"; then
  fail "uncommitted long-transaction row delivered before commit"
fi
echo "==> large-txn: B delivered while A open, A not leaked; waiting for A commit"
wait_for "long_a_${SUFFIX}" 40
wait "$LONG_PID" 2>/dev/null || true
LONG_PID=""

echo "==> large-txn: $ROWS rows in one transaction"
START=$SECONDS
sql "INSERT INTO $TABLE SELECT g, 'bulk_${SUFFIX}' FROM generate_series(1, $ROWS) g;"
wait_for '"id":"'"$ROWS"'"' 120
sql "INSERT INTO $TABLE VALUES (-4, 'after_bulk_${SUFFIX}');"
wait_for "after_bulk_${SUFFIX}" 30
echo "==> large-txn: bulk delivered in $((SECONDS - START))s (insert+stream)"
if [ -r "/proc/$REPL_PID/status" ]; then
  grep VmHWM "/proc/$REPL_PID/status" | sed 's/^/==> large-txn: pgx peak RSS /' || true
fi

stop_repl

echo "==> large-txn: asserting completeness, order, boundaries"
TABLE="$TABLE" SUFFIX="$SUFFIX" ROWS="$ROWS" LOG="$LOG" python3 - <<'PY'
import json, os, sys

log, suffix, rows = os.environ["LOG"], os.environ["SUFFIX"], int(os.environ["ROWS"])
events = []
for line in open(log):
    line = line.strip()
    if line.startswith("{"):
        try:
            events.append(json.loads(line))
        except json.JSONDecodeError:
            pass

def marker_pos(marker):
    hits = [i for i, e in enumerate(events)
            if e.get("op") == "insert" and e.get("new", {}).get("marker") == marker]
    if len(hits) != 1:
        sys.exit(f"FAIL: marker {marker} delivered {len(hits)} times, want 1")
    return hits[0]

# Long transaction: B (committed while A open) before A.
assert marker_pos(f"concurrent_b_{suffix}") < marker_pos(f"long_a_{suffix}"), \
    "FAIL: long transaction A must arrive after concurrent B (commit order)"

bulk = [(i, e) for i, e in enumerate(events)
        if e.get("op") == "insert" and e.get("new", {}).get("marker") == f"bulk_{suffix}"]
if len(bulk) != rows:
    sys.exit(f"FAIL: bulk rows delivered {len(bulk)}, want {rows}")
ids = [int(e["new"]["id"]) for _, e in bulk]
if ids != list(range(1, rows + 1)):
    bad = next(i for i, (a, b) in enumerate(zip(ids, range(1, rows + 1))) if a != b)
    sys.exit(f"FAIL: bulk order broken at position {bad}: id {ids[bad]}")
event_ids = [e.get("event_id") for _, e in bulk]
if len(set(event_ids)) != rows or None in event_ids:
    sys.exit("FAIL: bulk event_ids must be present and unique")

# Exactly one BEGIN before the first bulk row and one COMMIT after the
# last, with no other boundary (hence no interleaved transaction)
# inside the bulk span.
first, last = bulk[0][0], bulk[-1][0]
inside = [e for e in events[first:last + 1] if e.get("op") in ("begin", "commit")]
if inside:
    sys.exit(f"FAIL: transaction boundary inside bulk span: {inside[:2]}")
before = [e for e in events[:first] if e.get("op") in ("begin", "commit")]
after = [e for e in events[last + 1:] if e.get("op") in ("begin", "commit")]
if not before or before[-1]["op"] != "begin":
    sys.exit("FAIL: bulk transaction not opened by a BEGIN boundary")
if not after or after[0]["op"] != "commit":
    sys.exit("FAIL: bulk transaction not closed by a COMMIT boundary")

assert marker_pos(f"after_bulk_{suffix}") > last, \
    "FAIL: stream must keep flowing after the large transaction"

print(f"==> large-txn: PASS ({rows} rows, commit-ordered long txn)")
PY
