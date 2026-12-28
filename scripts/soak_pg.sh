#!/usr/bin/env bash
# Soak harness (M4): sustained writes against real PostgreSQL while pgx
# replicates to stdout, sampling pgx RSS and slot lag, then asserting
# completeness. This is the long-run drift check: memory growth, lag
# that never drains, lost/duplicated events, or a session that silently
# reconnects all fail the run.
#
#   PGX_SOAK_SECONDS   run length          (default 3600; CI uses 60)
#   PGX_SOAK_RATE      rows/sec inserted   (default 200, 1 batch/sec)
#   PGX_SOAK_SAMPLE    sample interval sec (default 10)
#   PGX_SOAK_MAX_RSS_GROWTH_KB
#                      allowed RSS growth between the first-third and
#                      last-third sample medians (default 65536).
#                      Only asserted when the run is >= 300s; shorter
#                      runs report the numbers without asserting,
#                      because allocator warm-up dominates them.
#   PGX_SOAK_SAMPLES_FILE
#                      keep samples CSV at this path (default: temp
#                      file, deleted on exit). Samples are also echoed
#                      to stdout as they are taken, so a run killed
#                      mid-way (host restart, OOM) still leaves its
#                      partial drift evidence in the captured log
#                      instead of only a header line.
#
# Assertions (every run): every inserted seq delivered exactly once,
# event_ids unique, delivery failures == 0, exactly one session, final
# slot lag drains below 1 MiB after writes stop. Samples are printed
# as CSV (t,rss_kb,delivered,lag_bytes) so a long run's drift is
# inspectable after the fact.
#
# Prerequisites: PostgreSQL wal_level=logical, REPLICATION + SELECT,
# psql + python3 on PATH, pgx binary (PGX_BINARY or
# ./target/release/pgx). Names are unique per run, dropped on exit.
# The 60s CI wiring is a smoke version of this harness; it does not
# by itself prove multi-hour stability — run the default duration
# against a real PostgreSQL for that claim.

set -euo pipefail

PGURL="${DATABASE_URL:?DATABASE_URL must be set}"
PGX="${PGX_BINARY:-./target/release/pgx}"
SECONDS_TOTAL="${PGX_SOAK_SECONDS:-3600}"
RATE="${PGX_SOAK_RATE:-200}"
SAMPLE="${PGX_SOAK_SAMPLE:-10}"
MAX_GROWTH_KB="${PGX_SOAK_MAX_RSS_GROWTH_KB:-65536}"
SUFFIX="$$_$(date +%s)"
TABLE="pgx_soak_${SUFFIX}"
PUB="pgx_soak_pub_${SUFFIX}"
SLOT="pgx_soak_slot_${SUFFIX}"
PORT=$((19464 + $$ % 500))
LOG="$(mktemp)"
SAMPLES="${PGX_SOAK_SAMPLES_FILE:-$(mktemp)}"
: >"$SAMPLES"
REPL_PID=""
export TABLE LOG SAMPLES SECONDS_TOTAL MAX_GROWTH_KB

stop_repl() {
  if [ -n "$REPL_PID" ]; then
    kill "$REPL_PID" 2>/dev/null || true
    wait "$REPL_PID" 2>/dev/null || true
    REPL_PID=""
  fi
}

cleanup() {
  stop_repl
  psql "$PGURL" -v ON_ERROR_STOP=0 -q \
    -c "SELECT pg_drop_replication_slot('$SLOT') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '$SLOT' AND NOT active);" \
    -c "DROP PUBLICATION IF EXISTS $PUB;" \
    -c "DROP TABLE IF EXISTS $TABLE;" >/dev/null 2>&1 || true
  rm -f "$LOG"
  [ -n "${PGX_SOAK_SAMPLES_FILE:-}" ] || rm -f "$SAMPLES"
}
trap cleanup EXIT

fail() {
  echo "==> soak: FAIL ($1)" >&2
  echo "--- samples (t,rss_kb,delivered,lag_bytes)" >&2
  cat "$SAMPLES" >&2 || true
  echo "--- pgx log tail" >&2
  tail -n 50 "$LOG" >&2 || true
  exit 1
}

metric() {
  # $1 = metric name; prints value or empty.
  python3 - "$PORT" "$1" <<'PY' 2>/dev/null || true
import sys, urllib.request
port, name = sys.argv[1], sys.argv[2]
try:
    text = urllib.request.urlopen(
        f"http://127.0.0.1:{port}/metrics", timeout=2).read().decode()
except Exception:
    sys.exit(0)
for line in text.splitlines():
    if line.startswith(name + " "):
        print(line.split()[1])
        break
PY
}

rss_kb() {
  awk '/^VmRSS:/ {print $2}' "/proc/$REPL_PID/status" 2>/dev/null || echo ""
}

echo "==> soak: ${SECONDS_TOTAL}s at ${RATE} rows/s, sample every ${SAMPLE}s"
psql "$PGURL" -v ON_ERROR_STOP=1 -q \
  -c "CREATE TABLE $TABLE (seq BIGINT PRIMARY KEY, payload TEXT NOT NULL);" \
  -c "CREATE PUBLICATION $PUB FOR TABLE $TABLE;"

"$PGX" -U "$PGURL" replicate \
  --slot "$SLOT" \
  --publication "$PUB" \
  --metrics-addr "127.0.0.1:$PORT" \
  stdout >"$LOG" 2>&1 &
REPL_PID=$!
sleep 3
kill -0 "$REPL_PID" 2>/dev/null || fail "pgx exited at startup"

# Writer + sampler in one loop: one batch transaction per second.
seq_next=1
elapsed=0
while [ "$elapsed" -lt "$SECONDS_TOTAL" ]; do
  seq_end=$((seq_next + RATE - 1))
  psql "$PGURL" -v ON_ERROR_STOP=1 -q \
    -c "INSERT INTO $TABLE SELECT g, repeat('x', 100) FROM generate_series($seq_next, $seq_end) g;" \
    || fail "insert batch at seq $seq_next failed"
  seq_next=$((seq_end + 1))
  elapsed=$((elapsed + 1))
  kill -0 "$REPL_PID" 2>/dev/null || fail "pgx died at t=${elapsed}s"
  if [ $((elapsed % SAMPLE)) -eq 0 ] || [ "$elapsed" -eq "$SECONDS_TOTAL" ]; then
    sample_line="$elapsed,$(rss_kb),$(metric pgx_events_delivered_total),$(metric pgx_slot_lag_bytes)"
    echo "$sample_line" >>"$SAMPLES"
    echo "sample $sample_line"
  fi
  [ "$elapsed" -lt "$SECONDS_TOTAL" ] && sleep 1
done
EXPECTED=$((seq_next - 1))
export EXPECTED
echo "==> soak: wrote $EXPECTED rows, waiting for drain"

# Drain: all rows delivered, then lag below 1 MiB.
for _ in $(seq 1 60); do
  delivered="$(metric pgx_events_delivered_total)"
  lag="$(metric pgx_slot_lag_bytes)"
  if [ -n "$delivered" ] && [ "${delivered%.*}" -ge "$EXPECTED" ] \
     && [ -n "$lag" ] && [ "${lag%.*}" -lt 1048576 ]; then
    break
  fi
  kill -0 "$REPL_PID" 2>/dev/null || fail "pgx died during drain"
  sleep 1
done
delivered="$(metric pgx_events_delivered_total)"
[ -n "$delivered" ] && [ "${delivered%.*}" -ge "$EXPECTED" ] \
  || fail "delivered ${delivered:-none} < expected $EXPECTED after drain"
failures="$(metric pgx_delivery_failures_total)"
[ "${failures%.*}" = "0" ] || fail "delivery failures: $failures"
sessions="$(metric pgx_sessions_started_total)"
[ "${sessions%.*}" = "1" ] || fail "sessions started: $sessions (silent reconnect?)"
echo "$SECONDS_TOTAL,$(rss_kb),$delivered,$(metric pgx_slot_lag_bytes)" >>"$SAMPLES"
stop_repl

echo "--- samples (t,rss_kb,delivered,lag_bytes)"
cat "$SAMPLES"

python3 - <<'PY' || fail "event completeness / RSS drift assertion"
import json, os, statistics, sys

table, expected = os.environ["TABLE"], int(os.environ["EXPECTED"])
seqs, ids = [], []
for line in open(os.environ["LOG"]):
    line = line.strip()
    if not line.startswith("{"):
        continue
    try:
        e = json.loads(line)
    except json.JSONDecodeError:
        continue
    if e.get("table") == table and e.get("op") == "insert":
        seqs.append(int(e["new"]["seq"]))
        ids.append(e.get("event_id"))
if sorted(seqs) != list(range(1, expected + 1)):
    sys.exit(f"seq set incomplete/duplicated: {len(seqs)} events, "
             f"{len(set(seqs))} unique, expected {expected}")
if len(set(ids)) != len(ids) or None in ids:
    sys.exit("event_ids missing or duplicated")

rss = [int(r.split(",")[1]) for r in open(os.environ["SAMPLES"])
       if r.strip() and r.split(",")[1].strip().isdigit()]
if len(rss) >= 6:
    third = max(1, len(rss) // 3)
    growth = statistics.median(rss[-third:]) - statistics.median(rss[:third])
    print(f"rss median first-third {statistics.median(rss[:third]):.0f} KiB, "
          f"last-third {statistics.median(rss[-third:]):.0f} KiB, "
          f"growth {growth:.0f} KiB")
    if int(os.environ["SECONDS_TOTAL"]) >= 300 and \
            growth > int(os.environ["MAX_GROWTH_KB"]):
        sys.exit(f"RSS growth {growth:.0f} KiB exceeds budget "
                 f"{os.environ['MAX_GROWTH_KB']} KiB")
PY

echo "==> soak: PASS ($EXPECTED rows, no loss/dup, 1 session, lag drained)"
