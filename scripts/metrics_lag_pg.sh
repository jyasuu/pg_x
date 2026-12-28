#!/usr/bin/env bash
# Lag/retained-WAL gauge evidence (M1/A3): block the sink, write past
# it, and assert the /metrics gauges the alert rules in
# docs/prometheus-alerts.yml depend on actually move against real
# PostgreSQL — pgx_slot_lag_bytes and pgx_slot_retained_wal_bytes
# rise while delivery is stuck, pgx_slot_active/pgx_ready stay 1.
# Also cross-checks the alert file: every pgx_* series it references
# is one pgx exports (hardcoded from the metrics renderer), so a
# renamed gauge breaks this script instead of silently never firing.
#
# Prerequisites: PostgreSQL wal_level=logical, REPLICATION + SELECT,
# psql + python3 on PATH, pgx binary (PGX_BINARY or
# ./target/release/pgx). Names are unique per run, dropped on exit.
set -euo pipefail

PGURL="${DATABASE_URL:?DATABASE_URL must be set}"
PGX="${PGX_BINARY:-./target/release/pgx}"
ALERTS="${PGX_ALERTS_FILE:-docs/prometheus-alerts.yml}"
SUFFIX="$$_$(date +%s)"
TABLE="pgx_lag_${SUFFIX}"
PUB="pgx_lag_pub_${SUFFIX}"
SLOT="pgx_lag_slot_${SUFFIX}"
PORT=$((20464 + $$ % 500))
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

# Alert file references only exported series, and parses as YAML
# when PyYAML is available (structure check runs regardless).
python3 - "$ALERTS" <<'PY'
import re, sys
text = open(sys.argv[1]).read()
exported = {
    "pgx_events_delivered_total", "pgx_delivery_failures_total",
    "pgx_delivery_failures_by_class_total", "pgx_dlq_written_total",
    "pgx_dlq_depth", "pgx_dlq_corrupt_lines",
    "pgx_dlq_oldest_age_seconds", "pgx_sessions_started_total",
    "pgx_applier_divergences_total",
    "pgx_ready", "pgx_uptime_seconds", "pgx_slot_active",
    "pgx_slot_lag_bytes", "pgx_slot_retained_wal_bytes",
}
referenced = set(re.findall(r"pgx_[a-z_]+", text))
unknown = referenced - exported
assert not unknown, f"alerts reference unexported series: {unknown}"
assert referenced, "alerts reference no pgx series"
for field in ("alert:", "expr:", "severity:", "summary:"):
    assert text.count(field) >= 5, f"suspiciously few {field} in alerts"
try:
    import yaml
    doc = yaml.safe_load(text)
    rules = doc["groups"][0]["rules"]
    assert all("alert" in r and "expr" in r for r in rules)
    print(f"alerts: {len(rules)} rules, series ok (yaml parsed)")
except ImportError:
    print("alerts: series ok (PyYAML absent, yaml parse skipped)")
PY

psql "$PGURL" -v ON_ERROR_STOP=1 -q \
  -c "CREATE TABLE $TABLE (id int PRIMARY KEY, payload text);" \
  -c "CREATE PUBLICATION $PUB FOR TABLE $TABLE;"

# Shell sink sleeps 25s per event (under the 30s shell bound): the
# first row wedges delivery while later writes pile up in WAL.
"$PGX" -U "$PGURL" replicate --slot "$SLOT" --publication "$PUB" \
  --slot-health-interval-secs 1 \
  --metrics-addr "127.0.0.1:$PORT" \
  shell --command "sleep 25" >"$LOG" 2>&1 &
REPL_PID=$!

for _ in $(seq 1 50); do
  curl -sf "http://127.0.0.1:$PORT/readyz" >/dev/null 2>&1 && break
  sleep 0.2
done
curl -sf "http://127.0.0.1:$PORT/readyz" >/dev/null

psql "$PGURL" -v ON_ERROR_STOP=1 -q \
  -c "INSERT INTO $TABLE VALUES (0, 'wedge');" \
  -c "INSERT INTO $TABLE SELECT g, repeat('x', 1000) FROM generate_series(1, 5000) g;"

# Slot monitor polls every 1s; give it a few polls, then scrape.
sleep 4
METRICS="$(curl -sf "http://127.0.0.1:$PORT/metrics")"
echo "$METRICS" | grep -E "^pgx_(ready|slot_)" || true

gauge() { echo "$METRICS" | awk -v k="$1" '$1 == k {print $2}'; }
READY="$(gauge pgx_ready)"
ACTIVE="$(gauge pgx_slot_active)"
LAG="$(gauge pgx_slot_lag_bytes)"
RETAINED="$(gauge pgx_slot_retained_wal_bytes)"
[ "$READY" = "1" ] || { echo "FAIL: pgx_ready=$READY"; exit 1; }
[ "$ACTIVE" = "1" ] || { echo "FAIL: pgx_slot_active=$ACTIVE"; exit 1; }
[ -n "$LAG" ] && [ "$LAG" -gt 1048576 ] || { echo "FAIL: lag_bytes=$LAG (want >1MiB while sink wedged)"; exit 1; }
[ -n "$RETAINED" ] && [ "$RETAINED" -gt 0 ] || { echo "FAIL: retained_wal_bytes=$RETAINED"; exit 1; }

echo "PASS: lag_bytes=$LAG retained_wal_bytes=$RETAINED while sink wedged"
