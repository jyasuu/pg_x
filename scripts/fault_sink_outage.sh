#!/usr/bin/env bash
# Fault injection (S1/M1): webhook sink outage, then recovery.
#
# A local HTTP receiver returns 500 while two rows are inserted, then
# flips to 200. Asserts the documented outage semantics end to end:
#
#   1. pgx does not exit and the stream does not wedge on the first
#      failed event: both rows are retried, then dead-lettered
#      (second row reaching the DLQ proves the stream advanced past
#      the first), and every attempt carries the same Idempotency-Key.
#   2. After the sink recovers, new rows are delivered live again
#      without restarting pgx.
#   3. `pgx dlq replay webhook` then delivers the dead-lettered rows
#      with the same Idempotency-Key as the failed attempts, and the
#      DLQ ends empty. Note the ordering consequence, asserted here
#      rather than hidden: the live row (C) arrives before the
#      replayed outage rows (A, B) — DLQ recovery is not in-order
#      with the live stream; consumers dedupe/order by event_id.
#
# What this does not prove: broker-sink outages (RabbitMQ/Kafka/NATS
# have their own reconnect/ack paths), or slot-lag alerting thresholds
# (metrics gauges are unit-tested; see docs/backpressure.md).
#
# Prerequisites: PostgreSQL with wal_level=logical, REPLICATION+SELECT,
# psql and python3 on PATH, pgx binary built with the webhook feature
# (PGX_BINARY or ./target/release/pgx). Used by the integration CI job.
# Names are unique per run and dropped on exit.

set -euo pipefail

PGURL="${DATABASE_URL:?DATABASE_URL must be set}"
PGX="${PGX_BINARY:-./target/release/pgx}"
SUFFIX="$$_$(date +%s)"
TABLE="pgx_fault_sink_${SUFFIX}"
PUB="pgx_fault_sink_pub_${SUFFIX}"
SLOT="pgx_fault_sink_slot_${SUFFIX}"
MARK_A="sink_a_${SUFFIX}"
MARK_B="sink_b_${SUFFIX}"
MARK_C="sink_c_${SUFFIX}"
WORK="$(mktemp -d)"
LOG="$WORK/pgx.log"
RECEIVED="$WORK/received.jsonl"
CONTROL="$WORK/status"
PORT_FILE="$WORK/port"
DLQ="$WORK/dlq.jsonl"
echo 500 >"$CONTROL"
: >"$RECEIVED"
REPL_PID=""
RECV_PID=""

cleanup() {
  [ -n "$REPL_PID" ] && kill "$REPL_PID" 2>/dev/null || true
  [ -n "$RECV_PID" ] && kill "$RECV_PID" 2>/dev/null || true
  wait 2>/dev/null || true
  psql "$PGURL" -v ON_ERROR_STOP=0 -q \
    -c "SELECT pg_drop_replication_slot('$SLOT') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '$SLOT' AND NOT active);" \
    -c "DROP PUBLICATION IF EXISTS $PUB;" \
    -c "DROP TABLE IF EXISTS $TABLE;" >/dev/null 2>&1 || true
  rm -rf "$WORK"
}
trap cleanup EXIT

fail() {
  echo "==> fault sink-outage: FAIL ($1)" >&2
  echo "--- pgx log" >&2; cat "$LOG" >&2 || true
  echo "--- received" >&2; cat "$RECEIVED" >&2 || true
  echo "--- dlq" >&2; cat "$DLQ" >&2 || true
  exit 1
}

wait_for() { # description, file, pattern
  for _ in $(seq 1 45); do
    grep -q "$3" "$2" 2>/dev/null && return 0
    kill -0 "$REPL_PID" 2>/dev/null || fail "pgx exited waiting for $1"
    sleep 1
  done
  fail "timeout waiting for $1"
}

keys_for() { # marker, status -> unique Idempotency-Keys, one per line
  grep "\"marker\":\"$1\"" "$RECEIVED" 2>/dev/null \
    | grep "\"status\":$2" \
    | sed -n 's/.*"key":"\([^"]*\)".*/\1/p' | sort -u || true
}

echo "==> fault sink-outage: setup"
psql "$PGURL" -v ON_ERROR_STOP=1 -q \
  -c "CREATE TABLE $TABLE (id SERIAL PRIMARY KEY, marker TEXT NOT NULL);" \
  -c "CREATE PUBLICATION $PUB FOR TABLE $TABLE;"

python3 - "$CONTROL" "$RECEIVED" "$PORT_FILE" <<'PY' &
import json, sys
from http.server import BaseHTTPRequestHandler, HTTPServer
control, received, port_file = sys.argv[1:4]
class H(BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        try:
            marker = json.loads(body).get("new", {}).get("marker", "")
        except Exception:
            marker = ""
        status = int(open(control).read().strip())
        with open(received, "a") as f:
            f.write(json.dumps({"marker": marker, "status": status,
                                "key": self.headers.get("Idempotency-Key", "")},
                               separators=(",", ":")) + "\n")
        self.send_response(status)
        self.send_header("Content-Length", "0")
        self.end_headers()
    def log_message(self, *a):
        pass
srv = HTTPServer(("127.0.0.1", 0), H)
open(port_file, "w").write(str(srv.server_address[1]))
srv.serve_forever()
PY
RECV_PID=$!
for _ in $(seq 1 20); do [ -s "$PORT_FILE" ] && break; sleep 0.5; done
[ -s "$PORT_FILE" ] || fail "webhook receiver did not start"
URL="http://127.0.0.1:$(cat "$PORT_FILE")/hook"

"$PGX" -U "$PGURL" replicate \
  --slot "$SLOT" --publication "$PUB" \
  --dlq-path "$DLQ" --dlq-max-retries 1 \
  --dlq-retry-base-ms 100 --dlq-retry-max-ms 500 \
  webhook --url "$URL" >"$LOG" 2>&1 &
REPL_PID=$!
sleep 3

echo "==> fault sink-outage: sink down (500), insert A and B"
psql "$PGURL" -v ON_ERROR_STOP=1 -q -c "INSERT INTO $TABLE (marker) VALUES ('$MARK_A');"
wait_for "A dead-lettered" "$DLQ" "$MARK_A"
psql "$PGURL" -v ON_ERROR_STOP=1 -q -c "INSERT INTO $TABLE (marker) VALUES ('$MARK_B');"
wait_for "B dead-lettered (stream advanced past A)" "$DLQ" "$MARK_B"
kill -0 "$REPL_PID" 2>/dev/null || fail "pgx died during sink outage"
for mark in "$MARK_A" "$MARK_B"; do
  keys="$(keys_for "$mark" 500)"
  [ -n "$keys" ] || fail "$mark never attempted against the sink"
  [ "$(printf '%s\n' "$keys" | wc -l)" -eq 1 ] \
    || fail "$mark attempts carried differing Idempotency-Keys: $keys"
done

echo "==> fault sink-outage: sink recovers (200), insert C live"
echo 200 >"$CONTROL"
psql "$PGURL" -v ON_ERROR_STOP=1 -q -c "INSERT INTO $TABLE (marker) VALUES ('$MARK_C');"
wait_for "C delivered live" "$RECEIVED" "\"marker\":\"$MARK_C\",\"status\":200"

echo "==> fault sink-outage: replay DLQ"
"$PGX" dlq --path "$DLQ" replay webhook --url "$URL" >>"$LOG" 2>&1 \
  || fail "dlq replay exited non-zero"
for mark in "$MARK_A" "$MARK_B"; do
  failed_key="$(keys_for "$mark" 500)"
  ok_key="$(keys_for "$mark" 200)"
  [ -n "$ok_key" ] || fail "$mark not delivered by replay"
  [ "$ok_key" = "$failed_key" ] \
    || fail "$mark replay key $ok_key != failed-attempt key $failed_key"
done
# Live C arrived before replayed A/B (documented ordering consequence).
c_line="$(grep -n "\"marker\":\"$MARK_C\",\"status\":200" "$RECEIVED" | head -1 | cut -d: -f1)"
a_line="$(grep -n "\"marker\":\"$MARK_A\",\"status\":200" "$RECEIVED" | head -1 | cut -d: -f1)"
[ "$c_line" -lt "$a_line" ] || fail "expected live C before replayed A"
# DLQ drained: list must show no live records for our markers.
"$PGX" dlq --path "$DLQ" list >"$WORK/list.out" 2>&1 || fail "dlq list failed"
grep -q "$MARK_A\|$MARK_B" "$WORK/list.out" && fail "DLQ still holds replayed records"

kill "$REPL_PID" 2>/dev/null || true
wait "$REPL_PID" 2>/dev/null || true
REPL_PID=""
echo "==> fault sink-outage: PASS (outage dead-lettered without wedging, live delivery resumed, replay delivered with stable keys, DLQ drained)"
