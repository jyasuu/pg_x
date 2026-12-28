#!/usr/bin/env bash
# Fault injection (S1): kill -9 mid-delivery on the NATS JetStream sink,
# then restart on the same persistent slot and assert the at-least-once
# contract against a real JetStream server:
#
#   1. A row delivered before the kill is in the stream (the slot is
#      only acked after the JetStream persistence ack).
#   2. A row inserted while pgx is down is delivered after restart.
#   3. A row inserted immediately before a second kill -9 is delivered
#      in either run (no loss in the unacked window).
#   4. Every copy of a row carries the same event_id and the
#      Nats-Msg-Id header equals that event_id, so JetStream's
#      duplicate window and downstream dedupe converge on one id.
#
# A redelivery is allowed but not required (the slot may have advanced
# before the kill, and JetStream may drop the duplicate inside its
# window). Loss, a duplicate with a different id, or a Nats-Msg-Id
# mismatch must never happen.
#
# The stream is read back through the JetStream direct-get API
# ($JS.API.STREAM.MSG.GET.<stream>) over the raw NATS protocol, so no
# nats CLI is needed.
#
# Prerequisites:
#   PostgreSQL with wal_level=logical, user has REPLICATION + SELECT
#   NATS server with JetStream enabled (-js)
#   cargo build --release (or PGX_BINARY set)
#   psql, python3 on PATH
#
# Env:
#   DATABASE_URL        source PostgreSQL (required)
#   NATS_URL            default nats://localhost:4222
#   PGX_FAULT_WAIT_SECS per-marker wait budget, default 30
#
# Used by the integration CI job (.github/workflows/ci.yml), after the
# step that starts NATS. Table, publication, slot, stream and subject
# names are unique per run and dropped on exit.

set -euo pipefail

PGURL="${DATABASE_URL:?DATABASE_URL is required}"
PGX="${PGX_BINARY:-./target/release/pgx}"
NATS_URL="${NATS_URL:-nats://localhost:4222}"
WAIT_SECS="${PGX_FAULT_WAIT_SECS:-30}"
SUFFIX="$$_$(date +%s)"
TABLE="pgx_fault_nats_${SUFFIX}"
PUB="pgx_fault_nats_pub_${SUFFIX}"
SLOT="pgx_fault_nats_slot_${SUFFIX}"
STREAM="pgx-fault-nats-${SUFFIX}"
SUBJECT="pgx.fault.nats.${SUFFIX}"
MARK_A="fault_nats_a_${SUFFIX}"
MARK_B="fault_nats_b_${SUFFIX}"
MARK_C="fault_nats_c_${SUFFIX}"
LOG="$(mktemp)"
DRAINED="$(mktemp)"
SEQ_FILE="$(mktemp)"
echo 1 >"$SEQ_FILE"
REPL_PID=""

export NATS_URL STREAM DRAINED SEQ_FILE

# JetStream helper over the raw protocol: drain (direct-get from the
# next sequence), seen, assert, teardown (delete stream).
js() {
  python3 - "$@" <<'PYEOF'
import base64, json, os, socket, sys, time
from urllib.parse import urlparse

url = urlparse(os.environ["NATS_URL"])
stream = os.environ["STREAM"]
drained_path = os.environ["DRAINED"]
seq_path = os.environ["SEQ_FILE"]


def connect():
    s = socket.create_connection((url.hostname, url.port or 4222), timeout=5)
    s.settimeout(5)
    f = s.makefile("rb")
    info = f.readline()
    assert info.startswith(b"INFO"), info[:60]
    s.sendall(b'CONNECT {"verbose": false}\r\n')
    return s, f


_sid = 0


def request(s, f, subject, payload):
    # A fresh subscription id per request: reusing one sid for a second
    # SUB on the same connection silently drops the response (verified
    # against nats-server 2.15.4 — the second direct-get times out).
    global _sid
    _sid += 1
    inbox = f"_INBOX.pgx-fault.{time.time_ns()}".encode()
    s.sendall(b"SUB " + inbox + b" " + str(_sid).encode() + b"\r\n")
    body = json.dumps(payload).encode()
    s.sendall(b"PUB " + subject.encode() + b" " + inbox + b" "
              + str(len(body)).encode() + b"\r\n" + body + b"\r\n")
    deadline = time.time() + 10
    while time.time() < deadline:
        try:
            line = f.readline()
        except (TimeoutError, socket.timeout):
            continue
        if not line:
            break
        if line.startswith(b"PING"):
            s.sendall(b"PONG\r\n")
            continue
        if line.startswith(b"MSG") or line.startswith(b"HMSG"):
            parts = line.split()
            size = int(parts[-1])
            raw = f.read(size)
            f.read(2)  # CRLF
            if line.startswith(b"HMSG"):
                raw = raw[int(parts[-2]):]
            return json.loads(raw)
    raise SystemExit(f"no JetStream API response for {subject}")


cmd = sys.argv[1]
if cmd == "drain":
    seq = int(open(seq_path).read().strip())
    s, f = connect()
    got = 0
    while True:
        resp = request(s, f, f"$JS.API.STREAM.MSG.GET.{stream}", {"seq": seq})
        msg = resp.get("message")
        if msg is None:
            err = resp.get("error", {})
            # 10037: no message found (past the stream tail).
            if err.get("err_code") == 10037 or err.get("code") == 404:
                break
            raise SystemExit(f"direct-get failed at seq {seq}: {resp}")
        payload = base64.b64decode(msg.get("data", "")).decode()
        headers = base64.b64decode(msg.get("hdrs", "")).decode(
            errors="replace")
        with open(drained_path, "a") as out:
            out.write(json.dumps(
                {"seq": msg.get("seq", seq), "payload": payload,
                 "headers": headers}) + "\n")
        seq = msg.get("seq", seq) + 1
        got += 1
    open(seq_path, "w").write(str(seq))
    print(got)
elif cmd == "seen":
    marker = sys.argv[2]
    try:
        lines = open(drained_path).read().splitlines()
    except FileNotFoundError:
        lines = []
    for line in lines:
        if marker in json.loads(line).get("payload", ""):
            sys.exit(0)
    sys.exit(1)
elif cmd == "assert":
    markers = sys.argv[2:]
    by_marker = {m: [] for m in markers}
    for line in open(drained_path).read().splitlines():
        msg = json.loads(line)
        for marker in markers:
            if marker in msg.get("payload", ""):
                by_marker[marker].append(msg)
    for marker, copies in by_marker.items():
        if not copies:
            print(f"marker {marker} never delivered", file=sys.stderr)
            sys.exit(1)
        ids = set()
        for msg in copies:
            event_id = json.loads(msg["payload"]).get("event_id")
            if not event_id:
                print(f"{marker}: payload has no event_id", file=sys.stderr)
                sys.exit(1)
            msg_id = None
            for hline in msg.get("headers", "").splitlines():
                if hline.lower().startswith("nats-msg-id:"):
                    msg_id = hline.split(":", 1)[1].strip()
            if msg_id != event_id:
                print(f"{marker}: Nats-Msg-Id {msg_id!r} "
                      f"!= event_id {event_id!r}", file=sys.stderr)
                sys.exit(1)
            ids.add(event_id)
        if len(ids) != 1:
            print(f"{marker}: redelivered with different event_ids {ids}",
                  file=sys.stderr)
            sys.exit(1)
        print(f"    {marker}: {len(copies)} cop"
              f"{'y' if len(copies) == 1 else 'ies'}, "
              f"event_id {ids.pop()}")
elif cmd == "teardown":
    try:
        s, f = connect()
        request(s, f, f"$JS.API.STREAM.DELETE.{stream}", {})
    except Exception:
        pass
else:
    print(f"unknown js command {cmd}", file=sys.stderr)
    sys.exit(2)
PYEOF
}

stop_repl() {
  if [ -n "$REPL_PID" ]; then
    kill "$REPL_PID" 2>/dev/null || true
    wait "$REPL_PID" 2>/dev/null || true
    REPL_PID=""
  fi
}

cleanup() {
  stop_repl
  js teardown >/dev/null 2>&1 || true
  psql "$PGURL" -v ON_ERROR_STOP=0 -q \
    -c "SELECT pg_drop_replication_slot('$SLOT') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '$SLOT' AND NOT active);" \
    -c "DROP PUBLICATION IF EXISTS $PUB;" \
    -c "DROP TABLE IF EXISTS $TABLE;" >/dev/null 2>&1 || true
  rm -f "$LOG" "$DRAINED" "$SEQ_FILE"
}
trap cleanup EXIT

fail() {
  echo "==> fault kill-9 nats: FAIL ($1)" >&2
  echo "--- pgx log" >&2
  cat "$LOG" >&2 || true
  echo "--- drained messages" >&2
  cat "$DRAINED" >&2 || true
  exit 1
}

start_repl() {
  # Persistent slot on purpose: --temporary would drop the checkpoint
  # with the session and could not prove restart recovery.
  "$PGX" -U "$PGURL" replicate \
    --slot "$SLOT" \
    --publication "$PUB" \
    nats \
    --nats-url "$NATS_URL" \
    --nats-subject "$SUBJECT" \
    --nats-stream "$STREAM" \
    --nats-create-stream >>"$LOG" 2>&1 &
  REPL_PID=$!
}

kill9_repl() {
  kill -9 "$REPL_PID"
  wait "$REPL_PID" 2>/dev/null || true
  REPL_PID=""
}

wait_for_marker() {
  # Drain until the marker shows up in the stream, up to WAIT_SECS.
  for _ in $(seq 1 "$WAIT_SECS"); do
    js drain >/dev/null || fail "JetStream direct-get drain failed"
    if js seen "$1"; then
      return 0
    fi
    if [ -n "$REPL_PID" ] && ! kill -0 "$REPL_PID" 2>/dev/null; then
      fail "pgx exited early waiting for $1"
    fi
    sleep 1
  done
  fail "no streamed event for $1 within ${WAIT_SECS}s"
}

insert_marker() {
  psql "$PGURL" -v ON_ERROR_STOP=1 -q \
    -c "INSERT INTO $TABLE (marker) VALUES ('$1');"
}

echo "==> fault kill-9 nats: setup table/publication"
psql "$PGURL" -v ON_ERROR_STOP=1 -q \
  -c "CREATE TABLE $TABLE (id SERIAL PRIMARY KEY, marker TEXT NOT NULL);" \
  -c "CREATE PUBLICATION $PUB FOR TABLE $TABLE;"

echo "==> fault kill-9 nats: run 1, insert A, confirm streamed, kill -9"
start_repl
sleep 3
insert_marker "$MARK_A"
wait_for_marker "$MARK_A"
kill9_repl

echo "==> fault kill-9 nats: insert B while pgx is down"
insert_marker "$MARK_B"

echo "==> fault kill-9 nats: run 2 on same slot, B must arrive"
start_repl
wait_for_marker "$MARK_B"

echo "==> fault kill-9 nats: insert C and kill -9 immediately"
insert_marker "$MARK_C"
kill9_repl
# C may already be streamed (JetStream ack before the kill) or still
# only in the slot; drain once, then run 3 must deliver it if absent.
js drain >/dev/null || fail "JetStream direct-get drain failed"
if ! js seen "$MARK_C"; then
  echo "==> fault kill-9 nats: run 3, C must arrive"
  start_repl
  wait_for_marker "$MARK_C"
fi
stop_repl
# Final drain: catch any redelivery published just before shutdown so
# the duplicate-id assertion sees every copy (JetStream may already
# have dropped it inside the duplicate window).
js drain >/dev/null || fail "JetStream direct-get drain failed"

js assert "$MARK_A" "$MARK_B" "$MARK_C" \
  || fail "delivery assertions failed"

echo "==> fault kill-9 nats: PASS (no loss across kill -9; Nats-Msg-Id == stable event_id)"
