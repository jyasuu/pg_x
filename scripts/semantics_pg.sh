#!/usr/bin/env bash
# Real-PostgreSQL event-semantics assertions (M1/S1): the pgoutput edge
# cases unit tests can only simulate with hand-built wire bytes.
#
#   1. No-PK table (no replica identity): INSERT/UPDATE stream normally;
#      DELETE arrives with "old":{} (pgoutput sends no old tuple at all)
#      instead of wedging the stream.
#   2. REPLICA IDENTITY DEFAULT with PK: DELETE old has the key value and
#      {"$unchanged":true} for non-key columns.
#   3. REPLICA IDENTITY FULL: DELETE old carries every column's value.
#   4. TOAST: updating another column leaves the out-of-line body as
#      {"$unchanged":true} (not null, not the value); updating the body
#      itself delivers the full new value.
#   5. TRUNCATE ... RESTART IDENTITY CASCADE: one truncate event naming
#      the qualified table with cascade/restart_seqs true.
#   6. Schema change mid-stream: ADD COLUMN, next INSERT carries the new
#      column and a different schema_version than before the DDL.
#
# Prerequisites:
#   PostgreSQL with wal_level=logical, user has REPLICATION + SELECT
#   cargo build --release (or PGX_BINARY set), psql and python3 on PATH
#
# Used by the integration CI job (.github/workflows/ci.yml). Table,
# publication and slot names are unique per run and dropped on exit.

set -euo pipefail

PGURL="${DATABASE_URL:-postgres://postgres:postgres@localhost:5432/postgres}"
PGX="${PGX_BINARY:-./target/release/pgx}"
SUFFIX="$$_$(date +%s)"
NOPK="pgx_sem_nopk_${SUFFIX}"
PKT="pgx_sem_pk_${SUFFIX}"
FULLT="pgx_sem_full_${SUFFIX}"
TOASTT="pgx_sem_toast_${SUFFIX}"
TRUNCT="pgx_sem_trunc_${SUFFIX}"
PUB="pgx_sem_pub_${SUFFIX}"
SLOT="pgx_sem_slot_${SUFFIX}"
LOG="$(mktemp)"
REPL_PID=""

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
    -c "DROP TABLE IF EXISTS $NOPK, $PKT, $FULLT, $TOASTT, $TRUNCT;" >/dev/null 2>&1 || true
  rm -f "$LOG"
}
trap cleanup EXIT

fail() {
  echo "==> semantics: FAIL ($1)" >&2
  echo "--- pgx log" >&2
  cat "$LOG" >&2 || true
  exit 1
}

sql() {
  psql "$PGURL" -v ON_ERROR_STOP=1 -q -c "$1"
}

wait_for() {
  # $1 = fixed string expected in the event log; up to 30s.
  for _ in $(seq 1 30); do
    if grep -qF "$1" "$LOG"; then
      return 0
    fi
    if ! kill -0 "$REPL_PID" 2>/dev/null; then
      fail "pgx exited early waiting for $1"
    fi
    sleep 1
  done
  fail "no event containing $1 within 30s"
}

echo "==> semantics: setup tables/publication"
sql "CREATE TABLE $NOPK (a TEXT, b TEXT);"
sql "CREATE TABLE $PKT (id INT PRIMARY KEY, v TEXT);"
sql "CREATE TABLE $FULLT (id INT PRIMARY KEY, v TEXT);"
sql "ALTER TABLE $FULLT REPLICA IDENTITY FULL;"
sql "CREATE TABLE $TOASTT (id INT PRIMARY KEY, body TEXT, n INT);"
# EXTERNAL storage: no compression, values > ~2KB go out-of-line, so an
# UPDATE that does not touch body must report it as unchanged TOAST.
sql "ALTER TABLE $TOASTT ALTER COLUMN body SET STORAGE EXTERNAL;"
sql "CREATE TABLE $TRUNCT (id SERIAL PRIMARY KEY, v TEXT);"
sql "CREATE PUBLICATION $PUB FOR TABLE $NOPK, $PKT, $FULLT, $TOASTT, $TRUNCT;"

"$PGX" -U "$PGURL" replicate \
  --slot "$SLOT" \
  --publication "$PUB" \
  stdout >"$LOG" 2>&1 &
REPL_PID=$!
sleep 3
kill -0 "$REPL_PID" 2>/dev/null || fail "pgx exited during startup"

echo "==> semantics: no-PK insert/update/delete"
sql "INSERT INTO $NOPK VALUES ('nopk_a_${SUFFIX}', 'x');"
wait_for "nopk_a_${SUFFIX}"
sql "UPDATE $NOPK SET b = 'nopk_b_${SUFFIX}';"
wait_for "nopk_b_${SUFFIX}"
sql "DELETE FROM $NOPK;"

echo "==> semantics: DEFAULT vs FULL delete"
sql "INSERT INTO $PKT VALUES (1, 'pk_v_${SUFFIX}');"
wait_for "pk_v_${SUFFIX}"
sql "DELETE FROM $PKT WHERE id = 1;"
sql "INSERT INTO $FULLT VALUES (1, 'full_v_${SUFFIX}');"
wait_for "full_v_${SUFFIX}"
sql "DELETE FROM $FULLT WHERE id = 1;"

echo "==> semantics: TOAST unchanged vs rewritten"
sql "INSERT INTO $TOASTT VALUES (1, (SELECT string_agg(md5(g::text), '') FROM generate_series(1, 400) g), 1);"
wait_for "\"table\":\"$TOASTT\""
sql "UPDATE $TOASTT SET n = 2 WHERE id = 1;"
sql "UPDATE $TOASTT SET body = (SELECT string_agg(md5(('y' || g)::text), '') FROM generate_series(1, 400) g) WHERE id = 1;"

echo "==> semantics: schema change mid-stream"
sql "INSERT INTO $PKT VALUES (2, 'pre_ddl_${SUFFIX}');"
wait_for "pre_ddl_${SUFFIX}"
sql "ALTER TABLE $PKT ADD COLUMN extra TEXT;"
sql "INSERT INTO $PKT VALUES (3, 'post_ddl_${SUFFIX}', 'extra_${SUFFIX}');"
wait_for "extra_${SUFFIX}"

echo "==> semantics: truncate"
sql "INSERT INTO $TRUNCT (v) VALUES ('trunc_v_${SUFFIX}');"
wait_for "trunc_v_${SUFFIX}"
sql "TRUNCATE $TRUNCT RESTART IDENTITY CASCADE;"
wait_for "\"op\":\"truncate\""

stop_repl

echo "==> semantics: asserting event shapes"
NOPK="$NOPK" PKT="$PKT" FULLT="$FULLT" TOASTT="$TOASTT" TRUNCT="$TRUNCT" \
SUFFIX="$SUFFIX" LOG="$LOG" python3 - <<'PY'
import json, os, sys

log, suffix = os.environ["LOG"], os.environ["SUFFIX"]
events = []
for line in open(log):
    line = line.strip()
    if line.startswith("{"):
        try:
            events.append(json.loads(line))
        except json.JSONDecodeError:
            pass

def find(op, table, pred=lambda e: True):
    hits = [e for e in events if e.get("op") == op and e.get("table") == table and pred(e)]
    if not hits:
        sys.exit(f"FAIL: no {op} event for {table} matching predicate; events={events}")
    return hits

unchanged = {"$unchanged": True}

# 1. No-PK: update old is null, delete old is the empty map.
upd = find("update", os.environ["NOPK"])[0]
assert upd["old"] is None, f"nopk update old: {upd}"
dele = find("delete", os.environ["NOPK"])[0]
assert dele["old"] == {}, f"nopk delete old must be {{}}: {dele}"

# 2. DEFAULT identity: key value present, non-key unchanged.
dele = find("delete", os.environ["PKT"], lambda e: e["old"].get("id") == "1")[0]
assert dele["old"]["v"] == unchanged, f"pk delete old: {dele}"

# 3. FULL identity: every old value present.
dele = find("delete", os.environ["FULLT"])[0]
assert dele["old"] == {"id": "1", "v": f"full_v_{suffix}"}, f"full delete old: {dele}"

# 4. TOAST: n-only update reports body unchanged; body rewrite delivers it.
upds = find("update", os.environ["TOASTT"])
assert any(e["new"]["n"] == "2" and e["new"]["body"] == unchanged for e in upds), \
    f"toast unchanged update missing: {upds}"
assert any(isinstance(e["new"]["body"], str) and len(e["new"]["body"]) > 8000
           for e in upds), f"toast rewritten body missing: {upds}"

# 5. Truncate names the qualified table with both flags.
truncs = [e for e in events if e.get("op") == "truncate"]
assert len(truncs) == 1, f"truncate events: {truncs}"
t = truncs[0]
assert t["tables"] == [f"public.{os.environ['TRUNCT']}"], f"truncate tables: {t}"
assert t["cascade"] is True and t["restart_seqs"] is True, f"truncate flags: {t}"

# 6. ADD COLUMN mid-stream: new column delivered, schema_version changed.
pre = find("insert", os.environ["PKT"], lambda e: e["new"].get("v") == f"pre_ddl_{suffix}")[0]
post = find("insert", os.environ["PKT"], lambda e: e["new"].get("extra") == f"extra_{suffix}")[0]
assert pre["schema_version"] != post["schema_version"], \
    f"schema_version must change after ADD COLUMN: {pre} vs {post}"

print("==> semantics: PASS")
PY
