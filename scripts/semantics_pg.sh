#!/usr/bin/env bash
# Real-PostgreSQL event-semantics assertions (M1/S1): the pgoutput edge
# cases unit tests can only simulate with hand-built wire bytes.
#
#   1. No-PK table (no replica identity): INSERT streams normally.
#      UPDATE/DELETE are not exercised: PostgreSQL itself rejects both
#      on a published table with no replica identity (verified against
#      PG 16), so the decoder's no-old-tuple DELETE shape ("old":{})
#      cannot be produced by a real server this way and stays covered
#      by unit tests only.
#   2. REPLICA IDENTITY DEFAULT with PK: DELETE old has the key value and
#      {"$unchanged":true} for non-key columns.
#   3. REPLICA IDENTITY FULL: DELETE old carries every column's value.
#   4. TOAST: updating another column leaves the out-of-line body as
#      {"$unchanged":true} (not null, not the value); updating the body
#      itself delivers the full new value.
#   5. TRUNCATE ... RESTART IDENTITY CASCADE: one truncate event naming
#      the qualified table with cascade/restart_seqs true.
#   6. Schema change mid-stream: ADD COLUMN (next INSERT carries the new
#      column, schema_version changes), DROP COLUMN (column gone from the
#      event, schema_version reverts to the pre-ADD hash), RENAME COLUMN
#      (new name only), ALTER COLUMN TYPE (schema_version changes again).
#      Streaming must survive all four without restart.
#   7. REPLICA IDENTITY changed mid-stream (DEFAULT -> FULL -> DEFAULT
#      on the same table, same session): DELETE old shape follows the
#      identity in force for each row, and an UPDATE under FULL carries
#      the full old row. No restart, no slot reset.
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

echo "==> semantics: no-PK insert"
sql "INSERT INTO $NOPK VALUES ('nopk_a_${SUFFIX}', 'x');"
wait_for "nopk_a_${SUFFIX}"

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
sql "ALTER TABLE $PKT DROP COLUMN extra;"
sql "INSERT INTO $PKT VALUES (4, 'post_drop_${SUFFIX}');"
wait_for "post_drop_${SUFFIX}"
sql "ALTER TABLE $PKT RENAME COLUMN v TO label;"
sql "INSERT INTO $PKT VALUES (5, 'post_rename_${SUFFIX}');"
wait_for "post_rename_${SUFFIX}"
sql "ALTER TABLE $PKT ALTER COLUMN label TYPE VARCHAR(80);"
sql "INSERT INTO $PKT VALUES (6, 'post_type_${SUFFIX}');"
wait_for "post_type_${SUFFIX}"

echo "==> semantics: replica identity change mid-stream"
# PKT columns are now (id, label) after the DDL section above.
sql "INSERT INTO $PKT VALUES (7, 'ri_default_${SUFFIX}');"
wait_for "ri_default_${SUFFIX}"
sql "DELETE FROM $PKT WHERE id = 7;"
sql "ALTER TABLE $PKT REPLICA IDENTITY FULL;"
sql "INSERT INTO $PKT VALUES (8, 'ri_full_${SUFFIX}');"
wait_for "ri_full_${SUFFIX}"
sql "UPDATE $PKT SET label = 'ri_full_upd_${SUFFIX}' WHERE id = 8;"
wait_for "ri_full_upd_${SUFFIX}"
sql "DELETE FROM $PKT WHERE id = 8;"
sql "ALTER TABLE $PKT REPLICA IDENTITY DEFAULT;"
sql "INSERT INTO $PKT VALUES (9, 'ri_back_${SUFFIX}');"
wait_for "ri_back_${SUFFIX}"
sql "DELETE FROM $PKT WHERE id = 9;"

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

# 1. No-PK: insert carries both columns.
ins = find("insert", os.environ["NOPK"])[0]
assert ins["new"] == {"a": f"nopk_a_{suffix}", "b": "x"}, f"nopk insert: {ins}"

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

# 6b. DROP COLUMN: column absent (no pg.dropped placeholder leaks into the
# event) and reverting the DDL restores the exact pre-ADD schema_version.
dropped = find("insert", os.environ["PKT"],
               lambda e: e["new"].get("v") == f"post_drop_{suffix}")[0]
assert "extra" not in dropped["new"], f"dropped column still in event: {dropped}"
assert not any("pg.dropped" in k for k in dropped["new"]), \
    f"pg.dropped placeholder leaked: {dropped}"
assert dropped["schema_version"] == pre["schema_version"], \
    f"schema_version must revert after DROP COLUMN: {pre} vs {dropped}"

# 6c. RENAME COLUMN: new name only, schema_version changes.
renamed = find("insert", os.environ["PKT"],
               lambda e: e["new"].get("label") == f"post_rename_{suffix}")[0]
assert "v" not in renamed["new"], f"old column name still in event: {renamed}"
assert renamed["schema_version"] != dropped["schema_version"], \
    f"schema_version must change after RENAME COLUMN: {dropped} vs {renamed}"

# 6d. ALTER COLUMN TYPE text -> varchar(80): value intact, version changes
# (type OID / modifier are part of the hash).
typed = find("insert", os.environ["PKT"],
             lambda e: e["new"].get("label") == f"post_type_{suffix}")[0]
assert typed["schema_version"] != renamed["schema_version"], \
    f"schema_version must change after ALTER TYPE: {renamed} vs {typed}"

# 7. REPLICA IDENTITY mid-stream: old shape follows the identity in
# force per row, same session (DEFAULT: key + unchanged; FULL: full old
# row on UPDATE and DELETE; back to DEFAULT: unchanged again).
ri_default = find("delete", os.environ["PKT"], lambda e: e["old"].get("id") == "7")[0]
assert ri_default["old"]["label"] == unchanged, f"ri default delete old: {ri_default}"
ri_upd = find("update", os.environ["PKT"],
              lambda e: e["new"].get("label") == f"ri_full_upd_{suffix}")[0]
assert ri_upd.get("old") == {"id": "8", "label": f"ri_full_{suffix}"}, \
    f"ri full update old: {ri_upd}"
ri_full = find("delete", os.environ["PKT"], lambda e: e["old"].get("id") == "8")[0]
assert ri_full["old"] == {"id": "8", "label": f"ri_full_upd_{suffix}"}, \
    f"ri full delete old: {ri_full}"
ri_back = find("delete", os.environ["PKT"], lambda e: e["old"].get("id") == "9")[0]
assert ri_back["old"]["label"] == unchanged, f"ri back-to-default delete old: {ri_back}"

print("==> semantics: PASS")
PY
