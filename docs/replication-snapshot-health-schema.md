# pgx replicate — snapshot consistency, slot health, schema evolution

This document describes three `pgx replicate` behaviours: initial snapshot +
WAL streaming without gaps or duplicates, replication-slot health monitoring,
and what happens when a table's schema changes mid-stream. All three are
opt-in or additive: with no new flags, `pgx replicate` behaves as before
except that DML events now carry a `schema_version` field (see §3) and a
malformed/undecodable WAL message now ends the session for redelivery instead
of being logged and skipped past (see §3.4).

---

## 1. Snapshot + stream (`--snapshot`)

### 1.1 What it does

By default `pgx replicate` only streams changes that occur after the slot's
consistent point; rows that already existed are never sent. With
`--snapshot` (or `snapshot = true` in the connection's `[replicate]` config),
the first run performs a consistent initial copy and then streams:

1. The slot must not already exist (see §1.3). pgx opens a replication
   connection and issues
   `CREATE_REPLICATION_SLOT "<slot>" LOGICAL pgoutput EXPORT_SNAPSHOT`,
   obtaining the exported snapshot name and the slot's consistent-point LSN.
2. That replication connection is **kept open** while a second, ordinary
   connection runs `BEGIN ISOLATION LEVEL REPEATABLE READ`,
   `SET TRANSACTION SNAPSHOT '<name>'`, and reads every table in the
   publication(s). (An exported snapshot is only importable while the
   exporting session is alive; closing it early would invalidate the copy.)
3. Each copied row is delivered to the sink(s) — and to the PostgreSQL
   applier, if selected — as a normal `insert` event with `"snapshot": true`
   added, e.g.:

   ```json
   {"op": "insert",
    "event_id": "snapshot:public.orders:[[\"id\",\"42\"]]:9f2c1a",
    "rel_id": 16391, "schema": "public", "table": "orders",
    "schema_version": "9f2c1a", "snapshot": true,
    "new": {"id": "42", "status": "pending"}}
   ```

   Shell/webhook-style sinks also see `PGX_SOURCE=snapshot` in the event
   environment (streamed events have no `PGX_SOURCE`). A `relation` event
   (with the table's column list and `schema_version`) precedes each table's
   rows when `--emit-schema` is set, exactly as in streaming.
4. After the copy transaction commits and the exporting connection closes,
   streaming starts with `START_REPLICATION … LOGICAL <consistent_point>`.

### 1.2 Why there are no gaps and no duplicates

The exported snapshot shows the database exactly as of the slot's consistent
point, and the WAL stream delivers every transaction that commits after that
point. Therefore:

- a row committed **before** the consistent point is in the snapshot and is
  not in the stream;
- a row committed **after** it (including writes that happen *while the copy
  is running*) is not in the snapshot and arrives via the stream;
- a transaction that was in flight at slot creation and commits later is not
  in the snapshot and arrives via the stream when it commits.

Delivery to the sink is still at-least-once overall: if pgx crashes after
delivering some snapshot rows, a retry re-copies (see §1.3). Snapshot rows
carry a stable `event_id` —
`snapshot:<schema>.<table>:<primary-key pairs as JSON>:<content hash>`,
falling back to a per-table sequence number instead of the key when no
primary-key column is delivered — derived without the slot/consistent
point, so the retry (which uses a new slot) re-derives the same id for an
unchanged row and consumers can dedupe on `event_id` exactly as for
streamed changes. A row whose content changed between attempts gets a
different hash and is not dropped as a duplicate. (The no-key sequence
fallback assumes the retry reads rows in the same order; the copy query
has no `ORDER BY`, so that case is best-effort.) The
PostgreSQL applier issues `INSERT … ON CONFLICT DO NOTHING` by default
(`--on-conflict do-nothing`), so a retried copy — or a redelivered stream
transaction after a crash between target commit and source ack — skips
rows already applied instead of failing on the primary key;
`--on-conflict error` restores plain `INSERT`s. Target tables must
already exist — pgx does not create them.

Snapshot rows pass through the same `--table` / `--op` / `--where` filters
and `--drop-cols` / `--rename` transforms as streamed rows. Publication
column lists (`CREATE PUBLICATION … (col, …)`) and publication row filters
(`WHERE (…)`) are honoured in the copy, matching what the stream would send.
Values are read as `col::text`, the same text representation pgoutput uses.

For the PostgreSQL applier, snapshot inserts are applied in chunks of 1000
rows per target transaction (the whole snapshot is **not** one atomic target
transaction; this bounds memory for large tables).

### 1.3 Slot-already-exists and other preconditions

`--snapshot` is a first-sync operation. The behaviour is explicit, never a
silent skip:

| Situation | Behaviour |
|---|---|
| Slot does not exist | Create it with `EXPORT_SNAPSHOT`, copy, then stream. |
| Slot already exists | **Error.** The slot already has a stream position, so re-copying would duplicate rows the sink may already have. Drop `--snapshot` to resume streaming, or add `--reset-slot` to drop the slot and redo the initial sync from scratch. |
| `--snapshot --reset-slot` | Drop the existing slot first, then snapshot + stream. |
| `--snapshot --temporary` | **Error.** A temporary slot dies with the connection that created it, so it cannot survive the copy-then-stream handover. Use a permanent slot. |
| `--snapshot --start-lsn …` | **Error.** The snapshot defines the start position (the consistent point); an explicit start LSN would reintroduce gaps/duplicates. |
| Copy fails midway | The just-created slot is dropped (best effort) so a plain retry works. Rows already delivered stay delivered — a retry re-sends them (at-least-once). If pgx is killed mid-copy the slot remains; the next `--snapshot` run errors as above and `--reset-slot` is the way out. |
| Publication does not exist / no tables | Error before creating the slot (checked up front), so no orphan slot is left behind. |

Reconnects after the initial sync never re-copy: the snapshot phase runs
once, before the streaming/reconnect loop.

---

## 2. Slot health monitoring

### 2.1 What is reported

While `pgx replicate` runs, a background task polls
`pg_replication_slots` on its own control-plane connection (it never blocks
the stream) every `--slot-health-interval-secs` seconds (default 60;
`0` disables polling) and logs one structured line per poll:

```
INFO slot health slot=pgx_slot active=true wal_status=reserved
     confirmed_flush_lsn=0/1A2B3C restart_lsn=0/19F000
     retained_wal_bytes=123456 lag_bytes=7890
```

- `retained_wal_bytes` = `pg_current_wal_lsn() - restart_lsn` — WAL the slot
  is pinning on the primary's disk. This is the number that fills disks.
- `lag_bytes` = `pg_current_wal_lsn() - confirmed_flush_lsn` — how far the
  consumer's acknowledged position trails the WAL head.
- `wal_status` is PostgreSQL's own verdict: `reserved`, `extended`,
  `unreserved`, or `lost` (requires PostgreSQL 13+).

At startup, before streaming, pgx checks the slot once: `wal_status = lost`
is a **fatal error** (the slot's WAL is gone; continuing would silently skip
changes — drop the slot with `--reset-slot` and re-sync, e.g. with
`--snapshot`), and `unreserved` logs a loud warning that WAL may be removed
at any time. During polling, a transition to `lost`/`unreserved` is logged
at error/warn level.

### 2.2 Retained-WAL limit, alerting, and optional auto-drop

Set a ceiling with `--max-retained-wal-bytes <bytes>` (config:
`max_retained_wal_bytes`). There is no default ceiling. When retained WAL
exceeds it, each poll logs a `WARN` with the current and limit values.

`--slot-auto-drop` (config: `slot_auto_drop = true`, requires a ceiling)
additionally drops the slot when the ceiling is exceeded — with an important
limitation: **PostgreSQL cannot drop an active slot**, and while pgx is
streaming the slot is active. Auto-drop therefore only fires when the slot
is inactive (e.g. pgx is stuck reconnecting, or the slot was abandoned);
while active it logs that it cannot drop and keeps alerting.

Trade-offs, deliberately conservative defaults (alert-only):

- Dropping a slot destroys the CDC position. The next sync must start over
  (typically `--reset-slot --snapshot`), and changes between the drop and
  the re-sync are only captured by the new snapshot, not as a change stream.
  It is a disk-protection last resort, not a routine remedy — the routine
  remedy for a growing slot is fixing the consumer.
- Monitoring only runs while pgx runs. An abandoned slot keeps pinning WAL
  while pgx is stopped, and nothing here will notice. For a server-side
  backstop that works regardless, set `max_slot_wal_keep_size` on the
  primary (which is also what produces `wal_status = lost`).

---

## 3. Schema evolution

pgoutput sends a fresh `Relation` message before the first change after any
DDL on a published table. pgx compares each `Relation` against the previous
one for that table and:

- logs the change (`INFO schema change detected …` with the details),
- includes it in the `relation` event as a `changes` list (visible with
  `--emit-schema`),
- stamps every `insert`/`update`/`delete` event with `schema_version`: a
  16-hex-digit content hash of (schema, table, and each column's name,
  key flag, type OID, and type modifier). The hash changes iff the schema
  changes, and reverting DDL restores the previous hash, so consumers can
  detect schema drift per event without enabling `--emit-schema`. The
  `relation` event carries the same `schema_version` plus the full column
  list (`name`, `is_key`, `type_id`, `type_modifier`).

### 3.1 Behaviour per change kind

| Change | `changes` entry | Effect on subsequent events |
|---|---|---|
| Column added | `{"change":"column_added","column":"email","type_id":25}` | New rows include the column; rows from before simply lack the key. |
| Column dropped | `{"change":"column_removed","column":"email","type_id":25}` | The key disappears from subsequent rows. |
| Column renamed | `column_removed` (old name) + `column_added` (new name) | pgoutput carries no rename identity, so a rename is indistinguishable from drop+add and is reported as such. Values appear under the new name from the next change on. |
| Column type changed | `{"change":"column_type_changed","column":"amount","old_type_id":23,"new_type_id":20,…}` | Values keep arriving as text in the new type's output format; `type_id`/`type_modifier` in the `relation` event reflect the new type. A modifier-only change (e.g. `varchar(10)` → `varchar(20)`) is reported the same way. |
| Replica-identity key flag changed | `{"change":"column_key_changed",…}` | Affects which old-tuple columns are sent for update/delete. |
| Table renamed / moved schema | `{"change":"relation_renamed","old_schema":…,"new_table":…}` | Subsequent events carry the new schema/table; `rel_id` is unchanged. |
| Column reordered | (no entry; `schema_version` changes) | Row objects are keyed by name, so order does not affect consumers. |

The first `Relation` seen for a table in a session has an empty `changes`
list (there is nothing to diff against; a schema change that happened while
pgx was disconnected is visible only as a different `schema_version` than
the consumer last saw).

### 3.2 Types

Values are always delivered as the type's text output (or `\x…` hex for
binary-format values). Unknown/custom type OIDs are not an error: the text
value passes through unchanged and the OID is preserved in the `relation`
event for the consumer to interpret.

### 3.3 Unchanged (TOAST) columns

A column the server does not send — an unchanged TOAST value in an update's
new tuple — is delivered as `{"$unchanged": true}`, never as `null`, so
consumers can tell "not sent" from "set to NULL". Key-only old tuples
(REPLICA IDENTITY DEFAULT/INDEX) mark non-key columns with the NULL tag on
the wire; pgx rewrites those to `{"$unchanged": true}` as well, because the
value was not sent, not NULL. With REPLICA IDENTITY FULL, old-tuple NULLs
are real and stay `null`. The PostgreSQL applier omits such columns from
`SET`/`WHERE` clauses (and skips, with a warning, an update/delete whose
old tuple has no usable columns — use `REPLICA IDENTITY FULL` if you need
full old rows).

### 3.4 Malformed stream data fails closed

Previously, a tuple whose column count disagreed with the relation, or a
change for a relation pgx had never seen, was forwarded with placeholder
(`?` / `unknown_<id>`) names — silently corrupting or mislabelling data —
and a decode error was logged while the stream continued past it,
acknowledging the lost change. Now:

- a tuple column-count mismatch, an unknown relation id, a duplicate column
  name in a relation, or any other decode error **ends the session without
  advancing the LSN**, so the change is redelivered on reconnect (and the
  error repeats visibly with backoff instead of data vanishing);
- a `truncate` naming a never-seen relation is still forwarded (PostgreSQL
  does not guarantee a preceding `Relation` for truncate) with a
  `<rel:<id>>` placeholder and a warning log.
