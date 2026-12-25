# Five-minute demo

PostgreSQL row changes on stdout, using only PostgreSQL and the
`pgx` binary — no Kafka Connect, no state database, no other service.

## Prerequisites

- PostgreSQL with `wal_level = logical` (requires a restart after
  changing it) and a user with `REPLICATION` + `SELECT` on the table.
  Managed-PostgreSQL specifics are in
  [managed-postgres.md](managed-postgres.md).
- The `pgx` binary. There are no tagged releases yet, so build it:
  `cargo build --release` (binary at `target/release/pgx`). A cold
  build on a fresh machine is the slow step of this demo and is not
  timed below; once the binary and PostgreSQL exist, the rest takes
  under a second (measured, see below).

## Walkthrough

```sql
CREATE TABLE orders (id SERIAL PRIMARY KEY, item TEXT NOT NULL, qty INT NOT NULL);
CREATE PUBLICATION pgx_demo FOR TABLE orders;
```

```bash
./target/release/pgx -U postgres://postgres@localhost:5432/postgres \
  replicate --slot pgx_demo_slot --publication pgx_demo stdout
```

Wait until the slot is active (rows written before the slot's
consistent point are correctly never delivered), then in another
session:

```sql
INSERT INTO orders (item, qty) VALUES ('widget', 3);
UPDATE orders SET qty = 5 WHERE item = 'widget';
DELETE FROM orders WHERE item = 'widget';
```

The `pgx` process prints one JSON event per change:

```json
{"op":"insert","event_id":"0/41748C8#0","schema":"public","table":"orders","new":{"id":"1","item":"widget","qty":"3"}}
{"op":"update","event_id":"0/41749E0#0","schema":"public","table":"orders","old":null,"new":{"id":"1","item":"widget","qty":"5"}}
{"op":"delete","event_id":"0/4174A68#0","schema":"public","table":"orders","old":{"id":"1","item":{"$unchanged":true},"qty":{"$unchanged":true}}}
```

(Fields `rel_id` and `schema_version` are omitted here for brevity;
values are strings as decoded from the WAL. `event_id` is the stable
idempotency key — delivery is at-least-once, dedupe on it. The
delete event's non-key columns are `$unchanged` because the default
replica identity only sends the primary key; see the README.)

Swap `stdout` for `rabbitmq`, `webhook`, `elasticsearch`, `kafka`,
`nats`, or `postgres` to deliver to a real sink instead; the
per-sink guarantees are in the README delivery-semantics table.

Cleanup when done (stopping `pgx` alone leaves the slot retaining
WAL):

```sql
SELECT pg_drop_replication_slot('pgx_demo_slot');
DROP PUBLICATION pgx_demo;
DROP TABLE orders;
```

## Automated, timed version

`scripts/demo_pg.sh` runs exactly this walkthrough against a live
PostgreSQL, prints per-step elapsed time, asserts all three events
arrive with an `event_id`, and cleans up after itself:

```bash
DATABASE_URL=postgres://postgres@localhost:5432/postgres ./scripts/demo_pg.sh
```

Measured 2026-12-24 against PostgreSQL 16.16 (host process,
`wal_level=logical`) with the release binary already built: table +
publication, slot active at 0.4s, insert/update/delete delivered by
0.5s, two consecutive runs passing. Not measured: cold
`cargo build --release` time and first-time PostgreSQL setup —
those dominate the five minutes until prebuilt release binaries
exist (see [releasing.md](releasing.md)).
