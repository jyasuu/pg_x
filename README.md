# pgx — PostgreSQL change streaming in one lightweight binary

`pgx replicate` streams PostgreSQL row changes (INSERT / UPDATE / DELETE /
TRUNCATE) from the WAL to RabbitMQ, a webhook, Elasticsearch, Kafka, NATS,
another PostgreSQL, or stdout/shell — as a single Rust binary, with no
Kafka Connect cluster, no separate state database, and no application
changes. Progress lives in the PostgreSQL replication slot; failed
deliveries land in a local JSONL dead-letter file you can inspect and
replay. The same binary also carries `listen` (NOTIFY forwarding),
`consume` (broker → GraphQL → sink), `query` / `export` / `info`, a
GraphQL runner, and an MCP server for AI assistants.

Delivery is **at-least-once, not exactly-once**: every event carries a
stable `event_id` idempotency key, and the
[delivery-semantics table](#delivery-semantics-at-least-once--event_id)
states per sink what a redelivery does and which test proves it.
Effectively-once requires an idempotent sink or consumer-side dedupe —
that condition is stated up front rather than buried.

Measured footprint per build (binary size, startup, memory, dependency
count) is in [docs/footprint.md](docs/footprint.md); reproducible pipeline
benchmarks with their scope limits are in
[docs/benchmarks.md](docs/benchmarks.md).

> Not affiliated with [jackc/pgx](https://github.com/jackc/pgx), the Go
> PostgreSQL driver of the same name. This `pgx` (repo `pg_x`) is a Rust
> CLI; the name collision is known and a rename has not been decided —
> see [Known limitations](#known-limitations).

## Features

| Command     | Description                                                       |
| ----------- | ----------------------------------------------------------------- |
| `query`     | Run SQL and display results as a table or JSON                    |
| `export`    | Export SQL results to Excel / CSV / JSON                          |
| `info`      | Show server version, databases, tables, connections               |
| `listen`    | Subscribe to NOTIFY channels and forward to downstream sinks      |
| `replicate` | Stream WAL changes via logical replication (INSERT/UPDATE/DELETE) |
| `graphql`   | Validate and run named GraphQL queries with batched SQL resolvers |
| `mcp`       | MCP server — expose pgx as tools for AI assistants (Claude, etc.) |
| `dlq`       | Inspect, replay, or purge dead-lettered sink deliveries           |

## Known limitations

Stated plainly, so adoption decisions rest on evidence rather than
discovery (details in [SECURITY.md](SECURITY.md),
[docs/compatibility.md](docs/compatibility.md), and
[docs/testing.md](docs/testing.md)):

- **Pre-1.0**: version `0.1.0`, no tagged releases yet, only the latest
  `main` is supported; the 0.x versioning policy is in
  [CHANGELOG.md](CHANGELOG.md).
- **At-least-once only**: there is no exactly-once mode; see the
  per-sink redelivery table below.
- **PostgreSQL version matrix not yet verified**: the wire protocol is
  implemented in-tree and a 15–19 CI matrix job exists, but it has no
  green run on record yet, and live managed-PostgreSQL
  runs (RDS / Cloud SQL / Neon) have not been executed — the managed
  setup steps in [docs/managed-postgres.md](docs/managed-postgres.md) come
  from provider documentation, not a live instance.
- **DDL is reported, not replicated**: schema changes surface as events
  with a `schema_version`; applying DDL to a target remains your job.
  There is no incremental snapshot; partial backfill with a resumable
  cursor covers re-sending subsets instead.
- **DLQ replay** has direct sinks for every replicate sink, including
  Parquet/Iceberg (batch flush: all selected records in one write,
  removed only after it succeeds).
- **TLS**: with `--features tls` and `--tls`, the replication stream,
  control plane, and snapshot/backfill copy verify the server against
  Mozilla roots plus an optional operator CA bundle (`PGX_TLS_CA` or
  libpq's `PGSSLROOTCERT`, for RDS/private/self-signed CAs). The
  Postgres sink applier and `dlq replay postgres` follow the target
  URL's `sslmode` (`require` demands TLS and fails loudly on a build
  without the `tls` feature; `prefer`, the default, attempts TLS when
  built with it; `disable` stays plain). `https://` webhook,
  Elasticsearch, embed, and MCP OIDC endpoints verify against Mozilla
  roots plus the same operator bundle; RabbitMQ `amqps://` adds the
  bundle to the system roots, NATS `tls://` uses it instead of the
  system roots when set. PostgreSQL client certificates (mTLS,
  `hostssl ... cert` auth) are supported via `PGX_TLS_CERT` +
  `PGX_TLS_KEY` (or libpq's `PGSSLCERT`/`PGSSLKEY`) on every
  PostgreSQL path; both must be set and encrypted keys are rejected.
  The same `PGX_TLS_CERT`/`PGX_TLS_KEY` identity (not the libpq
  `PGSSL*` pair, which stays PostgreSQL-only) is also presented to
  `https://` webhook/Elasticsearch/embed/OIDC endpoints and to NATS
  `tls://`/`wss://` brokers, so mTLS-only HTTP/NATS endpoints work.
  RabbitMQ `amqps://` takes a PKCS#12 client identity instead
  (`PGX_TLS_P12` + `PGX_TLS_P12_PASSWORD`, lapin accepts no PEM
  identity); Kafka client certificates go through
  `PGX_KAFKA_PROPERTIES` (`ssl.certificate.location` /
  `ssl.key.location` / `ssl.keystore.location`). Plain
  `amqp://`/`nats://` ignore the identity. The metrics endpoint (`--metrics-addr`) has no
  authentication; bind it to trusted networks only.
- **Sequential ack ceiling**: delivery confirms before acknowledging, so a
  slow synchronous sink bounds throughput (a 20 ms-RTT webhook is ~50
  events/sec on one stream); use a broker sink for high volume.
- **No scripting or conditional routing**: filtering/transforms are
  declarative (`--where`, `--drop-cols`, `--rename`, `--mask-cols`);
  shell/webhook are the extension points.
- **Name collision**: `pgx` is also the well-known Go PostgreSQL driver
  ([jackc/pgx](https://github.com/jackc/pgx)). This project is unrelated;
  whether to rename is an open decision, not yet taken.

---

## Installation

```bash
# Default build (RabbitMQ + webhook + Elasticsearch + NATS + kv + embed;
# Parquet/Excel are opt-in, see below)
cargo build --release

# With Kafka support (requires librdkafka system library)
cargo build --release --features kafka

# Minimal build (shell/stdout downstream only, no pretty tables/colors)
cargo build --release --no-default-features

# RabbitMQ + webhook only
cargo build --release --no-default-features --features rabbitmq,webhook
```

The binary is placed at `target/release/pgx`. No tagged releases exist
yet; when they do, prebuilt binaries per platform will be attached to
GitHub Releases with SHA-256 checksums — the process (and its current
gaps) is in [docs/releasing.md](docs/releasing.md).

Parquet and Excel export are opt-in (they roughly double the binary):
`cargo build --release --features parquet,excel`.
For the lightweight CDC deployment (RabbitMQ / webhook / Elasticsearch /
NATS, no parquet/excel), build the `core` feature set:
`cargo build --release --no-default-features --features rabbitmq,webhook,elasticsearch,nats`.
Measured binary size, startup time, memory, and dependency counts per
build are in [docs/footprint.md](docs/footprint.md).
What stays stable across versions (event JSON, DLQ file, config/CLI)
and what is not yet verified (PostgreSQL version matrix) is in
[docs/compatibility.md](docs/compatibility.md).
Preparing a managed PostgreSQL source (RDS / Cloud SQL / Neon —
parameter switches, replication role, slot/WAL limits; not yet
verified against a live managed instance) is in
[docs/managed-postgres.md](docs/managed-postgres.md).
Reproducible pipeline benchmarks (methodology and scope limits included)
are in [docs/benchmarks.md](docs/benchmarks.md) — run `scripts/bench.sh`.
A timed five-minute demo (table → publication → events on stdout) is in
[docs/demo.md](docs/demo.md) — run `scripts/demo_pg.sh`.
Security policy (reporting, dependency auditing, operator
responsibilities and known limitations) is in
[SECURITY.md](SECURITY.md); changes and the pre-1.0 versioning policy
are in [CHANGELOG.md](CHANGELOG.md).
What the test suite does and does not prove (including the env-gated
real-service tests that skip silently when unset) is inventoried in
[docs/testing.md](docs/testing.md).
Every environment variable pgx reads (flag bindings, TLS, shell-sink
event variables) is listed in
[docs/environment.md](docs/environment.md).
Two historical design documents are kept for context and are not
current operator documentation:
[docs/mcp-implementation.md](docs/mcp-implementation.md) (MCP server
plan, since implemented) and
[docs/replication-roadmap.md](docs/replication-roadmap.md) (replicate
roadmap; its progress table records what shipped).

---

## Connection

```bash
# Via URL flag
pgx -U postgres://user:pass@localhost:5432/mydb <command>

# Via environment variable
export DATABASE_URL=postgres://user:pass@localhost:5432/mydb
pgx <command>

# Via named profile in ~/.pgx/config.toml
pgx -c myprofile <command>
```

### ~/.pgx/config.toml

```toml
default = "local"

[connections.local]
url = "postgres://postgres:postgres@localhost:5432/mydb"
description = "Local dev database"

[connections.staging]
url = "postgres://user:pass@staging-host:5432/mydb"
```

---

## replicate — PostgreSQL Logical Replication

Stream every INSERT, UPDATE, DELETE, and TRUNCATE directly from the WAL — no
application changes needed. Uses a self-contained implementation of the
PostgreSQL replication wire protocol (no libpq, no external replication crate).

### Comparison: `listen` vs `replicate`

|            | `listen`                            | `replicate`                                |
| ---------- | ----------------------------------- | ------------------------------------------ |
| Source     | Explicit `pg_notify()` calls        | Any INSERT / UPDATE / DELETE automatically |
| Payload    | Whatever the app puts in the NOTIFY | Full row images, before + after            |
| Setup      | None                                | `wal_level=logical` + publication          |
| Durability | At-most-once                        | At-least-once via replication slot         |
| Resume     | No                                  | Yes — stores LSN checkpoint in slot        |

> **Note:** `replicate` always emits full WAL event JSON. The contract
> routing metadata (custom exchange, topic, headers) available in `listen` sinks
> is driven by application-layer `pg_notify()` payloads and is not available
> in the replication stream.

### Delivery semantics: at-least-once + `event_id`

`replicate` is **at-least-once, not exactly-once**. The replication slot
resumes from the last acknowledged LSN, so a disconnect or crash does not
lose committed changes — but any change that was delivered to the sink
without the acknowledgement reaching PostgreSQL is **redelivered** (an
unconfirmed transaction replays whole, in order). End-to-end
*effectively-once* therefore requires an idempotent sink or consumer-side
deduplication.

Every INSERT / UPDATE / DELETE / TRUNCATE event carries a stable
idempotency key, `event_id`, derived from the WAL position of the change
record plus a sequence number for multiple row changes in one record
(e.g. `"0/1A2B3C#0"`). The same change redelivered after a reconnect or
restart has the same `event_id`; distinct changes have distinct ids.
Snapshot-copy rows (`--snapshot`) carry
`snapshot:<schema>.<table>:<primary-key>:<content-hash>` instead (a
per-table sequence number when no primary-key column is delivered), so a
retried copy re-derives the same ids for unchanged rows and they can be
deduped the same way. Ids
are unique per source database timeline — a consumer merging streams from
several databases must namespace them itself. (The `PGX_LSN` / `pgx-lsn`
values are the server's WAL end at delivery time: useful for progress
tracking, but neither stable across redelivery nor unique per change —
dedupe on `event_id`, not on the LSN.)

What each sink does with the key, and the resulting guarantee:

| Sink | Key propagation | Redelivery effect |
| ---- | --------------- | ----------------- |
| `stdout` | `event_id` in the JSON | Each event is written and flushed before the slot is acked (no buffered-ack loss on kill -9); printed again after a crash in the ack window; dedupe downstream |
| `shell` | `PGX_EVENT_ID` env var (+ JSON) | Command runs again; make it idempotent on `PGX_EVENT_ID` |
| `webhook` | `Idempotency-Key: <event_id>` header (+ JSON) | POSTed again; effectively-once only if the receiver honors the header |
| `rabbitmq` | AMQP `message_id` = `event_id`, `pgx-event-id` header | Publisher confirms + `mandatory` + persistent (`delivery_mode = 2`): the slot is acked only after the broker confirms a routed message, and an unroutable publish (no queue bound) is an error, not a silent drop. Published again after a crash in the ack window (broker does not dedupe); `consume --idempotent` dedupes on `message_id`. A broker outage dead-letters rows without wedging the stream, and the sink reconnects (redeclaring its exchange) when the broker returns |
| `kafka` | `pgx-event-id` header (record key stays the table name) | Producer idempotence is enabled (`enable.idempotence`, `acks=all`), so the producer's own retries after a lost ack are deduped by the broker; a redelivery after process restart is a new send and appends again — `consume --idempotent` dedupes on the header |
| `nats` | `Nats-Msg-Id` = `event_id`, `pgx-event-id` header | JetStream drops duplicates inside the stream's duplicate window; `consume --idempotent` also dedupes |
| `elasticsearch` | Document `_id` = `event_id` (whole WAL event indexed into `--index`, default `pgx-wal`) | Slot acked only after Elasticsearch confirms the bulk write; redelivery overwrites the same document, so the index converges to one document per change. Marker events (BEGIN/COMMIT/RELATION, only with `--emit-txn-boundaries`/`--emit-schema`) have no `event_id` and are auto-id'd |
| `parquet` / `iceberg` | `_pgx_event_id` column | Events batch in memory (`--max-rows` / `--flush-interval`), but the slot ack is capped at the last flushed position until a flush writes the batch — a crash redelivers the buffered tail instead of losing it; appended again as another row, dedupe/merge on `_pgx_event_id` when reading. A failed flush rebuffers instead of dropping. On restart the sink re-registers the table from the warehouse metadata files, so previously flushed rows stay part of the table; two writers over one warehouse table are serialized by a per-table lock file and each flush re-reads the latest on-disk metadata, so neither drops the other's rows |
| `postgres` | — (applies SQL to the target) | UPDATE/DELETE re-apply harmlessly; INSERT carries `ON CONFLICT DO NOTHING` (default `--on-conflict do-nothing`), so redelivery after the target committed is a no-op instead of failing on the primary key. `--on-conflict error` restores plain INSERTs that fail the target transaction on any unique conflict. A dead target connection is reconnected in-process with the transaction retried once, and each apply statement is bounded at 30 s (`lock_timeout`/`statement_timeout`) with a 40 s client-side deadline per round-trip, so a target restart, lock wait, or blackholed connection cannot wedge the stream. Apply transactions run `SET CONSTRAINTS ALL DEFERRED`, so a source transaction that inserts a child row before its parent under a deferrable FK replays cleanly; a target table with a deferrable unique/PK/exclusion constraint (which PostgreSQL refuses as an `ON CONFLICT` arbiter) gets plain INSERTs, so redelivery there errors like `--on-conflict error`. A target table may carry a subset of the source columns: columns missing on the target are dropped from INSERT/UPDATE (with a one-time warning naming them), matching native logical replication; if the replica-identity key itself is missing on the target, UPDATE/DELETE skip loudly instead of addressing by a partial key. Target-side DDL drift mid-stream (column dropped/added on the target only) is absorbed in-process: on a SQL apply failure the applier re-learns the target shape and retries the transaction once when the refreshed shape changes the SQL, instead of failing into a source-session reconnect |

The `listen` and `consume` Elasticsearch/KV sinks are covered under
[Idempotent mode](#idempotent-mode) below. Elasticsearch delivery is
ack-safe: a message is acked only after Elasticsearch confirms the bulk
write containing it (concurrent messages still coalesce into one bulk
request), and a failed bulk write nacks for redelivery instead of being
requeued in memory — so a crash cannot lose an acked document, and the
idempotent `_id` absorbs the redelivery.

Evidence for the table above (test names, `cargo test --all-features`):

- `event_id` stability/uniqueness: `derive_event_id_is_stable_and_unique`,
  `event_ids_are_stable_across_redelivery_and_unique_per_change`,
  `single_change_txn_redelivery_keeps_event_id`; snapshot ids:
  `derive_snapshot_event_id_dedupes_resend_but_not_changed_row`.
- `stdout`: `event_id_serializes_and_old_json_still_parses` (the key is in
  the printed JSON), `stdout_sink_flushes_before_ack`,
  `stdout_sink_broken_pipe_is_error_not_panic`. `shell`: `shell_sink_exposes_event_id_env`.
- `webhook`: `webhook_headers_carry_idempotency_key`,
  `webhook_user_idempotency_key_wins`,
  `webhook_headers_omit_key_without_event_id`.
- `rabbitmq`: `rabbitmq_headers_carry_event_id_header`
  (publish side; persistent delivery mode and `message_id` =
  `event_id` are set by the shared delivery handle and asserted by
  the kill -9/outage scripts below),
  `ack_without_return_is_delivered` / `nack_is_an_error` /
  `not_requested_is_an_error_not_a_delivery` (confirm semantics),
  `publish_confirm_against_real_broker_unroutable_fails` (env-gated,
  CI-wired), `message_id_prefers_amqp_property` (consume side).
- `kafka`: `kafka_headers_carry_pgx_event_id`,
  `message_id_prefers_pgx_event_id_header_over_table_key`,
  `producer_config_enables_idempotence_with_required_settings`,
  `librdkafka_accepts_the_idempotent_producer_config`.
- `nats`: `nats_headers_carry_msg_id_and_event_id`,
  `message_id_prefers_nats_msg_id_header`.
- `parquet`: `redelivery_appends_row_with_same_pgx_event_id` (write +
  read-back), `buffered_events_cap_durable_lsn_until_flush`,
  `failed_flush_rebuffers_instead_of_dropping`; session ack cap:
  `ack_never_passes_sink_durable_watermark`. `iceberg`:
  `test_iceberg_sink_insert_read_back` asserts the `_pgx_event_id`
  column exists; its values are not yet read back in a test, and the
  ack-cap path is unit-tested via parquet (shared trait contract).
- `postgres`: `insert_defaults_to_on_conflict_do_nothing`,
  `redelivered_txn_is_noop_with_do_nothing`,
  `redelivered_txn_fails_in_error_mode`.
- `elasticsearch`: `es_doc_id_defaults_to_event_id`,
  `parse_sink_string_elasticsearch`. Ack-safety:
  `confirmed_push_waits_for_es_answer`,
  `confirmed_push_failure_is_reported_not_requeued`,
  `confirmed_per_item_failure_settles_only_failed_waiter`.
- `consume --idempotent` dedupe: `successful_send_is_recorded_and_redelivery_is_deduped`,
  `failed_send_is_not_recorded_so_redelivery_is_processed`.

Crash recovery on the stdout sink is covered by
`scripts/fault_kill9.sh` (CI `integration` job): SIGKILL mid-delivery,
insert while down and immediately before a second SIGKILL, restart on
the same persistent slot, assert no loss and a stable `event_id` on
any redelivery. The RabbitMQ sink has the same treatment in
`scripts/fault_kill9_rabbitmq.sh` (same job): the queue is drained
through the management API after each kill/restart cycle, asserting
no loss, `message_id` equal to the stable `event_id` on every copy,
and persistent delivery mode. The NATS JetStream sink has the same
treatment in `scripts/fault_kill9_nats.sh` (same job, after NATS
starts): the stream is read back through the JetStream direct-get API,
asserting no loss and `Nats-Msg-Id` equal to the stable `event_id` on
every copy. Connection-drop recovery is covered by
`scripts/fault_pg_disconnect.sh` (same job): the walsender backend is
terminated twice mid-stream and the same pgx process must reconnect
on the same slot and deliver rows inserted during the outage. A full
server restart is covered locally by `scripts/fault_pg_restart.sh`
(own throwaway initdb cluster; crash and clean restart, same pgx
process, slot intact; passed against real PostgreSQL 16.16 on
2026-12-27; not in CI, where the service container cannot be
restarted from inside the job). Both
count as evidence only once CI has run them against real PostgreSQL;
the NATS script and the env-gated NATS DLQ-replay dedupe test have
also been run locally against real PostgreSQL 16 and nats-server
2.15.4 (2026-12-24, PASS), which caught a subscription-id reuse bug
in the script's direct-get helper.

Sink-outage recovery is covered by `scripts/fault_sink_outage.sh`
(same job): a webhook receiver returns 500 for two rows, which must
be retried and dead-lettered without wedging the stream; after it
recovers, live delivery resumes on the same process and
`dlq replay webhook` delivers the outage rows under the same
`Idempotency-Key`s as the failed attempts (after newer live rows —
DLQ recovery is not in-order). Same caveat: evidence only once CI
has run it. A broker disappearing entirely is covered for NATS by
`scripts/fault_nats_outage.sh` (same job; also run locally against
real PostgreSQL 16 and nats-server 2.15.4, PASS): rows dead-letter
on JetStream ack timeout without wedging, live delivery resumes on
the same process, and `dlq replay nats` drains the DLQ — noting
that an ack timeout does not mean undelivered, since the client
buffers publishes while disconnected and flushes them on reconnect,
with JetStream's duplicate window dropping the replay copies.
The same disappearing-downstream shape is covered for
Elasticsearch by `scripts/fault_es_outage.sh` (same job, stopping
the service container; also run locally against real PostgreSQL 16
with a stateful stub Elasticsearch, PASS): rows dead-letter on
transport error without wedging, live delivery resumes on the same
process, and `dlq replay elasticsearch` drains the DLQ, leaving
exactly one document per row with `_id` equal to the stable
`event_id`. The same shape is covered for RabbitMQ by
`scripts/fault_rabbitmq_outage.sh` (same job, stopping the service
container): rows dead-letter without wedging, live delivery resumes
on the same process — the sink reconnects and redeclares its
exchange, since lapin does not reconnect on its own — and
`dlq replay rabbitmq` drains the DLQ with `message_id` equal to the
stable `event_id` on every copy. Publish and connect attempts are
time-bounded (10 s), so a broker that stops answering cannot hang
the slot indefinitely. Also run locally against real PostgreSQL 16
and LavinMQ 2.12.1 (AMQP-compatible broker; PASS, plus a fake-binary
negative control); the RabbitMQ run itself counts once CI has run
it.
Kafka's outage shape differs and is covered by
`scripts/fault_kafka_outage.sh` (same job, stopping the Kafka
container; also run locally against real PostgreSQL 16 and Kafka
3.9.1, PASS): a short outage is absorbed inside the idempotent
producer's 120 s delivery budget — the slot is held and nothing
dead-letters — while a longer outage dead-letters after the budget
expires, live delivery resumes on the same process, and
`dlq replay kafka` drains the DLQ under the same `pgx-event-id`
header.

Event shapes for the pgoutput edge cases are asserted against real
PostgreSQL by `scripts/semantics_pg.sh` (same CI job): no-PK INSERT
(PostgreSQL itself rejects UPDATE/DELETE on a published table with no
replica identity, so the decoder's no-old-tuple DELETE shape is
unit-tested only), DEFAULT vs FULL replica identity (including
switching REPLICA IDENTITY mid-stream), unchanged TOAST
(`{"$unchanged": true}`), TRUNCATE cascade/restart flags, and
mid-stream DDL (ADD/DROP/RENAME COLUMN and ALTER COLUMN TYPE,
with `schema_version` changing on each and reverting when the DDL
is reverted). Same caveat: evidence
only once CI has run it.

Large/long transaction behaviour is asserted by
`scripts/large_txn_pg.sh` (same job): a concurrent commit is delivered
while a long transaction is still open (its row must not leak before
commit and arrives after, in commit order), and 100,000 rows in one
transaction arrive complete, in order, with unique `event_id`s inside
one BEGIN/COMMIT pair. Same caveat: evidence only once CI has run it.

Snapshot+stream consistency under concurrent writes is asserted by
`scripts/snapshot_stream_pg.sh` (same job): `--snapshot` over 50,000
seeded rows while a writer concurrently inserts, updates, and deletes
in batches; applying the delivered events in order must reconstruct
the exact final state with no `(op, id)` delivered twice at the
snapshot/stream seam, whichever side of the slot's consistent point
each write landed on. Same caveat: evidence only once CI has run it.

The same evidence organised by failure mode (kill -9, connection drop,
sink outage, large transaction, snapshot seam, malformed input), with
each claim graded by what backs it, is in
[docs/failure-modes.md](docs/failure-modes.md).

Not covered by the local suite (claims above rest on the mechanism, not a
live run): ack-loss retry dedupe inside one producer session
(real-broker Kafka idempotence and JetStream's duplicate window;
the env-gated `send_against_real_broker_when_configured`,
`PGX_TEST_KAFKA_BROKERS`, proves delivery, not ack-loss dedupe),
real-PostgreSQL redelivery (env-gated
`redelivery_against_real_postgres`, `PGX_TEST_TARGET_URL`), and a real
Elasticsearch crash-injection run. Per-sink kill -9 scripts now cover
every replicate sink (stdout, RabbitMQ, NATS, Elasticsearch, Kafka);
the Kafka one passed locally against real PostgreSQL 16 + Kafka
3.9.1, the rest count once CI has run them.

### PostgreSQL prerequisites

1. Set in `postgresql.conf`, then restart:

   ```ini
   wal_level = logical
   ```

2. Grant the replication role to your user, then create a publication
   (choose which tables to capture):

   ```sql
   ALTER USER myuser REPLICATION;
   CREATE PUBLICATION my_pub FOR TABLE orders, inventory;
   -- Or capture every table in the database:
   CREATE PUBLICATION my_pub FOR ALL TABLES;
   ```

### Downstream: stdout

Best for debugging or piping to `jq`.

```bash
pgx -U $DATABASE_URL replicate \
  --slot pgx_slot \
  --publication my_pub \
  stdout --pretty
```

**Example output:**

```json
{
  "op": "insert",
  "event_id": "0/1A2B3C#0",
  "rel_id": 16391,
  "schema": "public",
  "table": "orders",
  "new": {
    "id": "42",
    "customer": "Alice",
    "status": "pending",
    "total": "99.95"
  }
}
```

### Initial snapshot, slot health, schema evolution

`--snapshot` performs a consistent initial sync on first run: the slot is
created with `EXPORT_SNAPSHOT`, existing rows are copied as `insert` events
marked `"snapshot": true`, and WAL streaming then starts at the slot's
consistent point — no gaps, no duplicates, including writes made during the
copy. The slot must not already exist (add `--reset-slot` to redo an initial
sync). Copy tables are ordered so a foreign-key parent is copied before its
children (the same ordering applies to `--backfill`), so an initial sync
into a Postgres target does not fail FK checks on child rows whose parents
have not landed yet; a mutual-FK cycle cannot be ordered and is copied in
listed order with a warning (such a set needs deferrable FKs or pre-seeded
parents on the target).

```bash
pgx -U $DATABASE_URL replicate --snapshot --publication my_pub stdout
```

`--backfill` is the partial counterpart for an existing stream: before
streaming resumes from the slot's confirmed position, it re-sends the
matching rows of published tables as `insert` events marked
`"snapshot": true`, with the same stable `event_id` a snapshot copy derives
for the row. The slot is not created, reset, or advanced by the backfill.

```bash
# Re-send orders with id > 1000 (e.g. after a downstream outage), then stream
pgx -U $DATABASE_URL replicate --publication my_pub \
  --backfill "public.orders:id > 1000" stdout
# Whole table (no WHERE), several tables by repeating the flag
pgx -U $DATABASE_URL replicate --publication my_pub \
  --backfill public.users --backfill "public.orders:status = 'pending'" stdout
```

The WHERE expression is raw SQL supplied by the operator (the same trust
level as a publication row filter) and is ANDed with the publication's own
row filter; a table the publication does not expose is an error, not a
silent no-op. Unlike `--snapshot` there is no consistent point tying the
copy to the stream: a row changed around the backfill can arrive both as a
backfill row and as a WAL event, so downstream must dedupe on `event_id` /
primary key (idempotent sinks — Elasticsearch `_id`, the Postgres
applier's `ON CONFLICT DO NOTHING` — converge on their own). Backfill rows
go through the same `--where` / drop / rename / mask rules, retry, and DLQ
treatment as streamed events; a failed backfill aborts before streaming and
a retry re-sends the same rows under the same `event_id`s. Progress is
logged per table and as a rows/sec summary. `--backfill` cannot be combined
with `--snapshot`, `--reset-slot`, `--temporary`, or `--start-lsn`. Config
equivalent: `backfill = ["public.orders:id > 1000"]` under
`[connections.<name>.replicate]`.

For a subset large enough that restarting hurts, add
`--backfill-state <path>` (env `PGX_BACKFILL_STATE`, config
`backfill_state`): rows then copy in primary-key order and the last
delivered key per table is recorded in that JSON file at chunk
boundaries — only past rows whose sink delivery succeeded and whose
Postgres-applier chunk committed, so a crash re-sends at most one chunk
(deduplicated downstream). Re-running the same command resumes after
the cursor; per-chunk progress logs rows done/total with an ETA. Tables
must publish their primary key. The state file is deleted when the
backfill completes; delete it manually to restart from the beginning,
and do not change the `--backfill` / `--where` rules between resume
runs (a changed WHERE is rejected rather than mixed). Without
`--backfill-state`, an interrupted backfill restarts from the beginning
(safe under dedupe, wasteful on very large subsets).

While running, pgx polls slot health every 60s
(`--slot-health-interval-secs`, `0` disables) and logs
`confirmed_flush_lsn` / `restart_lsn` / retained WAL / lag.
`--max-retained-wal-bytes` sets an alert ceiling; `--slot-auto-drop`
additionally drops the slot over the ceiling when it is inactive (default:
alert only). A slot whose WAL is already lost (`wal_status=lost`) is a fatal
startup error instead of silently skipping changes.

Schema changes mid-stream are detected from `Relation` messages: every
`insert`/`update`/`delete` event carries a `schema_version` content hash,
and `--emit-schema` relation events include a `changes` list (column
added/removed/type-changed; a rename appears as remove + add). pgx does
not replicate DDL itself (unlike pgstream): it reports the change so
downstream consumers can react, and keeps streaming rows under the new
schema. Applying DDL to a target database is the consumer's job — pair
`--emit-schema` with a shell/webhook handler if you need it.

Full semantics and trade-offs: [docs/replication-snapshot-health-schema.md](docs/replication-snapshot-health-schema.md).

### Downstream: shell

```bash
pgx -U $DATABASE_URL replicate \
  --slot pgx_slot \
  --publication my_pub \
  shell \
  --command 'echo "[$PGX_OP] $PGX_SCHEMA.$PGX_TABLE new=$PGX_NEW"'
```

**Environment variables available in the shell command:**

| Variable      | Description                                                             |
| ------------- | ----------------------------------------------------------------------- |
| `PGX_OP`      | `insert`, `update`, `delete`, `truncate`, `begin`, `commit`, `relation` |
| `PGX_SCHEMA`  | Schema name (DML events)                                                |
| `PGX_TABLE`   | Table name (DML events)                                                 |
| `PGX_LSN`     | Server WAL end at delivery (progress only; not a dedupe key)            |
| `PGX_EVENT_ID` | Stable idempotency key (DML / TRUNCATE), same across redelivery        |
| `PGX_XID`     | Transaction ID (BEGIN events, requires `--emit-txn-boundaries`)         |
| `PGX_NEW`     | JSON of new row values (INSERT / UPDATE)                                |
| `PGX_OLD`     | JSON of old row values (UPDATE / DELETE)                                |
| `PGX_PAYLOAD` | Full event JSON                                                         |

Each attempt is time-bounded (30 s, same as webhook/Elasticsearch):
a command that hangs is killed and fails as an ordinary retryable
error (eventually dead-lettering) instead of wedging the stream with
the slot held. Only the direct `sh -c` child is killed; grandchildren
it spawned may outlive the attempt. A command that legitimately needs
longer than 30 s will see redeliveries — dedupe on `PGX_EVENT_ID`.

### Downstream: webhook

```bash
pgx -U $DATABASE_URL replicate \
  --slot pgx_slot \
  --publication my_pub \
  --op insert --op update \
  webhook \
  --url https://example.com/hooks/wal \
  --header "Authorization=Bearer mytoken"
```

The full event JSON is POSTed as the body with `Content-Type: application/json`
and an `Idempotency-Key: <event_id>` header (unless you set that header
yourself), so the receiver can dedupe redeliveries. Each attempt is
time-bounded (30 s, same as the Elasticsearch client): an endpoint that
accepts the connection and never answers fails as an ordinary retryable
error and eventually dead-letters, instead of wedging the stream with
the slot held. A receiver that legitimately needs longer than 30 s to
answer will see redeliveries — dedupe on `Idempotency-Key`.

### Downstream: RabbitMQ

```bash
pgx -U $DATABASE_URL replicate \
  --slot pgx_slot \
  --publication my_pub \
  rabbitmq \
  --amqp-url amqp://guest:guest@localhost:5672/%2F \
  --exchange wal-events \
  --routing-key pgx.wal
```

AMQP headers `pgx-op`, `pgx-schema`, `pgx-table`, `pgx-lsn`, `pgx-event-id`
are injected automatically, and the AMQP `message_id` property is set to the
event's `event_id` (stable across redelivery, unlike a random UUID).
Publishes use publisher confirms with the `mandatory` flag and persistent
delivery mode: pgx only advances the slot after the broker confirms the
message was routed to a queue, so **a queue must be bound to the exchange
with a matching routing key** — otherwise every publish fails loudly
(retry/DLQ) instead of being silently discarded by the broker.

### Downstream: Kafka

```bash
pgx -U $DATABASE_URL replicate \
  --slot pgx_slot \
  --publication my_pub \
  kafka \
  --brokers localhost:9092 \
  --topic pgx-wal
```

The Kafka message key is set to the table name so events naturally partition
by table; the stable per-change `event_id` rides in the `pgx-event-id`
header. The producer is idempotent (`enable.idempotence=true`, `acks=all`,
`delivery.timeout.ms=120000`), so retries inside one producer session —
e.g. after a lost ack or a broker restart — do not append duplicates.
Idempotence is scoped to the producer session, though: a change redelivered
after pgx itself restarts is a new send and appends again, so dedupe on the
header (`consume --idempotent`) for effectively-once processing. Note the
120s delivery budget: with the broker unreachable, a send errors only after
up to 120s of internal retries (the slot lags meanwhile; nothing is lost).

Secured brokers (managed Kafka is SASL_SSL-only) are reached through
`PGX_KAFKA_PROPERTIES`: semicolon-separated librdkafka `key=value` pairs
applied to both producer and consumer, e.g.
`security.protocol=SASL_SSL;sasl.mechanisms=PLAIN;sasl.username=…;sasl.password=…`
or `security.protocol=SSL;ssl.ca.location=/path/ca.pem` for a private CA.
Values may contain `=` but not `;`. Properties pgx owns for its delivery
guarantee (`enable.idempotence`, `acks`, `delivery.timeout.ms`,
`bootstrap.servers`, consumer commit settings, …) are rejected loudly
instead of being overridden, and unknown property names fail at client
creation rather than silently downgrading to plaintext. The `kafka`
feature builds librdkafka with OpenSSL support (`ssl`); SASL PLAIN/SCRAM
are built into librdkafka, GSSAPI/Kerberos is not compiled in.

### Downstream: NATS JetStream

```bash
pgx -U $DATABASE_URL replicate \
  --slot pgx_slot \
  --publication my_pub \
  nats \
  --nats-url nats://localhost:4222 \
  --nats-subject pgx.wal \
  --nats-stream pgx-events \
  --nats-create-stream
```

Each event is published to the subject and awaited until the server confirms
persistence. NATS headers `pgx-op`, `pgx-schema`, `pgx-table`, `pgx-lsn`,
`pgx-event-id` are injected automatically, plus `Nats-Msg-Id: <event_id>` so
JetStream's duplicate window can drop redeliveries. `--nats-create-stream` provisions the JetStream stream
if missing; the subject must be captured by a stream for persistence.

### Downstream: Parquet

```bash
pgx -U $DATABASE_URL replicate \
  --slot pgx_slot \
  --publication my_pub \
  parquet \
  --output-dir ./wal_archive \
  --max-rows 50000 \
  --compression zstd
```

Each table gets its own Hive-partitioned directory:
```
wal_archive/public/orders/year=2026/month=06/day=08/part-20260608120000-abc123.parquet
```

Every row has metadata columns (`_pgx_op`, `_pgx_lsn`, `_pgx_event_id`,
`_pgx_old`) plus all user columns as text. Files are append-only: a
redelivered change is written again, so dedupe on `_pgx_event_id` when
reading. Events batch in memory until `--max-rows` (default 100000 rows)
or `--flush-interval` (default 300 s, also flushed on a timer
while idle and on shutdown); the replication slot is not acked past
the last flushed batch, so a crash redelivers the unflushed tail
rather than losing it — slot lag therefore includes up to one batch
window by design.

---

### Filtering

```bash
# Only inserts and updates on the orders table
pgx -U $DATABASE_URL replicate \
  --slot pgx_slot --publication my_pub \
  --table public.orders \
  --op insert --op update \
  stdout --pretty

# Also emit BEGIN / COMMIT transaction boundaries
pgx -U $DATABASE_URL replicate \
  --slot pgx_slot --publication my_pub \
  --emit-txn-boundaries \
  stdout --pretty

# Also emit RELATION (schema) events
pgx -U $DATABASE_URL replicate \
  --slot pgx_slot --publication my_pub \
  --emit-schema \
  stdout --pretty
```

Row-level filtering and column transforms apply to both the live stream and
`--snapshot` rows, before any sink sees the event:

```bash
pgx -U $DATABASE_URL replicate --publication my_pub \
  --where "public.orders:status = 'active' AND amount > 100" \
  --drop-cols "public.orders:internal_note" \
  --rename "public.orders:customer_name=name" \
  --mask-cols "public.users:email,ssn=redact" \
  stdout
```

- `--where "[schema.table:]expr"` (repeatable): `= != <> > < >= <=`,
  `IS [NOT] NULL` (or PG's postfix `ISNULL`/`NOTNULL`),
  `IS [NOT] TRUE/FALSE/UNKNOWN`,
  `IS [NOT] DISTINCT FROM value` (null-safe (in)equality, never
  unknown), a bare boolean column (`active`, `NOT active`; NULL never
  matches either way), `[NOT] IN (value, …)`,
  `[NOT] BETWEEN [SYMMETRIC | ASYMMETRIC] value AND value`
  (inclusive bounds; `SYMMETRIC` swaps the bounds into order, as in
  PostgreSQL),
  `[NOT] LIKE/ILIKE 'pattern' [ESCAPE 'c']` (PostgreSQL pattern
  semantics: `%` any run, `_` one character, default escape `\`,
  `ESCAPE ''` disables; the left-hand side may be any text value,
  e.g. `first || ' ' || last LIKE 'Ada %'` or
  `COALESCE(nickname, name) LIKE 'A%'`, while an arithmetic
  left-hand side is a parse error, as it is a type error in
  PostgreSQL), `NOT`/`AND`/`OR` (SQL
  precedence), parentheses. Either side of a comparison
  (including `BETWEEN` bounds, `IN` elements, and `DISTINCT FROM`)
  may be another column of the same row (`updated_at > created_at`)
  or an exact-decimal arithmetic expression over numeric literals
  and columns (`qty * price > 100`, `total > qty * price`,
  `a > b + 1`; `+`/`-`/`*`/`/`/`%`/`^`, unary sign, parentheses;
  `/` is PostgreSQL numeric division (`5 / 2 = 2.5`; use
  `DIV(a, b)` for the truncating integer quotient), `%`
  is `MOD`, and `^` is `POWER` (binding tighter than
  `*`/`/`/`%` and left-associative, as in PostgreSQL). A quotient that does not terminate in decimal
  (`1 / 3`) or a zero divisor is unknown rather than
  PostgreSQL numeric's rounded result or error).
  A NULL/missing/non-numeric arithmetic operand makes the
  comparison unknown (`(a + b) IS NULL` tests for it). Either side
  may also be a string concatenation (`first || ' ' || last =
  'Ada Lovelace'`; `||` binds looser than arithmetic, a NULL
  operand makes the whole concatenation NULL, arithmetic results
  render in normalized decimal form).
  Either side may also be a `CASE` expression, searched
  (`CASE WHEN amount > 100 THEN 'big' ELSE 'small' END`) or simple
  (`CASE status WHEN 'a' THEN 1 ELSE 0 END`); the first true `WHEN`
  wins, an unknown `WHEN` is skipped, and no match without `ELSE`
  is NULL. A bare boolean `CASE` works as a predicate.
  Either side may also be `COALESCE(value, …)` (first non-NULL
  argument, NULL when all are) or `NULLIF(value, value)` (NULL
  when the two are equal, else the first), as in PostgreSQL.
  Either side may also be a text function `LOWER(value)`,
  `UPPER(value)`, `INITCAP(value)` (first character of each
  alphanumeric word upper case, the rest lower case, as in
  PostgreSQL), `REVERSE(value)` (characters in reverse
  order), `TRIM(value[, chars])` / `BTRIM(value[, chars])` /
  `LTRIM(value[, chars])` / `RTRIM(value[, chars])` (the
  longest run of `chars` characters removed from both/one
  end; spaces only when `chars` is omitted, as in
  PostgreSQL),
  or `LENGTH(value)` (character count, compared numerically),
  or `ASCII(value)` (code point of the first character, 0 for
  the empty string, compared numerically), or
  `OCTET_LENGTH(value)` (byte count, unlike `LENGTH`'s
  character count, compared numerically), or
  `BIT_LENGTH(value)` (bit count, `OCTET_LENGTH` times
  eight, compared numerically), or `MD5(value)` (MD5 hash
  as 32 lower-case hex digits, as in PostgreSQL), or
  `UNISTR(value)` (Unicode escapes `\XXXX`, `\+XXXXXX`,
  `\uXXXX`, and `\UXXXXXXXX` evaluated, `\\` a literal
  backslash, as in PostgreSQL; an escape PostgreSQL rejects
  is unknown rather than its error), or
  `QUOTE_LITERAL(value)` (the value as a quoted SQL string
  literal, embedded single quotes doubled and an `E'…'`
  literal with doubled backslashes when the value contains
  a backslash, as in PostgreSQL), or
  `QUOTE_NULLABLE(value)` (as `QUOTE_LITERAL`, except a
  NULL value yields the unquoted string `NULL` instead of
  NULL, as in PostgreSQL), or
  `QUOTE_IDENT(value)` (the value as a SQL identifier,
  double-quoted only when necessary — not a plain
  lower-case identifier, or a keyword PostgreSQL would not
  accept bare, as in PostgreSQL), or
  `OVERLAY(value PLACING replacement FROM start [FOR
  count])` (`replacement` substituted for `count`
  characters at the 1-based `start`, default `count` the
  replacement length, a `start` past the end appending
  with no padding, as in PostgreSQL; a `start` below 1 or
  a negative `count` is unknown rather than PostgreSQL's
  error, and `start`/`count` follow the same
  integer-valued rule), or
  `FORMAT(format_string, arg, …)` (printf-style: `%s`
  renders the argument as text with NULL as the empty
  string, `%I` as a quoted identifier with NULL unknown
  rather than PostgreSQL's error, `%L` as a quoted literal
  with NULL as the unquoted string `NULL`, `%%` a literal
  `%`; positions `%2$s`, `-` left-justify, and numeric
  minimum width work as in PostgreSQL, while unsupported
  specifiers/flags, mixing positional with sequential, and
  too few or unused arguments are unknown rather than
  PostgreSQL's error or silent acceptance), or
  `CHR(code)`
  (the character with that code point, as in PostgreSQL;
  `code` follows the same integer-valued rule as a count,
  and a code PostgreSQL rejects — zero, negative, a
  surrogate, or past U+10FFFF — is unknown rather than
  PostgreSQL's error),
  or `LEFT(value, count)` / `RIGHT(value, count)` (first/last
  `count` characters; a negative count drops that many from
  the opposite end, as in PostgreSQL; the count is a numeric
  literal, column, or arithmetic expression and must be
  integer-valued — a fractional or out-of-range count is
  unknown rather than rounded through PostgreSQL's integer
  argument cast), or `SUBSTRING(value, start[, count])`
  (alias `SUBSTR`; 1-based, a start below 1 eats into the
  count as in PostgreSQL, a negative count is unknown
  rather than PostgreSQL's error, and start/count follow
  the same integer-valued rule), or
  `REPLACE(value, from, to)` (every non-overlapping
  occurrence replaced, an empty `from` leaves the value
  unchanged, as in PostgreSQL), or
  `TRANSLATE(value, from, to)` (each character in `from`
  replaced by the character at the same position in `to`,
  characters mapping past the end of `to` deleted, the
  first mapping winning for a repeated `from` character,
  as in PostgreSQL), or
  `SPLIT_PART(value, delimiter, n)` (the `n`-th field,
  1-based, negative counting from the right, out of range
  the empty string, an empty delimiter keeping the whole
  value as the single field, as in PostgreSQL; `n` follows
  the same integer-valued rule and zero is unknown rather
  than PostgreSQL's error), or
  `POSITION(substring IN value)` / `STRPOS(value, substring)`
  (the 1-based character position of the first occurrence,
  0 when absent, an empty substring at position 1, as in
  PostgreSQL; the result compares numerically, like
  `LENGTH`), or `REPEAT(value, count)` (the value repeated
  `count` times, zero or negative count the empty string,
  as in PostgreSQL; `count` follows the same
  integer-valued rule, and a result over 1 MiB is unknown
  rather than PostgreSQL's length-limit error), or
  `LPAD(value, length[, fill])` / `RPAD(value, length[,
  fill])` (padded with `fill`, default a space, repeated
  and cut to fit, to exactly `length` characters; a longer
  value is truncated on the right, a length of zero or
  less is the empty string, and an empty fill pads
  nothing, as in PostgreSQL; `length` follows the same
  integer-valued rule and the same 1 MiB cap), or
  `STARTS_WITH(value, prefix)` (boolean: whether the value
  begins with the prefix, an empty prefix always matching,
  as in PostgreSQL; usable bare as a predicate or compared
  with `true`/`false`; the operator form `value ^@ prefix`
  is the same test, binding tighter than `||` as in
  PostgreSQL), or `CONCAT(value, …)` /
  `CONCAT_WS(separator, value, …)` (arguments of any type
  rendered as text with NULL arguments ignored, unlike
  `||`; `CONCAT_WS` joins only the non-NULL values and a
  NULL separator makes the result NULL, as in PostgreSQL), or
  `GREATEST(value, …)` / `LEAST(value, …)` (the largest /
  smallest argument with NULL arguments ignored, NULL only
  when every argument is NULL, as in PostgreSQL; arguments
  compare by the same rules as a comparison — exact-decimal
  when both parse as numbers, PostgreSQL boolean and
  `NaN`/`Infinity` ordering, else text — rather than
  PostgreSQL's single common type, and an incomparable pair
  such as an arithmetic result against non-numeric text
  makes the result unknown);
  for the other functions a NULL argument makes the result NULL. Either side may also be
  `ABS(value)`, `CEIL(value)` (alias `CEILING`), `FLOOR(value)`,
  `ROUND(value[, scale])`, `TRUNC(value[, scale])`,
  `MOD(value, divisor)`, `DIV(value, divisor)`,
  `GCD(value, other)`, `LCM(value, other)`, `SIGN(value)`,
  `POWER(value, exponent)`, `FACTORIAL(value)`,
  `SQRT(value)`, or `CBRT(value)` over a
  numeric literal, column, or
  arithmetic expression (exact-decimal results, usable in further
  arithmetic; `CEIL`/`FLOOR` round toward +inf/-inf and `ROUND`
  is half away from zero and `TRUNC` toward zero at `scale`
  decimal places, negative scale acting left of the point, and
  `MOD` is the remainder with the dividend's sign,
  `DIV` the integer quotient truncated toward zero,
  `GCD`/`LCM` the greatest common divisor / least common
  multiple (non-negative, fractional operands exact), and
  `SIGN` is -1, 0, or 1, `POWER` is the exact power for an
  integer exponent (`POWER(0, 0)` is 1, a negative exponent is
  the exact reciprocal when it terminates in decimal), and
  `FACTORIAL` is the exact factorial of a non-negative integer
  (`FACTORIAL(0)` is 1), and
  `SQRT` is the exact square root when it terminates in
  decimal (`SQRT(6.25)` is 2.5), and
  `CBRT` the exact cube root likewise (`CBRT(15.625)` is
  2.5, `CBRT(-8)` is -2), as
  in PostgreSQL numeric);
  a NULL/missing/non-numeric operand (or a non-integer scale,
  a zero `MOD`/`DIV` divisor, or a fractional `POWER` exponent,
  zero to a negative `POWER`, or a `POWER` reciprocal that does
  not terminate in decimal such as `POWER(3, -1)` — PostgreSQL
  rounds those, the filter treats them as unknown rather than
  compare against a rounded value, or a negative or fractional
  `FACTORIAL` operand — PostgreSQL errors on negative and its
  bigint argument would round a fraction, or a negative or
  irrational `SQRT` such as `SQRT(2)`, or an irrational
  `CBRT` such as `CBRT(2)` — PostgreSQL rounds
  those) is unknown.
  SQL three-valued logic: a
  comparison against NULL (or a missing/unchanged column) never matches.
  Numeric comparison when both sides parse as numbers, else string
  (numeric literals accept PostgreSQL underscore grouping, `1_000`,
  and non-decimal integer forms, `0xFFFF`/`0o755`/`0b1001`);
  `true`/`false` literals match PostgreSQL boolean columns (whose text
  form is `t`/`f`).
- `--drop-cols "[schema.table:]col,..."` (repeatable): remove columns.
- `--rename "[schema.table:]old=new,..."` (repeatable): rename columns
  (swaps like `a=b,b=a` are safe).
- `--mask-cols "[schema.table:]col[=hash|redact],..."` (repeatable):
  anonymize values. `hash` (default) is deterministic SHA-256 hex — equal
  values stay equal, so downstream joins on the column keep working;
  `redact` replaces with `***`. NULL stays NULL. Note `hash` is unsalted:
  low-entropy values (SSNs, phone numbers) are dictionary-attackable —
  use `redact` or `--drop-cols` for those.

Order is mask → drop → rename, and masks/renames refer to original column
names. `--where` also sees original names and values (it runs before
transforms), so filtering on a rename's target name is rejected at
startup rather than silently never matching. The same rules can live in config (`filters`, `drop_cols`, `rename`,
`mask_cols` in the connection's `[connections.<name>.replicate]` config); config rules apply first, CLI rules add
to them. There is no scripting/transform language by design — shell and
webhook sinks are the extension points for anything richer. Cost is small
(measured 2026-12-23, release build, 6-column row, 200k events:
`--where` ≈ 0.56 µs/event, drop+rename+hash-mask ≈ 0.68 µs/event;
reproduce with `cargo test --release -- --ignored --nocapture
filter_transform_perf`).

### Slot management

| Flag                 | Description                                                       |
| -------------------- | ----------------------------------------------------------------- |
| `--slot <name>`      | Slot name (default: `pgx_slot`). Created automatically if absent. |
| `--reset-slot`       | Drop and recreate the slot. **Loses acknowledged progress.**      |
| `--temporary`        | Create a temporary slot — dropped when the session ends.          |
| `--start-lsn <A/BB>` | Resume from a specific WAL position.                              |

### Reconnection & retry

When the PostgreSQL connection or replication stream breaks (server restart,
network flap, etc.), `pgx` automatically reconnects with exponential backoff.
A blackholed connection (partition or dead host, no FIN) is detected too:
idle status updates request a reply, and 60 s of silence after asking
declares the peer dead and triggers the same reconnect instead of holding
the slot while lag grows silently:

| Flag                           | Description                                                     | Default |
| ------------------------------ | --------------------------------------------------------------- | ------- |
| `--max-reconnect-attempts <N>` | Max consecutive failures before giving up. `0` = retry forever. | `0`     |
| `--reconnect-base-ms <N>`      | Initial backoff delay in milliseconds (doubles each attempt).   | `1000`  |
| `--reconnect-max-ms <N>`       | Cap on the backoff delay.                                       | `60000` |

The backoff for attempt _n_ is `base × 2ⁿ⁻¹` with ±20% jitter, capped at
`reconnect_max_ms`. The streaming position resumes from the last confirmed
LSN, so committed events are not lost — but events delivered without their
acknowledgement reaching PostgreSQL are redelivered (at-least-once). Dedupe
on `event_id`; see [Delivery semantics](#delivery-semantics-at-least-once--event_id).

These settings can also be configured per-connection in `~/.pgx/config.toml`:

```toml
[connections.myconn.replicate]
max_reconnect_attempts = 20
reconnect_base_ms = 500
reconnect_max_ms = 30000
```

### Graceful shutdown

`SIGINT` (Ctrl-C) and `SIGTERM` (container/systemd stop) shut `replicate`,
`listen`, and `consume` down cooperatively, in whichever phase they arrive:

- **Streaming**: the in-flight delivery finishes (including its bounded
  retries), the sink is flushed, and the process exits `0`. The slot
  resumes from the last confirmed LSN; anything delivered but not yet
  acknowledged is redelivered under the same `event_id`.
- **Initial snapshot copy**: the copy stops, the just-created slot is
  dropped, and the process exits `0` — a plain rerun with `--snapshot`
  redoes the initial sync instead of streaming past a partial copy.
  Rows already delivered are re-sent under the same `event_id`s.
- **Partial backfill**: the copy stops with the slot untouched. With
  `--backfill-state` the cursor still points at the last fully delivered
  chunk, so a rerun resumes; without it, a rerun re-sends the subset
  under the same `event_id`s.
- **Reconnect backoff**: the wait is cut short and the process exits `0`.

One caveat: shutdown is only observed between deliveries, so a single
slow send bounds the stop latency — e.g. a Kafka send against a dead
broker can take up to its 120 s delivery timeout. Size your container
stop grace period accordingly.

### Running under systemd

[docs/pgx.service](docs/pgx.service) is a template unit (dedicated
user, secrets in a `0600` env file, DLQ in the state directory,
loopback metrics, `TimeoutStopSec` sized for the slow-send caveat
above, sandboxing on by default) with a walkthrough in
[docs/systemd.md](docs/systemd.md). No other service is needed:
progress lives in the replication slot, failed events in the DLQ
file.

### Backpressure

Buffers are bounded and blocking by default: when a sink is slower than
the WAL stream, `--buffer-events` (default 8192 events, env
`PGX_BUFFER_EVENTS`, config `buffer_events`) fills, the streaming worker
blocks, and slot lag grows — events are not dropped and memory does not
grow without bound. A fixed 64 MiB byte budget on queued payload applies
as well, so large rows cannot fill all 8192 slots. Per-path bounds
(`listen` channel behavior,
`consume` RabbitMQ prefetch default 100, sink batch limits) and the
caveats are inventoried in [docs/backpressure.md](docs/backpressure.md).

### Metrics & health probes

`--metrics-addr 127.0.0.1:9464` (or `PGX_METRICS_ADDR`, or
`metrics_addr` in the connection's `[connections.<name>.replicate]` config)
serves a small ops endpoint — hand-rolled HTTP, no extra dependency, and
nothing is bound when the flag is unset. At most 32 connections are
served concurrently; excess connections get an immediate `503` rather
than another task, so idle/slow peers cannot grow tasks or sockets
without bound:

| Endpoint   | Meaning                                                                 |
| ---------- | ----------------------------------------------------------------------- |
| `/metrics` | Prometheus text exposition (see below)                                  |
| `/healthz` | Liveness: `200` while the process is up                                 |
| `/readyz`  | Readiness: `200` only while a replication session is streaming; `503` during startup, snapshot copy, and reconnect waits |

```bash
pgx -U $DATABASE_URL replicate --publication my_pub \
  --metrics-addr 127.0.0.1:9464 webhook --url https://hooks.example.com/orders
curl -s localhost:9464/metrics
```

Exported series: `pgx_events_delivered_total` (snapshot rows included),
`pgx_delivery_failures_total` (failed after all retries; the stream stops
without acking, so the event is redelivered), `pgx_dlq_written_total`
(this process's writes), `pgx_dlq_depth` (live records waiting for
replay, across all writers — the file is re-scanned only when it
changes), `pgx_dlq_corrupt_lines`, `pgx_dlq_oldest_age_seconds`
(absent when the DLQ is empty; all three absent with `--disable-dlq`),
`pgx_applier_divergences_total{kind}` (Postgres sink only:
`skipped_event` / `zero_row_update` — events that did not land on the
target; any increase means the target diverged and needs re-sync or
backfill), `pgx_sessions_started_total` (1 + reconnects), `pgx_ready`,
`pgx_uptime_seconds`, and — from the slot health monitor, so they appear
once it has polled and are absent with `--slot-health-interval-secs 0` —
`pgx_slot_active`, `pgx_slot_lag_bytes`, `pgx_slot_retained_wal_bytes`.

A starter Grafana dashboard is in
[docs/grafana-dashboard.json](docs/grafana-dashboard.json) (import it and
point it at the Prometheus datasource scraping `/metrics`). Starter
Prometheus alert rules are in
[docs/prometheus-alerts.yml](docs/prometheus-alerts.yml) (not-ready,
slot inactive/lag/retained-WAL, delivery failures by class, applier
divergence, DLQ
depth/age/corruption, reconnect churn) — thresholds are starting
points to tune to your disk budget and replay SLA, not guarantees.

Delivery failures are classified for alert routing —
`pgx_delivery_failures_by_class_total{class="..."}` in metrics, an
`error_class` field in structured logs (`--log-json`), and `error_class`
metadata on DLQ records:

| Class           | Meaning                                             | Response                  |
| --------------- | --------------------------------------------------- | ------------------------- |
| `retryable`     | Transient: connection loss, timeout, HTTP 429/5xx, PG serialization/deadlock | Redelivery handles it; alert only if it persists |
| `non_retryable` | The event itself is rejected: HTTP 400/404/409/422, ES mapping errors, row constraint/type errors | Fix or skip the event; retrying the same bytes will not help |
| `operator`      | Credentials/permissions/config wrong: HTTP 401/403, auth failure, missing publication/table | Page a human; nothing recovers until something changes |

Classification is advisory (it labels logs/metrics/DLQ records; retry
behavior is unchanged) and conservative: unrecognized errors are
`retryable`, so redelivery is never given up on a guess. Alert on
`increase(pgx_delivery_failures_by_class_total{class="operator"}[5m]) > 0`
immediately.

---

### Understanding column values in old rows

PostgreSQL's WAL contains three distinct states for each column in old-row tuples.
`pgx` represents them precisely:

| JSON value             | Meaning                                   |
| ---------------------- | ----------------------------------------- |
| `"alice"`              | The actual SQL value                      |
| `null`                 | The column is SQL NULL                    |
| `{"$unchanged": true}` | Column not sent by the server (see below) |

The `{"$unchanged": true}` marker appears because under the default `REPLICA IDENTITY DEFAULT`,
PostgreSQL only includes the primary key column(s) in old-row tuples. All other
columns receive the `'u'` (unchanged/not-sent) tag in the WAL.

**To get full old-row values**, run once per table:

```sql
ALTER TABLE public.orders REPLICA IDENTITY FULL;
```

With `REPLICA IDENTITY FULL`, every column in the old tuple is sent with its actual
value, and `{"$unchanged": true}` will never appear.

**What you see per operation:**

| Operation    | `REPLICA IDENTITY DEFAULT`                              | `REPLICA IDENTITY FULL`      |
| ------------ | ------------------------------------------------------- | ---------------------------- |
| INSERT `old` | absent                                                  | absent (there is no old row) |
| UPDATE `old` | `null` when no key col changed; key cols only otherwise | all columns                  |
| DELETE `old` | key cols only; rest are `{"$unchanged": true}`          | all columns                  |

A table with **no primary key and no replica identity** sends no old tuple at
all: UPDATE events carry `"old": null` and DELETE events carry `"old": {}`
(the row cannot be identified). Set `REPLICA IDENTITY FULL` on such tables if
consumers need to know which row was deleted.

---

### Event JSON schema reference

```jsonc
// INSERT — all new columns always present
{ "op": "insert", "event_id": "0/1A2B3C#0", "rel_id": 16391, "schema": "public", "table": "orders",
  "new": { "id": "42", "status": "pending", "total": "99.95" } }

// UPDATE — old is null when no replica-identity column changed
{ "op": "update", "event_id": "0/1A2B40#0", "rel_id": 16391, "schema": "public", "table": "orders",
  "old": null,
  "new": { "id": "42", "status": "shipped", "total": "99.95" } }

// UPDATE with REPLICA IDENTITY FULL — full before image
{ "op": "update", "event_id": "0/1A2B40#0", "rel_id": 16391, "schema": "public", "table": "orders",
  "old": { "id": "42", "status": "pending", "total": "99.95" },
  "new": { "id": "42", "status": "shipped", "total": "99.95" } }

// DELETE — non-key columns are {"$unchanged": true} under DEFAULT identity
{ "op": "delete", "event_id": "0/1A2B68#0", "rel_id": 16391, "schema": "public", "table": "orders",
  "old": { "id": "42", "status": {"$unchanged": true}, "total": {"$unchanged": true} } }

// DELETE with REPLICA IDENTITY FULL — full before image
{ "op": "delete", "event_id": "0/1A2B68#0", "rel_id": 16391, "schema": "public", "table": "orders",
  "old": { "id": "42", "status": "shipped", "total": "99.95" } }

// TRUNCATE
{ "op": "truncate", "event_id": "0/1A2B90#0", "rel_ids": [16391], "tables": ["public.orders"],
  "cascade": false, "restart_seqs": false }

// BEGIN (requires --emit-txn-boundaries)
{ "op": "begin", "lsn": "0/1A2B3C", "commit_time": 759638400000000, "xid": 742 }

// COMMIT (requires --emit-txn-boundaries)
{ "op": "commit", "lsn": "0/1A2B40", "end_lsn": "0/1A2B68", "commit_time": 759638400000000 }
```

---

## listen — PostgreSQL NOTIFY → Downstream

Subscribe to one or more NOTIFY channels and forward every notification to a
downstream sink. Unlike `replicate`, this requires the application to call
`pg_notify()` explicitly.

> **Delivery:** at-most-once at the NOTIFY layer — PostgreSQL does not
> redeliver. Sink failures are retried with backoff and then persisted to the
> dead-letter queue (see [Dead-letter queue](#dead-letter-queue-dlq--replay)),
> so a downstream outage no longer silently loses events; but a crash between
> receiving a NOTIFY and dead-lettering it can still lose that event. Use
> `replicate` for at-least-once delivery via WAL slots. A silently dead
> connection (blackholed peer) is detected by a bounded ping every 30 s
> and reconnected within ~40 s; notifications sent in that window are lost.

### Two forwarding modes

| Mode       | Description                                                                        |
| ---------- | ---------------------------------------------------------------------------------- |
| `simple`   | Pass the raw NOTIFY payload as the message body                                    |
| `contract` | Parse the payload as a structured `ContractMessage` and use embedded routing hints |

### Configuration

| Flag                       | Description                                                     | Default        |
| -------------------------- | --------------------------------------------------------------- | -------------- |
| `-C`, `--channel`          | NOTIFY channel(s) to subscribe to (repeatable)                  | —              |
| `--channel-full-behavior`  | What to do when the channel buffer is full: `block`, `drop_oldest`, `grow` | `drop_oldest` |

The same `channel_full_behavior` option can be set in the config file under
`[connections.<name>.listen]`:

```toml
[connections.local.listen]
channels = ["orders"]
channel_full_behavior = "block"
```

| Behavior      | Description                                                              |
| ------------- | ------------------------------------------------------------------------ |
| `block`       | Block the NOTIFY listener until the downstream catches up. Backpressure propagates to PostgreSQL. |
| `drop_oldest` | Drop the incoming notification when the buffer is full (historical name). Never blocks; drops are counted, logged, and dead-lettered when the DLQ is enabled. |
| `grow`        | Use a large bounded buffer (100,000). Beyond that, drops are counted, logged, and dead-lettered like `drop_oldest`. |

The default stays `drop_oldest` for compatibility: switching the default to
`block` would stall the PostgreSQL connection (and every channel on it)
behind one slow sink. With the DLQ enabled by default, dropped notifications
are persisted for replay instead of vanishing, which removes most of the
downside; choose `block` explicitly when ordering/backpressure matters more
than isolation.

### Downstream: RabbitMQ

```bash
# Simple mode — fixed exchange + routing key
pgx -U $DATABASE_URL listen \
  -C orders \
  rabbitmq \
  --amqp-url amqp://guest:guest@localhost:5672/%2F \
  --exchange events \
  --routing-key order.notify \
  --mode simple

# Contract mode — exchange/routing-key/headers driven by the payload
pgx -U $DATABASE_URL listen \
  -C orders -C inventory \
  rabbitmq \
  --amqp-url amqp://guest:guest@localhost:5672/%2F \
  --exchange events \
  --routing-key default.notify \
  --mode contract
```

**Contract payload example** (sent via `pg_notify('orders', '...')`):

```json
{
  "meta": {
    "routing": {
      "rabbitmq_exchange": "orders",
      "rabbitmq_routing_key": "order.created",
      "rabbitmq_headers": { "x-priority": "1", "x-tenant": "acme" }
    },
    "schema_version": "1",
    "event_type": "order.created"
  },
  "data": { "order_id": 42, "customer": "Alice", "total": 99.95 }
}
```

### Downstream: Kafka

```bash
pgx -U $DATABASE_URL listen \
  -C orders \
  kafka \
  --brokers localhost:9092 \
  --topic pgx-notify \
  --mode simple
```

### Downstream: NATS JetStream

```bash
# Simple mode — fixed subject
pgx -U $DATABASE_URL listen \
  -C orders \
  nats \
  --nats-url nats://localhost:4222 \
  --nats-subject pgx.notify \
  --nats-stream pgx-events \
  --nats-create-stream \
  --mode simple

# Contract mode — `meta.routing.nats_subject` overrides the destination
# per-message; x-event-type / x-pg-channel / x-schema-version headers are set.
pgx -U $DATABASE_URL listen \
  -C orders \
  nats \
  --nats-subject events.default \
  --mode contract
```

### Downstream: Webhook

```bash
pgx -U $DATABASE_URL listen \
  -C alerts \
  webhook \
  --url https://example.com/hooks/alerts \
  --header "Authorization=Bearer mytoken" \
  --mode simple
```

### Downstream: Shell

```bash
pgx -U $DATABASE_URL listen \
  -C deployments \
  shell \
  --command 'echo "[$PGX_CHANNEL] $PGX_PAYLOAD" >> /var/log/pg_notify.log' \
  --mode simple
```

In contract mode:

| Variable             | Source                                |
| -------------------- | ------------------------------------- |
| `PGX_CHANNEL`        | NOTIFY channel name                   |
| `PGX_PID`            | Sending backend PID                   |
| `PGX_PAYLOAD`        | Business data JSON (the `data` field) |
| `PGX_EVENT_TYPE`     | `meta.event_type`                     |
| `PGX_SCHEMA_VERSION` | `meta.schema_version`                 |
| _custom_             | Any keys in `meta.routing.shell_env`  |

---

## consume — Message Broker → GraphQL → Sink

Consume messages from a broker (RabbitMQ, Kafka, NATS), compose them through GraphQL
with batched SQL resolvers, and forward the result to a sink. This enables a
CDC → enrichment → indexed document pipeline.

### Sources

```bash
# RabbitMQ
pgx -U $DATABASE_URL consume \
  --source rabbitmq \
  --amqp-url amqp://guest:guest@localhost:5672/%2F \
  --queue pgx-events \
  --sink stdout

# Kafka
pgx -U $DATABASE_URL consume \
  --source kafka \
  --brokers localhost:9092 \
  --topic pgx-events \
  --group-id pgx \
  --sink stdout

# NATS JetStream (durable pull consumer)
pgx -U $DATABASE_URL consume \
  --source nats \
  --nats-url nats://localhost:4222 \
  --nats-stream pgx-events \
  --nats-consumer pgx-consume \
  --sink stdout
```

> **NATS:** targets JetStream (not core NATS pub/sub — no persistence or acks
> there). The stream and durable consumer must already exist unless
> `--nats-create-stream` is passed; a durable `--nats-consumer` name reuses the
> server-side cursor across restarts. `nack(requeue=true)` sends an immediate
> Nak; retry backoff is governed by the consumer's `ack_wait`/`max_deliver`
> config on the server.

### GraphQL Resolvers

Resolvers map GraphQL fields to batched SQL queries. Define them in the config
file under `[resolvers.<field_name>]`:

```toml
[resolvers.material]
sql = "SELECT mat_no, name, description FROM materials WHERE mat_no = ANY($1)"
param = "mat_no"
batch_by = "mat_no"
```

| Option    | Description                                                   |
| --------- | ------------------------------------------------------------- |
| `sql`     | SQL query. Use `$1` for the batched parameter array.          |
| `param`   | Column in the parent result to extract as the parameter.      |
| `batch_by`| Column in the SQL result to key the child result. **Required for optimal performance.** |

> **N+1 detection:** If a resolver is missing `batch_by`, a runtime warning is
> emitted (`WARN pgx::graphql::executor: resolver <field> has no batch_by —
> falling back to N+1 query pattern`). Always set `batch_by` to avoid
> per-parent-row queries.

A complete runnable setup (schema, queries, resolvers, compose stack)
lives in [examples/graphql](examples/graphql/README.md).

### Query modes

| Mode       | Description                                                                     |
| ---------- | ------------------------------------------------------------------------------- |
| `contract` | Query name derived from `meta.event_type` in the ContractMessage payload        |
| `simple`   | Fixed query name specified via `--query`                                        |

### Embedding stage

An optional stage between GraphQL composition and sink delivery: each composed
document is interpolated through a template, embedded via a vector model, and
the resulting vector is attached under an output field before the sinks run.
Pair it with the `elasticsearch` (`dense_vector`) or `postgres-vector` sink for
semantic search.

```bash
pgx -U $DATABASE_URL consume \
  --source rabbitmq \
  --queue pgx-events \
  --sink elasticsearch \
  --es-url http://localhost:9200 \
  --index materials \
  --embed-url http://localhost:11434 \
  --embed-model bge-m3 \
  --embed-template "{{name}}: {{description}}" \
  --embed-dim 1024
```

Templates interpolate document fields with `{{field}}`; a missing field renders
empty. The default template embeds the whole `content` field.

A built-in `toon()` function serializes values to TOON (Token-Oriented Object
Notation) — a compact, LLM-friendly format. Use `{{ toon(doc) }}` for the whole
document or `{{ toon(field) }}` for a sub-field:

```bash
--embed-template "Material {{name}}:\n{{ toon(sizes) }}"
--embed-template "{{ toon(doc) }}"
```

| Flag                   | Description                                        | Default      |
| ---------------------- | -------------------------------------------------- | ------------ |
| `--embed-url`          | Embedding API base URL (Ollama or OpenAI-style)    | — (enables the stage) |
| `--embed-api`          | API dialect: `ollama` or `openai`                  | `ollama`     |
| `--embed-model`        | Model name (e.g. `bge-m3`, `text-embedding-3-small`) | —         |
| `--embed-field`        | Document field the default template embeds         | `content`    |
| `--embed-template`     | `{{field}}` template for the text to embed         | `{{content}}`  |
| `--embed-output-field` | Field the embedding vector is attached under       | `embedding`  |
| `--embed-dim`          | Expected vector dimension (mismatches fail fast)   | unset        |

> **Troubleshooting — "embeddings is empty":** when the template renders empty
> text the sink stage fails fast with
> `embedding template '<tpl>' rendered empty text (0 chars)`. Fix the template
> or the field it references; a document with no embeddable text cannot be
> embedded.

### Sinks

#### stdout

Prints the composed GraphQL document as JSON to stdout.

```bash
pgx -U $DATABASE_URL consume \
  --source rabbitmq \
  --queue pgx-events \
  --sink stdout
```

#### elasticsearch

Indexes the composed document into Elasticsearch.

```bash
pgx -U $DATABASE_URL consume \
  --source rabbitmq \
  --queue pgx-events \
  --sink elasticsearch \
  --es-url http://localhost:9200 \
  --index materials \
  --id-field mat_no
```

> **Performance:** Concurrent documents coalesce into one bulk request, but
> delivery is ack-safe: a message is acked only after Elasticsearch confirms
> the bulk write containing it, and a failed bulk write nacks for redelivery
> instead of being requeued in memory. Sequential delivery therefore costs
> one bulk request per message; the idempotent `_id` absorbs redeliveries.

**Deletes:** when the source row is gone, GraphQL composition returns an
empty document. The `listen elasticsearch` sink then deletes the document
(id derived from `--id-field` in the NOTIFY payload); the `consume`
Elasticsearch sink deletes by message id when documents are keyed that way
(`--idempotent` without `--id-field`), and otherwise fails the message
loudly instead of silently leaving a stale document — with `--id-field`
set, the empty composition carries no id to delete by. The KV and
postgres-vector sinks have no delete path: a deleted source row leaves a
stale key/row (KV entries expire only via `--ttl`).

#### webhook

POSTs the composed document as JSON to an HTTP endpoint.

```bash
pgx -U $DATABASE_URL consume \
  --source rabbitmq \
  --queue pgx-events \
  --sink webhook \
  --webhook-url https://hooks.example.com/events
```

#### kv (Redis / Memcached)

Stores the composed document as a JSON value in a key-value store. The cache key
is derived from a field in the document.

```bash
# Redis
pgx -U $DATABASE_URL consume \
  --source rabbitmq \
  --queue pgx-events \
  --sink kv \
  --kv-url redis://localhost:6379 \
  --key-field mat_no \
  --key-prefix pgx: \
  --ttl 3600

# Memcached
pgx -U $DATABASE_URL consume \
  --source rabbitmq \
  --queue pgx-events \
  --sink kv \
  --kv-url memcached://localhost:11211 \
  --key-field id \
  --key-prefix session:
```

| Flag              | Description                                           | Default    |
| ----------------- | ----------------------------------------------------- | ---------- |
| `--kv-url`        | KV store URL (`redis://...` or `memcached://...`)     | `redis://localhost:6379` |
| `--key-field`     | Document field whose value becomes the cache key      | auto-generates UUID |
| `--key-prefix`    | String prepended to the cache key                     | `pgx:`    |
| `--ttl`           | Time-to-live in seconds (`0` = no expiry)             | `0`       |

The key is constructed as `{key_prefix}{value_of_key_field}`. If `key_field` is
not set or the field is missing, a random UUID is used as the suffix.
Connect and each write are bounded at 10 s; a failed or timed-out write
drops the connection, reconnects, and retries once (the write is an
idempotent SET of the same key/value; Redis TTL uses atomic `SET EX`),
so a hung or restarted KV server cannot wedge the consume loop.

#### postgres-vector (pgvector)

Upserts each composed document's embedding into a Postgres table of
`(id, embedding)` pairs via `INSERT ... ON CONFLICT (id) DO UPDATE`. Run it as a
second sink to keep a pgvector index alongside another store:

```bash
pgx -U $DATABASE_URL consume \
  --source rabbitmq \
  --queue pgx-events \
  --sink elasticsearch \
  --sink postgres-vector \
  --es-url http://localhost:9200 \
  --index materials \
  --embed-url http://localhost:11434 \
  --embed-model bge-m3 \
  --embed-dim 1024 \
  --idempotent
```

The table defaults to `chunk_embeddings` (override with `--vector-table`); it
needs `id` as its primary key and an `embedding vector(N)` column where `N`
matches `--embed-dim`. The row id comes from `--id-field`, else the message id
(idempotent mode).

> **FK dependency:** if `chunk_embeddings.id` is a foreign key to your documents
> table, the document row must exist before the embedding is upserted or the
> FK violation requeues forever (lenient mode). List `elasticsearch` before
> `postgres-vector` so the document lands first.

| Flag             | Description                              | Default            |
| ---------------- | ---------------------------------------- | ------------------ |
| `--vector-table` | pgvector table to upsert into            | `chunk_embeddings` |

#### graphql-mutate

Executes a configured SQL INSERT/UPDATE against a **second** Postgres database
("DB B"), projecting fields of the composed document into the statement's
positional parameters — the write-side counterpart of the read resolvers, which
compose from DB A. Define the mutation in `~/.pgx/config.toml`:

```toml
[mutations.upsert_material]
target_url = "postgres://user:pass@dbB:5432/warehouse"   # falls back to --mutate-target-url
sql = """
INSERT INTO materials_mirror (mat_no, name, description)
VALUES ($1, $2, $3)
ON CONFLICT (mat_no) DO UPDATE
SET name = EXCLUDED.name, description = EXCLUDED.description
"""
params = ["mat_no", "name", "description"]   # doc fields bound to $1, $2, … in order
```

For multi-table writes set `statements` (instead of `sql`) — the list runs in
**one transaction**, so DB B either reflects the whole document or nothing:

```toml
[mutations.sync_full]
target_url = "postgres://user:pass@dbB:5432/warehouse"
params = ["mat_no", "name", "spec", "sizes"]
statements = [
  "INSERT INTO materials_mirror (mat_no, name, description) VALUES ($1, $2, $3) ON CONFLICT (mat_no) DO UPDATE SET name = EXCLUDED.name",
  "DELETE FROM sizes WHERE mat_no = $1",
  "INSERT INTO sizes (mat_no, code, label) SELECT $1, e->>'code', e->>'label' FROM jsonb_array_elements($4::text::jsonb) AS e"
]
```

```bash
pgx -U $DATABASE_URL consume \
  --source rabbitmq \
  --queue pgx-events \
  --sink graphql-mutate \
  --mutation upsert_material \
  --mutate-target-url "postgres://user:pass@dbB:5432/warehouse"
```

Behavior and limits:

- **Separate target connection.** DB B gets its own dedicated connection built
  from the resolved URL; DB A stays read-only for composition. Mutations
  sharing the same `target_url` share one connection.
- **One mutation per message.** Each composed document runs exactly one
  execution (or one transaction); there is no cross-message (multi-row)
  batching.
- **Transactions (`sql` vs `statements`).** Set exactly one: `sql` is a single
  statement in autocommit; `statements = […]` wraps every message's writes in
  one explicit transaction — all commit or none do, so a mid-list failure
  leaves DB B untouched and redelivery starts clean. Each statement binds only
  the params it references (a DELETE keyed on `$1` alone works inside a larger
  param list).
- **Param binding.** Fields are looked up at the top level of the composed
  document. Strings, numbers, and booleans bind as their natural types;
  arrays/objects bind as their JSON serialization. Cast JSON params with the
  double form `$n::text::jsonb` (a bare `$n::jsonb` fails client-side for the
  same reason postgres-vector uses `$2::text::vector`); when the server cannot
  infer a parameter type, it is retried with the bound value's type. A missing
  field fails the message (`mutation '<name>' missing field '<field>' …`)
  rather than silently binding NULL.
- **Target outages are bounded.** Each statement round-trip carries a 40 s
  client-side deadline; a dead target connection (DB B restart, terminated
  backend, blackholed network) is reconnected in-process and the message
  retried once, instead of failing every later message until pgx restarts.
  SQL errors are not retried. A statement legitimately running longer than
  40 s fails and is redelivered — another reason to write upserts.
- **Errors are sink failures.** Constraint violations etc. follow the normal
  error policy (lenient → requeue, strict → abort). In `statements` mode a
  failure rolls back everything the message wrote so far before that policy
  applies.
- **Idempotency.** With `--idempotent` the session-level dedupe cache skips
  redelivered messages, but it is per-process — write statements as upserts
  (`ON CONFLICT`) plus a delete-before-insert for child rows, so a
  crash-window redelivery overwrites instead of failing or duplicating.

| Flag                  | Description                                        | Default |
| --------------------- | -------------------------------------------------- | ------- |
| `--mutation`          | Name of a `[mutations.<name>]` entry in config     | —       |
| `--mutate-target-url` | Target Postgres URL when the mutation has no `target_url` | — |

> **Fan-out ordering:** paired with other sinks via repeatable `--sink`, the
> "list dependency first" rule applies — e.g. list `elasticsearch` before
> `graphql-mutate` when DB B rows reference documents indexed into ES.

#### Fan-out (repeatable `--sink`)

`--sink` is repeatable. With more than one sink the composed document is
delivered to all of them in order; the first failure short-circuits the rest.

> **Warning:** `consume` prints a startup warning when it fans out to multiple
> sinks without `--idempotent` or `--id-field`. A redelivery after a later-sink
> failure then appends rather than overwrites (elasticsearch auto-generates its
> `_id`), duplicating records. Pass `--idempotent` (or an explicit `--id-field`)
> so redelivery upserts instead of append.

#### Idempotent mode

By default delivery is at-least-once: RabbitMQ redelivers unacked messages on
crash or requeue, and Kafka redelivers any message whose offset was not
committed before a crash. Redelivered messages are processed again, which can
duplicate documents in the sink. Pass `--idempotent` (or set `idempotent = true`
under `[connections.<name>.consume]`) to make redelivery harmless:

```bash
pgx -U $DATABASE_URL consume \
  --source rabbitmq \
  --queue pgx-events \
  --sink elasticsearch \
  --es-url http://localhost:9200 \
  --idempotent
```

In idempotent mode `consume`:

- **Dedupes in-process redeliveries.** A recently seen message is acked and
  skipped before GraphQL composition. Message ids are remembered for
  `--dedup-ttl <secs>` (default 900). The cache is in-memory and per-process.
- **Derives stable sink keys from the message id.** When no explicit `--id-field`
  (Elasticsearch) or `--key-field` (KV) is configured, the sink key falls back
  to the message id instead of a random UUID — so ES and KV overwrite the same
  document/key on redelivery even across restarts. Explicit key fields still
  win when set.
- **Webhook POSTs carry an `Idempotency-Key: <message-id>` header.**

Message identity is stable across redelivery: Kafka records use the
`pgx-event-id` header when present (set by `replicate kafka`, whose record
key is just the table name), else the record key, else `partition:offset` —
note a record key that identifies an entity rather than an event will
dedupe distinct events for that entity within the TTL. RabbitMQ messages
use the AMQP `message_id` property (set automatically when publishing via
`listen`, and to the stable `event_id` by `replicate rabbitmq`). NATS
messages use the `Nats-Msg-Id` header, else the JetStream stream sequence. When RabbitMQ's property is
absent the message has no stable identity, so it is not deduped and the
non-idempotent key fallbacks apply (random UUID for KV, no `_id` for
Elasticsearch, no `Idempotency-Key` header for webhook).

| Flag           | Description                                            | Default |
| -------------- | ------------------------------------------------------ | ------- |
| `--idempotent` | Dedupe redelivered messages and derive stable sink keys | off     |
| `--dedup-ttl`  | How long (seconds) to remember seen message ids        | `900`   |

---

---

## Dead-letter queue (DLQ) + replay

When sink delivery fails, `listen`, `consume`, and `replicate` first retry
with exponential backoff + jitter (default 3 retries, 500 ms base doubling to
a 30 s cap; some sinks such as webhook also retry internally, so total
attempts can be higher). An event that still fails is written to a
dead-letter queue instead of being silently dropped:

- **`listen`** — the failed NOTIFY event (channel, payload, pid) is
  dead-lettered. Notifications dropped because the internal channel was full
  (`drop_oldest` / `grow` overflow) are counted, logged, and dead-lettered
  too.
- **`consume`** — in lenient mode, parse/lookup/compose failures that used to
  be discarded are dead-lettered (raw broker payload), and a sink failure
  that exhausts retries is dead-lettered (composed document) and acked
  instead of redelivering forever. If the DLQ write itself fails, sink
  failures fall back to broker requeue — nothing is acked unpersisted.
  Strict mode is unchanged: it aborts and the broker retains the message, so
  no DLQ copy is made.
- **`replicate`** — the event is dead-lettered (deduplicated by
  `event_id` + sink; boundary/relation events without an `event_id`
  fall back to LSN + sink) and, once that write succeeds, counts as
  handled: the stream advances instead of one poison event wedging it
  and growing slot lag forever. Recover with `dlq replay` under the
  same `event_id`; replay is out of order with the live stream, so
  consumers dedupe/order on `event_id`. Snapshot-copy rows get the
  same treatment (deduplicated by their stable snapshot `event_id`).
  With `--disable-dlq`, or if the DLQ write itself fails, nothing is
  acked unpersisted: the session ends without advancing the LSN and
  the slot redelivers.

Each DLQ record carries the original payload, source command, sink kind and
non-secret target, failure reason, timestamps, attempt counts, and the
event's idempotency key when it has one (broker message id, WAL `event_id`).
**Credentials are never stored**: URL userinfo/query strings are stripped and
`password=`-style values in error messages are redacted; shell commands are
not recorded at all.

### Storage and defaults

The DLQ is an append-only JSONL file — no extra dependency, inspectable with
standard tools, and available even when the database is the thing that is
down. Appends are `fsync`ed before the event is settled. It is **enabled by
default** at `~/.pgx/dlq.jsonl`, created with mode `0600` (parent directory
`0700`) on the first dead-lettered event. The payload is stored verbatim, so
treat the file as sensitive data.

| Flag                    | Description                                              | Default              |
| ----------------------- | -------------------------------------------------------- | -------------------- |
| `--dlq-path <path>`     | DLQ file (also `PGX_DLQ_PATH`)                           | `~/.pgx/dlq.jsonl`   |
| `--disable-dlq`         | Turn the DLQ off (failures are then only logged / follow the existing error policy) | off |
| `--dlq-max-retries <n>` | Retries after the first delivery attempt                 | `3`                  |
| `--dlq-retry-base-ms`   | Base retry delay, doubling per attempt                   | `500`                |
| `--dlq-retry-max-ms`    | Retry delay cap                                          | `30000`              |

The same settings live in `~/.pgx/config.toml` (CLI flags win):

```toml
[dlq]
enabled = true
path = "~/.pgx/dlq.jsonl"
max_retries = 3
retry_base_ms = 500
retry_max_ms = 30000
```

### Inspecting and replaying

```bash
pgx dlq list                     # table of dead-lettered events
pgx dlq list --json --limit 10
pgx dlq replay                   # original sink, when its stored non-secret
                                 # target suffices (webhook/stdout only)
pgx dlq replay webhook --url https://hooks.example.com/events
pgx dlq replay rabbitmq          # AMQP_URL / --exchange / --routing-key
pgx dlq replay kafka             # KAFKA_BROKERS / --topic (idempotent producer)
pgx dlq replay nats              # NATS_URL / --subject (--create-stream to provision)
pgx dlq replay elasticsearch     # ELASTICSEARCH_URL / --index, _id = event id
pgx dlq replay postgres --target-url postgres://user:pass@replica/db
                                 # apply WAL events via the replicate applier
pgx dlq replay parquet --output-dir ./wal_archive   # one batch flush
pgx dlq replay iceberg --warehouse-path ./wh        # one batch flush
pgx dlq replay shell --command 'process-event'   # payload in $PGX_PAYLOAD
pgx dlq replay --id <record-id> stdout
pgx dlq purge --id <record-id>
pgx dlq purge --yes              # remove everything
```

Replay retries each record with backoff (`--max-retries` etc. on
`dlq replay`). Successfully replayed records are removed; failures stay with
an incremented replay count and updated error. Because credentials are not
stored, replaying to the original sink only works for webhook (URL without
auth/query tokens) and stdout records; for other sinks name an explicit
replay sink and supply credentials there (flags/env above, same defaults as
`replicate`). The replay client connects once for the whole run. Every
replay sink carries the event's stable id (WAL `event_id`, else the stored
idempotency key, else the DLQ record id): webhook `Idempotency-Key`,
RabbitMQ AMQP `message_id` + `pgx-event-id` header, Kafka `pgx-event-id`
header, NATS `Nats-Msg-Id` (JetStream duplicate window), Elasticsearch
`_id` — so a redelivered replay dedupes or overwrites instead of
duplicating. `postgres` replay parses each payload as a WAL event and
applies it through the same applier as `replicate postgres`
(`--schema-map` and `--on-conflict` work the same; INSERTs default to
`ON CONFLICT DO NOTHING`, so a redelivered replay is a no-op). Payloads
that are not WAL events, and DML that cannot be applied (e.g. an
UPDATE/DELETE without usable WHERE columns), fail and stay in the DLQ
rather than being silently dropped; transaction-boundary records are a
no-op. `parquet`/`iceberg` replay is batch-shaped: selected records are
written in bounded chunks (100k rows / 64 MiB payload per flush, grouped
by table, `_pgx_event_id` carried) and removed only after their chunk's
flush succeeds — a failed chunk keeps its records (earlier chunks stay
delivered), and a retry after a partially written flush can rewrite a table
(dedupe on `_pgx_event_id` when reading, same as streaming redelivery).
Non-WAL payloads fail individually and stay. Iceberg replay uses the
same catalog as `replicate iceberg`, re-registering any table a
previous process already wrote to the warehouse. A shell command is only ever taken
from your own command line, never from the DLQ file, and the payload is
passed via environment variables, never interpolated into the command.

### Delivery semantics

The DLQ upgrades failure handling, it does not create exactly-once delivery.
Replay is at-least-once: a crash after the sink accepted a replay but before
the record was removed redelivers it. Webhook replay sends an
`Idempotency-Key` header (the event's key, or the DLQ record id) so receivers
can dedupe; other sinks rely on their own idempotency (stable document ids,
upserts). Fan-out sinks retry as a unit, so a retry after a later sink failed
can redeliver to earlier sinks — the same caveat as broker redelivery, and
the reason `--idempotent` / `--id-field` exist for `consume`.

## Other commands

```bash
# Run a query and display as table
pgx -U $DATABASE_URL query -q "SELECT * FROM users LIMIT 10"

# Run a query and get JSON output
pgx -U $DATABASE_URL query -q "SELECT count(*) FROM orders" --json

# Export to Excel
pgx -U $DATABASE_URL export -q "SELECT * FROM orders" -o orders.xlsx

# Export to CSV
pgx -U $DATABASE_URL export -q "SELECT * FROM orders" -m csv -o orders.csv

# Export to Iceberg (requires --features iceberg)
pgx -U $DATABASE_URL export -q "SELECT * FROM orders" -m iceberg \
  --iceberg-table public.orders_snapshot --warehouse-path ./wh

# Index query results directly into Elasticsearch
pgx -U $DATABASE_URL export -q "SELECT * FROM orders" -m elasticsearch \
  --es-url http://localhost:9200 \
  --index orders \
  --id-field id

# Publish query results to RabbitMQ (feeds the consume → GraphQL → ES pipeline)
pgx -U $DATABASE_URL export -q "SELECT * FROM materials" -m rabbitmq \
  --amqp-url amqp://guest:guest@localhost:5672/%2F \
  --exchange pgx --routing-key pgx.notify --event-type MaterialFull
```

With `--event-type`, each row is published as a `ContractMessage`
(`{"meta":{"event_type":...},"data":{row}}`), so the same `consume --query-mode contract`
invocation used for the incremental trigger path picks it up — backfills and
live changes flow through the same GraphQL resolvers and produce identical
Elasticsearch documents. Without `--event-type`, raw row JSON is published
(use `consume --query-mode simple --query <Name>`).

### Periodic index refresh (docker compose)

The `docker-compose.yml` ships an opt-in `index-refresh` service that re-runs
the SQL → Elasticsearch export on a loop, keeping an index fresh. It builds the
pgx image and runs `scripts/index-refresh.sh`.

```bash
# Tune the query/index/interval via env vars (or a .env file), then start:
REFRESH_QUERY="SELECT id, customer, total, status FROM orders" \
REFRESH_INDEX="orders" REFRESH_ID_FIELD="id" REFRESH_INTERVAL="60" \
docker compose --profile refresh up index-refresh
```

| Env var           | Description                                        | Default |
| ----------------- | -------------------------------------------------- | ------- |
| `DATABASE_URL`    | PostgreSQL connection URL                          | local compose Postgres |
| `ES_URL`          | Elasticsearch base URL                             | `http://elasticsearch:9200` |
| `REFRESH_QUERY`   | SQL SELECT whose rows become the indexed documents | `SELECT mat_no, name, status FROM materials` |
| `REFRESH_INDEX`   | Destination index name                             | `materials` |
| `REFRESH_ID_FIELD`| Row column used as the document `_id` (upsert key) | `mat_no` |
| `REFRESH_INTERVAL`| Seconds between refreshes                          | `30` |

Because `--id-field` keys documents by row value, each cycle upserts rows rather
than duplicating them. Rows that disappear from the query result are not
deleted from the index — refresh converges updates, not deletions. A failed
cycle is logged and retried after the interval.

```bash
# Multi-sheet Excel from a .sql file (each `-- sheet:` starts a new sheet)
pgx -U $DATABASE_URL export -f reports.sql -o report.xlsx
# reports.sql:
#   -- sheet: Users
#   SELECT id, username, email FROM users;
#   -- sheet: Orders
#   SELECT id, total, status FROM orders;

# Server info
pgx -U $DATABASE_URL info --version --databases --tables
```

### Exit codes

Scripts and supervisors can rely on three exit codes:

| Code | Meaning |
|------|---------|
| `0` | Success. Includes `--help`/`--version`, and streaming commands (`replicate`/`listen`/`consume`) stopped gracefully with SIGINT/SIGTERM after draining. |
| `1` | Runtime failure: connection, query, sink, or config errors, `pgx doctor` with any failed check, and one-shot output that could not be fully written (e.g. `pgx query ... > /dev/full`). The reason is printed to stderr as `Error: ...` with credentials redacted. |
| `2` | Usage error: unknown flag/subcommand or an invalid flag value (clap). Nothing was run. |

A one-shot command whose stdout pipe closes early (`pgx query ... | head`)
ends via SIGPIPE like other Unix tools; streaming commands treat a closed
stdout sink as a delivery error instead (retry/DLQ, slot unacked), never as
a clean exit.

---

---

## mcp — Model Context Protocol Server

Run pgx as an MCP server, exposing PostgreSQL operations as tools that AI
assistants (Claude Desktop, Claude Code, etc.) can call.

> Requires building with `--features mcp`.

```bash
# Build
cargo build --release --features mcp

# Start server (stdio transport — for Claude Desktop)
pgx -U postgres://user:pass@localhost:5432/mydb mcp --transport stdio
```

### Claude Desktop config

Add to `claude_desktop_config.json`:

```json
{
  "mcpServers": {
    "pgx": {
      "command": "pgx",
      "args": ["mcp", "--transport", "stdio", "--url", "postgres://user:pass@localhost:5432/mydb"]
    }
  }
}
```

### Available tools

| Tool             | Description                                    | Parameters                         |
| ---------------- | ---------------------------------------------- | ---------------------------------- |
| `query`          | Run SQL (read-only by default, max 1000 rows / 8 MiB) | `sql` (required)                   |
| `list_tables`    | List database tables, optionally by schema      | `schema` (optional)                |
| `describe_table` | Show column info for a table                    | `table` (required), `schema` (opt) |
| `db_info`        | Show PostgreSQL version and current database    | —                                  |
| `list_profiles`  | List named connection profiles from config      | —                                  |
| `slot_status`    | Replication slot health: active, `wal_status`, lag and retained WAL bytes | `slot_name` (optional; omit for all slots) |
| `dlq_status`     | Dead-letter queue depth: live count, corrupt lines, oldest record age (counts only, no payloads) | `path` (optional; default `[dlq].path` config, else `~/.pgx/dlq.jsonl`) |

**Operating `replicate` through MCP:** run the CDC pipeline and the MCP
server side by side against the same database, and an assistant can check
pipeline health without shell access — `slot_status` answers "is the slot
active, how far behind is it (`lag_bytes`), and how much WAL is it pinning
(`retained_wal_bytes`)?" and `dlq_status` answers "did anything
dead-letter, and how old is the oldest failure?". Both are read-only;
replaying the DLQ stays an operator action (`pgx dlq replay`), not an MCP
tool.

### Transports

| Transport | Use case        | Auth                                             |
| --------- | --------------- | ------------------------------------------------ |
| `stdio`   | Local AI clients | None                                             |
| `sse`     | Remote clients   | Static token (`--token`) or OIDC JWKS (`--oauth-issuer`) |

For the SSE transport, start the server on a TCP port:

```bash
# Local only, no auth (loopback is the default bind address)
pgx -U postgres://user:pass@localhost:5432/mydb mcp --transport sse --port 3100

# Reachable from other hosts: authentication is required
pgx -U postgres://user:pass@localhost:5432/mydb mcp --transport sse --host 0.0.0.0 --port 3100 --token my-secret

# With OIDC/JWKS validation (e.g. Keycloak); pin the audience
pgx -U postgres://user:pass@localhost:5432/mydb mcp --transport sse --host 0.0.0.0 --port 3100 \
  --oauth-issuer https://keycloak.example.com/realms/myrealm \
  --oauth-audience pgx-mcp
```

**Safety defaults**

- `query` runs inside a `READ ONLY` transaction with a 30s statement timeout
  and returns at most 1000 rows / 8 MiB of raw result (cells displayed
  truncated at 8 KiB). Pass `--allow-write` to permit statements
  that modify data. This is defense in depth: also connect with a database
  role that only has the privileges you intend the assistant to use.
- Binding to a non-loopback address without `--token` or `--oauth-issuer` is
  refused at startup.
- With `--oauth-issuer`, only asymmetric JWT algorithms are accepted, a token
  without a `kid` is accepted only if the JWKS holds a single key, and the JWKS
  is re-fetched (at most every 30s) when an unknown `kid` appears, so key
  rotation works without a restart.

---

## Architecture

```
src/
├── main.rs                        # CLI entry-point, command dispatch
├── commands/
│   ├── replicate/                  # `replicate` command + all downstream sinks
│   ├── listen.rs                  # `listen` command
│   ├── mcp/                       # `mcp` command (requires --features mcp)
│   ├── export.rs
│   ├── query.rs
│   └── info.rs
├── replication/                   # Self-contained logical replication implementation
│   ├── client.rs                  # ReplicationClient — TCP, auth, streaming, keepalives
│   ├── decoder.rs                 # pgoutput binary → WalEvent parser
│   ├── event.rs                   # WalEvent enum + ColVal (Text/Null/Unchanged)
│   ├── framing.rs                 # PostgreSQL wire protocol read/write helpers
│   ├── lsn.rs                     # Lsn type (parse, display, arithmetic)
│   ├── messages.rs                # Auth message parsing, error response parsing
│   ├── proto.rs                   # CopyData parsing, StandbyStatusUpdate encoding
│   ├── scram.rs                   # SCRAM-SHA-256 authentication
│   ├── error.rs                   # ReplError / ReplResult
│   └── slot.rs                    # Slot management via tokio-postgres
├── downstream/                    # listen command downstream sinks
│   ├── sink.rs                    # Downstream trait
│   ├── contract.rs                # NotifyEvent, ContractMessage
│   ├── bulk.rs                    # BulkBuffer — doc-level batching for ES
│   ├── elasticsearch.rs           # ES downstream (replicate)
│   ├── rabbitmq.rs
│   ├── kafka.rs
│   ├── nats.rs
│   ├── webhook.rs
│   └── shell.rs
└── utils/
    ├── config.rs                  # ~/.pgx/config.toml
    └── ...
```

### Replication data flow

```
PostgreSQL (WAL)
    │  TCP  (replication protocol)
    ▼
src/replication/client.rs          startup → auth (SCRAM/cleartext) → START_REPLICATION
    │                              periodic StandbyStatusUpdate keepalives
    │  ReplicationEvent::XLogData { data }   ← raw pgoutput bytes
    │  ReplicationEvent::Begin / Commit      ← transaction boundaries
    │  ReplicationEvent::KeepAlive           ← acknowledged internally
    ▼
src/replication/decoder.rs         decode_pgoutput(data) → WalEvent
    │
    │  WalEvent::Insert / Update / Delete / Relation / Truncate
    ▼
src/commands/replicate.rs          filter (--table, --op) → log → forward
    │
    ▼
stdout / shell / webhook / rabbitmq / kafka / nats / parquet
```

---

## Cargo features

| Feature    | Default | Enables                                              |
| ---------- | ------- | ---------------------------------------------------- |
| `excel`    | ❌      | Excel (.xlsx) export via `rust_xlsxwriter`           |
| `rabbitmq` | ✅      | RabbitMQ downstream via `lapin`                      |
| `webhook`  | ✅      | HTTP webhook downstream via `reqwest`                |
| `elasticsearch` | ✅ | Elasticsearch sink/source via `reqwest`          |
| `embed`    | ✅      | Consume embedding enrichment (templates + API)       |
| `pretty`   | ✅      | Tables, spinners, and colour in CLI output           |
| `kafka`    | ❌      | Kafka downstream via `rdkafka` (requires librdkafka) |
| `nats`     | ✅      | NATS JetStream source + sink via `async-nats`        |
| `tls`      | ❌      | TLS for the tokio-postgres control-plane connection  |
| `kv`       | ✅      | Redis / Memcached key-value store sink               |
| `parquet`  | ❌      | Parquet file output via `arrow` + `parquet`           |
| `iceberg`  | ❌      | Apache Iceberg table output (export + replicate)      |
| `mcp`      | ❌      | MCP (Model Context Protocol) server for AI assistants |

---

## License

MIT — see [LICENSE](LICENSE).
