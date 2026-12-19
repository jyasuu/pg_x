# pgx — PostgreSQL Power CLI

A feature-rich PostgreSQL CLI tool — beyond psql.

> Not affiliated with [jackc/pgx](https://github.com/jackc/pgx), the Go
> PostgreSQL driver of the same name. This `pgx` (repo `pg_x`) is a Rust CLI.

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

---

## Installation

```bash
# Default build (Excel + RabbitMQ + Webhook enabled)
cargo build --release

# With Kafka support (requires librdkafka system library)
cargo build --release --features kafka

# Minimal build (shell downstream only, no Excel)
cargo build --release --no-default-features

# Without Excel export
cargo build --release --no-default-features --features rabbitmq,webhook
```

The binary is placed at `target/release/pgx`.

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
| `stdout` | `event_id` in the JSON | Printed again; dedupe downstream |
| `shell` | `PGX_EVENT_ID` env var (+ JSON) | Command runs again; make it idempotent on `PGX_EVENT_ID` |
| `webhook` | `Idempotency-Key: <event_id>` header (+ JSON) | POSTed again; effectively-once only if the receiver honors the header |
| `rabbitmq` | AMQP `message_id` = `event_id`, `pgx-event-id` header | Published again (broker does not dedupe); `consume --idempotent` dedupes on `message_id` |
| `kafka` | `pgx-event-id` header (record key stays the table name) | Appended again — producer idempotence is not enabled; `consume --idempotent` dedupes on the header |
| `nats` | `Nats-Msg-Id` = `event_id`, `pgx-event-id` header | JetStream drops duplicates inside the stream's duplicate window; `consume --idempotent` also dedupes |
| `parquet` / `iceberg` | `_pgx_event_id` column | Appended again as another row; dedupe/merge on `_pgx_event_id` when reading |
| `postgres` | — (applies SQL to the target) | UPDATE/DELETE re-apply harmlessly; INSERT is a plain `INSERT`, so redelivery after the target committed fails on the primary key instead of being skipped |

The `listen` and `consume` Elasticsearch/KV sinks are covered under
[Idempotent mode](#idempotent-mode) below; note in particular that
Elasticsearch documents are buffered in memory (bulk flush every 500 docs
or 5 s) and the message is acked once buffered, so a crash before flush
can still lose a document — that path is at-most-once within the buffer
window despite the idempotent `_id`.

### PostgreSQL prerequisites

```sql
-- 1. Set in postgresql.conf, then restart:
wal_level = logical

-- 2. Grant the replication role to your user:
ALTER USER myuser REPLICATION;

-- 3. Create a publication (choose which tables to capture):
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
sync).

```bash
pgx -U $DATABASE_URL replicate --snapshot --publication my_pub stdout
```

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
added/removed/type-changed; a rename appears as remove + add).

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
yourself), so the receiver can dedupe redeliveries.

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
header. Producer idempotence (`enable.idempotence`) is not enabled, so
redelivered changes are appended again — dedupe on the header.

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
reading.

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

### Slot management

| Flag                 | Description                                                       |
| -------------------- | ----------------------------------------------------------------- |
| `--slot <name>`      | Slot name (default: `pgx_slot`). Created automatically if absent. |
| `--reset-slot`       | Drop and recreate the slot. **Loses acknowledged progress.**      |
| `--temporary`        | Create a temporary slot — dropped when the session ends.          |
| `--start-lsn <A/BB>` | Resume from a specific WAL position.                              |

### Reconnection & retry

When the PostgreSQL connection or replication stream breaks (server restart,
network flap, etc.), `pgx` automatically reconnects with exponential backoff:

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
> `replicate` for at-least-once delivery via WAL slots.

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

> **Performance:** Documents are buffered and indexed in bulk (500 docs or every
> 5 seconds, whichever comes first). This avoids per-document HTTP overhead and
> significantly improves throughput under load. The message is acked once
> buffered, so a crash before the flush loses buffered documents.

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
- **`replicate`** — a copy is dead-lettered (deduplicated by `event_id` +
  sink; boundary/relation events without an `event_id` fall back to
  LSN + sink) for inspection/replay, but the session still ends without
  advancing the LSN: the WAL slot remains the source of truth for
  redelivery and ordering. Snapshot-copy rows get the same treatment
  (deduplicated by their stable snapshot `event_id`); a final failure
  fails the copy, the new slot is dropped, and a retry re-sends the rows.
  A poison event therefore still blocks the stream until the sink is
  fixed; do not replay its DLQ copy if the slot later redelivers it
  successfully, or the event will be delivered twice.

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
pgx dlq replay shell --command 'process-event'   # payload in $PGX_PAYLOAD
pgx dlq replay stdout --id <record-id>
pgx dlq purge --id <record-id>
pgx dlq purge --yes              # remove everything
```

Replay retries each record with backoff (`--max-retries` etc. on
`dlq replay`). Successfully replayed records are removed; failures stay with
an incremented replay count and updated error. Because credentials are not
stored, replaying to the original sink only works for webhook (URL without
auth/query tokens) and stdout records; for other sinks name an explicit
replay sink and supply credentials there. A shell command is only ever taken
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
than duplicating them — the index converges to the query result.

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
| `query`          | Run SQL (read-only by default, max 1000 rows)   | `sql` (required)                   |
| `list_tables`    | List database tables, optionally by schema      | `schema` (optional)                |
| `describe_table` | Show column info for a table                    | `table` (required), `schema` (opt) |
| `db_info`        | Show PostgreSQL version and current database    | —                                  |
| `list_profiles`  | List named connection profiles from config      | —                                  |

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
  and returns at most 1000 rows. Pass `--allow-write` to permit statements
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
| `excel`    | ✅      | Excel (.xlsx) export via `rust_xlsxwriter`           |
| `rabbitmq` | ✅      | RabbitMQ downstream via `lapin`                      |
| `webhook`  | ✅      | HTTP webhook downstream via `reqwest`                |
| `kafka`    | ❌      | Kafka downstream via `rdkafka` (requires librdkafka) |
| `nats`     | ✅      | NATS JetStream source + sink via `async-nats`        |
| `tls`      | ❌      | TLS for the tokio-postgres control-plane connection  |
| `kv`       | ✅      | Redis / Memcached key-value store sink               |
| `parquet`  | ✅      | Parquet file output via `arrow` + `parquet`           |
| `iceberg`  | ❌      | Apache Iceberg table output (export + replicate)      |
| `mcp`      | ❌      | MCP (Model Context Protocol) server for AI assistants |

---

## License

MIT — see [LICENSE](LICENSE).
