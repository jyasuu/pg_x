# Changelog

All notable changes to `pgx` are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## Versioning policy

`pgx` is pre-1.0 (`0.1.0`, no tagged releases yet) and follows
[Semantic Versioning](https://semver.org/) with the usual `0.x`
reading:

- `0.MINOR.0` may contain breaking changes. Each one is called out
  under a **Breaking** heading here, with migration notes.
- `0.x.PATCH` is fixes and additive, backwards-compatible changes only.
- `1.0.0` will be cut when the CLI surface and the formats in
  [docs/compatibility.md](docs/compatibility.md) are considered stable
  enough to promise; until then, pin a commit or version if you depend
  on exact behavior.

Independent of version numbers, the format commitments in
[docs/compatibility.md](docs/compatibility.md) already apply: event
JSON and DLQ records written by an older build stay readable, and
unknown fields from a newer build are ignored rather than failing the
parse. Delivery-behavior changes (ack timing, retry budgets, defaults
that affect redelivery) are always listed here even when they are not
format-breaking, because they change what a crash or restart does.

Only the latest `main` is supported; see [SECURITY.md](SECURITY.md).

## [Unreleased]

- Display dependencies (comfy-table, indicatif, colored) moved behind
  the new `pretty` feature (still in `default`, so default builds are
  unchanged). `--no-default-features` builds now render plain tables
  and no ANSI color, and measure 233,776 bytes smaller with 15 fewer
  total dependencies (see docs/footprint.md).

- Broker client certificates (mTLS): NATS `tls://`/`wss://` now
  presents the `PGX_TLS_CERT`/`PGX_TLS_KEY` identity (publish and
  consume paths; the libpq `PGSSLCERT`/`PGSSLKEY` pair stays
  PostgreSQL-only, plain `nats://` ignores it). RabbitMQ `amqps://`
  presents a PKCS#12 identity from `PGX_TLS_P12` +
  `PGX_TLS_P12_PASSWORD` (lapin accepts no PEM identity; plain
  `amqp://` ignores it, an unreadable bundle fails loudly naming the
  path). Kafka client certificates were already reachable via
  `PGX_KAFKA_PROPERTIES` (`ssl.certificate.location` /
  `ssl.key.location` / `ssl.keystore.location`) and are now
  documented as such.

- PostgreSQL client certificates (mTLS): `PGX_TLS_CERT` +
  `PGX_TLS_KEY` (or libpq's `PGSSLCERT`/`PGSSLKEY`) are presented on
  every PostgreSQL TLS path (replication stream, control plane,
  snapshot/backfill copy, applier target, listen), enabling
  `hostssl ... cert` authentication. Both must be set or neither;
  encrypted keys and mismatched cert/key pairs fail loudly at
  startup. No default `~/.postgresql/` files are probed.

- HTTP client certificates (mTLS): the `PGX_TLS_CERT`/`PGX_TLS_KEY`
  identity is now also presented to `https://` webhook,
  Elasticsearch, embed, and MCP OIDC endpoints (all reqwest clients
  share one builder), so mTLS-only HTTP endpoints are reachable.
  The libpq `PGSSLCERT`/`PGSSLKEY` pair remains PostgreSQL-only and
  is not presented over HTTP. A mismatched or unreadable pair fails
  at client construction with the rustls reason, not per request.

- `PGX_TLS_CA`/`PGSSLROOTCERT` now also applies to the TLS broker
  clients: RabbitMQ `amqps://` (bundle added to the system roots)
  and NATS `tls://`/`wss://` (bundle *replaces* the system roots,
  async-nats semantics), on both the publish and consume paths.
  Previously a broker behind a private CA could never verify. Plain
  `amqp://`/`nats://` ignore the bundle, so setting it for
  PostgreSQL does not upgrade or couple plaintext broker
  connections; a malformed bundle fails loudly at connect.
- `PGX_TLS_CA`/`PGSSLROOTCERT` now also applies to every `https://`
  HTTP client (webhook, Elasticsearch, embed, MCP OIDC/JWKS), which
  previously verified against Mozilla roots only — a private-CA
  endpoint could never verify. All reqwest clients are built through
  one shared helper (timeout + operator CA), and a malformed bundle
  fails loudly at startup instead of failing every delivery.

### Added

- Kafka secured brokers: `PGX_KAFKA_PROPERTIES` (semicolon-separated
  librdkafka `key=value` pairs, producer and consumer) enables
  `security.protocol=SASL_SSL` / `SSL` with `ssl.ca.location` for
  managed Kafka, which was previously unreachable (plaintext only, no
  way to configure security at all). Guarantee-owned properties
  (`enable.idempotence`, `acks`, `delivery.timeout.ms`,
  `bootstrap.servers`, consumer commit settings) are rejected loudly;
  unknown names fail at client creation. The `kafka` feature now
  builds librdkafka with its `ssl` support (system OpenSSL; SASL
  PLAIN/SCRAM built in, GSSAPI not compiled).

- Postgres sink applier (and `dlq replay postgres`, which shares it)
  now honors the target URL's `sslmode` instead of hard-coding `NoTls`:
  `sslmode=require` connects with verified TLS (Mozilla roots plus
  `PGX_TLS_CA`/`PGSSLROOTCERT`) and fails loudly on a build without
  the `tls` feature; `prefer` (default) attempts TLS when built with
  it, so a target presenting an unverifiable certificate now fails
  instead of silently staying plain — set `sslmode=disable` or
  `PGX_TLS_CA` to keep such targets working.
- Custom TLS CA bundle: `PGX_TLS_CA` (or libpq's `PGSSLROOTCERT`) adds
  operator CA certificates (RDS bundle, private CA, self-signed) to the
  Mozilla roots `--tls` verifies against; previously such servers could
  never verify. Unreadable/malformed bundles fail loudly at connect.
- `dlq replay parquet` / `dlq replay iceberg`: batch replay for the
  file sinks — all selected records in one flush, removed only after
  it succeeds; non-WAL payloads stay. This completes direct DLQ
  replay for every replicate sink.

- Starter Prometheus alert rules (`docs/prometheus-alerts.yml`):
  not-ready, slot inactive/lag/retained-WAL, delivery failures
  (operator class pages immediately), DLQ depth/age/corruption,
  reconnect churn. Thresholds are documented starting points.
  `scripts/metrics_lag_pg.sh` proves the lag/retained-WAL gauges
  move against real PostgreSQL with a wedged sink and fails if the
  rules reference a series pgx does not export.

- `replicate elasticsearch` sink (`--es-url`/`ES_URL`, `--index`,
  default `pgx-wal`), plus config `sink` and fan-out
  `--sink elasticsearch:url=…,index=…` forms. The whole WAL event is
  indexed with `_id` = stable `event_id`, and the slot is acked only
  after Elasticsearch confirms the bulk write, so a crash redelivers
  and overwrites the same document instead of losing or duplicating
  it. Previously Elasticsearch was only reachable via
  listen/consume, not directly from the replication stream.

### Fixed

- PostgreSQL connections now detect a silently dead peer within
  ~60 s instead of tokio-postgres' default 2-hour TCP keepalive idle:
  the shared connect path sets keepalive idle 30 s / interval 10 s /
  3 retries unless the connection string sets any `keepalives*`
  option itself (respected as-is, including `keepalives=0`). This
  covers the snapshot/backfill copy, where a blackholed peer
  previously wedged the copy — and slot WAL retention — for hours
  while the process looked alive; kernel probes tell a dead peer
  apart from a legitimately slow scan. The Postgres sink target
  connection now goes through the same shared path.

- `listen` now detects a silently dead PostgreSQL connection: a
  bounded `SELECT 1` ping every 30 s (10 s deadline) turns a
  blackholed peer (NAT/firewall drop, silent host) into a reconnect
  within ~40 s. Before this, `poll_message` on such a connection
  never returned, so the listener looked connected forever while
  notifications were silently missed and the reconnect loop never
  ran. The `LISTEN` statements themselves are also bounded (30 s),
  and the drainer task is aborted on reconnect instead of leaking
  one task/connection per cycle. Notifications sent during the
  detection/reconnect window are still lost (NOTIFY is at-most-once).

- Slot control-plane queries (`pg_replication_slots` health poll,
  slot create/drop/list) now carry a 30 s deadline. Before this, a
  peer that connected then went silent wedged the background slot
  health monitor forever — lag/retained-WAL gauges froze at their
  last values and the retained-WAL auto-drop never fired — and could
  hang startup slot checks indefinitely.

- Connection establishment is now time-bounded on every path:
  replicate management/snapshot-copy/backfill-copy, slot monitor,
  listen, and the GraphQL pool connect to PostgreSQL through one
  shared 30 s deadline, and the RabbitMQ consumer's whole establish
  sequence is bounded at 10 s like the delivery handle. Before this,
  a peer that accepted TCP but never spoke (or stalled auth) hung
  startup/reconnect forever. (NATS was already bounded by
  async-nats' 5 s default connection timeout.)
- `export -m iceberg` now actually writes files to the warehouse
  directory. It had the same in-memory-storage catalog bug as the
  iceberg sink below: it reported success while writing nothing.
- Iceberg sink data files now actually reach the warehouse directory.
  The in-memory catalog defaults to in-memory storage, so flushes
  previously acked the slot for data that existed only in process
  memory and vanished on restart; the sink now uses local-filesystem
  storage (catalog metadata is still in-memory).

- GraphQL query pool (enrichment/composition queries and the
  `postgres-vector` upsert sink): each round-trip is bounded by a
  40 s client-side deadline, and a dead pool connection (server
  restart, terminated backend, blackhole) is replaced in-process
  with its prepared-statement cache invalidated and the query
  retried once. Previously pool clients were held for the life of
  the process with no timeout, so one dead connection stayed in
  rotation failing every Nth query forever. The shared
  connection-error classifier now also recognizes FATAL SQLSTATEs
  (57P01/57P02/57P03, class 08), which the applier and
  `graphql-mutate` reconnect paths previously misread as SQL errors
  when a query raced backend termination. Behavior change: a pool
  query running longer than 40 s now fails instead of eventually
  succeeding.
- `graphql-mutate` consume sink: each statement round-trip is bounded
  by a 40 s client-side deadline, and a dead target connection (DB B
  restart, terminated backend, blackhole) reconnects in-process and
  retries the message once (prepared-statement cache invalidated with
  the connection). Previously one client was held for the life of the
  process with no timeout, so a hung target wedged consume forever
  and a restarted target failed every later message. Behavior change:
  a mutation statement running longer than 40 s now fails and is
  redelivered instead of eventually succeeding.
- KV consume sink (Redis/Memcached): connect and writes are bounded
  at 10 s, a failed/timed-out write reconnects and retries once, and
  Redis TTL is atomic `SET EX`. Previously a hung KV server wedged
  the consume loop forever and a restarted server failed every later
  message until pgx restarted.

- Replication connection establishment is bounded at 30 s as a whole
  (TCP connect, TLS negotiation, startup/auth, slot creation,
  START_REPLICATION), as is MCP OIDC discovery (10 s, same as its
  JWKS fetch). Previously the raw replication handshake and the OIDC
  discovery fetch waited unboundedly, so a source/issuer that
  accepted TCP and never spoke wedged startup and every reconnect
  attempt forever.

- Source replication connection no longer wedges silently when the
  network blackholes it (partition, dead host, no FIN): idle status
  updates now request a reply (a live walsender answers with a
  keepalive even when `wal_sender_timeout=0`), and 60 s of silence
  after asking declares the peer dead and reconnects on the same slot.
  A partial message followed by silence is bounded by the same
  budget. Previously the idle loop wrote status updates into the
  kernel buffer forever while slot lag grew and readiness stayed
  green.
- Postgres sink no longer wedges when the target connection dies or a
  statement waits on a lock forever. The applier held one connection
  for the life of the process (and connected with no timeout), so a
  target restart failed every later transaction until pgx itself
  restarted, and a lock wait hung the stream with the source slot
  held. It now reconnects in-process and retries the transaction once
  on connection-class errors (SQL errors are not retried), bounds
  connect at 30 s, and applies each transaction under
  `SET LOCAL lock_timeout`/`statement_timeout` of 30 s (same budget
  as webhook/Elasticsearch/shell). Behavior change: a single target
  statement legitimately running longer than 30 s now fails and is
  redelivered instead of eventually succeeding. Each target
  round-trip (BEGIN, statement, COMMIT) also carries a 40 s
  client-side deadline, so a blackholed target connection — where
  the server-side cancellation error can never arrive — is declared
  dead, reconnected, and retried once instead of wedging the stream.

- Shell delivery no longer hangs forever on a command that never
  exits. All shell paths (replicate sink, listen/consume delivery,
  DLQ replay) waited unboundedly, so a stuck command wedged the
  stream indefinitely — no retry, no dead-letter, slot held. The
  replicate sink also duplicated the shared shell handle inline; it
  now uses it. Attempts are time-bounded at 30 s (same as
  webhook/Elasticsearch); on expiry the `sh -c` child is killed
  (grandchildren may outlive the attempt) and the failure is an
  ordinary retryable error. Behavior change: a command that takes
  longer than 30 s now sees redeliveries under the same
  `PGX_EVENT_ID` instead of one slow success.

- Webhook delivery no longer hangs forever on an endpoint that
  accepts the connection and never answers. The webhook paths
  (replicate sink, consume/listen delivery, DLQ replay) used
  reqwest's default client, which has no timeout, so a hung receiver
  wedged the stream indefinitely — no retry, no dead-letter, slot
  held. All webhook paths now share one client with a 30 s
  per-attempt timeout (same as the Elasticsearch client); a
  blackhole endpoint fails as an ordinary retryable error. Behavior
  change: a receiver that takes longer than 30 s to answer now sees
  redeliveries under the same `Idempotency-Key` instead of one slow
  success.
- RabbitMQ sink no longer wedges permanently when the broker
  restarts mid-stream. The replicate sink held a raw lapin channel
  (lapin does not reconnect), so after a broker outage every later
  row failed on the dead channel and dead-lettered even once the
  broker was back; publish/connect also had no timeout, so a broker
  that stopped answering could hang the slot until the AMQP
  heartbeat noticed. The sink now uses the shared delivery handle,
  which time-bounds connect/publish attempts (10 s), drops a failed
  channel, reconnects and redeclares its exchanges, and retries a
  transport-failed publish once under the same `message_id`.
  Broker-answered failures (nack, unroutable return) are not
  retried. Covered by `scripts/fault_rabbitmq_outage.sh` in CI.
- **Breaking (CLI placement):** `-U/--url` (database URL) is no longer
  a global flag; it must come before the subcommand, as in every
  documented example. As a global it shared its clap id/long with the
  webhook sinks' `--url`, so `replicate … webhook --url …` (and the
  `listen` equivalent) overwrote the database connection string and
  could never connect. Found by running the sink-outage fault script
  against real PostgreSQL.
- `replicate` delivery failure semantics now match the documented
  DLQ contract: once the failed event is durably dead-lettered it
  counts as handled and the stream advances (recover via
  `dlq replay`, out of order with the live stream). Previously the
  session ended unacked, so one poison event wedged the stream and
  grew slot lag forever. With `--disable-dlq` or a failing DLQ write,
  the event still stays unacked and is redelivered.

### Added

- Delivery guarantees are documented per sink in the README, each row
  tied to the tests that verify it, with unverified paths stated.
- Partial backfill (`--backfill [schema.]table[:WHERE]`) with an
  opt-in resumable cursor (`--backfill-state`), progress and ETA logs.
- Prometheus metrics and health/readiness probes (`--metrics-addr`),
  including live DLQ depth/age gauges and a Grafana dashboard template.
- DLQ replay to explicit sinks (webhook, shell, RabbitMQ, Kafka, NATS,
  Elasticsearch, Postgres) carrying the stable event id.
- Column masking (`--mask-cols hash|redact`) alongside `--where`,
  `--drop-cols`, and `--rename` filters.
- Structured error classification (`retryable` / `non_retryable` /
  `operator`) in logs, DLQ metadata, and metrics.
- Graceful shutdown during snapshot and backfill copy, not only while
  streaming.
- Docs: footprint measurements, benchmarks, compatibility contract,
  managed-PostgreSQL source guide, backpressure inventory.

### Changed

- Elasticsearch consume/listen delivery is ack-safe: the source is
  acked only after Elasticsearch confirms the bulk write (previously
  acked on enqueue to an in-memory buffer).
- Postgres sink inserts default to `ON CONFLICT DO NOTHING` so
  redelivery after a crash is idempotent; `--on-conflict error`
  restores strict plain `INSERT`.
- Kafka producers enable idempotence with `acks=all`; the delivery
  timeout budget is 120s (was a 5s message timeout), so a broker
  outage delays the error instead of causing caller redelivery.
- Parquet and Excel are opt-in features, no longer in the default
  build (the default binary roughly halves).
- Consume-mode RabbitMQ prefetch defaults to 100 (previously unset,
  which AMQP treats as unlimited); `--prefetch-count 0` opts back into
  unlimited.
- Dependencies: rustls 0.23 stack, `async-nats` 0.53,
  `rust_xlsxwriter` 0.107; vendored OpenSSL removed; `cargo audit`
  clean except one documented ignore (see SECURITY.md).

### Fixed

- Event JSON now serializes row columns in deterministic (sorted)
  order. Rows were a `HashMap`, so the same event could serialize with
  different key order across runs — redelivered and snapshot events
  were not byte-identical even though their `event_id` matched. This
  was caught by the first real-PostgreSQL CI run of the env-gated
  backfill test.
- Malformed replication-protocol input can no longer panic or drive
  giant allocations: hostile wire counts (truncate relations, relation
  columns, DataRow fields) are rejected against the remaining buffer
  before allocating, and unknown tuple flags are protocol errors
  instead of being silently treated as a full old tuple.
- Snapshot copy interrupted by SIGTERM no longer leaves a slot that
  makes a plain restart silently skip the rest of the snapshot.
- RabbitMQ publishes (replicate sink, DLQ replay, listen/consume
  delivery) now use publisher confirms with the `mandatory` flag, and
  the replicate sink marks messages persistent (`delivery_mode = 2`).
  Previously the awaited confirm was a no-op (confirm mode was never
  enabled), so the slot could be acked before the broker took the
  message, and a publish with no queue bound was silently discarded;
  unroutable publishes are now errors. **Behavior change:** a queue
  must be bound to the exchange/routing key or delivery fails loudly
  (retry/DLQ) instead of dropping events.
- Parquet/Iceberg batch sinks no longer ack the slot for events still
  only in their in-memory buffer (previously up to `--max-rows` /
  `--flush-interval` of acked events could be lost on crash): the ack
  is capped at the last flushed position, batches flush on a timer
  while idle, a failed flush rebuffers instead of dropping the taken
  buffers, fan-out sinks now flush on shutdown, and snapshot/backfill
  completion (and each backfill cursor advance) flushes first.
  **Behavior change:** slot lag includes up to one batch window.
- The stdout sink writes and flushes each event before the slot is
  acked. Previously `println!` (block-buffered on pipes/files) could
  ack events still in the buffer, losing them on kill -9, and panicked
  on a broken pipe instead of entering retry/DLQ.
