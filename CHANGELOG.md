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

### Fixed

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
