# Testing inventory

What the test suite proves, and — just as important — what it does not.
Counts as of 2026-12-24 (`cargo test --all-features -- --list`).

## Shape of the suite

415 tests listed, all in-module (`#[cfg(test)]`); there is no `tests/`
integration directory. 412 run by default, 3 are `#[ignore]`d
benchmarks/performance probes (see `docs/benchmarks.md`).

| Area | Tests | What they cover |
|---|---|---|
| `commands` | 188 | replicate (filter 28, applier 20, session 13, snapshot/backfill 12, sinks, transforms, metrics, bench), consume (GraphQL mutate sink, sink resolution, embed config, error policy, dedupe ordering), dlq replay, mcp |
| `replication` | 72 | event JSON + golden-format compatibility (25), client, pgoutput decoder, proto parsing, slot health, LSN math |
| `utils` | 50 | config parsing (20), session loop, formatting, signal handling, error classification, backoff, credential redaction |
| `consumer` | 27 | kafka/rabbitmq/nats message handling, kv, message-id, dedupe |
| `downstream` | 23 | ES bulk buffer incl. confirmed-push ack semantics (8), webhook/kafka/elasticsearch/shell delivery key propagation |
| `embed` | 20 | template rendering, wire formats |
| `graphql` | 15 | batching, connection pool, executor, query building |
| `dlq` | 10 | JSONL store: append/update/tombstone folding, depth scan, corrupt lines |

Mock-server tests (real TCP, fake downstream): Elasticsearch bulk
(delay/failure/per-item failure), webhook delivery, DLQ replay to ES,
metrics/health HTTP endpoint, MCP. These prove ack timing and error
handling against a controlled peer, not against the real product.

## Env-gated real-service tests (skip silently when unset)

These pass vacuously without the env var — a green run does **not**
mean they executed:

| Test | Env var | Proves |
|---|---|---|
| `redelivery_against_real_postgres` | `PGX_TEST_TARGET_URL` | Postgres sink redelivery is idempotent |
| `postgres_replay_against_real_postgres` | `PGX_TEST_TARGET_URL` | DLQ replay to Postgres, twice, one row |
| `backfill_subset_env_gated` | `PGX_TEST_SOURCE_URL` | partial backfill subset + stable event ids |
| `backfill_resume_env_gated` | `PGX_TEST_SOURCE_URL` | backfill cursor resume + state-file cleanup |
| `send_against_real_broker_when_configured` | `PGX_TEST_KAFKA_BROKERS` | Kafka send with idempotent producer config |
| `rabbitmq_replay_against_real_broker` | `PGX_TEST_AMQP_URL` | DLQ replay to RabbitMQ twice, same message_id + pgx-event-id header |
| `elasticsearch_replay_against_real_broker` | `PGX_TEST_ES_URL` | DLQ replay to Elasticsearch twice, one document (stable `_id`) |
| `nats_replay_against_real_broker` | `PGX_TEST_NATS_URL` | DLQ replay to NATS JetStream twice, one stored message (Nats-Msg-Id dedupe) |
| `publish_confirm_against_real_broker_unroutable_fails` | `PGX_TEST_AMQP_URL` | RabbitMQ publisher confirms: unroutable (no queue bound) publish fails, routed publish confirms |

The four PostgreSQL tests are wired into the CI `integration` job,
which sets both URL env vars against its PostgreSQL service container
and asserts exactly 4 passed, so a renamed test cannot silently drop
out of the filter. The three broker replay tests plus the RabbitMQ
publisher-confirm test are wired the same way against the
RabbitMQ/Elasticsearch service containers and the NATS container the
job starts, asserting exactly 4 passed. The Kafka test is not wired:
CI has no Kafka service, so it still only runs when configured
manually.

## Not covered (known gaps, not hidden)

- **End-to-end streaming against real PostgreSQL**: slot creation and
  REPLICA IDENTITY changes. Snapshot+stream consistency under
  concurrent writes is covered by `scripts/snapshot_stream_pg.sh`
  (CI `integration` job): 50k seeded rows, `--snapshot` started while
  a writer concurrently inserts/updates/deletes in batches; ordered
  application of the delivered events must reconstruct the exact
  final state, no `(op, id)` may be delivered twice at the
  snapshot/stream seam, and the post-writer marker must arrive once
  via WAL. The snapshot/WAL split is printed, not asserted (copy
  speed vs writer speed is runner-dependent). Results count only
  once CI has run it. Reconnect after a connection drop
  is covered by `scripts/fault_pg_disconnect.sh` (CI `integration`
  job): it terminates the walsender backend twice mid-stream — the
  wire-level equivalent of a PG restart or network drop — and asserts
  the same pgx process reconnects on the same slot and delivers rows
  inserted during the outage, with stable `event_id` on any
  redelivery. A full server restart (slot surviving on disk) and a
  minutes-long outage are not exercised; backoff behaviour is
  unit-tested. Results count only once CI has run it.
  `scripts/semantics_pg.sh` (wired into the CI `integration` job)
  asserts the live shapes for no-primary-key tables (DELETE with
  `"old":{}`), DEFAULT vs FULL replica identity, unchanged TOAST,
  TRUNCATE flags, and ADD COLUMN mid-stream (`schema_version` change);
  results count only once CI has run it. The rest of the live WAL path
  is decoder/session unit tests only.
- **Large/long transactions**: `scripts/large_txn_pg.sh` (wired into
  the CI `integration` job) holds one transaction open while a second
  commits — the second must be delivered, the open transaction's row
  must not leak before commit, and it must arrive after (commit
  order) — then inserts 100,000 rows in one transaction and asserts
  completeness, row order, unique `event_id`s, a single BEGIN/COMMIT
  bracket with no interleaving, and that the stream keeps flowing
  after. Peak RSS is printed, not asserted. The Postgres applier
  sink under a huge transaction (buffered whole by design) and
  in-progress transaction streaming are not covered. Results count
  only once CI has run it.
- **Sink outage**: `scripts/fault_sink_outage.sh` (wired into the CI
  `integration` job) points the webhook sink at a receiver returning
  500 for two inserted rows, then 200: the rows must be retried and
  dead-lettered without wedging the stream (same `Idempotency-Key` on
  every attempt), live delivery must resume on the same pgx process,
  and `dlq replay webhook` must deliver the outage rows under the
  same keys and drain the DLQ — after the live row, since DLQ
  recovery is not in-order with the live stream. Broker-sink outages
  are not covered. Results count only once CI has run it.
- **Real brokers**: RabbitMQ/NATS/Elasticsearch DLQ replay has
  env-gated tests wired into CI (above); replicate-path delivery to
  real brokers is still mock/builder-level only, and Kafka ack-loss
  dedupe needs fault injection.
- **Crash injection**: `scripts/fault_kill9.sh` (wired into the CI
  `integration` job) kills pgx with SIGKILL mid-delivery on the stdout
  sink, inserts while it is down and immediately before a second
  kill -9, restarts on the same persistent slot, and asserts no loss
  plus a stable `event_id` on any redelivery.
  `scripts/fault_kill9_rabbitmq.sh` (same job) does the same against
  the RabbitMQ sink, draining the queue via the management API and
  asserting `message_id` == stable `event_id` and persistent
  delivery on every copy. `scripts/fault_kill9_nats.sh` (same job,
  after NATS starts) does the same against the NATS JetStream sink,
  reading the stream back via direct-get and asserting
  `Nats-Msg-Id` == stable `event_id` on every copy. Per-sink kill -9
  for the remaining sinks (ES/Kafka ack-loss windows) is still not
  covered; those ack
  semantics are tested at the mechanism level (confirmed push,
  ON CONFLICT, idempotent producer config). Results count only once
  CI has run the script against real PostgreSQL; the NATS script and
  the env-gated NATS replay test additionally passed locally against
  real PostgreSQL 16 + nats-server 2.15.4 on 2026-12-24.
- **TLS**: rustls paths compile and unit-test; no live TLS handshake
  against PostgreSQL or a broker.
- **Version matrix**: a `pg-matrix` CI job runs the env-gated
  real-PostgreSQL tests and `scripts/pg_matrix_smoke.sh` (streaming
  insert → event assertion) against PostgreSQL 15–19, asserting the
  server major on each leg; results count only once CI has run it.
  Managed PostgreSQL (RDS/Cloud SQL/Neon) remains documented, not
  executed — see `docs/compatibility.md` and
  `docs/managed-postgres.md`.
- **Fuzzing / soak**: protocol parsing has a deterministic mutation
  sweep (every truncation of valid pgoutput/CopyData/DataRow messages
  plus 20k seeded byte mutations must error, never panic; hostile wire
  counts are rejected before allocation), but no coverage-guided
  fuzzing. `scripts/soak_pg.sh` is the long-run harness (sustained
  writes, RSS + slot-lag sampling, completeness / single-session /
  drained-lag assertions, RSS-growth budget asserted on runs
  >= 300s); CI runs only its 60s smoke form, so multi-hour
  memory/lag drift remains unmeasured until the default-duration
  run is executed against real PostgreSQL.

The operator-facing view of the same evidence — per failure mode and
per sink, graded by what backs each claim — is
[failure-modes.md](failure-modes.md).

Closing these needs CI with real services; until then the delivery
guarantee table in the README marks each such cell as unverified
rather than claiming it.
