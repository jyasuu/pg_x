# Testing inventory

What the test suite proves, and — just as important — what it does not.
Counts as of 2026-12-27 (`cargo test --all-features -- --list`).

## Shape of the suite

722 tests listed, all in-module (`#[cfg(test)]`); there is no `tests/`
integration directory. 712 pass by default, 10 are `#[ignore]`d
(env-gated real-service tests and benchmarks/performance probes;
see `docs/benchmarks.md`).

| Area | Tests | What they cover |
|---|---|---|
| `commands` | 313 | replicate 150 (filter 51, applier 30, session 15, sinks 14, snapshot/backfill 12, transforms, metrics, bench), consume 60 + consume_session 16 (GraphQL mutate sink, sink resolution, embed config, error policy, dedupe ordering), dlq replay 17, mcp 10, listen/profiles/psql |
| `replication` | 84 | event JSON + golden-format compatibility + documented JSON examples must match the event schema (26), client, pgoutput decoder, proto parsing, slot health, LSN math |
| `utils` | 97 | config parsing (26), session loop, formatting, signal handling, error classification, backoff, credential redaction, bounded file/probe helpers |
| `consumer` | 34 | kafka/rabbitmq/nats message handling, kv, message-id, dedupe |
| `downstream` | 52 | ES bulk buffer incl. confirmed-push ack semantics, raw-document push and typed `_bulk` response parsing with Value fallback (15), webhook/kafka/elasticsearch/shell delivery key propagation, webhook blackhole timeout, shell hanging-command timeout |
| `embed` | 23 | template rendering, wire formats |
| `graphql` | 22 | batching, connection pool, executor, query building |
| `dlq` | 15 | JSONL store: append/update/tombstone folding, depth scan, corrupt lines, index summaries + offset load |
| `main` | 22 | CLI definition, env/flag/subcommand documentation anti-drift, log filter parsing, panic hook, SIGPIPE/exit-code behaviour |
| `panic_hook_tests` | 3 | panic message credential redaction |
| `sigpipe_tests` | 23 | one-shot SIGPIPE reset vs streaming keep-ignored, help/version write-failure exit, psql -c vs connection -c, whole-tree clap flag-collision validation, documented PGX_LOG_JSON values, every clap env binding documented in docs/environment.md and every documented env var still read somewhere in src/ and every env var read/set directly in code documented, every documented long flag present in the clap tree, every documented `pgx ...` invocation's subcommand path present in the clap tree, docs/ops-artifact/script/markdown-link anti-drift scans, README Cargo-features table vs Cargo.toml, every documented shell snippet parses under `bash -n`, every documented flag default matches clap help/defaults, every documented sql snippet is well-formed `;`-terminated statements |
| `tests` | 1 | crate-level smoke |

Mock-server tests (real TCP, fake downstream): Elasticsearch bulk
(delay/failure/per-item failure), webhook delivery (including a
blackhole endpoint that accepts and never answers — the shared
webhook client must time out instead of hanging the stream), KV
blackhole server (connect/write must time out),
DLQ replay to ES,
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
| `applier_reconnects_after_backend_termination_and_bounds_lock_wait` | `PGX_TEST_TARGET_URL` | Postgres sink applier reconnects after backend termination; lock wait bounded |
| `mutate_sink_reconnects_after_backend_termination` | `PGX_TEST_TARGET_URL` | graphql-mutate sink reconnects after backend termination, cache invalidated |
| `pool_reconnects_after_backend_termination` | `PGX_TEST_TARGET_URL` | GraphQL query pool slot reconnects after backend termination, cache invalidated |
| `query_rowset_capped_env_gated` | `PGX_TEST_TARGET_URL` | `query`/`export --limit` enforced while streaming, connection reusable after early stop |
| `pool_result_cap_env_gated` | `PGX_TEST_TARGET_URL` | GraphQL resolver result row/byte cap fails loud, pooled connection reusable after refusal |

The nine PostgreSQL tests are wired into the CI `integration` job,
which sets both URL env vars against its PostgreSQL service container
and asserts exactly 9 passed, so a renamed test cannot silently drop
out of the filter. The three broker replay tests plus the RabbitMQ
publisher-confirm test are wired the same way against the
RabbitMQ/Elasticsearch service containers and the NATS container the
job starts, asserting exactly 4 passed. The Kafka send test is wired
the same way against the Kafka container the job starts
(`apache/kafka:3.9.1`, building the `kafka` feature first),
asserting exactly 1 passed; it also passed locally against Kafka
3.9.1 on 2026-12-24. Four of the PostgreSQL tests and the NATS replay
test also passed locally against real PostgreSQL 16 and
nats-server 2.15.4 on 2026-12-25 (5 passed, env vars set, so none
of them skipped vacuously).

## Not covered (known gaps, not hidden)

- **End-to-end streaming against real PostgreSQL**: covered piecemeal by
  the scripts below rather than one exhaustive suite. Snapshot+stream consistency under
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
  redelivery. A full server restart (slot surviving on disk) is
  covered locally by `scripts/fault_pg_restart.sh`: it creates its
  own throwaway cluster with initdb, crashes it
  (`pg_ctl stop -m immediate`, with a row inserted immediately before
  the crash) and clean-restarts it (`-m fast`), asserting the
  postmaster start time changes, the same pgx process reconnects on
  the same slot, and nothing is lost; it passed locally against real
  PostgreSQL 16.16 on 2026-12-27 (negative control with a fake
  binary fails). It is not wired into CI — the integration job
  cannot restart its service container from inside the job — and a
  minutes-long outage is still not exercised; backoff behaviour is
  unit-tested. Results count only once CI has run it.
  `scripts/semantics_pg.sh` (wired into the CI `integration` job)
  asserts the live shapes for no-primary-key tables (DELETE with
  `"old":{}`), DEFAULT vs FULL replica identity (including changing
  REPLICA IDENTITY mid-stream, DEFAULT -> FULL -> DEFAULT, with the
  DELETE/UPDATE old shape following each switch), unchanged TOAST,
  TRUNCATE flags, and mid-stream DDL — ADD COLUMN, DROP COLUMN
  (`schema_version` reverts to the pre-ADD hash, no `pg.dropped`
  placeholder in the event), RENAME COLUMN, ALTER COLUMN TYPE;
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
  sink under a huge transaction is covered by
  `scripts/applier_large_txn_pg.sh` (CI `integration` job): 100,000
  rows in one source transaction must land atomically (a poller
  sampling the target count never observes a partial count), then a
  large UPDATE and DELETE transaction land exactly; run locally
  against real PostgreSQL 16 (2026-12-27, PASS) — its first run
  caught every non-key UPDATE being skipped under REPLICA IDENTITY
  DEFAULT (pgoutput omits the old tuple when the key is unchanged),
  now fixed by addressing the row via the key columns learned from
  Relation events. In-progress transaction streaming is not covered.
  Results count only once CI has run it.
- **Sink outage**: `scripts/fault_sink_outage.sh` (wired into the CI
  `integration` job) points the webhook sink at a receiver returning
  500 for two inserted rows, then 200: the rows must be retried and
  dead-lettered without wedging the stream (same `Idempotency-Key` on
  every attempt), live delivery must resume on the same pgx process,
  and `dlq replay webhook` must deliver the outage rows under the
  same keys and drain the DLQ — after the live row, since DLQ
  recovery is not in-order with the live stream. Results count only
  once CI has run it.
- **NATS broker outage**: `scripts/fault_nats_outage.sh` (wired into
  the CI `integration` job, stops/starts the `pgx-nats` container)
  stops the broker mid-stream: two rows must retry (JetStream ack
  timeout) and dead-letter without wedging or killing pgx, live
  delivery must resume on the same process after restart, and
  `dlq replay nats` must drain the DLQ with `Nats-Msg-Id` equal to
  the stable `event_id`. Run locally against real PostgreSQL 16 and
  nats-server 2.15.4 (2026-12-25, PASS): the outage rows also
  reached the stream via the client's reconnect buffer, and the
  replay copies were dropped by JetStream's duplicate window — an
  ack timeout does not mean undelivered.
- **Elasticsearch outage**: `scripts/fault_es_outage.sh` (wired into
  the CI `integration` job, stops/starts the Elasticsearch service
  container) stops the cluster mid-stream: two rows must retry
  (transport error on the confirmed bulk push) and dead-letter
  without wedging or killing pgx, live delivery must resume on the
  same process after restart, and `dlq replay elasticsearch` must
  drain the DLQ, leaving exactly one document per row with
  `_id` equal to the stable `event_id`. Run locally against real
  PostgreSQL 16 with a stub Elasticsearch whose state survives the
  stop/start (2026-12-25, PASS; negative control with a fake binary
  fails); the real-cluster run counts once CI has run it.
- **RabbitMQ broker outage**: `scripts/fault_rabbitmq_outage.sh`
  (wired into the CI `integration` job, stops/starts the RabbitMQ
  service container) stops the broker mid-stream: two rows must
  retry and dead-letter without wedging or killing pgx, live
  delivery must resume on the same process after restart (the sink
  reconnects and redeclares its exchange — lapin does not reconnect
  on its own, and before this fix a broker restart wedged the sink
  on a dead channel for the life of the process), and
  `dlq replay rabbitmq` must drain the DLQ with `message_id` equal
  to the stable `event_id`. Publish/connect attempts are
  time-bounded (10 s; `connect_to_dead_broker_errors_instead_of_hanging`).
  Run locally against real PostgreSQL 16 and LavinMQ 2.12.1
  (2026-12-25, PASS; fake-binary negative control fails) — that
  proves the reconnect path against a real AMQP broker, but
  LavinMQ is not RabbitMQ, so the RabbitMQ run counts once CI has
  run it.
- **Kafka broker outage**: `scripts/fault_kafka_outage.sh` (wired
  into the CI `integration` job after the kill -9 Kafka step,
  stops/starts the Kafka container) covers both outage regimes: a
  short outage must be absorbed inside the producer's 120 s
  delivery budget (pgx alive, row not dead-lettered, delivered on
  the same process after restart), and a longer outage must
  dead-letter after the budget expires, with live delivery
  resuming on the same process and `dlq replay kafka` draining the
  DLQ under the same `pgx-event-id` header. Run locally against
  real PostgreSQL 16 and Kafka 3.9.1 (2026-12-25, PASS;
  fake-binary negative control fails); the CI run counts once CI
  has run it.
- **Lag gauges / alert rules**: `scripts/metrics_lag_pg.sh` (wired
  into the CI `integration` job) wedges the shell sink, writes 5k
  rows past it, and asserts `pgx_slot_lag_bytes` (>1 MiB) and
  `pgx_slot_retained_wal_bytes` rise while `pgx_ready`/
  `pgx_slot_active` stay 1; it also fails if
  `docs/prometheus-alerts.yml` references a series pgx does not
  export. Run locally against real PostgreSQL 16 (2026-12-25,
  PASS, lag 5,666,928 bytes; bogus-series negative control
  fails); the CI run counts once CI has run it.
- **Real brokers**: RabbitMQ/NATS/Elasticsearch DLQ replay and the
  Kafka idempotent send have env-gated tests wired into CI (above);
  replicate-path delivery to real brokers is covered by the
  per-sink kill -9 scripts below, while ack-loss dedupe inside one
  producer session still needs fault injection.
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
  `Nats-Msg-Id` == stable `event_id` on every copy.
  `scripts/fault_kill9_elasticsearch.sh` (same job) does the same
  against the Elasticsearch replicate sink, asserting exactly one
  document per row with `_id` == stable `event_id`; it also passed
  locally against real PostgreSQL 16 with a stub Elasticsearch
  (real-ES run still pending CI).
  `scripts/fault_kill9_kafka.sh` (same job, after Kafka starts and
  the binary is rebuilt with `--features kafka`) does the same
  against the Kafka sink, reading the topic back with
  kafka-console-consumer (print.headers + print.key) and asserting
  `pgx-event-id` header == stable `event_id` and record key ==
  table name on every copy; it passed locally against real
  PostgreSQL 16 + Kafka 3.9.1 on 2026-12-24 (negative control with
  a fake binary fails). That closes per-sink kill -9 for every
  replicate sink; ack-loss retry dedupe inside one producer
  session (Kafka idempotence, JetStream duplicate window) is still
  mechanism-level only. Results count only once CI has run the
  script against real PostgreSQL; the NATS script and the
  env-gated NATS replay test additionally passed locally against
  real PostgreSQL 16 + nats-server 2.15.4 on 2026-12-24.
- **MCP operations tools**: `scripts/mcp_slot_status_pg.sh` (wired
  into the CI `integration` job, which rebuilds with
  `--features mcp` for it) drives a real stdio MCP session against
  real PostgreSQL: `slot_status` must report `active=true` for a
  live replicate slot, then `active=false` with `lag_bytes > 0` and
  `retained_wal_bytes > 0` after replicate stops and rows are
  written unconsumed, `(not found)` for a missing slot, and list
  the slot when no name is given. Passed locally against PostgreSQL
  16.16 on 2026-12-24; CI results count once the job has run it.
  `dlq_status` is unit/smoke-tested only.
- **TLS**: live handshake verified locally 2026-12-25 against
  PostgreSQL 16 with `ssl=on` and a private-CA server certificate:
  `--tls` without the CA fails verification (`UnknownIssuer`), with
  `PGX_TLS_CA` set the replication stream delivers events. The
  Postgres sink applier was verified the same day against the same
  setup: target `sslmode=require` without the CA fails
  (`UnknownIssuer`, no plain downgrade), with `PGX_TLS_CA` the row
  lands and `pg_stat_ssl` shows TLSv1.3. Broker TLS was exercised
  the same day via `dlq replay` against private-CA servers: NATS
  2.15.4 (`tls://`, JetStream) and LavinMQ 2.12.1 (`amqps://`, AMQP
  substitute, not RabbitMQ itself) both fail `UnknownIssuer`
  without the bundle and deliver with `PGX_TLS_CA` set. Kafka
  SASL_SSL has construction-level tests only; no live SSL broker
  run yet. Hostname verification (verify-full, not just chain) was
  verified locally 2026-12-27 against PostgreSQL 16.16 `ssl=on`
  with a private-CA certificate valid for `localhost` only: dialing
  `127.0.0.1` fails (`certificate not valid for name`), dialing
  `localhost` streams. The raw replication upgrade is pinned by the
  `tls_upgrade_verifies_hostname_against_dialed_host` unit test
  (scripted rustls peer, fixture CA/leaf); the control-plane path
  goes through tokio-postgres-rustls with the same host name.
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
  counts are rejected before allocation; backend-message framing
  rejects hostile lengths from the header alone, and SCRAM
  server-first/server-final parsing has its own mutation sweep plus a
  hard cap on the server-chosen iteration count), but no
  coverage-guided fuzzing (needs a nightly toolchain + cargo-fuzz,
  neither present in the dev environment; the deterministic sweeps
  cover the known corpus neighbourhood). `scripts/soak_pg.sh` is the long-run harness (sustained
  writes, RSS + slot-lag sampling, completeness / single-session /
  drained-lag assertions, RSS-growth budget asserted on runs
  >= 300s); CI runs only its 60s smoke form. A local 600s run
  against PostgreSQL 16.16 (200 rows/s, 120k rows, stdout sink)
  passed on 2026-12-25: no loss/dup, one session, lag drained,
  RSS median growth first-third to last-third 66 KiB
  (10642 -> 10708 KiB, budget 64 MiB). The full default 3600s run
  also passed locally on 2026-12-26 against PostgreSQL 16.16
  (200 rows/s, 720k rows, stdout sink): no loss/dup, unique
  event_ids, zero delivery failures, one session, final lag drained
  (344,264 B < 1 MiB), RSS median first-third 5,632 KiB to
  last-third 4,176 KiB (growth -1,456 KiB, i.e. no growth after
  warm-up). Longer-than-1-hour and broker-sink soak remain
  unmeasured.

The operator-facing view of the same evidence — per failure mode and
per sink, graded by what backs each claim — is
[failure-modes.md](failure-modes.md).

Closing these needs CI with real services; until then the delivery
guarantee table in the README marks each such cell as unverified
rather than claiming it.
