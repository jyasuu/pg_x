# Failure modes: what happens, and what proves it

One table per question an operator actually asks: *when X breaks, what
does pgx do, and what evidence backs that claim?* The per-sink key
propagation table lives in the README
([Delivery semantics](../README.md#delivery-semantics-at-least-once--event_id));
this document adds the failure-mode axis and grades every claim by the
evidence behind it. It does not upgrade any claim: a cell marked
"CI script, not yet run" is a script that exists and is wired into CI,
not a result.

## Evidence grades

| Grade | Meaning |
|---|---|
| **Unit/mock** | A named test in `cargo test --all-features` exercises the mechanism (mock downstream where noted). Verified locally. |
| **CI script** | A `scripts/*.sh` assertion wired into the CI `integration` job against real PostgreSQL/brokers. Counts as evidence only once CI has run it green; until then it proves the assertion exists, not that it passes. |
| **Env-gated** | A named test that runs only when its `PGX_TEST_*` env var points at a real service; green without the env var means skipped. See [testing.md](testing.md). |
| **Mechanism only** | The behaviour follows from the design (slot LSN, ack timing) but no test exercises that exact window yet. Stated, not hidden. |

## Failure modes

| Failure | Expected behaviour | Evidence | Grade |
|---|---|---|---|
| pgx killed (`kill -9`) mid-delivery | Restart on the same slot redelivers everything not acked to PostgreSQL; nothing committed is lost; redelivered events keep the same `event_id` | `scripts/fault_kill9.sh` (stdout sink, second kill with a row inserted immediately before it) | CI script |
| pgx stopped cleanly (SIGTERM) during snapshot copy | Slot is dropped, so a re-run redoes the initial sync instead of silently streaming past a half-copied snapshot | Signal watcher installed before the copy phase; `until_shutdown_interrupts_a_pending_future`, `until_shutdown_returns_none_when_already_signalled` | Unit/mock (copy-phase end-to-end needs real PG) |
| SIGTERM during backfill | Cursor stays at the last fully delivered chunk; resume re-sends at most one chunk | `--backfill-state` chunk-boundary atomic save; `backfill_resume_env_gated` | Env-gated |
| SIGTERM while streaming | In-flight delivery finishes and flushes before exit; a slow sink (e.g. Kafka's 120 s delivery budget) can delay the stop | `ends_cleanly_on_shutdown`, `shutdown_during_backoff_ends_cleanly` | Unit/mock |
| PostgreSQL connection drops / walsender dies | Same process reconnects on the same slot with backoff; rows committed during the outage are delivered; redelivery keeps `event_id` | `scripts/fault_pg_disconnect.sh` (terminates the walsender twice; fails if it terminated zero backends, so it cannot pass vacuously) | CI script |
| Full PostgreSQL server restart | Slot survives on disk (PostgreSQL's guarantee, not pgx's); pgx reconnects as above | Same reconnect path as connection drop; server restart itself is not exercised in CI (service container cannot be restarted from inside the job) | Mechanism only |
| Sink returns errors / is down (webhook) | Retried with backoff, then dead-lettered; the stream is not wedged by one failing row; every attempt carries the same `Idempotency-Key`; after recovery, live delivery resumes on the same process | `scripts/fault_sink_outage.sh` | CI script |
| DLQ replay after an outage | Replays under the original idempotency keys and drains the DLQ, but **not in order** with the live stream: newer live rows arrive before replayed older ones. Consumers must dedupe/order on `event_id` | `scripts/fault_sink_outage.sh` asserts the out-of-order arrival explicitly | CI script |
| Crash after sink accepted a DLQ replay, before the record is removed | The record replays again (at-least-once); the stable key lets the sink/consumer dedupe | Replay key derivation tests in README evidence list; broker replay-twice tests (`rabbitmq_replay_against_real_broker`, `elasticsearch_replay_against_real_broker`, `nats_replay_against_real_broker`) | Env-gated (wired into CI, asserting exactly 3 passed) |
| Long transaction open while others commit | Uncommitted rows never leak; the long transaction's rows arrive after concurrent commits, in commit order | `scripts/large_txn_pg.sh` | CI script |
| Very large transaction (100k rows) | Delivered complete, in row order, unique `event_id`s, inside one BEGIN/COMMIT bracket, stream continues after | `scripts/large_txn_pg.sh` (peak RSS printed, not asserted) | CI script |
| Writes concurrent with initial snapshot | Applying delivered events in order reconstructs the exact final state; no `(op, id)` delivered twice at the snapshot/stream seam, whichever side of the consistent point each write landed on | `scripts/snapshot_stream_pg.sh` (50k seed, concurrent insert/update/delete) | CI script |
| No-primary-key table, replica-identity shapes, unchanged TOAST, TRUNCATE, ADD COLUMN mid-stream | DELETE with no replica identity decodes as `"old": {}` (row not identifiable — stated, not papered over); `schema_version` changes on DDL | `scripts/semantics_pg.sh`; decoder unit tests | CI script + Unit/mock |
| Malformed / hostile wire input | Protocol error, never a panic or giant allocation; hostile counts are rejected against remaining buffer bytes before allocating | `malformed_input_never_panics`, `malformed_copy_data_and_boundary_never_panic`, `parse_data_row_rejects_hostile_counts` (deterministic truncation + seeded-mutation sweep; no coverage-guided fuzzing yet) | Unit/mock |
| Elasticsearch bulk write fails or is slow | Message is acked only after ES confirms the bulk write; failure nacks for redelivery instead of requeueing in memory, so a crash cannot lose an acked document | `confirmed_push_waits_for_es_answer`, `confirmed_push_failure_is_reported_not_requeued`, `confirmed_per_item_failure_settles_only_failed_waiter` (mock ES) | Unit/mock |
| Postgres sink target committed, ack to source lost | Redelivered INSERT is a no-op (`ON CONFLICT DO NOTHING` default); `--on-conflict error` restores strict plain INSERTs | `redelivered_txn_is_noop_with_do_nothing`, `redelivered_txn_fails_in_error_mode`; `redelivery_against_real_postgres` | Unit/mock + Env-gated |
| Kafka ack lost inside the producer | Producer idempotence (`enable.idempotence`, `acks=all`) dedupes the producer's own retries at the broker; a redelivery after pgx restart is a new send and appends again | `producer_config_enables_idempotence_with_required_settings`, `librdkafka_accepts_the_idempotent_producer_config`; `send_against_real_broker_when_configured` | Unit/mock + Env-gated (Kafka not in CI) |
| Slot lag grows (slow/absent sink) | WAL is retained by the slot — the durable buffer is PostgreSQL, not a pgx queue; lag/retained WAL are exported as metrics gauges for alerting. Disk exhaustion on the source is the operator's bound to watch | Metrics gauges (slot monitor); [backpressure.md](backpressure.md) per-path bounds | Unit/mock (gauge values against real PG unmeasured) |

## Per-sink crash window

What a crash *after the sink accepted the event but before the ack
reached PostgreSQL* produces, per sink. Key propagation details and
the test names behind each row are in the README table; this is the
same content organised by the crash question.

| Sink | After-crash redelivery | Dedupe available | Grade |
|---|---|---|---|
| `stdout` | Printed again | Downstream on `event_id` | CI script (`fault_kill9.sh`) |
| `shell` | Command runs again | Script checks `PGX_EVENT_ID` | Unit/mock |
| `webhook` | POSTed again, same `Idempotency-Key` | Receiver honours the header | CI script (`fault_sink_outage.sh`, outage path) |
| `rabbitmq` | Published again; broker does not dedupe. Slot acked only after publisher confirm of a routed (`mandatory`), persistent message; unroutable publish errors instead of dropping | `consume --idempotent` on `message_id` | CI script (`fault_kill9_rabbitmq.sh`) + Unit/mock + Env-gated replay/confirm |
| `kafka` | Appended again after restart (producer-session dedupe does not span restarts) | `consume --idempotent` on `pgx-event-id` header | Unit/mock + Env-gated send |
| `nats` | Republished with same `Nats-Msg-Id` | JetStream duplicate window; `consume --idempotent` | CI script (`fault_kill9_nats.sh`, also run locally vs real PG 16 + NATS 2.15.4) + Unit/mock + Env-gated replay |
| `parquet` / `iceberg` | Unflushed batch redelivered (ack capped at last flush); flushed rows appended again | Merge on `_pgx_event_id` when reading (iceberg values not yet read back in a test; iceberg catalog is in-memory, metadata does not survive restart) | Unit/mock (`ack_never_passes_sink_durable_watermark`, `failed_flush_rebuffers_instead_of_dropping`) |
| `postgres` | INSERT no-op by default; UPDATE/DELETE re-apply harmlessly | Built in (`ON CONFLICT DO NOTHING`) | Unit/mock + Env-gated |
| Elasticsearch (listen/consume) | Redelivered; stable `_id` overwrites | Built in (ack only after ES confirms) | Unit/mock (mock ES) |

## Not covered yet

- Per-sink `kill -9` ack-loss windows against real Kafka /
  Elasticsearch (stdout, RabbitMQ and NATS have kill -9 scripts; the
  rest is mechanism-level tests).
- Broker-sink outage (the outage script covers webhook; broker
  backpressure behaviour is documented in
  [backpressure.md](backpressure.md), not fault-tested live).
- Full PostgreSQL server restart and minutes-long outages.
- Coverage-guided fuzzing and multi-hour soak (memory/lag drift).
- TLS handshakes against real PostgreSQL/brokers.

Each of these is listed in [testing.md](testing.md) as well; when one
closes, both documents and the grade in the tables above change in the
same commit.
