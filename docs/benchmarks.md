# Benchmarks

Reproducible performance evidence for pgx. Every number here comes from
`scripts/bench.sh` on the stated host; re-run it to check. Numbers are
not marketing: the scope limits below are part of the result.

## How to run

```bash
scripts/bench.sh          # default stage sizes
scripts/bench.sh 50000    # override per-stage event count (PGX_BENCH_N)
```

The harness is a set of `#[ignore]`d release-mode tests
(`src/commands/replicate/bench.rs`), run single-threaded so stages do
not compete for CPU. It needs no PostgreSQL and no broker, except the
RabbitMQ, Kafka, and NATS stages, which run only when
`PGX_BENCH_AMQP_URL` / `PGX_BENCH_KAFKA_BROKERS` /
`PGX_BENCH_NATS_URL` point at a broker (they print a SKIPPED line
otherwise). The Kafka stage additionally needs `--features kafka`
(not a default feature — it links librdkafka), so run it directly:

```bash
PGX_BENCH_AMQP_URL=amqp://guest:guest@127.0.0.1:5672/%2f \
PGX_BENCH_NATS_URL=nats://127.0.0.1:4222 scripts/bench.sh
PGX_BENCH_KAFKA_BROKERS=127.0.0.1:9092 \
  cargo test --release --features kafka bench_kafka_confirmed -- --ignored --nocapture
```

## Workload

One fixed event for every stage: a `public.orders` insert, six text
columns (`id`, `status`, `amount`, `email`, `note`, `customer_name`),
with `event_id` and `schema_version` set — the shape the replicate
session hands to a sink. The harness prints the exact JSON byte length.

## Stages and what they mean

| Stage | Measures | Why it matters |
|---|---|---|
| serialize json | `serde_json::to_vec` of the event | Floor cost every JSON sink pays |
| serialize to writer | `serde_json::to_writer` to a sink | The stdout sink's core cost |
| clone+where+drop/rename/mask+serialize | Full local pipeline: owned-event clone, `--where` predicate, `--drop-cols`/`--rename`/`--mask-cols`, then serialize | What enabling filter/transform costs per event |
| webhook sequential | One HTTP POST in flight at a time to a local keep-alive server, `Idempotency-Key` set, retries off; throughput + p50/p99 latency | The replicate session delivers one event, waits for sink confirmation, then acks — so single-stream webhook throughput is bounded by round-trip latency, by design (ack safety over pipelining) |
| elasticsearch confirmed sequential | Ack-confirmed ES pushes (`push_raw`, `_id` = event id) one at a time against a stub `_bulk` endpoint that confirms instantly; throughput + p50/p99 latency | The ack-safe ES path resolves only after ES confirms, so sequential delivery is one `_bulk` POST per event — this measures what that correctness costs on loopback |
| elasticsearch confirmed 8-concurrent | Same stub, 8 tasks pushing concurrently through the shared bulk buffer | Pushes arriving while a flush is in flight coalesce into shared batches; against an instant stub this barely helps (loopback is already fast) — the gain appears when real ES latency gives batches time to form |
| rabbitmq confirmed sequential | Publisher-confirm publishes (mandatory, persistent, durable queue, `message_id` + `pgx-event-id` header) one at a time to a real broker via `PGX_BENCH_AMQP_URL`; throughput + p50/p99 latency | The replicate RabbitMQ sink's single-stream ceiling: the slot acks only after the broker confirm, which covers routing and persistence — unlike the stub stages, broker disk behaviour is inside this number |
| rabbitmq confirmed 8-handles | Same broker, 8 publisher handles (connection+channel each) publishing concurrently | One handle serializes publishes by design (its lock makes reconnect-after-failure race-free), so parallel throughput comes from parallel sessions/handles, not tasks sharing a handle |
| kafka confirmed sequential | Idempotent-producer sends (`acks=all`, record key = table name, `pgx-event-id` header) one at a time to a real broker via `PGX_BENCH_KAFKA_BROKERS`; throughput + p50/p99 latency | The replicate Kafka sink's single-stream ceiling: the slot acks only after the broker ack, and librdkafka's default `linger.ms` batching delay is inside every sequential send |
| kafka confirmed 8-concurrent shared producer | Same broker, 8 tasks sending concurrently through one shared producer | A librdkafka producer is built for concurrent sends and batches them, so pipelining recovers throughput without extra sessions — unlike the RabbitMQ handle |
| nats confirmed sequential | JetStream publishes (unique `Nats-Msg-Id` + `pgx-event-id` per event) one at a time to a real server via `PGX_BENCH_NATS_URL`, each waiting for the persistence ack; throughput + p50/p99 latency | The replicate NATS sink's single-stream ceiling: the slot acks only after JetStream persists, so broker disk behaviour is inside this number |
| nats confirmed 8-concurrent shared handle | Same server, 8 tasks publishing concurrently through one shared handle/connection | The client multiplexes over one connection, so pipelining recovers throughput without extra sessions |

## Scope limits (read before quoting)

- **No end-to-end claim.** WAL decoding, PostgreSQL, network, and real
  broker latency are not in these numbers. End-to-end throughput needs
  a live PostgreSQL and is measured separately (env-gated tests); until
  then this document does not state an end-to-end events/sec figure.
- **Sequential webhook is a ceiling, not a bug.** Ack-after-confirm is
  what makes redelivery safe. Against a remote webhook with 20 ms RTT,
  a single stream tops out near 50 events/sec regardless of CPU; use a
  broker sink (RabbitMQ/Kafka/NATS) or fan-out for high-rate streams.
- **Local loopback webhook** removes network variance but also removes
  TLS and receiver processing time; treat it as pgx-side overhead only.
- **Stub Elasticsearch** confirms `_bulk` instantly and indexes
  nothing. Real ES adds indexing, refresh, and shard latency per
  request, so production ES throughput will be lower and batching
  (concurrent pushes, fan-out) matters more than these numbers
  suggest. The stub numbers bound pgx-side overhead of the
  ack-confirmed path only.
- **RabbitMQ stage broker identity matters.** The recorded numbers
  below were measured against LavinMQ 2.12.1 (AMQP-compatible), not
  RabbitMQ itself, on loopback with the broker data directory on the
  same host. A real RabbitMQ, clustered/quorum queues, or network
  separation will change the confirm latency; re-run the stage
  against your broker before quoting it.
- **Kafka stage broker shape matters.** The recorded numbers below
  were measured against a single-node KRaft Kafka 3.9.1 on loopback
  (replication factor 1, `min.insync.replicas=1`), so `acks=all`
  waited for one broker's log append, not a replicated ISR. A
  multi-broker cluster, higher `min.insync.replicas`, or network
  separation will change the ack latency; re-run the stage against
  your cluster before quoting it. The sequential number also
  includes librdkafka's default `linger.ms` (5 ms) — it is the
  ceiling of the sink as shipped, not of Kafka.
- **NATS stage server shape matters.** The recorded numbers below
  were measured against a single nats-server 2.15.4 with JetStream
  file storage on loopback (replication factor 1). A clustered
  JetStream (R3) ack waits for quorum replication and will be
  slower; re-run the stage against your deployment before quoting
  it. Message ids are unique per publish — reusing one id would hit
  JetStream's dedupe window and ack without storing.
- Single host, single run set: expect ±10–20% between runs on shared
  hardware. Compare orders of magnitude, not third digits.

## Competitor comparison

Not included, deliberately. Sequin and pgstream publish their own
figures under their own workloads; quoting those next to pgx numbers
from a different workload would not be a comparison. A same-workload
head-to-head needs all three running against the same PostgreSQL with
the same sink, which requires infrastructure (Docker / live services)
outside this harness. Until that exists, this document makes no
"faster/slower than X" claim.

## Results

Host: Linux x86_64, AMD EPYC 9D25 (shared vCPU), rustc 1.100.1,
default features, release profile. Two consecutive runs, 2026-12-23;
ranges show run-to-run spread. Workload event: 245 bytes JSON.

| Stage | ns/event | events/sec |
|---|---|---|
| serialize json | 267–279 | 3.59–3.74M |
| serialize to writer (stdout sink) | 81–82 | 12.2–12.3M |
| clone+where+drop/rename/mask+serialize | 1161–1184 | 0.84–0.86M |
| webhook sequential (local keep-alive) | 17476–18656 | 53.6–57.2k |

Webhook per-event latency (n=2000): p50 ≈ 16.9 µs, p99 26–60 µs.

Elasticsearch stages added 2026-12-27, same host class, two
consecutive runs (n=2000):

| Stage | ns/event | events/sec |
|---|---|---|
| elasticsearch confirmed sequential (stub `_bulk`) | 19678–20616 | 48.5–50.8k |
| elasticsearch confirmed 8-concurrent (stub `_bulk`) | 19077–20297 | 49.3–52.4k |

Elasticsearch per-event latency (sequential): p50 ≈ 18.9 µs,
p99 30–52 µs — the same order as the webhook stage, i.e. the
ack-confirmed `_bulk` round trip costs no more pgx-side overhead
than a plain webhook POST on loopback. (An early run of this stage
showed ~41 ms/event; that was the stub writing response head and
body as two small writes, tripping Nagle against the client's
delayed ACK — a harness artifact, fixed by coalescing the stub's
response into one write. Real servers coalesce; a receiver that
doesn't will impose that stall on any client.)

RabbitMQ stages added 2026-12-27, same host class, broker =
LavinMQ 2.12.1 on loopback (see scope limits), two consecutive runs
(n=2000):

| Stage | ns/event | events/sec |
|---|---|---|
| rabbitmq confirmed sequential (real broker) | 51984–53118 | 18.8–19.2k |
| rabbitmq confirmed 8-handles (real broker) | 17815–22356 | 44.7–56.1k |

RabbitMQ per-event latency (sequential): p50 46–48 µs, p99 82–90 µs,
with a ~6.5 ms max in both runs (broker persistence batching). The
sequential confirm round trip is ~2.7× the loopback webhook/ES-stub
POST — that difference is the broker actually routing and persisting
each message before confirming, which is exactly what the slot ack
waits for. Eight handles recover roughly 2.5–3×, so a single
replicate stream tops out near 19k events/sec into this broker;
higher rates need parallel streams (fan-out / partitioned slots),
not a faster local pipeline.

NATS stages added 2026-12-27, same host class, server =
nats-server 2.15.4 JetStream file storage on loopback (see scope
limits), two consecutive runs (n=2000):

| Stage | ns/event | events/sec |
|---|---|---|
| nats confirmed sequential (real server) | 34495–41327 | 24.2–29.0k |
| nats confirmed 8-concurrent shared handle (real server) | 12562–13630 | 73.4–79.6k |

NATS per-event latency (sequential): p50 31–36 µs, p99 91–115 µs.
The JetStream persistence ack round trip sits between the loopback
webhook/ES-stub POST (~19–21 µs) and the RabbitMQ/LavinMQ confirm
(~52–53 µs): a single replicate stream tops out near 24–29k
events/sec into this server, and 8-way pipelining on one connection
recovers roughly 3×. (An early run reusing one `Nats-Msg-Id` showed
~29–33 µs sequential — that was JetStream's dedupe window acking
without storing; the stage now sends a unique id per publish, like
the real sink.)

Kafka stage added 2026-12-27 but **not yet measured**: the local
single-node Kafka 3.9.1 broker currently fails to start in the
development environment (controller registration
`OutOfMemoryError` in `NetworkReceive`, reproduced with fresh data
directories, multiple ports, and heap sizes — an environment
regression, also seen 2026-12-25). The stage is env-gated and
prints SKIPPED without `PGX_BENCH_KAFKA_BROKERS`; numbers will be
recorded here once measured against a real broker. Until then this
document makes no Kafka throughput claim.

Reading: the local pipeline (filter/transform/serialize) sustains
~0.85M events/sec per stream on this host, so CPU is not the ceiling
for realistic CDC rates; sink round-trip latency is (see scope limits).
Re-run `scripts/bench.sh` on your hardware before capacity planning.
