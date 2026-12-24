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
not compete for CPU. It needs no PostgreSQL and no broker.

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

Reading: the local pipeline (filter/transform/serialize) sustains
~0.85M events/sec per stream on this host, so CPU is not the ceiling
for realistic CDC rates; sink round-trip latency is (see scope limits).
Re-run `scripts/bench.sh` on your hardware before capacity planning.
