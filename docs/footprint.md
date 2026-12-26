# Deployment footprint

pgx is a single binary with no required external state: progress lives
in the PostgreSQL replication slot, the DLQ is a local file. There is
no state database to run (compare Sequin, which stores state in
PostgreSQL) and no Kafka / Kafka Connect cluster (compare Debezium).

Measured 2026-12-23 on x86_64 Linux, release profile (`lto`, `strip`,
`codegen-units = 1`). Reproduce with `scripts/measure-footprint.sh`.
Startup is the median of 30 `--version` runs; peak RSS is the maximum
resident set of those runs.

Running-process RSS (2026-12-24, PostgreSQL 16.16, default build,
13,387,040-byte binary, `replicate ... stdout` to a file; reproduce
with `scripts/footprint_rss_pg.sh`, two runs):

- idle (streaming, no writes, 5 s): median 10.0–10.1 MiB, max same
- loaded (50,000 rows inserted in 1,000-row batches, all delivered):
  median 10.2–10.3 MiB, max 10.3 MiB

That is the pgx process alone (VmRSS), not PostgreSQL. A broker sink
(RabbitMQ/Kafka/ES) adds its client buffers and is not measured here;
neither is a snapshot/backfill copy phase. Large single transactions
are buffered whole (see `docs/backpressure.md`), so loaded RSS scales
with transaction size, not with total rows streamed.

| build | features | binary (MiB) | startup median (ms) | peak RSS (MiB) | direct deps | total deps |
|---|---|---:|---:|---:|---:|---:|
| minimal | `--no-default-features` (shell/stdout sinks) | 5.5 | 1.7 | 12.3 | 26 | 167 |
| core | minimal + `rabbitmq,webhook,elasticsearch,nats` | 10.9 | 3.5 | 12.4 | 29 | 289 |
| default | core + `kv,embed` | 12.3 | 2.0 | 12.3 | 34 | 372 |
| default+mcp | default + `mcp` | 14.8 | 2.1 | 12.5 | 37 | 390 |

Notes:

- The CDC core (RabbitMQ / webhook / Elasticsearch / NATS) is the
  `core` build: 10.9 MiB, ~2 ms startup, no external services.
- `parquet` (arrow) and `excel` are opt-in: they roughly doubled the
  binary when they were in `default` (22.2 MiB / 418 deps). Removing
  them from `default` (2026-12-23) brought the default build to
  12.3 MiB / 372 deps; enable with `--features parquet,excel`.
- `mcp` adds 2.5 MiB / 18 deps on top of default; it is opt-in.
- `minijinja`/`toon-format` (embed templates) and `async-memcached`
  (memcached KV sink) are feature-gated behind `embed`/`kv`. Before
  gating, even the minimal build compiled vendored OpenSSL and carried
  269 total deps (5.9 MiB); after gating it is 167 deps (5.4 MiB), and
  `core` dropped 368 → 289 deps. The vendored `openssl-sys` dependency
  itself was removed entirely in the 2026-12-23 audit round
  (async-memcached 0.11 no longer pulls it via toxiproxy).
- `tokio` is declared with only the features pgx uses (`macros`,
  `rt-multi-thread`, `sync`, `time`, `net`, `io-util`, `signal`,
  `process`) instead of `full`. Measured 2026-12-25: no size or
  dependency-count change in the minimal build (6,069,360 →
  6,069,848 bytes, 179 total deps by `cargo tree -e normal`), because
  transitive dependencies already enable the remaining tokio features.
  The explicit list documents actual need and keeps future dependency
  drops able to shrink the build; it is not a size win today.

- Operator display dependencies (comfy-table, indicatif, colored) are
  behind the `pretty` feature (in `default`). Measured 2026-12-25:
  minimal build 6,108,392 → 5,874,616 bytes (-3.8%) and 214 → 199
  total deps (`cargo tree -e normal`, including pgx itself) with them
  gated out — crossterm/console/unicode-width and friends leave the
  CDC build. Without `pretty`, query tables render as plain aligned
  columns, export progress is a stderr line, and color call sites are
  identity (no ANSI in piped output). Default build is unchanged.

- Release profile grading (measured 2026-12-25, minimal build,
  x86_64): the default `release` profile is opt-level 3 + LTO +
  strip (5,875,736 bytes). `opt-level = "s"` shrinks it to
  4,485,456 bytes (-24%) and `"z"` to 4,180,216 bytes (-29%), but
  the pipeline bench (`bench_serialize_and_pipeline`, 200k events)
  drops from 774k to 558k events/sec at `"s"` (-28%; JSON
  serialization alone 300 -> 843 ns/event). That is still far above
  the sequential ack-after-confirm sink ceiling, so `"s"` is offered
  as the opt-in `release-small` profile
  (`cargo build --profile release-small`) for footprint-sensitive
  deployments rather than made the default. `panic = "abort"` would
  save a further ~13% (5,101,272 bytes at opt-level 3) but is
  rejected: a panicking spawned task currently surfaces as a
  `JoinError` the session can log and recover from, and abort would
  turn any task panic into a whole-process exit. A static musl build
  (`--target x86_64-unknown-linux-musl`, opt-level 3) measures
  6,015,816 bytes (+2.4% over glibc) and runs with no dynamic
  loader, so a scratch/distroless image is possible; no image is
  built or verified here (containers cannot run in the development
  environment), and the kafka feature's librdkafka still needs its
  own static story.
