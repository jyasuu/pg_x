# Deployment footprint

pgx is a single binary with no required external state: progress lives
in the PostgreSQL replication slot, the DLQ is a local file. There is
no state database to run (compare Sequin, which stores state in
PostgreSQL) and no Kafka / Kafka Connect cluster (compare Debezium).

Measured 2026-12-23 on x86_64 Linux, release profile (`lto`, `strip`,
`codegen-units = 1`). Reproduce with `scripts/measure-footprint.sh`.
Startup is the median of 30 `--version` runs; peak RSS is the maximum
resident set of those runs. Idle/loaded RSS of a running `replicate`
process needs a live PostgreSQL and is not measured here yet.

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
