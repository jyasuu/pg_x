# Environment variables

Every environment variable pgx reads, in one place. `--help` also shows
the variable bound to each flag (`[env: NAME=]`); this page exists so
the full surface can be audited at once — for example before putting
pgx under systemd, Docker, or a CI secret scope. A test
(`every_clap_env_var_is_documented` in `src/main.rs`) walks the whole
clap command tree and fails if a flag gains an `env = "..."` binding
that is not listed here.

Precedence: an explicit flag beats the environment variable. Variables
whose value is a URL may embed credentials; pgx redacts credentials
from its own log/error output, but the environment itself is visible to
other processes of the same user — prefer a config profile
(`~/.pgx/config.toml`, created `0600`) for long-lived secrets.

## Connection and logging (all commands)

| Variable | Flag | Meaning |
|---|---|---|
| `DATABASE_URL` | `-U/--url` (before the subcommand) | PostgreSQL connection URL |
| `PGX_LOG_JSON` | `--log-json` | `1`/`true` = newline-delimited JSON logs |
| `RUST_LOG` | — | Log filter (e.g. `info`, `pgx=debug`); unset/empty = `info`, invalid values fall back to `info` with a warning |
| `PGX_DLQ_PATH` | `dlq --path`, `--dlq-path` on streaming commands | Dead-letter queue file (default `~/.pgx/dlq.jsonl`) |

## TLS

| Variable | Meaning |
|---|---|
| `PGX_TLS_CA` | CA bundle (PEM) for PostgreSQL TLS; also roots `amqps://` / `tls://` / `wss://` broker connections |
| `PGX_TLS_CERT` / `PGX_TLS_KEY` | Client certificate/key pair (PEM): PostgreSQL mTLS, and client identity on TLS broker/webhook/ES endpoints |
| `PGX_TLS_P12` / `PGX_TLS_P12_PASSWORD` | PKCS#12 client identity for the RabbitMQ `amqps://` sink (lapin accepts no PEM identity); plain `amqp://` ignores it |
| `PGSSLROOTCERT` / `PGSSLCERT` / `PGSSLKEY` | libpq spellings of the three above, honored as fallbacks |

## Sink and source endpoints

Shared names across `replicate`, `listen`, `consume`, `export`, and
`dlq replay`: setting one in the environment feeds every command that
has the matching flag, so a single export can configure a whole
pipeline — and can also surprise a command you did not mean to point
at that endpoint. Check `--help` for the exact flag in each command.

| Variable | Endpoint |
|---|---|
| `WEBHOOK_URL` | Webhook sink `--url` |
| `AMQP_URL` | RabbitMQ (`amqp://…`) |
| `KAFKA_BROKERS` | Kafka bootstrap brokers |
| `NATS_URL` | NATS server |
| `ES_URL` | Elasticsearch (`replicate`/`listen`/`consume`/`export`) |
| `ELASTICSEARCH_URL` | Elasticsearch (`dlq replay` only — note the different name) |
| `KV_URL` | Redis/Memcached KV sink (`consume`) |
| `EMBED_URL` | Embedding API base URL (`consume`) |
| `MUTATE_TARGET_URL` | Target PostgreSQL for the GraphQL-mutate sink (`consume`) |
| `PGX_REPLICATE_TARGET_URL` | Target PostgreSQL for the `replicate postgres` sink and `dlq replay postgres` |

## `replicate` tuning

| Variable | Flag |
|---|---|
| `PGX_BACKFILL_STATE` | `--backfill-state` resumable-backfill cursor file |
| `PGX_METRICS_ADDR` | `--metrics-addr` Prometheus/health endpoint |
| `PGX_BUFFER_EVENTS` | `--buffer-events` bounded in-flight buffer |
| `PGX_REPLICATE_MAX_RECONNECT_ATTEMPTS` | `--max-reconnect-attempts` (0 = infinite) |
| `PGX_REPLICATE_RECONNECT_BASE_MS` | `--reconnect-base-ms` |
| `PGX_REPLICATE_RECONNECT_MAX_MS` | `--reconnect-max-ms` |

## `listen` tuning

| Variable | Flag |
|---|---|
| `PGX_MAX_RECONNECT_ATTEMPTS` | `--max-reconnect-attempts` (0 = infinite) |
| `PGX_RECONNECT_BASE_MS` | `--reconnect-base-ms` |
| `PGX_RECONNECT_MAX_MS` | `--reconnect-max-ms` |

Note the asymmetry: `listen` uses the unprefixed `PGX_RECONNECT_*`
names, `replicate` the `PGX_REPLICATE_RECONNECT_*` names. Setting only
one family does not tune the other command.

## Kafka producer properties

| Variable | Meaning |
|---|---|
| `PGX_KAFKA_PROPERTIES` | Extra librdkafka properties for the Kafka producer, semicolon-separated `key=value` (the SASL_SSL path for managed Kafka); delivery-guarantee properties pgx owns are rejected, not overridden |

## Variables pgx sets for shell sinks

These are outputs, not inputs: the shell sink (and `dlq replay shell`)
receives each event through them. Operator `--env` entries using these
names are rejected, since pgx would overwrite them per event.

`PGX_PAYLOAD` (full event JSON), `PGX_OP`, `PGX_SCHEMA`, `PGX_TABLE`,
`PGX_TABLES`, `PGX_LSN`, `PGX_NEW`, `PGX_OLD`, `PGX_XID`,
`PGX_EVENT_ID`, `PGX_SOURCE`, `PGX_PID`, `PGX_EVENT_TYPE`,
`PGX_SCHEMA_VERSION`; DLQ replay adds `PGX_DLQ_ID`,
`PGX_SINK_KIND`, `PGX_CHANNEL`, `PGX_TOPIC`.

## Test and benchmark only

Not read in normal operation: `PGX_TEST_SOURCE_URL`,
`PGX_TEST_TARGET_URL`, `PGX_TEST_AMQP_URL`, `PGX_TEST_ES_URL`,
`PGX_TEST_KAFKA_BROKERS`, `PGX_TEST_NATS_URL` (env-gated integration
tests) and `PGX_BENCH_N`, `PGX_BENCH_AMQP_URL`,
`PGX_BENCH_KAFKA_BROKERS`, `PGX_BENCH_NATS_URL` (see
[benchmarks.md](benchmarks.md)).
