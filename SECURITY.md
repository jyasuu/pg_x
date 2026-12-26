# Security policy

`pgx` (this repo, `pg_x`) is a pre-1.0 tool (version `0.1.0`, no tagged
releases yet). This document states what is actually in place today; it
does not promise a response SLA or support window that does not exist.

## Reporting a vulnerability

Please do not open a public issue with exploit details. Use GitHub's
private vulnerability reporting for this repository if it is enabled
(Security tab → "Report a vulnerability"); if it is not available,
contact the repository owner through GitHub without posting the details
publicly, and agree on a private channel first.

Include the affected version or commit, the build features used, and a
minimal reproduction. There is no bug-bounty program.

## Supported versions

Only the latest `main` is supported. There are no maintained release
branches and no backports; fixes land on `main`. Versioning policy is in
[CHANGELOG.md](CHANGELOG.md); format-compatibility commitments (event
JSON, DLQ file, config/CLI) are in
[docs/compatibility.md](docs/compatibility.md).

## Dependency auditing

Dependencies are checked with `cargo audit`. Policy:

- Fixable advisories are fixed by upgrading, not ignored.
- An advisory may be ignored only when no patched dependency path
  exists, and every entry in `.cargo/audit.toml` must carry the reason,
  the exposure, and a re-check trigger.

Current state (2026-12-23): `cargo audit` reports zero non-ignored
vulnerabilities. One advisory is ignored —
`RUSTSEC-2026-0620` (curve25519-dalek AVX-512 scalar bug), reachable
only via `async-nats → nkeys → ed25519-dalek 2` for NATS nkey auth
signing; `async-nats` still pins `nkeys 0.4`, so no patched path exists
until it moves to `nkeys 0.6` / `ed25519-dalek 3`. Exposure is limited
to operator-configured nkey credentials on AVX-512 hosts. Re-check on
every `async-nats` upgrade. Unmaintained/unsound warnings from
`cargo audit` are tracked but do not fail the check.

TLS, where used, is rustls; there is no vendored OpenSSL in the tree.
The one exception is the opt-in `kafka` feature: librdkafka links the
system OpenSSL so `security.protocol=SSL/SASL_SSL` can work at all.

## Operator responsibilities and known limitations

`pgx` runs with the credentials you give it and can execute operator
commands by design. The following are deployment responsibilities, not
bugs — but they are easy to get wrong, so they are stated plainly:

- **Database role**: connect with the least privilege the job needs.
  Replication needs `REPLICATION` plus `SELECT` on published tables;
  the MCP `query` tool defaults to a `READ ONLY` transaction with a
  statement timeout, but that is defense in depth — scope the role.
- **Credentials**: connection URLs and sink credentials come from
  flags, environment, or `~/.pgx/config.toml`. Protect that file like a
  password file, prefer environment/secret management over committing
  real credentials, and note that URLs passed as CLI flags are visible
  in the process list. `pgx profiles add/edit/delete` writes that file
  atomically at mode `0600` (Unix); a pre-existing file keeps its mode
  until the next profile write replaces it. Connection errors, log
  lines, and `profiles list/show` / `doctor` output redact URL
  passwords (and `api_key`/`token`/`secret` query parameters), the
  top-level exit error chain and panic messages are redacted the
  same way, every tracing log line passes through a central
  redacting writer before reaching stderr (so a call site logging a
  library error verbatim cannot leak an embedded credential URL),
  direct stderr prints outside tracing (doctor errors, MCP OIDC
  issuer/JWKS messages) redact the same way, and
  `profiles show` prints only the sink kind, never sink settings.
- **Shell sink**: `--sink shell` / `dlq replay shell` execute the
  operator-supplied command via `sh -c`. Anyone who can set the
  command or the config already has code execution as the `pgx` user;
  never build the command string from event data.
- **Backfill filter**: `--backfill table:WHERE` interpolates the
  operator's raw SQL fragment. It is operator input only; do not feed
  it untrusted text.
- **Metrics endpoint**: `--metrics-addr` serves `/metrics`,
  `/healthz`, and `/readyz` with **no authentication**. Bind it to
  loopback (as in the README examples) or a trusted interface only;
  the series reveal slot names' lag/retained WAL and DLQ depth.
- **MCP SSE transport**: binding a non-loopback address without
  `--token` or `--oauth-issuer` is refused at startup. Keep it that
  way; the stdio transport has no auth and is for local clients only.
- **TLS**: with `--features tls` and `--tls`, the replication stream,
  control plane, and snapshot/backfill copy verify the server (Mozilla
  roots plus `PGX_TLS_CA`/`PGSSLROOTCERT` operator CA bundle). The
  Postgres sink applier and `dlq replay postgres` follow the target
  URL's `sslmode`: `require` demands verified TLS and fails loudly on
  a build without the `tls` feature rather than downgrading, `prefer`
  (the default) attempts TLS when built with it, `disable` is plain.
  On an untrusted network use `sslmode=require`. Client certificates
  (mTLS) for PostgreSQL are supported via `PGX_TLS_CERT` +
  `PGX_TLS_KEY` (or `PGSSLCERT`/`PGSSLKEY`); both must be set,
  encrypted keys are rejected, and no default `~/.postgresql/` files
  are probed. The `PGX_TLS_CERT`/`PGX_TLS_KEY` identity is also
  presented to `https://` webhook/Elasticsearch/embed/OIDC endpoints
  (mTLS); the libpq `PGSSLCERT`/`PGSSLKEY` pair is PostgreSQL-only
  and is never presented over HTTP. The same identity is presented
  to NATS `tls://`/`wss://` brokers; RabbitMQ `amqps://` instead
  takes a PKCS#12 identity via `PGX_TLS_P12`/`PGX_TLS_P12_PASSWORD`
  (lapin accepts no PEM identity), and Kafka client certificates are
  set through `PGX_KAFKA_PROPERTIES` (`ssl.certificate.location`
  etc.). Plain `amqp://`/`nats://` ignore the identity. Broker TLS:
  RabbitMQ `amqps://` verifies
  against the system root store plus the same `PGX_TLS_CA`/
  `PGSSLROOTCERT` operator bundle; NATS `tls://` verifies against
  that bundle *instead of* the system roots when it is set
  (async-nats semantics — the bundle must contain every CA the
  server chain needs), and against the system roots otherwise.
  Plain `amqp://`/`nats://` ignore the bundle. Kafka takes
  librdkafka properties
  via `PGX_KAFKA_PROPERTIES` (including `ssl.ca.location`); webhook,
  Elasticsearch, embed, and MCP OIDC `https://` endpoints verify
  against Mozilla roots plus the same `PGX_TLS_CA`/`PGSSLROOTCERT`
  operator bundle (a malformed bundle fails loudly at startup).
- **DLQ files contain event payloads**: treat the DLQ JSONL file as
  sensitive data (it holds the rows that failed delivery), with file
  permissions to match.
- **Masking is not encryption**: `--mask-cols col=hash` is an unsalted
  SHA-256 hex digest. It preserves equality for joins but low-entropy
  values (emails, IDs, statuses) are dictionary-reversible. Use
  `redact` or drop the column when that matters.
- **Slot/WAL risk**: a stopped or lagging consumer retains WAL on the
  source. Monitor `pgx_slot_retained_wal_bytes` and set
  `max_slot_wal_keep_size` on the source so a dead consumer cannot fill
  the disk (see [docs/managed-postgres.md](docs/managed-postgres.md)).
