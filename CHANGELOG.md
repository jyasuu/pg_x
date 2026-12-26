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

- `pgx info --version` is now opt-in like every other section flag:
  it was declared `default_value_t = true` on a boolean flag, so the
  version line printed even when only e.g. `--tables` was asked for
  and there was no way to turn it off. A bare `pgx info` still shows
  the version instead of printing nothing.

- `pgx doctor` now exits 1 when any check fails (previously it printed
  "Some checks failed" but exited 0, so a health gate built on it
  passed broken installs). `wal_level` other than `logical` — a hard
  replication requirement — and failed/timed-out version/wal_level
  queries now count as failed checks instead of warnings that still
  exited 0; pending checks no longer print a green checkmark before
  their result is known.

- Exit codes are now documented (README "Exit codes"): `0` success
  (including graceful SIGINT/SIGTERM shutdown of streaming commands),
  `1` runtime failure, `2` usage error. No behavior change; the codes
  were verified against the binary.

- Unknown config keys now warn at startup instead of being silently
  ignored: a misspelled key (e.g. `buffer_event` for `buffer_events`,
  `defualt` for `default`) previously did nothing with no signal, so
  the operator believed a setting was in effect when it was not. Keys
  are still ignored rather than fatal — a config shared across
  versions must load on the older binary — but each unknown key path
  is named in a warning.

- `PGX_LOG_JSON=1` works again: it is what the help text and the
  systemd docs tell operators to set, but clap's built-in bool parser
  accepted only `true`/`false`, so the documented value failed
  parsing (exit 2) and the service would not start. `--log-json` now
  accepts `true/false`, `1/0`, `yes/no`, `on/off` (case-insensitive)
  from the environment or as `--log-json=<value>`; the bare flag is
  unchanged and still does not swallow the subcommand.

- The CLI definition is now validated as a whole in the test suite
  (clap `debug_assert` over the full command tree): a global flag
  (`--log-json`/`--tls`, `dlq --path`) colliding with a subcommand's
  own id/long/short — the shape that shipped as the global `-c` vs
  `psql -c` collision — fails CI instead of an operator's `--help`.
  No current collisions; no behavior change.

- CI/Docker fixes: the metrics-lag CI step had a literal placeholder
  instead of its database URL (shell redirection error); the Docker
  image build now compiles OpenSSL from vendored source
  (`rdkafka/ssl-vendored`) because the glibc `libssl-dev` cannot
  satisfy the musl target's `openssl-sys`.

- `--help`/`--version` output that cannot be written no longer exits
  0: argument parsing now checks clap's print result, so
  `pgx --help >/dev/full` reports the failure on stderr and exits 1
  (usage errors keep exit 2, and `--help | head` ends quietly).
  The named-connection `-c`/`--conn` flag is no longer global — it
  collided with `psql -c` (SQL command), panicking debug builds on
  `pgx psql --help`; put `-c <profile>` before the subcommand, as
  documented (`pgx -c myprofile psql -c 'select 1'`).
- One-shot operator commands no longer panic when stdout is
  unwritable for a non-pipe reason (full disk behind a redirect):
  their `println!`/`print!` output now goes through a shared writer
  that reports the failure on stderr and exits 1, and stdout is
  flushed at exit so an error hiding in the final block buffer fails
  the command instead of exiting 0 with truncated output.
  Previously `pgx doctor >/dev/full` panicked ("failed printing to
  stdout: No space left on device", exit 101). Streaming delivery
  paths are unchanged: they return write errors to retry/DLQ.

- The consume stdout sink and DLQ replay to stdout now write and
  flush each message before returning success. Previously both used
  `println!` (block-buffered on pipes/files): consume could ack a
  broker message still in the buffer (lost on kill -9) and panicked
  on a broken pipe instead of requeueing; DLQ replay could remove a
  record whose line had not left the buffer. Same fix the replicate
  stdout sink already had, now shared.

- Operator-facing stderr lines no longer panic when stderr is
  unwritable (full disk behind a log file, broken journal pipe):
  all `eprintln!` call sites moved to a best-effort writer that drops
  the line instead. Previously the top-level error report panicked
  and the panic hook's own print panicked inside the hook, aborting
  the process (exit 134) instead of exiting 1 — reproduced with
  stderr redirected to `/dev/full`.

- One-shot operator commands (`query`, `info`, `doctor`, `export`,
  `graphql`, `profiles`, `dlq`, `psql`) now reset SIGPIPE to the Unix
  default, so piping into `head` ends quietly instead of panicking
  inside `println!` ("failed printing to stdout: Broken pipe", exit
  101). Streaming commands (`replicate`, `listen`, `consume`, `mcp`)
  deliberately keep SIGPIPE ignored: a closed stdout-sink pipe must
  surface as a write error into retry/DLQ with the slot unacked, and
  broker libraries must see EPIPE as a reconnectable error.
- Config saves and backfill-state cursor updates now fsync the
  containing directory after the atomic rename (the DLQ and export
  paths already did): fsyncing the temp file alone does not make the
  rename durable, so power loss could resurrect the previous config
  or cursor after success was reported. Backfill completion likewise
  syncs the directory after removing the state file.
- DLQ lock stale-breaking now checks owner liveness: a lock left by a
  dead process breaks immediately (previously the 60s age rule could
  never trigger inside the 10s wait, so every DLQ operation failed
  for a minute after a crash), and a live owner's lock is never
  broken however old it looks (a long scan/fsync holding the lock
  could previously be broken, letting append race purge's rename).
  Lock files now carry `pid:token`; drop only removes a lock that is
  still the holder's own.

- `graphql run --output` now publishes atomically too (same temp +
  fsync + rename as `export`); it was the last operator file output
  still truncating the previous result up front.

- `export` JSON/CSV/Excel outputs are now published atomically
  (temp sibling + fsync + rename + directory fsync). The writers
  previously created/truncated the target file up front, so a
  failure or crash mid-export destroyed the previous good export
  and left a partial file that readers treat as complete. A failed
  export now leaves the previous file untouched; note the rename
  replaces a symlink at the output path itself rather than
  following it, and the published file keeps the previous file's
  permissions.

- Iceberg flushes are now fsynced before they count as durable for
  slot ack. The iceberg crate syncs data/manifest file contents on
  writer close but writes the table metadata JSON with plain
  `fs::write` and never fsyncs directories, so a power loss could
  tear or drop the newest metadata file — and every row that flush
  covered — after the slot was already acked. After each commit
  (replicate sink, DLQ replay, `export`) pgx now syncs the metadata
  files and the data/metadata/table/namespace/warehouse
  directories; a sync failure fails the flush for redelivery
  instead of acking without durability.

- The parquet sink now publishes each batch atomically: it writes to a
  temp file, fsyncs, renames into place, and fsyncs the directory
  before the flush counts as durable for slot ack. Previously it wrote
  directly to the final `.parquet` name with no fsync, so a crash
  mid-write left a partial file readers would treat as a batch, and
  acked rows could be lost on power loss. File names now carry a full
  uuid instead of 8 hex chars, so same-millisecond flushes from
  concurrent writers cannot truncate each other.

- `export -m iceberg --iceberg-mode replace` now actually replaces:
  it previously dropped only the in-memory catalog entry and created
  a fresh table over the same location, leaving the old table's
  higher-version metadata files on disk — the next process
  re-registered the old table and the replacement rows were
  orphaned. Replace now deletes the table directory (under the
  per-table lock) before creating the new table.

- Two pgx processes writing the same Iceberg warehouse table no
  longer drop each other's rows. Each process holds its own
  in-memory catalog, so a flush used to append on a snapshot that
  excluded the other writer's commits. Flushes (replicate sink, DLQ
  replay, `export`) now hold a per-table lock file
  (`<warehouse>/<namespace>/<table>.pgx-lock`) across
  register/load/commit and re-register the table from the latest
  on-disk metadata first, serializing writers on current state. A
  lock left by a crashed holder is broken after ten minutes; a live
  holder past 30 s fails the flush loudly instead of corrupting.

- Iceberg tables now survive a restart: the in-memory catalog starts
  empty every process, so the replicate sink, DLQ replay, and `export`
  re-register a table from the warehouse metadata files before
  deciding it does not exist. Previously the first flush after a
  restart created a fresh table over the same location, orphaning
  every previously flushed (and slot-acked) row; `export` Create mode
  likewise never saw an existing table. Data file names also gained a
  per-flush unique suffix — the deterministic sequence restarted at
  `00000` every flush and collided with already-committed files.

- DLQ `list` / `purge` / `replay` selection now fold the JSONL log into
  an index (summary + byte offset per live record, payloads skipped)
  and load only the selected records, instead of loading every payload
  up front. Listing a huge DLQ, purging one id, or replaying with
  `--id`/`--limit` stays bounded by the selection, not the DLQ size.

- DLQ `parquet`/`iceberg` batch replay now flushes in bounded chunks
  (100k rows / 64 MiB payload per flush) instead of buffering the whole
  selection in one flush, so replaying a huge DLQ cannot exhaust
  memory. Records are removed after their chunk's flush succeeds; a
  failed chunk keeps its records while earlier chunks stay delivered.
  Large selections now produce multiple files instead of one.

- Soak harness (`scripts/soak_pg.sh`) now echoes each sample to stdout
  as it is taken and accepts `PGX_SOAK_SAMPLES_FILE` to keep the
  samples CSV after exit, so a long run killed mid-way (host restart,
  OOM) still leaves its partial RSS/lag drift evidence instead of only
  a header line.

- Direct stderr prints outside tracing now redact secrets too: doctor
  error messages and the MCP OIDC issuer/JWKS status lines (including
  the JWKS refresh error, whose reqwest Display embeds the URL) pass
  through the shared secret redactor, closing the last operator-output
  surface that bypassed the central redacting log writer.

- Log output is now redacted centrally: every tracing event (text and
  JSON formats) passes through a line-buffering redacting writer
  before reaching stderr, so a call site that logs a library error
  verbatim — whose Display can embed a credential URL — cannot leak a
  secret even without per-call-site redaction. The per-call-site
  redactors stay as defense in depth.

- Panic messages are now redacted: a custom panic hook keeps the
  default shape (thread, location, message, backtrace when
  `RUST_BACKTRACE` is set) but passes the payload through the secret
  redactor, since a panic inside a client library can embed a
  credential URL the way its errors do.

- The top-level exit error is now redacted: `main` prints the anyhow
  chain through the same secret redactor as DLQ `last_error` (without
  its 500-char cap) instead of the runtime's raw `Error: {:?}` dump,
  which exposed credential URLs embedded by library errors (reqwest
  keeps the query string; AMQP/NATS errors keep userinfo). The
  consume mutation reconnect warning, the other surface printing a
  full error chain, is redacted the same way.

- Log and error messages no longer print credential-bearing URLs raw:
  the applier-ready and mutation-connect log lines, and the
  invalid/connect-failure errors for the database, KV, NATS, webhook,
  Elasticsearch, and embedding endpoints, now pass through the shared
  URL redactor (which also masks `api_key`/`token`/`secret` query
  parameters, not just `password`). `PGX_KAFKA_PROPERTIES` parse errors
  no longer echo the offending segment, which could be a bare password
  fragment.

- Profile config writes are now atomic and owner-only: `pgx profiles
  add/edit/delete` writes `~/.pgx/config.toml` via a mode-`0600` temp
  file plus rename instead of a plain truncating write at the umask
  default, so stored connection passwords are not left world-readable
  and a crash mid-write cannot truncate the only copy. `profiles
  list/show` and `doctor` now redact passwords with the shared URL
  redactor (the old first-`@` masker leaked the fragment after an `@`
  inside a password and ignored `?password=`/key=value forms), and
  `profiles show` prints only the sink kind instead of a Debug dump
  that included webhook headers and credential-bearing URLs.

- `pgx psql` candidate lookup now probes each `psql --version` under
  the same bounded probe as `doctor` (5-second deadline, capped
  output) and skips candidates that exit non-zero, instead of
  buffering all output and waiting forever on a wedged `psql` earlier
  in PATH. The interactive session itself is unchanged.

- `pgx doctor` can no longer hang on what it diagnoses: subprocess
  probes (`psql --version`, `ldconfig`, `pkg-config`) run under a
  5-second deadline with capped retained output (a grandchild holding
  the stdout pipe cannot extend the wait), and the database version /
  wal_level checks under a 10-second query deadline.

- Embedding provider responses now cap the returned vector at 16,384
  dimensions and reject non-finite values (including finite f64 values
  that overflow f32), instead of cloning an arbitrarily large array
  into the enriched document or silently writing nulls for infinities.
  Past the cap the embed stage fails under the consume error policy.

- Excel export now writes worksheets in rust_xlsxwriter
  constant-memory mode: rows flush to a temp file instead of the
  workbook retaining every cell on top of the already-collected
  rows. Strings are stored inline rather than in a shared string
  table, so files with many repeated strings can grow; workbook
  memory no longer scales with row count. The collected rows
  themselves remain bounded only by `--limit` (0 = unlimited).

- JSON export now streams the pretty-printed array row by row instead
  of building a `Value` tree for every row plus the whole output
  string on top of the already-collected rows. Output bytes are
  unchanged (byte-identical test against the old formula).

- GraphQL schema/query directory scans are now bounded in total
  (64 MiB / 4096 files) in addition to the 16 MiB per-file cap; a
  directory of many just-under-cap files previously buffered without
  bound. Past the budget the load fails loud naming the totals.

- Operator-supplied files (config, `--file` SQL, GraphQL schema/query
  files, TLS CA/cert/key/PKCS#12 material, backfill state) are now
  read with a 16 MiB cap through one shared helper. A mistyped path
  pointing at a huge file or a device such as `/dev/zero` previously
  buffered without bound until OOM; it now fails loud naming the path
  and the cap.

- MCP `query` tool now caps retained results at 8 MiB raw in addition
  to the existing 1000-row cap, and displays cells truncated at
  8 KiB. The row cap alone did not bound memory or the model's
  context: 1000 rows of large text values were retained and formatted
  unbounded. Truncation notes now name which cap fired.

- Embed template rendering now caps the rendered text at 1 MiB,
  enforced while rendering. The template is operator-supplied but
  the document is not: a loop over a document array repeating a
  large field previously amplified output far beyond the capped
  input message, materialising an unbounded string. Past the cap
  the embed stage fails (existing consume error policy applies);
  1 MiB is far beyond any embedding model's input window.

- GraphQL assembled documents now have a 256 MiB estimated-size
  budget across all resolvers in one execution. Per-query caps did
  not bound the total: a non-batched child resolver runs one capped
  query per parent and nested levels multiply. Rows are charged
  where they enter from each query; past the budget execution
  fails loud instead of OOMing.

- GraphQL resolver queries now cap one result at 100,000 rows /
  64 MiB raw, counted while streaming: a root resolver without LIMIT
  or a batched child resolver with a huge child set previously
  collected every row (plus a JSON tree per row, plus clones into
  the cross-message cache) with no ceiling. Past the cap the query
  fails loud instead of truncating the assembled document. The
  DataLoader global cache is likewise capped (256 entries, entries
  over 100,000 child rows not cached, expired/oldest evicted).

- `query --limit` and `export --limit` are now enforced while reading:
  results stream row by row and stop at the limit instead of being
  collected in full and truncated afterwards, so the limit is a real
  memory bound. `export` to Elasticsearch, RabbitMQ, and Iceberg
  previously ignored `--limit` entirely; all three now honour it and
  report when they stopped early. `export --limit 0` still means
  unlimited (the whole result is held for file formats; ES/RabbitMQ
  stream publish per row).
- The WAL worker → delivery buffer now has a fixed 64 MiB byte
  budget on queued raw payload in addition to `--buffer-events`
  (default 8192). Previously the count bound alone let thousands of
  large-TOAST events queue without a memory ceiling; now the worker
  blocks on whichever bound hits first and backpressure reaches
  PostgreSQL as slot lag. Keepalive/boundary events are not charged;
  a single event larger than the budget still passes once the queue
  drains.

- The parquet/iceberg batch sinks now flush on a fixed 64 MiB
  buffered-JSON byte budget as well as `max_rows`/`flush_interval`,
  and `max_rows` counts total rows across tables instead of per
  table. Previously large rows (or many tables each just under
  `max_rows`) accumulated without a memory bound inside one flush
  interval. DLQ batch replay still lands in one flush.

- The `consume --idempotent` dedupe cache is now count-bounded as well
  as TTL-bounded: at most 500,000 ids across two generations (oldest
  generation evicted whole, logged, when full), and ids over 1 KiB are
  not recorded. Previously entries accumulated at message rate × TTL
  with no ceiling, and a single id could retain megabytes from inside
  the broker-message cap. At sustained high rate the effective dedupe
  window shrinks below `--dedup-ttl` instead of memory growing.

- `consume` now caps one broker message at 64 MiB (payload + key +
  headers, matching the replication framing cap). Oversize messages
  from RabbitMQ/NATS/Kafka are settled as parse-stage poison without
  copying or parsing the body: lenient mode dead-letters a size note
  (body not retained) and nacks without requeue instead of looping on
  redelivery; strict mode aborts with requeue. Kafka's librdkafka
  fetch queue is capped at 64 MiB (`queued.max.messages.kbytes`,
  `fetch.max.bytes` — both now pgx-managed and rejected in
  `PGX_KAFKA_PROPERTIES`) instead of the ~1 GiB default buffer ahead
  of the sequential session.

- DLQ reads are now streamed line by line under a 512 MiB per-line cap
  instead of loading the whole file as one string. A single non-UTF8
  or oversized corrupt line now counts as one corrupt line and reading
  resyncs at the next newline, instead of making the entire DLQ (and
  `dlq replay`) unreadable; the metrics depth scan gets the same bound.
  The replicate redelivery dedupe check (`append_if_absent_key`) now
  folds only record ids and idempotency keys instead of loading every
  live payload on each redelivery during a sink outage.

- HTTP response bodies are now read under hard byte caps instead of
  buffering without bound: Elasticsearch `_bulk` responses scale with
  batch size (16 KiB/item, 1–256 MiB; oversize settles the batch as
  failed for redelivery rather than guessing per-item outcomes),
  embedding responses cap at 16 MiB, OIDC discovery/JWKS at 1 MiB,
  and error-message bodies truncate at 64 KiB. A broken or hostile
  endpoint streaming an endless body can no longer OOM the process
  inside the request timeout.

- The metrics/health endpoint now caps concurrent connections at 32;
  excess connections receive an immediate `503` instead of spawning
  another handler task, so a peer opening idle connections cannot
  grow tasks/sockets without bound on a non-loopback bind.

- Elasticsearch `_bulk` responses are now parsed into typed
  status/error fields instead of a full JSON value tree (per-item
  `_shards`/`_version` bookkeeping is skipped without allocation), and
  bulk action lines are built by escaping the index/id strings
  directly. Any response shape the typed parse rejects (non-bool
  `errors`, non-array `items`, string status, ...) falls back to the
  previous value-tree walk, so malformed-response and per-item
  failure semantics are unchanged. Measured on a 500-item response:
  764 -> 168 us/batch.
- Elasticsearch replicate sink with `--id-field` configured no longer
  parses each event into a JSON value tree and re-serializes it just
  to read the id field: only that one top-level field is scanned out
  of the already-serialized event JSON (everything else is skipped
  without allocation) and the document is sent as-is, like the
  no-`id-field` path. Measured on a workload-sized event: 1520 ->
  314 ns/event for parse + id + serialize vs the field scan.
  `_id` derivation semantics are unchanged (string/number id, last
  duplicate key wins, missing/non-scalar field falls back to the
  event_id, invalid JSON is an error) and are pinned by an
  equivalence test against the old value-tree derivation; document
  bytes are now preserved exactly instead of being normalized by
  re-serialization.

- SCRAM authentication now caps the server-chosen PBKDF2 iteration
  count at 1,000,000 (PostgreSQL defaults to 4096) and rejects zero.
  The count comes from the wire; without a cap a hostile or broken
  server could make the client burn minutes of CPU hashing before
  any handshake deadline fired. Backend-message framing and SCRAM
  message parsing also gained malformed-input tests (hostile lengths
  rejected from the header alone, mutation sweep never panics).

- Single-feature builds audited (`--no-default-features --features <one>`
  for every feature): the tls-only build did not compile (the `tls`
  feature did not enable rustls's `ring` provider; it only worked when
  reqwest pulled it in) and the webhook-only build did not compile
  (a DLQ replay helper was cfg-gated away from webhook). Both fixed;
  rabbitmq/nats/kafka-only clippy warnings (large enum variants,
  dead code) fixed too, and CI now lints every single-feature
  combination.

- Elasticsearch replicate sink no longer parses each event into a JSON
  value tree and re-serializes it when no `--id-field` is configured
  (the default `_id` is the event_id): the already-serialized event
  JSON is sent as-is, saving a measured ~1.6 us/event of parse +
  re-serialize on a workload-sized event. Document bytes are now
  preserved exactly instead of being normalized by re-serialization.
  Also fixes the elasticsearch-only build
  (`--no-default-features --features elasticsearch`), which did not
  compile; CI now lints that combination.

- systemd deployment template: `docs/pgx.service` plus a walkthrough
  in `docs/systemd.md` (dedicated user, `0600` env file for secrets,
  DLQ in the state directory, loopback metrics,
  `TimeoutStopSec=150s` sized for the 120 s Kafka delivery timeout,
  sandboxing on by default; verified with `systemd-analyze verify`).

- New opt-in `release-small` Cargo profile (`opt-level = "s"`,
  inheriting the release profile's LTO/strip): measured 24% smaller
  minimal binary (5,875,736 -> 4,485,456 bytes) at a measured 28%
  pipeline-throughput cost, so the default release profile stays
  opt-level 3. `panic = "abort"` was measured and rejected (task
  panics must stay recoverable `JoinError`s); see docs/footprint.md.

- Display dependencies (comfy-table, indicatif, colored) moved behind
  the new `pretty` feature (still in `default`, so default builds are
  unchanged). `--no-default-features` builds now render plain tables
  and no ANSI color, and measure 233,776 bytes smaller with 15 fewer
  total dependencies (see docs/footprint.md).

- Broker client certificates (mTLS): NATS `tls://`/`wss://` now
  presents the `PGX_TLS_CERT`/`PGX_TLS_KEY` identity (publish and
  consume paths; the libpq `PGSSLCERT`/`PGSSLKEY` pair stays
  PostgreSQL-only, plain `nats://` ignores it). RabbitMQ `amqps://`
  presents a PKCS#12 identity from `PGX_TLS_P12` +
  `PGX_TLS_P12_PASSWORD` (lapin accepts no PEM identity; plain
  `amqp://` ignores it, an unreadable bundle fails loudly naming the
  path). Kafka client certificates were already reachable via
  `PGX_KAFKA_PROPERTIES` (`ssl.certificate.location` /
  `ssl.key.location` / `ssl.keystore.location`) and are now
  documented as such.

- PostgreSQL client certificates (mTLS): `PGX_TLS_CERT` +
  `PGX_TLS_KEY` (or libpq's `PGSSLCERT`/`PGSSLKEY`) are presented on
  every PostgreSQL TLS path (replication stream, control plane,
  snapshot/backfill copy, applier target, listen), enabling
  `hostssl ... cert` authentication. Both must be set or neither;
  encrypted keys and mismatched cert/key pairs fail loudly at
  startup. No default `~/.postgresql/` files are probed.

- HTTP client certificates (mTLS): the `PGX_TLS_CERT`/`PGX_TLS_KEY`
  identity is now also presented to `https://` webhook,
  Elasticsearch, embed, and MCP OIDC endpoints (all reqwest clients
  share one builder), so mTLS-only HTTP endpoints are reachable.
  The libpq `PGSSLCERT`/`PGSSLKEY` pair remains PostgreSQL-only and
  is not presented over HTTP. A mismatched or unreadable pair fails
  at client construction with the rustls reason, not per request.

- `PGX_TLS_CA`/`PGSSLROOTCERT` now also applies to the TLS broker
  clients: RabbitMQ `amqps://` (bundle added to the system roots)
  and NATS `tls://`/`wss://` (bundle *replaces* the system roots,
  async-nats semantics), on both the publish and consume paths.
  Previously a broker behind a private CA could never verify. Plain
  `amqp://`/`nats://` ignore the bundle, so setting it for
  PostgreSQL does not upgrade or couple plaintext broker
  connections; a malformed bundle fails loudly at connect.
- `PGX_TLS_CA`/`PGSSLROOTCERT` now also applies to every `https://`
  HTTP client (webhook, Elasticsearch, embed, MCP OIDC/JWKS), which
  previously verified against Mozilla roots only — a private-CA
  endpoint could never verify. All reqwest clients are built through
  one shared helper (timeout + operator CA), and a malformed bundle
  fails loudly at startup instead of failing every delivery.

### Added

- Kafka secured brokers: `PGX_KAFKA_PROPERTIES` (semicolon-separated
  librdkafka `key=value` pairs, producer and consumer) enables
  `security.protocol=SASL_SSL` / `SSL` with `ssl.ca.location` for
  managed Kafka, which was previously unreachable (plaintext only, no
  way to configure security at all). Guarantee-owned properties
  (`enable.idempotence`, `acks`, `delivery.timeout.ms`,
  `bootstrap.servers`, consumer commit settings) are rejected loudly;
  unknown names fail at client creation. The `kafka` feature now
  builds librdkafka with its `ssl` support (system OpenSSL; SASL
  PLAIN/SCRAM built in, GSSAPI not compiled).

- Postgres sink applier (and `dlq replay postgres`, which shares it)
  now honors the target URL's `sslmode` instead of hard-coding `NoTls`:
  `sslmode=require` connects with verified TLS (Mozilla roots plus
  `PGX_TLS_CA`/`PGSSLROOTCERT`) and fails loudly on a build without
  the `tls` feature; `prefer` (default) attempts TLS when built with
  it, so a target presenting an unverifiable certificate now fails
  instead of silently staying plain — set `sslmode=disable` or
  `PGX_TLS_CA` to keep such targets working.
- Custom TLS CA bundle: `PGX_TLS_CA` (or libpq's `PGSSLROOTCERT`) adds
  operator CA certificates (RDS bundle, private CA, self-signed) to the
  Mozilla roots `--tls` verifies against; previously such servers could
  never verify. Unreadable/malformed bundles fail loudly at connect.
- `dlq replay parquet` / `dlq replay iceberg`: batch replay for the
  file sinks — all selected records in one flush, removed only after
  it succeeds; non-WAL payloads stay. This completes direct DLQ
  replay for every replicate sink.

- Starter Prometheus alert rules (`docs/prometheus-alerts.yml`):
  not-ready, slot inactive/lag/retained-WAL, delivery failures
  (operator class pages immediately), DLQ depth/age/corruption,
  reconnect churn. Thresholds are documented starting points.
  `scripts/metrics_lag_pg.sh` proves the lag/retained-WAL gauges
  move against real PostgreSQL with a wedged sink and fails if the
  rules reference a series pgx does not export.

- `replicate elasticsearch` sink (`--es-url`/`ES_URL`, `--index`,
  default `pgx-wal`), plus config `sink` and fan-out
  `--sink elasticsearch:url=…,index=…` forms. The whole WAL event is
  indexed with `_id` = stable `event_id`, and the slot is acked only
  after Elasticsearch confirms the bulk write, so a crash redelivers
  and overwrites the same document instead of losing or duplicating
  it. Previously Elasticsearch was only reachable via
  listen/consume, not directly from the replication stream.

### Fixed

- PostgreSQL connections now detect a silently dead peer within
  ~60 s instead of tokio-postgres' default 2-hour TCP keepalive idle:
  the shared connect path sets keepalive idle 30 s / interval 10 s /
  3 retries unless the connection string sets any `keepalives*`
  option itself (respected as-is, including `keepalives=0`). This
  covers the snapshot/backfill copy, where a blackholed peer
  previously wedged the copy — and slot WAL retention — for hours
  while the process looked alive; kernel probes tell a dead peer
  apart from a legitimately slow scan. The Postgres sink target
  connection now goes through the same shared path.

- `listen` now detects a silently dead PostgreSQL connection: a
  bounded `SELECT 1` ping every 30 s (10 s deadline) turns a
  blackholed peer (NAT/firewall drop, silent host) into a reconnect
  within ~40 s. Before this, `poll_message` on such a connection
  never returned, so the listener looked connected forever while
  notifications were silently missed and the reconnect loop never
  ran. The `LISTEN` statements themselves are also bounded (30 s),
  and the drainer task is aborted on reconnect instead of leaking
  one task/connection per cycle. Notifications sent during the
  detection/reconnect window are still lost (NOTIFY is at-most-once).

- Slot control-plane queries (`pg_replication_slots` health poll,
  slot create/drop/list) now carry a 30 s deadline. Before this, a
  peer that connected then went silent wedged the background slot
  health monitor forever — lag/retained-WAL gauges froze at their
  last values and the retained-WAL auto-drop never fired — and could
  hang startup slot checks indefinitely.

- Connection establishment is now time-bounded on every path:
  replicate management/snapshot-copy/backfill-copy, slot monitor,
  listen, and the GraphQL pool connect to PostgreSQL through one
  shared 30 s deadline, and the RabbitMQ consumer's whole establish
  sequence is bounded at 10 s like the delivery handle. Before this,
  a peer that accepted TCP but never spoke (or stalled auth) hung
  startup/reconnect forever. (NATS was already bounded by
  async-nats' 5 s default connection timeout.)
- `export -m iceberg` now actually writes files to the warehouse
  directory. It had the same in-memory-storage catalog bug as the
  iceberg sink below: it reported success while writing nothing.
- Iceberg sink data files now actually reach the warehouse directory.
  The in-memory catalog defaults to in-memory storage, so flushes
  previously acked the slot for data that existed only in process
  memory and vanished on restart; the sink now uses local-filesystem
  storage (catalog metadata is still in-memory).

- GraphQL query pool (enrichment/composition queries and the
  `postgres-vector` upsert sink): each round-trip is bounded by a
  40 s client-side deadline, and a dead pool connection (server
  restart, terminated backend, blackhole) is replaced in-process
  with its prepared-statement cache invalidated and the query
  retried once. Previously pool clients were held for the life of
  the process with no timeout, so one dead connection stayed in
  rotation failing every Nth query forever. The shared
  connection-error classifier now also recognizes FATAL SQLSTATEs
  (57P01/57P02/57P03, class 08), which the applier and
  `graphql-mutate` reconnect paths previously misread as SQL errors
  when a query raced backend termination. Behavior change: a pool
  query running longer than 40 s now fails instead of eventually
  succeeding.
- `graphql-mutate` consume sink: each statement round-trip is bounded
  by a 40 s client-side deadline, and a dead target connection (DB B
  restart, terminated backend, blackhole) reconnects in-process and
  retries the message once (prepared-statement cache invalidated with
  the connection). Previously one client was held for the life of the
  process with no timeout, so a hung target wedged consume forever
  and a restarted target failed every later message. Behavior change:
  a mutation statement running longer than 40 s now fails and is
  redelivered instead of eventually succeeding.
- KV consume sink (Redis/Memcached): connect and writes are bounded
  at 10 s, a failed/timed-out write reconnects and retries once, and
  Redis TTL is atomic `SET EX`. Previously a hung KV server wedged
  the consume loop forever and a restarted server failed every later
  message until pgx restarted.

- Replication connection establishment is bounded at 30 s as a whole
  (TCP connect, TLS negotiation, startup/auth, slot creation,
  START_REPLICATION), as is MCP OIDC discovery (10 s, same as its
  JWKS fetch). Previously the raw replication handshake and the OIDC
  discovery fetch waited unboundedly, so a source/issuer that
  accepted TCP and never spoke wedged startup and every reconnect
  attempt forever.

- Source replication connection no longer wedges silently when the
  network blackholes it (partition, dead host, no FIN): idle status
  updates now request a reply (a live walsender answers with a
  keepalive even when `wal_sender_timeout=0`), and 60 s of silence
  after asking declares the peer dead and reconnects on the same slot.
  A partial message followed by silence is bounded by the same
  budget. Previously the idle loop wrote status updates into the
  kernel buffer forever while slot lag grew and readiness stayed
  green.
- Postgres sink no longer wedges when the target connection dies or a
  statement waits on a lock forever. The applier held one connection
  for the life of the process (and connected with no timeout), so a
  target restart failed every later transaction until pgx itself
  restarted, and a lock wait hung the stream with the source slot
  held. It now reconnects in-process and retries the transaction once
  on connection-class errors (SQL errors are not retried), bounds
  connect at 30 s, and applies each transaction under
  `SET LOCAL lock_timeout`/`statement_timeout` of 30 s (same budget
  as webhook/Elasticsearch/shell). Behavior change: a single target
  statement legitimately running longer than 30 s now fails and is
  redelivered instead of eventually succeeding. Each target
  round-trip (BEGIN, statement, COMMIT) also carries a 40 s
  client-side deadline, so a blackholed target connection — where
  the server-side cancellation error can never arrive — is declared
  dead, reconnected, and retried once instead of wedging the stream.

- Shell delivery no longer hangs forever on a command that never
  exits. All shell paths (replicate sink, listen/consume delivery,
  DLQ replay) waited unboundedly, so a stuck command wedged the
  stream indefinitely — no retry, no dead-letter, slot held. The
  replicate sink also duplicated the shared shell handle inline; it
  now uses it. Attempts are time-bounded at 30 s (same as
  webhook/Elasticsearch); on expiry the `sh -c` child is killed
  (grandchildren may outlive the attempt) and the failure is an
  ordinary retryable error. Behavior change: a command that takes
  longer than 30 s now sees redeliveries under the same
  `PGX_EVENT_ID` instead of one slow success.

- Webhook delivery no longer hangs forever on an endpoint that
  accepts the connection and never answers. The webhook paths
  (replicate sink, consume/listen delivery, DLQ replay) used
  reqwest's default client, which has no timeout, so a hung receiver
  wedged the stream indefinitely — no retry, no dead-letter, slot
  held. All webhook paths now share one client with a 30 s
  per-attempt timeout (same as the Elasticsearch client); a
  blackhole endpoint fails as an ordinary retryable error. Behavior
  change: a receiver that takes longer than 30 s to answer now sees
  redeliveries under the same `Idempotency-Key` instead of one slow
  success.
- RabbitMQ sink no longer wedges permanently when the broker
  restarts mid-stream. The replicate sink held a raw lapin channel
  (lapin does not reconnect), so after a broker outage every later
  row failed on the dead channel and dead-lettered even once the
  broker was back; publish/connect also had no timeout, so a broker
  that stopped answering could hang the slot until the AMQP
  heartbeat noticed. The sink now uses the shared delivery handle,
  which time-bounds connect/publish attempts (10 s), drops a failed
  channel, reconnects and redeclares its exchanges, and retries a
  transport-failed publish once under the same `message_id`.
  Broker-answered failures (nack, unroutable return) are not
  retried. Covered by `scripts/fault_rabbitmq_outage.sh` in CI.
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
