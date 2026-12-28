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

- Added: `--where` values may be string concatenations
  (`first || ' ' || last = 'Ada Lovelace'`) on either side of a
  comparison, including `IN` elements and `IS [NOT] DISTINCT
  FROM`. `||` binds looser than arithmetic as in PostgreSQL; a
  NULL/missing operand makes the whole concatenation NULL.
  Previously `||` was a parse error.

- Added: `--where` left-hand sides may be literals or
  exact-decimal arithmetic expressions too (`qty * price > 100`,
  `100 < total`, `(a + b) IS NULL`), including `[NOT] IN`,
  `[NOT] BETWEEN`, and `IS [NOT] DISTINCT FROM`. Previously
  anything but a bare column there was a parse error.

- Added: `--where` right-hand sides may be exact-decimal
  arithmetic expressions over numeric literals and columns
  (`total > qty * price`, `a > b + 1`), including `BETWEEN`
  bounds, `IN` elements, and `IS [NOT] DISTINCT FROM`.
  `+`/`-`/`*`, unary sign, and parentheses; division is not
  supported. Arithmetic is exact (never `f64`); a
  NULL/missing/non-numeric operand is unknown. Previously
  `+`/`-`/`*` there was a parse error.

- Added: `--where` comparisons may reference another column of
  the same row on the right-hand side (`updated_at > created_at`),
  including `BETWEEN` bounds, `IN` elements, and
  `IS [NOT] DISTINCT FROM`. A NULL/missing/unchanged right-hand
  cell is unknown, exactly as on the left. Previously a bare
  identifier there was a parse error.

- Added: `--where` supports `col IS [NOT] UNKNOWN`, PostgreSQL's
  boolean test: it holds exactly when the cell is neither TRUE nor
  FALSE (NULL/missing/non-boolean), and never yields unknown
  itself. Previously it was a parse error. `UNKNOWN` is now a
  reserved word in filter expressions.

- Added: `--where` supports a bare boolean column predicate
  (`active`, `NOT active`, combined with `AND`/`OR`): the cell's
  PostgreSQL boolean text decides, and a NULL/missing/non-boolean
  cell is unknown, so neither form matches. Previously it was a
  parse error; write `active IS TRUE` to match NULLs explicitly
  the other way.

- Added: `--where` supports `col IS [NOT] DISTINCT FROM value`,
  SQL's null-safe (in)equality: it never yields unknown (two NULLs
  are not distinct, NULL vs a value is distinct, otherwise exact
  `=`/`!=` semantics). Previously it was a parse error. `DISTINCT`
  and `FROM` are now reserved words in filter expressions.

- Added: `--where` numeric literals accept PostgreSQL 16+
  non-decimal integer forms (`0xFFFF`, `0o755`, `0b1001`, including
  grouping underscores such as `0o_1_755`), compared exactly at any
  magnitude. Bad digits for the radix (`0b102`, `0x1g`) and dangling
  or doubled underscores are parse errors. Previously these were
  parse errors.

- Added: `--where` numeric literals accept PostgreSQL 16+
  underscore digit grouping (`1_000`, `1.618_034`, `1e1_0`);
  misplaced underscores (`1__000`, `1_`, `1._5`, `1e_3`) are parse
  errors, as in PostgreSQL. Previously grouped literals were parse
  errors.

- Added: `--where` supports `col [NOT] BETWEEN low AND high`
  (inclusive bounds) with SQL three-valued semantics (a NULL cell
  or undecided NULL bound stays unknown, so `NOT BETWEEN` over a
  NULL cell still does not match). Previously it was a parse error.
  `BETWEEN` is now a reserved word in filter expressions;
  `BETWEEN SYMMETRIC` is not supported.

- Added: `--where` supports `col [NOT] LIKE/ILIKE 'pattern'
  [ESCAPE 'c']` with PostgreSQL pattern semantics (`%` any run, `_`
  one character, default escape `\`, `ESCAPE ''` disables escaping;
  NULL/missing cells stay unknown). Previously it was a parse error.
  `LIKE`/`ILIKE`/`ESCAPE` are now reserved words in filter
  expressions. ILIKE folds case with simple Unicode lowercasing,
  which may differ from a database collation's folding for exotic
  characters.

- Added: `--where` numeric literals accept the SQL signed and
  leading-dot forms (`+5`, `-.5`, `.5`, `5.`), compared with the
  same exact-decimal semantics. Previously they were parse errors.

- Added: `--where` supports `col [NOT] IN (value, …)` with SQL
  three-valued semantics (a NULL element makes a non-match unknown,
  so `NOT IN` over a list containing NULL never matches). Previously
  it was a parse error. `IN` is now a reserved word in filter
  expressions, like `AND`/`OR`/`NOT`/`IS`.

- Added: `--where` supports unary `NOT` (`NOT (status = 'archived')`,
  `NOT col = 1`) with SQL precedence (tighter than `AND`/`OR`) and
  Kleene semantics (`NOT NULL` stays unknown, so a NULL/missing
  column still does not match). Previously it was a parse error.

- Fixed: `--where` comparisons against PostgreSQL float/numeric
  special values. `Infinity`/`-Infinity`/`NaN` cells fell back to
  text comparison, so `x > 1e308` did not match an `Infinity` cell
  and `x = 'NaN'` never matched a `NaN` cell. They now compare with
  PostgreSQL ordering (`-Infinity` < finite < `Infinity` < `NaN`,
  `NaN = NaN`). Exponent-form numeric literals (`1e308`, `1.5e-3`)
  also parse now instead of failing on the trailing `e…`.

- Added: `--where` supports `col IS [NOT] TRUE/FALSE` with PostgreSQL
  semantics (never propagates NULL: `NULL IS TRUE` is false, `NULL IS
  NOT TRUE` is true). Previously only `IS [NOT] NULL` parsed.

- Fixed: `--where` boolean literals. `active = true` was a parse error
  and `active = 'true'` silently never matched, because PostgreSQL
  renders boolean cells as `t`/`f` in text output. `TRUE`/`FALSE`
  literals now parse (case-insensitive) and compare against that form,
  with PG ordering (`false < true`).

- Fixed: `--where` row-filter numeric comparisons went through `f64`,
  so a bigint above 2^53 compared equal to its neighbour
  (`id = 9007199254740993` also matched `...992`) and high-precision
  decimals rounded before comparing. Numeric literals now keep their
  source text and both sides compare as exact base-10 decimals
  (exponent-form cell text included); non-numeric values still fall
  back to string comparison.

- Fixed: snapshot/backfill copy now orders tables so a foreign-key
  parent is copied before its children. The publication listing is
  alphabetical, so e.g. `orders` copied before the `users` its FK
  references; applied table-by-table to a Postgres target, every
  child row failed the FK check and the snapshot aborted, and a
  rerun hit the same wall. A mutual-FK cycle cannot be ordered and
  keeps listed order with a warning.

- Changed: webhook delivery now honours a 429/503 `Retry-After`
  header (delta-seconds form, capped at 30 s) when it asks for a
  longer wait than the fixed exponential-backoff ladder. Previously
  retries fired on the ladder regardless, burning the retry budget
  against the receiver's rate limiter and then hammering it again on
  stream redelivery. The HTTP-date form is not honoured and falls
  back to plain backoff.

- Fixed: a Postgres-applier UPDATE whose new tuple carries only
  identity, generated, or unchanged-TOAST columns present on the
  target was counted as skipped-event divergence (and blocked DLQ
  replay into Postgres with a cannot-apply error), even though the
  target row already holds the correct values. It is now a no-op.
  An UPDATE whose columns are missing on the target (subset table)
  still skips loudly and counts as divergence.

- Added: `scripts/fault_pg_restart.sh`, a local fault-injection
  script that creates its own throwaway PostgreSQL cluster and
  restarts the actual server mid-stream (crash via
  `pg_ctl stop -m immediate` plus a clean `-m fast` restart),
  asserting the same pgx process reconnects on the same slot with
  no loss and stable `event_id`s. This closes the last
  mechanism-only row in docs/failure-modes.md; it is not wired into
  CI (the integration job cannot restart its service container).

- Fixed: target-side DDL drift mid-stream (a column dropped or added
  on the target only, a column made generated/identity, a deferrable
  unique added) left the Postgres applier's cached target shape stale,
  so the generated SQL failed and the transaction only recovered via
  a full source-session reconnect and redelivery — burning
  `--max-reconnect-attempts` budget when that is finite. The applier
  now re-learns the target shape on a SQL apply failure and retries
  the transaction once in-process when the refreshed shape changes
  the SQL (the native logical replication relcache-invalidation
  equivalent); an unchanged regeneration surfaces the original error.
  The same refresh applies to DLQ replay into Postgres. Skipped-event
  divergence counting now happens only for the generation that
  landed, so a failed-then-redelivered transaction no longer
  double-counts.

- Fixed: the Postgres applier failed outright when the target table
  carries a subset of the source columns — naming a column the target
  does not have made PostgreSQL reject every INSERT/UPDATE/DELETE, so
  the snapshot copy failed and the stream wedged on redelivery.
  Native logical replication ignores publisher columns missing on the
  subscriber; the applier now learns the target column set from the
  catalog, drops missing source columns from INSERT and UPDATE SET
  (warning once per table, naming the dropped columns), and drops
  them from WHERE addressing only while the remaining clauses still
  cover the full replica-identity key — if the key itself is missing
  on the target, UPDATE/DELETE skip loudly and count as divergence
  instead of matching by a partial key.

- Fixed: the Postgres applier wedged when the target table declares a
  generated column (`GENERATED ALWAYS AS (...) STORED`) that the
  source sends as a plain value — a plain source column mapped onto a
  generated target column, or a publication with
  `publish_generated_columns`. PostgreSQL rejects explicit values for
  generated columns in both INSERT and UPDATE SET, so the transaction
  redelivered forever. The applier now learns generated columns from
  the target catalog (alongside identity columns) and drops them,
  letting the target compute them from its own expression. When both
  sides declare the column generated, pgoutput and the snapshot copy
  already omit it and nothing changes.

- Fixed: row values are rendered as text by the source session and
  parsed back by the target session, but neither end pinned its
  value-format settings. A source database/role with legacy settings
  (`datestyle = 'SQL, DMY'`, `intervalstyle = 'sql_standard'`,
  `bytea_output = 'escape'`, truncated `extra_float_digits`) silently
  corrupted values on the target: 2026-02-01 landed as 2026-01-02 and
  a -1 day -2 hours interval as -1 days +02:00:00. The walsender
  startup, snapshot/backfill COPY, and the applier's apply transaction
  now all pin canonical settings (ISO YMD dates, postgres intervals,
  hex bytea, exact float digits, C monetary locale). Event JSON text
  forms are therefore stable across source databases instead of
  inheriting source defaults; consumers that relied on a non-ISO
  source rendering will see ISO forms now.

- Fixed: the Postgres applier built plain string literals, so a target
  database or role with `standard_conforming_strings = off`
  reinterpreted backslash escapes in replicated values: bytea values
  (`\xdeadbeef`) failed bytea input and wedged the stream on
  redelivery, and text such as `C:\temp` silently landed with a tab.
  Applier literals now use the `E''` form (backslash-escaped), which
  parses identically under either setting — the same form the
  snapshot resume cursor already used. Covers streaming, snapshot,
  and DLQ-replay apply, which share the statement generator.
- Fixed: two deferrable-constraint shapes wedged the Postgres applier.
  A source transaction that inserts a child row before its parent
  (legal under a deferrable FK) replayed in WAL order against an
  initially-immediate deferrable FK on the target and failed the
  first statement; apply transactions now run
  `SET CONSTRAINTS ALL DEFERRED`, restoring source-transaction
  semantics (non-deferrable constraints unaffected). And a target
  table with a deferrable unique/PK/exclusion constraint rejects the
  arbiter-less `ON CONFLICT DO NOTHING` clause itself, so every
  INSERT failed; those tables (learned from the target catalog) now
  get a plain INSERT, meaning redelivery of an already-applied row
  errors like `--on-conflict error` for that table instead of never
  applying at all.

- Verified (no behavior change): PostgreSQL TLS hostname
  verification. With a private-CA server certificate valid for
  `localhost` only, `--tls` dialing `127.0.0.1` fails the handshake
  (`certificate not valid for name`) while dialing `localhost`
  streams — chain verification is not name verification (the
  CVE-2026-160082 class in the similarly named Go driver). The raw
  replication TLS upgrade now has a scripted-peer unit test pinning
  that the verified name is the dialed host.

- Fixed: the Postgres applier could not insert into a target table
  with a `GENERATED ALWAYS AS IDENTITY` column: the WAL row carries
  the source's identity value and PostgreSQL rejects an explicit
  value for such a column, so every INSERT failed and the slot
  redelivered the same transaction forever, wedging the stream on
  the first row. Applier INSERTs now carry
  `OVERRIDING SYSTEM VALUE` (a no-op on tables without an identity
  column), covering streaming, snapshot, and DLQ replay inserts.
  UPDATEs had the same wedge (`SET id = …` is rejected for identity
  columns); the applier now learns identity columns from the target
  catalog and excludes them from the SET list — their value cannot
  change on the source either.
- Fixed: the Postgres applier addressed UPDATE/DELETE rows with
  `col = NULL` when the old tuple contained a NULL column — the
  normal shape under `REPLICA IDENTITY FULL` (every column is sent,
  NULLs included) and for nullable replica-identity index keys.
  `= NULL` is never true in SQL, so those statements affected zero
  rows, were acked, and the target silently diverged. Old-tuple
  addressing now emits `col IS NULL` (the learned-key path already
  did).

- Added: `pgx_applier_divergences_total{kind="skipped_event"|"zero_row_update"}`
  metric (plus a `PgxApplierDivergence` starter alert) so Postgres-sink
  target divergence — events skipped for lack of a usable WHERE and
  UPDATEs whose addressed row is missing on the target — is alertable,
  not only a WARN log line.

- Fixed: a key-unchanged UPDATE applied to a Postgres target that does
  not have the row (snapshot missed it, earlier skip, manual delete)
  affected zero rows and was acked silently — the same silent-divergence
  shape as the skipped-UPDATE fix below, one step later. The applier now
  warns loudly (`target UPDATE affected 0 rows; row is missing on
  target`) for exactly the updates where zero rows cannot be an
  already-applied redelivery (addressed by the new tuple's unchanged
  key); INSERT conflicts, DELETEs, and key-changing / REPLICA IDENTITY
  FULL updates keep their legitimate zero-row redelivery semantics and
  do not warn. The stream does not wedge: only a re-sync/backfill can
  restore the row.

- Fixed: the Postgres applier sink (`replicate postgres`, and
  `dlq replay postgres` when a relation record precedes the DML)
  skipped every UPDATE whose replica-identity key did not change —
  pgoutput omits the old tuple in that case (the common
  `REPLICA IDENTITY DEFAULT` shape), and the applier required old
  WHERE columns, so the target silently diverged while the stream
  acked. The applier now learns each table's key columns from
  Relation events and addresses such updates by the new tuple's key
  values (partial keys still skip rather than guess). Found by the
  new `scripts/applier_large_txn_pg.sh` real-PostgreSQL test, which
  also asserts a 100k-row transaction lands atomically on the target.

- Docs: the shipped-ops-artifacts test now also requires every
  metric-shaped `pgx_*` name in `README.md` and `docs/*.md` prose
  (the exported-series list, copy-paste PromQL) to be a metric the
  code actually emits, not just the dashboard/alert references.

- Docs: the shipped-ops-artifacts test now also requires every
  `pgx_*` metric referenced by `docs/grafana-dashboard.json` panels
  and `docs/prometheus-alerts.yml` exprs to be a metric the code
  actually emits, so renaming a metric cannot silently blank a
  panel or disable an alert.

- Docs: the shipped-ops-artifacts test now also parses
  `docs/pgx.service`'s `ExecStart` argv against the real CLI and
  requires every `PGX_*` `Environment=` assignment in the unit and
  every variable in the `pgx.env` example in `docs/systemd.md` to
  stay in the auditable `docs/environment.md` list, so a renamed
  flag or env var cannot silently break the systemd deployment.

- Docs: new anti-drift test resolves every relative markdown link in
  README/`docs/*.md` to an existing file and every `#fragment` to a
  real heading anchor (GitHub slug rules), so a renamed doc or
  retitled heading cannot silently break cross-references.

- Docs: new anti-drift test pins every fenced sql snippet in
  README/`docs/*.md` to well-formed shape (`;`-terminated statements
  starting with a real SQL verb, balanced quotes/parentheses, no
  ellipsis placeholders). The prerequisites block mixed a
  `postgresql.conf` line into its sql fence; it is now a separate
  ini block, so the sql block pastes into psql as-is.

- Docs: the flag-default anti-drift test now also binds the table
  form (`| Flag | ... | Default |` rows with a backticked value) to
  clap help/defaults. `--kv-url`, `--key-prefix`, and
  `--embed-template` help now state their defaults
  (`redis://localhost:6379`, `pgx:`, `{{content}}`), which the
  README table already promised but `--help` did not.

- Docs: new anti-drift test binds every documented flag default
  (`--flag ... (default X)`) in README/`docs/*.md` to that flag's
  clap help text or default values, so changing a default in code
  cannot leave the docs promising the old value. The README
  parquet/iceberg batching sentence now attributes the 100000-row
  default to `--max-rows` and the 300 s default to
  `--flush-interval` instead of conflating them.

- Docs: new anti-drift test feeds every fenced `bash`/`sh` snippet
  in README/`docs/*.md` to `bash -n` (parse only, with the docs'
  `<placeholder>` convention substituted), so an unbalanced quote
  or broken continuation in a copy-paste example fails locally
  instead of at an operator's terminal.

- Docs: the README "Cargo features" table now lists
  `elasticsearch`, `embed`, and `pretty` (all default features it
  omitted), guarded by a new anti-drift test comparing the table
  against `Cargo.toml`'s `[features]` — every feature has a row and
  the default mark matches — so the build-selection table cannot
  silently misstate what a default build contains.

- Docs: new anti-drift test parses every fenced `toml` snippet in
  README/`docs/*.md` as config (injecting a placeholder connection
  `url` for fragments) and fails on keys the config structs would
  silently drop, so renaming a config key cannot strand the
  documented examples the way the shipped example files were
  already guarded against.

- Docs: `docs/environment.md` now lists `PGX_TLS_P12` /
  `PGX_TLS_P12_PASSWORD` and the shell-sink outputs `PGX_PID`,
  `PGX_EVENT_TYPE`, `PGX_SCHEMA_VERSION`, which the code read/set
  without a row in the auditable env list. New anti-drift test scans
  `src/` for direct env reads and shell-child sets (the paths that
  bypass clap bindings) and fails if a name is undocumented.

- Docs: new anti-drift test for the reverse env direction — every
  variable named in `docs/environment.md` must still appear as a
  quoted literal somewhere in `src/` (clap binding, env lookup, or
  shell-sink variable), so removing the last reader fails locally
  instead of leaving operators setting a variable nothing reads.

- Docs: new anti-drift test comparing the README MCP "Available
  tools" table against the tools the server actually registers —
  tool names, parameter names, and which parameters are required —
  so renaming a tool or parameter fails locally instead of leaving
  operators wiring clients against a tool that no longer exists.
- Docs: the documented-invocation anti-drift test now also checks
  literal values of enum flags (`--mode`, `--on-conflict`,
  `--source`, …) against the values clap accepts, so renaming a
  variant fails locally instead of leaving examples clap rejects.
- Docs: the documented-invocation anti-drift test now also checks
  flag placement — a flag after a subcommand must be defined on
  that subcommand or be a global, matching clap. It immediately
  caught a real example: the README showed
  `pgx dlq replay stdout --id <record-id>`, which clap rejects
  (`--id` belongs to `dlq replay`, before the sink); corrected to
  `pgx dlq replay --id <record-id> stdout`.
- Docs: new anti-drift test walking every documented `pgx ...`
  invocation (fenced blocks and inline code) along the clap tree,
  so renaming a subcommand or sink subcommand fails locally
  instead of leaving docs that clap rejects as unrecognized.
- Docs: new anti-drift test checking every `--flag` named in the
  README or `docs/*.md` exists in the clap tree (all-features
  build; other tools' flags such as cargo's are allowlisted by
  name, and the two self-declared historical plans are exempt) —
  renaming or removing a flag now fails locally instead of
  leaving docs that tell operators to run a command clap rejects.

- Ops: new anti-drift test tying `docs/grafana-dashboard.json` and
  `docs/prometheus-alerts.yml` to the metrics renderer — every
  `pgx_*` name (and label selector) they query must be a series
  `render()` actually emits, so renaming a metric fails locally
  instead of leaving panels and alert rules silently querying
  series that never exist.

- Docs: the relative-link anti-drift test now also verifies
  `#anchor` fragments (in-page and cross-file) against the GitHub
  slug of a heading in the target file — renaming a heading now
  fails locally instead of silently breaking every link to it.

- Docs: new anti-drift test resolving every relative markdown link
  in the README, CHANGELOG, SECURITY.md, and `docs/*.md` — renaming
  a docs page (or LICENSE) now fails locally instead of leaving
  dead links for operators to click. `docs/testing.md` per-area
  counts corrected to the measured 627 listed / 617 passing.

- Docs: the script-reference anti-drift test now also scans
  `docs/*.md` and `.github/workflows/*.yml`, not just the README and
  compose file — a renamed or deleted `scripts/*.sh` still
  referenced from CI or the testing/failure-mode docs fails locally
  instead of as a red CI run after upload.

- Fixed: `scripts/test_consume.sh` and
  `scripts/test_consume_idempotent.sh` were committed without the
  executable bit (unlike the other 33 shipped scripts), so running
  them as `./scripts/...` failed with permission denied. Both are
  now executable, and an anti-drift test keeps every shipped script
  executable with a shebang.

- Fixed: the `nats` service in `docker-compose.yml` could never
  report healthy — its healthcheck probed
  `http://localhost:8222/healthz`, but the service command did not
  pass `-m 8222`, so nats-server never opened the monitoring port.
  The command now enables it, and an anti-drift test keeps the
  healthcheck and the command in agreement.

- Docs: the shipped ops artifacts (`docs/grafana-dashboard.json`,
  `docs/prometheus-alerts.yml`, `docs/pgx.service`) are now covered
  by anti-drift tests — every file under `docs/` must be linked from
  the README, the dashboard must parse as JSON with panels, each
  alert rule must carry an `expr`, and the unit must keep its
  sections and `ExecStart`.

- Docs: the GraphQL example under `examples/graphql/` is now linked
  from the README, and its `config.toml` is covered by the same
  unknown-key anti-drift test as `config.toml.example`.
- Fix: the compose `index-refresh` service mounted
  `scripts/index-refresh.sh`, but that path was never committed (only
  an older, divergent copy sat unreferenced at the repo root), so
  the documented periodic SQL -> Elasticsearch refresh could not
  start. The script now ships at the mounted path (POSIX sh, failed
  cycles log and retry after `REFRESH_INTERVAL`, SIGTERM stops
  promptly), the stale root copy is removed, the README no longer
  claims refresh deletes rows that leave the query result (it
  upserts only), and a test fails if README/compose ever again
  reference a `scripts/*.sh` that is not in the repo or a root-level
  script shadows a `scripts/` one.

- Docs: the two orphaned historical design documents
  (`docs/mcp-implementation.md`, `docs/replication-roadmap.md`) are
  now labelled as historical plans — not current operator
  documentation — and linked from the README as such; the roadmap's
  sink list and the MCP plan's steps had long since shipped. A test
  fails if any `docs/*.md` page is not linked from the README, so a
  new page cannot silently become invisible and drift stale.

- Docs: `config.toml.example` now shows the `[dlq]` section and the
  `mask_cols` / `backfill_state` / `metrics_addr` replicate keys, and
  a test parses the shipped example and fails if any key in it is
  unknown to the config structs — a renamed key can no longer leave
  the example teaching a setting that silently does nothing.
- Docs: new `docs/environment.md` lists every environment variable
  pgx reads in one place (flag `env =` bindings, TLS/libpq fallbacks,
  shell-sink event variables, test/bench gates), including the two
  naming traps an audit surfaced: `dlq replay` Elasticsearch reads
  `ELASTICSEARCH_URL` where other commands read `ES_URL`, and
  `listen` reconnect tuning is `PGX_RECONNECT_*` while `replicate`
  is `PGX_REPLICATE_RECONNECT_*`. A test walks the clap tree and
  fails if a flag gains an env binding the page does not list.
- Benchmarks: `scripts/bench.sh` gained NATS and Kafka stages —
  JetStream persistence-ack publishes against a real server via
  `PGX_BENCH_NATS_URL` (unique `Nats-Msg-Id` per publish; reusing
  one id would hit JetStream's dedupe window and ack without
  storing), sequential and 8-concurrent on a shared handle, and
  idempotent-producer (`acks=all`) Kafka sends via
  `PGX_BENCH_KAFKA_BROKERS` (needs `--features kafka`). Against
  nats-server 2.15.4 on loopback the sequential ack ceiling is
  ~34–41 µs/event (~24–29k/sec, p50 31–36 µs); the Kafka stage is
  not yet measured (local broker fails to start in the development
  environment) and `docs/benchmarks.md` says so instead of quoting
  a number.
- Benchmarks: `scripts/bench.sh` gained a RabbitMQ stage —
  publisher-confirm publishes (mandatory, persistent, durable queue)
  against a real broker via `PGX_BENCH_AMQP_URL` (skipped with a
  printed note when unset), sequential and 8-handle. Against
  LavinMQ 2.12.1 on loopback the sequential confirm ceiling is
  ~52–53 µs/event (~19k/sec, p50 46–48 µs); `docs/benchmarks.md`
  records the numbers and the broker-identity scope limit.

- Benchmarks: `scripts/bench.sh` gained Elasticsearch stages —
  ack-confirmed pushes against a stub `_bulk` endpoint, sequential
  (one POST per event, the replicate deliver-then-ack ceiling) and
  8-concurrent (batch coalescing). On loopback the confirmed path
  costs the same order as a webhook POST (~19–21 µs/event,
  ~49–51k/sec sequential); `docs/benchmarks.md` records the numbers
  and the stub's scope limits (no real indexing).

- `pgx mcp --host`/`--port` without `--transport sse` now fail at
  startup naming the flags, instead of starting a stdio server
  while the operator waited for a listener that never opens. The
  flags are now optional-valued so an explicit bind address is
  distinguishable from the sse defaults (127.0.0.1:3100, unchanged);
  an empty `--host` is likewise rejected instead of failing obscurely
  at bind time.

- The global connection flags are no longer silently ignored
  where they cannot take effect. `--tls` now reaches `doctor`
  (which hardcoded a plain diagnostic connection, silently
  downgrading on builds without the tls feature instead of
  failing like every other command) and `psql` (which passed the
  URL through untouched, so libpq's default `sslmode=prefer`
  could fall back to plain text; `--tls` now rewrites the
  connection string to `sslmode=require`, upgrades
  `allow`/`prefer`, rejects a contradictory `sslmode=disable`,
  and forwards `PGX_TLS_CA`/`PGX_TLS_CERT`/`PGX_TLS_KEY` to the
  libpq `PGSSLROOTCERT`/`PGSSLCERT`/`PGSSLKEY` equivalents).
  Explicit `-U`/`-c`/`--tls` with `dlq` or `profiles` — which
  never open the database connection — now fail at startup
  instead of looking scoped to a profile/database; an ambient
  `DATABASE_URL` remains exempt.
- `info --indexes` now works: its query referenced `indexrelid`,
  a column `pg_indexes` does not have, so it errored on every
  server. Index and table sizes are now taken from `pg_class`
  OIDs, which also stops `info --tables` misresolving table names
  that need quoting (mixed case, spaces, dots).
- `query --watch` combined with `--json`/`--csv` now fails at
  startup instead of redrawing its human screen (clear-screen
  escape + header) into the machine format on stdout. A failing
  watch query also now waits the watch interval before
  reconnecting instead of tight-looping against the server.
- `export` Excel-only flags (`--sheet`, `--freeze-header`,
  `--autofit`, `--stripe`) now fail at startup with a non-Excel
  format instead of being silently ignored (on builds without the
  excel feature they are always rejected). The three toggles were
  also impossible to turn off — SetTrue flags defaulting to true —
  so `--freeze-header=false` (likewise `--autofit`/`--stripe`, and
  `--progress=false`) now works; bare flags and the defaults are
  unchanged.
- `export` format-specific destination flags for an unselected
  format now fail at startup instead of being silently ignored:
  `--exchange`/`--routing-key` without `-m rabbitmq`,
  `--es-batch-size` without `-m elasticsearch`, and
  `--warehouse-path`/`--namespace`/`--iceberg-mode`/`--compression`
  without `-m iceberg` (joining the existing `--index`/`--id-field`/
  `--event-type`/`--iceberg-table` checks; these flags are now
  `Option` with defaults in help and at the use points).
  Previously `export -m csv --exchange prod` wrote a CSV file while
  the operator believed rows were published to that exchange.
  Empty `--routing-key`/`--compression` values are also rejected
  before connecting, like the other destination names.

- `consume` source-option flags for a different source now fail at
  startup instead of being silently ignored: `--topic`/`--group-id`
  without `--source kafka`, `--queue`/`--exchange`/`--routing-key`/
  `--prefetch-count` without the rabbitmq source, and
  `--nats-stream`/`--nats-subject`/`--nats-consumer`/
  `--nats-create-stream` without `--source nats`. Previously
  `consume --topic prod` consumed the default RabbitMQ queue.
  Env-backed URL flags (`AMQP_URL`, `KAFKA_BROKERS`, `NATS_URL`)
  stay exempt. Add the matching `--source` or drop the flag.
- `consume` sink-option flags no resolved sink consumes now fail at
  startup instead of being silently ignored: `--index`/`--id-field`
  without an elasticsearch (or postgres-vector, for `--id-field`)
  sink, `--key-field`/`--key-prefix`/`--ttl` without a kv sink,
  `--vector-table`/`consume.vector_table` without a postgres-vector
  sink, and `--mutation` without a graphql-mutate sink. Config sinks
  carry their own index/key options, so `--index` with only a config
  elasticsearch sink is rejected too; env-backed URL flags
  (`ES_URL`, …) stay exempt. Add the matching `--sink` or drop the
  flag.
- A NATS stream name without stream creation now fails at startup
  instead of being silently ignored: `listen`/`replicate`
  `--nats-stream` without `--nats-create-stream`, a fan-out/config
  nats sink `stream` without `create_stream`, and `dlq replay nats
  --stream` without `--create-stream`. Publishing goes to the
  subject; the stream name was only used when provisioning, so a
  named stream was never created or checked. Add the create flag
  (provisioning is idempotent) or drop the stream name. A config
  `stream` paired with CLI `--nats-create-stream` stays valid.
- `replicate parquet` config values no longer override explicit
  `--output-dir`/`--max-rows`/`--flush-interval`/`--compression`
  flags. `--output-dir ./prod_archive` with a config
  `output_dir = "./dev_archive"` previously archived to the config
  directory. Config now only fills unset fields; defaults are
  unchanged (./parquet_output / 100000 / 300 / snappy). The iceberg
  flags likewise resolve their defaults in the sink instead of
  clap, so explicit values stay distinguishable.
- `replicate postgres` config values no longer override explicit
  `--batch-size`/`--on-conflict` flags. `--on-conflict error` with a
  config `on_conflict = "do-nothing"` previously ran with
  `ON CONFLICT DO NOTHING`, silently weakening the strictness the
  operator asked for. Config now only fills unset fields (a typo'd
  config value still fails at startup); defaults are unchanged
  (1000 / do-nothing).

- `consume --source` is no longer overridden by the config file's
  `consume.source`. `consume --source kafka` with a rabbitmq config
  source previously consumed from RabbitMQ; the config's per-source
  fields for the other broker are no longer merged either. With no
  `--source`, the config still selects the source, and the default
  remains rabbitmq.
- `replicate` config-file sink values no longer override explicit
  CLI flags (or env vars). `replicate rabbitmq --exchange prod`
  with a config `exchange = "dev"` previously published to `dev`;
  the same applied to `--amqp-url`/`--routing-key`, Kafka
  `--brokers`/`--topic`, NATS `--nats-url`/`--nats-subject`/
  `--nats-stream`, Elasticsearch `--es-url`/`--index`, and stdout
  `--pretty` (config `pretty = false` turned it off). Config now
  only fills fields the CLI left unset, matching the documented
  CLI-wins rule. Defaults are unchanged.

- `listen` config-file sink values no longer override explicit CLI
  flags. `--exchange prod` with a config `exchange = "dev"`
  previously published to `dev`; the same applied to
  `--amqp-url`/`--routing-key`, Kafka `--brokers`/`--topic`, NATS
  `--nats-url`/`--nats-subject`/`--nats-stream`, every sink's
  `--mode`, and `--channel-full-behavior`. Config now only fills
  fields the CLI left unset, matching the documented CLI-wins rule.
  Defaults are unchanged.

- Export flags for a format that was not selected now fail at
  startup instead of being silently ignored: `--index`/`--id-field`
  without `-m elasticsearch`, `--event-type` without
  `-m rabbitmq`, `--iceberg-table` without `-m iceberg`, and
  `-o/--output` with a sink format (which never writes a file).
  `export -m csv --index orders` previously wrote a CSV file while
  looking like an Elasticsearch export. Env-sourced `ES_URL`/
  `AMQP_URL` are exempt, as they may be set globally.

- `--dedup-ttl` (or `consume.dedup_ttl`) without `--idempotent`
  (or `consume.idempotent = true`) now fails at startup instead of
  being silently ignored: no dedupe cache is built in that mode, so
  redeliveries were not deduplicated at all while the setting looked
  like protection.

- Orphaned or conflicting MCP authentication flags now fail at
  startup instead of being silently ignored: `--token` /
  `--oauth-issuer` / `--oauth-audience` with `--transport stdio`
  (stdio checks no authentication, so the server only looked
  protected), `--oauth-audience` without `--oauth-issuer`, and
  `--token` together with `--oauth-issuer` (the token was dropped
  in favour of OAuth).

- Zero batch thresholds now fail at startup instead of flushing on
  every event: `--max-rows 0` / `--flush-interval 0` on the
  parquet/iceberg replicate sinks (CLI, `--sink`, or config) meant
  one file / iceberg commit per row, and export
  `--es-batch-size 0` meant one `_bulk` request per document, all
  while looking like a configured batch. Use `1` for deliberate
  per-event flushing.

- Empty replicate parquet/iceberg destinations now fail at startup:
  `--output-dir ''` (also via `--sink parquet:output_dir=` or config)
  is `PathBuf("")`, whose joins resolve into the current directory,
  so the archive silently landed somewhere the operator never
  named; empty `--warehouse-path`/`--namespace` are rejected the
  same way, before connecting.
- `pgx doctor` now counts an unresolvable explicitly configured
  connection as a failed check (exit 1): `-U ''`, `-c <missing>`,
  or a config `default` pointing at a missing/empty profile
  previously printed an advisory line and could still exit 0 when
  every other check passed. With nothing configured at all the
  database line stays advisory.
- Empty DLQ replay destinations now fail before connecting (and
  before the empty-DLQ "Nothing to replay" exit 0): replay
  `--exchange ''` silently rerouted records via AMQP's default
  exchange, and empty `--topic`/`--subject`/`--stream`/`--index`/
  `--output-dir`/`--warehouse-path`/`--namespace` and empty
  sink URLs (`--url`, `--amqp-url`, `--brokers`, `--nats-url`,
  `--es-url`, `--target-url`) were unvalidated, as were empty
  `--id` and `--path`. Invalid `--schema-map` also fails up front.

- `profiles edit` with nothing to change now fails instead of
  printing "Updated profile" and exiting 0: no flags, flags
  restating the current values, and `--default=false` on a profile
  that is not the default all changed nothing while reporting
  success, so a script whose variable expanded empty believed the
  edit landed.

- Empty connection flags now fail loudly instead of misresolving:
  `-U ''` (or an empty `DATABASE_URL`) blocked the profile/default
  fallback and died with a confusing connect error, `-c ''` named no
  profile, a profile with an empty `url` in config did the same, and
  giving both `-U` and `-c` silently ignored the named profile
  including its sink defaults. Each now fails at startup naming the
  flag; pass only one of `-U`/`-c`.

- Duplicate `graphql run --var` keys now fail instead of silently
  keeping the last value, variable names containing whitespace (which
  can never match a `$name` reference and were silently ignored) are
  rejected, and an empty query name fails before loading the schema.

- Empty MCP auth values and empty `psql -c` now fail at startup:
  `--token ''` counted as authentication for the non-loopback guard
  while no Bearer header can present an empty token, and empty
  `--oauth-issuer`/`--oauth-audience` were the same fake setting;
  `psql -c ''` exited 0 having run nothing. All now fail naming the
  flag (comment-only `-c` counts as empty).

- Empty SQL and empty export destination names now fail before
  connecting: `query -q ''` printed "(no rows)" and `export -q ''`
  wrote an empty file, both exit 0 (PostgreSQL answers an empty query
  string with no error), and export's `--exchange ''` (AMQP default
  exchange reroute), `--index ''`, `--id-field ''`,
  `--iceberg-table ''`, `--namespace ''`, `--sheet ''` were
  unvalidated. Comment-only SQL counts as empty.

- Empty listen channel/destination names now fail at startup
  (`--channel ''`, `--exchange ''`, `--topic ''`,
  `--nats-subject ''`, `--nats-stream ''`, `--index ''`, or empty
  config values): an empty channel made LISTEN fail on every session
  and the reconnect loop retried forever, forwarding nothing; an
  empty exchange is AMQP's default exchange and silently rerouted
  publishes. An empty `--routing-key ''` stays legal.

- Empty replicate destination names now fail at startup
  (`--exchange ''`, `--topic ''`, `--nats-subject ''`,
  `--nats-stream ''`, `--index ''`, `--slot ''`, `--publication ''`,
  and empty `exchange=`/`topic=`/`subject=`/`stream=`/`index=` in
  `--sink`/config): AMQP's empty exchange is the default exchange, so
  publishes silently rerouted to the queue named by the routing key.
  Omit the flag for the default where one exists; an empty
  `--routing-key ''` stays legal (valid AMQP binding key).

- Empty consume source names now fail at startup (`--queue ''`,
  `--exchange ''`, `--topic ''`, `--group-id ''`, `--nats-stream ''`,
  `--nats-subject ''`, `--nats-consumer ''`, or empty config values):
  an empty queue name declares a broker-named random queue and consumes
  that — healthy-looking, receives nothing. Omit the flag for the
  default. An empty `--routing-key ''` stays legal (valid AMQP
  binding key).

- An empty `--key-field ''` (or empty config `key_field`) now fails at
  startup: it matched no document field, so KV keys silently fell back
  to message ids / fresh UUIDs instead of the configured stable key.
  Empty embed values (`--embed-url`/`--embed-model`/`--embed-field`/
  `--embed-template`/`--embed-output-field`, or config equivalents)
  likewise fail instead of embedding the same empty text for every
  document or writing the vector under an empty field name.

- An empty `--id-field ''` (or empty config `id_field`) now fails at
  startup across replicate/listen/consume: it matched no document
  field, so sinks silently fell back to message/event ids while its
  mere presence suppressed the fan-out no-stable-key warning and
  rerouted the consume delete path. Omit the flag for the default id.

- An empty or whitespace-only shell command now fails instead of
  silently dropping every event (`sh -c ''` exits 0, so the slot
  acked and DLQ records were removed as replayed while nothing ran).
  Covers replicate/listen `--command`, config/fan-out shell sinks, and
  `pgx dlq replay shell --command`.

- `pgx replicate --table ''` (or an empty entry in config `tables`) now
  fails at startup: an empty entry matches no table, so it silently
  dropped every event while the slot advanced past them. Omit
  `--table` to forward all published tables.

- `pgx dlq list/replay --limit 0` now fails instead of silently
  selecting nothing (replay printed "Nothing to replay" and exited 0
  over a non-empty DLQ). Omit `--limit` to select all records.
- `pgx mcp --transport sse --host ::1` now binds (IPv6 literals are
  bracketed when forming the socket address), and the startup line
  reports the address actually bound, so `--port 0` prints the real
  ephemeral port instead of an unconnectable `:0`.

- `--max-retained-wal-bytes 0` now fails at startup (a zero ceiling is
  exceeded by any retained WAL, so with `--slot-auto-drop` it would
  drop an inactive slot at the first poll), as does combining
  `--slot-health-interval-secs 0` with a ceiling/auto-drop (the
  disabled monitor would silently never enforce them). Config values
  are validated the same way after merging.

- `--max-depth 0` (consume flag/config and `graphql run`) and an
  unsatisfiable `--embed-dim` (0, or above the 16,384 response cap)
  now fail at startup naming the flag: depth 0 rejected every nested
  field per message with a misleading circular-reference error, and
  the embed dimension could never match a provider response (0 would
  even let an empty vector through).

- Absurd `--batch-size` / `--es-batch-size` values no longer abort the
  process: both flowed straight into `Vec::with_capacity`, so a typo
  attempted a multi-gigabyte preallocation before any event arrived.
  They are now capped preallocation hints (8,192 events / 1,024 items);
  the buffers still grow to the configured threshold as events arrive,
  and flush/transaction semantics are unchanged.

- `--dedup-ttl 0` (or `consume.dedup_ttl = 0`) now fails at startup:
  a zero TTL expired every dedup entry instantly, so idempotent mode
  silently deduplicated nothing, and the sweeper task panicked on a
  zero `tokio::time::interval`.

- Backoff parameters are validated at startup on every path that
  retries: a zero `--reconnect-base-ms` / `--dlq-retry-base-ms` /
  replay `--retry-base-ms`, or a max cap below the base, now fails
  fast naming the flags instead of turning an infinite reconnect
  loop into a busy loop (or silently replacing the base delay with
  the cap). Config-file values are validated the same way after
  merging.

- `profiles add`/`edit` now validate at write time: an empty or
  whitespace-padded profile name and a connection URL that does not
  parse are rejected instead of being stored silently and failing at
  connect time. Relatedly, `redact_url` now masks the password even
  when the URL itself is unparseable (bad port etc.) — previously the
  "failed to parse" error printed it raw.

- A config `default` naming a profile that does not exist now fails
  with an error naming that profile instead of the generic "no
  database URL supplied"; `doctor` shows the actual reason too.

- Consume webhook config `headers` are no longer silently ignored:
  they are parsed and validated at startup (malformed or duplicate
  entries fail, without echoing the entry) and sent with every
  delivery instead of making unauthenticated requests.

- Malformed `--env`/`--header` entries, config shell `envs`/webhook
  `headers` entries, and bare `--sink` segments no longer echo the
  entry in the startup error: a bare entry without `=` may be the
  secret itself, and the error reaches stderr/logs verbatim.

- Listen webhook headers and shell envs are no longer silently
  dropped: config `headers`/`envs` merge into the listen sink (an
  entry without `=` fails at startup), and simple mode — the listen
  default — now actually sends operator headers instead of making
  unauthenticated requests.

- Replicate config sink options are no longer silently dropped: a
  config shell sink's `envs`, a webhook sink's `headers` (typically
  Authorization), the whole config NATS and Parquet sinks, and an
  Elasticsearch `id_field` (now also `--id-field` on the CLI) are
  merged into the primary sink. Sink options replicate cannot honour
  — `mode=contract` (a listen/consume forwarding mode) or an ES
  `schema_dir`, via `--sink`, config `sink`, or `additional_sinks` —
  fail at startup instead of being ignored; `--sink` strings are
  parsed and validated before connecting to PostgreSQL.

- Shell sink `--env` (and config `envs`) is now validated at startup on
  every path (replicate, listen, DLQ replay): duplicate names,
  names the shell cannot reference (`FOO-BAR`, `1FOO`), reserved
  `PGX_*` contract names pgx injects per event (previously silently
  overwritten, or leaking into events that do not set them), and
  config entries without `=` (previously silently dropped) all fail
  loudly instead of silently misapplying.

- Case-variant duplicate webhook headers (e.g. `--header
  Authorization=...` together with `--header authorization=...`, from
  CLI or config) now fail at startup: header names are
  case-insensitive, so both entries previously collided when the
  request was built and which value was sent depended on map
  iteration order.

- A `--where` rule referencing a `--rename` target name now fails at
  startup: filters evaluate against original column names before
  transforms run, so such a rule previously never matched and silently
  suppressed the whole table (or, with `IS NULL`, forwarded
  everything). Filter on the original name instead; filtering on a
  masked or dropped column remains legal.

- Conflicting column transforms now fail at startup instead of silently
  misapplying: masking one column twice (hash of hash), renaming one
  source twice, or renaming two sources to one target (one column
  overwriting the other) — including a global rule combined with a
  table-specific rule for the same column. Cross-kind conflicts are
  also rejected: dropping a column that is also masked or renamed,
  renaming into a dropped name (the renamed value survived under a
  dropped name), renaming into a masked name from a different source
  (an unmasked value landed under a masked name), and identity
  renames (`a=a`). The same column on different tables, masking a
  column and then renaming that same column, and swap renames
  (`a=b,b=a`) remain legal.

- Table prefixes on `--where`/`--drop-cols`/`--rename`/`--mask-cols`
  (and their config equivalents) must now be exactly `schema.table`:
  an extra `.` segment, an empty schema/table, or whitespace previously
  produced a rule that could never match, silently disabling the
  filter/drop/rename/mask; it now fails at startup.

- The Postgres applier no longer guesses at ambiguous TRUNCATE table
  names: an unknown-relation placeholder (`<rel:N>`), a dotted
  identifier flattened into `schema.table` form, an empty part, or an
  empty table list now skips the whole statement with a logged reason
  instead of truncating a guessed (wrong) table or a silent subset.

- `--schema-map` entries are now validated strictly before connecting to
  the target: empty schema/table parts, extra `.`/`=` segments,
  surrounding whitespace, and duplicate source mappings fail at startup.
  Previously such mappings parsed and then silently never matched (or
  last-won), so rows landed in the unmapped target table with no clue.

- The consume KV sink now rejects `memcached://` URLs with no host
  (previously it silently connected to 127.0.0.1) and URLs carrying
  credentials, a path, or query/fragment parts (previously silently
  ignored, so an operator could believe auth or options applied).
  The Redis scheme check is now exact (`redis`/`rediss`) instead of
  a prefix match that also accepted e.g. `redisfoo://`.

- The MCP `dlq_status` tool now reports a config load error when
  `~/.pgx/config.toml` is corrupt and no explicit path is given,
  instead of silently reporting the depth of the default DLQ file —
  an empty default file read as "no dead letters" while the real
  queue (at the configured path) grew unseen.

- `pgx replicate` now derives its replication-connection host and
  credentials from the same parsed connection string as its
  management connection, instead of hand-parsing the URL. Previously
  the two planes could silently disagree: a Unix-socket host sent
  management to the socket and the replication stream to
  127.0.0.1:5432, percent-encoded credentials authenticated on one
  plane and failed on the other, a missing user/database became empty
  strings, and the key=value form other commands accept was rejected.
  Unix-socket, multi-host, and `hostaddr` connection strings now fail
  loudly for `replicate` (use a single TCP host); a missing dbname
  defaults to the username, matching PostgreSQL.

- `pgx doctor` now runs even when `~/.pgx/config.toml` is corrupt:
  previously the config was loaded (and failed) before dispatch, so
  the diagnostic tool died with a raw parse error instead of reporting
  the config as INVALID. The MCP `list_profiles` tool likewise now
  reports a config load error instead of "(no profiles configured)",
  and doctor no longer misreports a corrupt config as "no URL
  provided". A missing config file still means defaults everywhere.

- An invalid `RUST_LOG` value now prints a startup warning before
  falling back to `info`, instead of being silently ignored — a typo
  previously left the process at the wrong verbosity with no clue.
  Unset or empty still means `info` with no warning.

- Operator-supplied webhook headers are now validated at startup
  (replicate CLI/config, listen, DLQ replay): an unsendable header
  name or value (e.g. `--header "Auth Token=…"`) or a config header
  entry without `=` fails fast instead of being silently dropped —
  previously the header, typically Authorization, simply never went
  out. `--header`/`--env`/`--var` with an empty key (`=value`) is
  likewise rejected at parse time.

- Unknown, malformed, or duplicate `--sink type:key=value` parameters
  now fail fast (e.g. `kafka:topci=events`, `parquet:max_row=10`,
  `stdout:pretty` without `=value`) instead of being silently ignored
  and running with defaults. Note multi-value `headers=`/`envs=` with
  commas never parsed past the first fragment; that now errors loudly
  instead of dropping the rest.

- An invalid listen sink `mode` in the config file (shell, webhook,
  rabbitmq, kafka, nats) now fails fast instead of silently keeping
  the CLI default forward mode. Likewise, unparsable numeric or
  boolean `--sink type:key=value` parameters (`parquet:max_rows=abc`,
  `stdout:pretty=ture`, `nats:create_stream=yes`) now error instead
  of silently using defaults.

- An invalid parquet/iceberg `--compression` value (replicate,
  DLQ replay, export, or config sink) now fails fast instead of
  silently falling back to snappy. `gzip`/`zst` typos used to
  produce snappy files with no warning.

- An invalid `consume.query_mode` or `consume.on_error` value in
  the config file now fails fast instead of silently falling back
  to the default. `on_error = "strictt"` used to become `lenient`
  — the opposite of the operator's intent — with no warning.

- An invalid `ops` entry in the config file now fails fast instead
  of being silently dropped with a warning. Dropping it widened
  the filter the operator wrote — and if every entry was a typo
  (e.g. `ops = ["deletes"]`), the empty result forwarded all
  operations, the opposite of the intent. Config `ops` is now
  parsed as strictly as the CLI `--op` flag.

- `pgx graphql validate` no longer reports success when there was
  nothing to validate: a missing schema directory, a schema
  directory with no type definitions, or zero queries and zero
  resolvers now fail with an explicit error instead of printing
  "All validations passed". `graphql run` likewise names a missing
  or empty schema directory instead of a misleading
  "No query named ... found".

- `pgx export` of a zero-row query now writes the (empty) output
  file — `[]` for JSON, an empty file for CSV (column names are
  only known from a first row), an empty sheet for Excel — instead
  of exiting 0 with no file, which left scripts reading a stale
  previous export as if it were current. Multi-sheet Excel exports
  likewise keep empty sheets instead of silently dropping them.
  An empty SQL input file is now an error instead of a silent
  no-op success.

- `pgx export` without `-m` works again on builds without the
  `excel` feature (the default and minimal builds): the format
  default was hard-coded to `excel`, a value those builds do not
  offer, so clap rejected every bare export with exit 2. The
  default is now `excel` only when the feature is compiled in,
  otherwise `csv`.

- `pgx query --json` stdout is now pure JSON: the human "N rows in Xs"
  summary moved to stderr (as `--csv` already did), and an empty
  result renders `[]` instead of the prose `(no rows)`, which broke
  downstream parsers. `--csv` on an empty result likewise prints just
  the header instead of prose. `--json` and `--csv` together are now
  rejected instead of silently picking CSV.

- `pgx export -m csv|json -f <multi-sheet.sql>` now fails (exit 1)
  instead of writing only the first query's result and silently
  dropping the rest (the success line even claimed N sheets). CSV/JSON
  have no sheet concept; use Excel for multi-sheet files or split the
  .sql file. Elasticsearch/RabbitMQ/Iceberg export already rejected
  multi-query files this way.

- `pgx dlq replay --id <id>` now fails (exit 1) when no DLQ record
  has that id, instead of printing "Nothing to replay" and exiting 0.
  A typo'd or already-replayed id in a script previously read as a
  successful replay; `dlq purge --id` already behaved this way.
  Replaying an empty DLQ without `--id` is still a clean no-op.

- `pgx psql -f <file>` (and `-c`) now runs psql with
  `ON_ERROR_STOP=1`: psql's default for `-f` is to print a statement
  error, keep executing the rest of the script, and exit 0, so a
  failed migration script reported success to the calling script or
  supervisor. Non-interactive runs now stop at the first error and
  `pgx` exits 1. The interactive session is unchanged.

- `pgx profiles list`/`show` now surface a profile's `consume`
  section, which was previously invisible: `list` tags profiles that
  have one, `show` prints the source kind and its non-credential
  fields (queue/topic/stream, prefetch, …), sink kinds, and query /
  idempotency / embed settings. URLs and headers that carry
  credentials are never printed, same rule as listen/replicate sinks.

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
