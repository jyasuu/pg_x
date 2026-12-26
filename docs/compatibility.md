# Compatibility and upgrade policy

What stays stable across pgx versions, what may change, and what is
verified by tests versus not yet verified. If a change would break a
rule here, it must be called out as a breaking change in the release
notes — silently breaking it is a bug.

## Event JSON (`op`-tagged)

- Existing fields are never renamed or removed, and their types never
  change. New fields are additive only.
- Fields added after the first release (`event_id`, `schema_version`,
  `snapshot`, `changes`) are optional on read: event JSON written by an
  older version parses in a newer one (missing fields default).
- Unknown fields are ignored on read: event JSON written by a newer
  version parses in an older one, so a rolling upgrade — or replaying a
  DLQ written by a newer binary with an older one — does not fail on
  fields the reader predates. The unknown data is dropped, not
  preserved, on re-serialization.
- `event_id` derivation is part of the contract: the same WAL change
  redelivered after a restart derives the same id. Changing the
  derivation would break downstream dedupe and counts as breaking.
- Verified by golden-fixture tests (`legacy_event_json_without_newer_fields_parses`,
  `future_event_json_with_unknown_fields_parses` in
  `src/replication/event.rs`). The fixtures are frozen shapes; fix the
  code, not the fixture.

## DLQ file (JSONL, `version: 1`)

- Records written by an older version load in a newer one; fields added
  later (`sink_target`, `idempotency_key`, `replay_attempts`,
  `metadata`) default when absent.
- Unknown fields in a line or record are ignored, not treated as
  corruption, for the same rolling-upgrade reason as event JSON.
- A future format that cannot be read this way must bump `version` and
  ship a reader for the previous version; records on disk must never be
  stranded by an upgrade.
- Verified by `legacy_dlq_line_without_newer_fields_loads` and
  `future_dlq_line_with_unknown_fields_loads` in `src/dlq.rs`.

## Backfill state file (`--backfill-state`, `version: 1`)

- Unlike the DLQ, this is a disposable resume cursor, not data: an
  unsupported `version` fails loudly and tells the operator to delete
  the file to restart the backfill from the beginning. Restarting is
  safe (stable event ids / PK dedupe), so no migration is promised.

## Config file and CLI

- Config keys and CLI flags are additive; renaming or removing one is a
  breaking change. Unknown config keys are ignored, not fatal — failing
  on them would break configs shared across versions when the older
  binary reads a newer key. But they are no longer silent: startup logs
  a warning naming each unknown key path (e.g.
  `connections.prod.replicate.buffer_event`), so a typo is
  distinguishable from a working setting.

## PostgreSQL versions — not yet verified

- pgx speaks the `pgoutput` logical-decoding protocol and checks
  `server_version_num` at snapshot time. A CI matrix job
  (`pg-matrix` in `.github/workflows/ci.yml`) runs the env-gated
  real-PostgreSQL tests plus a streaming smoke test
  (`scripts/pg_matrix_smoke.sh`: slot + publication + insert + event
  assertion) against PostgreSQL 15, 16, 17, 18 and 19, asserting the
  server major version on each leg. Until that job has a green run on
  record, PostgreSQL 15–19 support is **unverified**, not claimed.
  Managed PostgreSQL (RDS / Cloud SQL / Neon) permission and parameter
  differences are documented from provider documentation in
  [managed-postgres.md](managed-postgres.md), but likewise unverified
  against a live managed instance. This section is updated only with
  measured results.
