# Managed PostgreSQL (RDS / Cloud SQL / Neon)

How to prepare a managed PostgreSQL instance as a `pgx replicate`
source, and the provider-specific limits that affect a long-lived
logical replication slot.

**Verification status: not yet verified.** pgx has not been run
against RDS, Cloud SQL, or Neon by the maintainers; there is no
managed instance in CI. The steps below are compiled from the
providers' own documentation (linked per section, checked
2026-12-23) plus what pgx itself requires. Treat them as a starting
checklist, not a support claim — see
[compatibility.md](compatibility.md). If you run pgx against a
managed instance, `pgx doctor` checks connectivity and
`wal_level = logical`, which is the first thing to confirm.

## What pgx needs from the source, on any provider

- `wal_level = logical` (however the provider exposes it; changing
  it requires a restart everywhere).
- A role with the `REPLICATION` attribute (or the provider's
  equivalent role) and `SELECT` on the published tables — snapshot
  and `--backfill` read table contents over a normal connection.
- A publication created by you; pgx does not create one:
  `CREATE PUBLICATION my_pub FOR TABLE orders, inventory;`
  (Creating a publication requires owning the tables, or the
  provider's admin role.)
- A free replication slot and WAL sender: pgx creates its own slot
  (`pgoutput` plugin) and holds one walsender connection while
  streaming. `max_replication_slots` / `max_wal_senders` default to
  10 on stock PostgreSQL; raise them if other consumers share the
  instance.
- A **direct** connection to the instance. Transaction-mode poolers
  (PgBouncer transaction pooling, Neon `-pooler` hostnames,
  RDS Proxy) do not carry the replication protocol; point pgx at
  the instance endpoint, not the pooler.
- TLS if the provider requires it: build with `--features tls`, pass
  `--tls`, and point `PGX_TLS_CA` (or libpq's `PGSSLROOTCERT`) at the
  provider CA bundle (e.g. the RDS global bundle) — provider CAs are
  not in the Mozilla root store pgx verifies against by default. An
  unreadable or malformed bundle fails startup loudly rather than
  falling back to Mozilla-only roots.

## Slot and WAL risks that managed providers amplify

A replication slot retains WAL until the consumer confirms it. If
pgx is stopped or falls behind, retained WAL grows on the source —
on a managed instance that is billed storage and, at the limit, a
full disk. Mitigations, in order of preference:

1. Monitor slot lag/retained WAL (pgx `--metrics-addr` exposes slot
   gauges; alert on growth, not just absolute size).
2. Cap retention with `max_slot_wal_keep_size` where the provider
   allows setting it. Past the cap PostgreSQL invalidates the slot:
   pgx then cannot resume and needs a fresh snapshot. Losing the
   slot is recoverable; a full disk is an outage.
3. Drop slots you no longer use (`pg_drop_replication_slot`). An
   abandoned pgx slot from a decommissioned deployment keeps
   retaining WAL indefinitely.

## Amazon RDS / Aurora PostgreSQL

- Enable logical replication by setting `rds.logical_replication = 1`
  in a **custom** parameter group (instance-level for RDS,
  cluster-level for Aurora) and rebooting; this sets
  `wal_level = logical`. You cannot set `wal_level` directly.
  ([AWS Database Blog][rds1], [AWS Database Blog][rds2])
- Grant the connecting user the `rds_replication` role instead of
  the `REPLICATION` attribute, plus `SELECT` on published tables.
  ([AWS Database Blog][rds2])
- `max_slot_wal_keep_size` is settable in the parameter group and is
  the recommended cap on retained WAL. ([AWS Database Blog][rds1])
- Make sure security groups allow inbound connections from where
  pgx runs.

[rds1]: https://aws.amazon.com/blogs/database/postgresql-logical-replication-how-to-replicate-only-the-data-that-you-need
[rds2]: https://aws.amazon.com/blogs/database/logical-replication-improvements-in-amazon-rds-for-postgresql-18/

## Google Cloud SQL for PostgreSQL

- Enable logical decoding with the database flag
  `cloudsql.logical_decoding = on`; applying it restarts the
  instance (read replicas restart too — Google suggests setting the
  flag on replicas first). `cloudsql.enable_pglogical` is only for
  the pglogical extension and is **not** needed for pgx, which uses
  the built-in `pgoutput` plugin.
  ([Cloud SQL documentation][gcp1])
- Grant replication with `ALTER USER myuser WITH REPLICATION;`
  (the user typically also needs membership in `cloudsqlsuperuser`
  to create publications/slots on Cloud SQL).
- `max_replication_slots` / `max_wal_senders` are database flags if
  the defaults are exhausted.

[gcp1]: http://cloud.google.com/sql/docs/postgres/replication/configure-logical-replication

## Neon

- Enable **Logical replication** per project (Console:
  Settings → Postgres, or the Neon API/CLI). This sets
  `wal_level = logical` for the project, restarts computes, and
  **cannot be turned off again** — decide before enabling on a
  production project. ([Neon documentation][neon1])
- Roles created via the Console/CLI/API already have replication
  privileges (via `neon_superuser`); SQL-created roles need
  `ALTER ROLE myuser REPLICATION;`.
- Use the **direct** connection string — the hostname must not
  contain `-pooler`.
- Provider limits that directly affect pgx deployments
  ([Neon documentation][neon1]):
  - While pgx is connected, the compute **does not scale to zero**;
    a 24/7 stream means a 24/7 compute bill.
  - Inactive slots (no `flush_lsn` progress) are **removed after
    roughly 40 hours**. A pgx deployment stopped longer than that
    loses its slot and must re-snapshot on return; plan maintenance
    windows accordingly.
  - Restoring a branch deletes all replication slots on it; slots
    are not re-created automatically.

[neon1]: https://neon.com/docs/guides/logical-replication-neon

## Not covered

Azure Database for PostgreSQL, Supabase, and other managed
providers follow the same shape (a provider switch for
`wal_level = logical`, a replication-capable role, a direct
endpoint), but are not documented here until someone verifies the
details against the provider's current documentation. PostgreSQL
version support (15–19) is likewise unverified — see
[compatibility.md](compatibility.md).
