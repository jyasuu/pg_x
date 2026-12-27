use anyhow::{Context, Result};
use async_trait::async_trait;
use std::collections::HashMap;
use std::time::Duration;
use tracing::warn;

/// Per-statement bound on the target, same 30 s budget as the webhook /
/// Elasticsearch / shell sinks. Without it a target lock wait (or a hung
/// statement) wedges the stream forever with the source slot held: no
/// retry, no DLQ, graceful shutdown stuck in-flight. Enforced server-side
/// (`SET LOCAL`) so the statement is cancelled cleanly and the target
/// transaction rolls back, rather than abandoning the client future.
const APPLY_TIMEOUT: Duration = Duration::from_secs(30);
/// Bound on (re)connecting to the target, matching `utils::db`.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

use super::{OnConflict, PostgresArgs};
use crate::replication::event::{ColVal, Row, WalEvent};

// ─────────────────────────────────────────────────────────────────────────────
// Pure SQL layer (D4.1): every WAL event maps to a statement or an explicit,
// verified skip. This layer is unit-tested directly; no I/O.
// ─────────────────────────────────────────────────────────────────────────────

pub(crate) type SchemaMap = HashMap<(String, String), (String, String)>;

/// Parse `--schema-map src_schema.src_table=tgt_schema.tgt_table` entries.
///
/// Strict on purpose: a mapping that can never match an event (empty part,
/// extra `.`/`=` segment, surrounding whitespace) or a duplicate source
/// previously parsed fine and then silently did nothing (or last-won), so
/// rows landed in the unmapped target table with no clue. Identifiers
/// containing `.` or `=` are not expressible in this format; rejecting them
/// loudly beats accepting a mapping that never fires.
pub(crate) fn parse_schema_map(mappings: &[String]) -> Result<SchemaMap> {
    fn qualified<'a>(mapping: &str, side: &'a str) -> Result<(&'a str, &'a str)> {
        let mut parts = side.split('.');
        let (Some(schema), Some(table), None) = (parts.next(), parts.next(), parts.next()) else {
            anyhow::bail!(
                "Invalid schema-map '{mapping}': expected src_schema.src_table=tgt_schema.tgt_table"
            );
        };
        for part in [schema, table] {
            if part.is_empty() || part.trim() != part {
                anyhow::bail!(
                    "Invalid schema-map '{mapping}': schema and table must be non-empty \
                     without surrounding whitespace"
                );
            }
        }
        Ok((schema, table))
    }

    let mut schema_map = SchemaMap::new();
    for mapping in mappings {
        let mut sides = mapping.split('=');
        let (Some(src), Some(tgt), None) = (sides.next(), sides.next(), sides.next()) else {
            anyhow::bail!(
                "Invalid schema-map '{mapping}': expected src_schema.src_table=tgt_schema.tgt_table"
            );
        };
        let (src_schema, src_table) = qualified(mapping, src)?;
        let (tgt_schema, tgt_table) = qualified(mapping, tgt)?;
        let key = (src_schema.to_string(), src_table.to_string());
        if schema_map
            .insert(key, (tgt_schema.to_string(), tgt_table.to_string()))
            .is_some()
        {
            anyhow::bail!(
                "Invalid schema-map '{mapping}': duplicate mapping for \
                 {src_schema}.{src_table}"
            );
        }
    }
    Ok(schema_map)
}

/// A single target statement, or an explicit skip. A skipped row is a verified
/// decision (e.g. no usable key) and is never sent to the target.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Sql {
    Stmt(String),
    Skipped {
        op: &'static str,
        reason: &'static str,
    },
}

/// Map every event in a source WAL transaction to its target statement,
/// dropping skips. A skip is logged with the table context so it is visible,
/// not silent data loss.
pub(crate) fn gen_statements(
    events: &[WalEvent],
    schema_map: &SchemaMap,
    on_conflict: OnConflict,
) -> Vec<String> {
    let mut statements = Vec::new();
    for event in events {
        match gen_sql(event, schema_map, on_conflict) {
            Sql::Stmt(sql) => statements.push(sql),
            Sql::Skipped { op, reason } => {
                if let Some((schema, table)) = event.table_name() {
                    warn!(op, schema = %schema, table = %table, reason, "Skipping WAL event on target");
                } else {
                    warn!(op, reason, "Skipping WAL event on target");
                }
            }
        }
    }
    statements
}

pub(crate) fn gen_sql(event: &WalEvent, schema_map: &SchemaMap, on_conflict: OnConflict) -> Sql {
    match event {
        WalEvent::Insert {
            schema, table, new, ..
        } => gen_insert(schema, table, new, schema_map, on_conflict),
        WalEvent::Update {
            schema,
            table,
            old,
            new,
            ..
        } => gen_update(schema, table, old.as_ref(), new, schema_map),
        WalEvent::Delete {
            schema, table, old, ..
        } => gen_delete(schema, table, old, schema_map),
        WalEvent::Truncate {
            tables,
            cascade,
            restart_seqs,
            ..
        } => gen_truncate(tables, *cascade, *restart_seqs, schema_map),
        WalEvent::Begin { .. }
        | WalEvent::Commit { .. }
        | WalEvent::Relation { .. }
        | WalEvent::Keepalive { .. } => Sql::Skipped {
            op: "event",
            reason: "not a target-applicable statement",
        },
    }
}

fn map_table(schema: &str, table: &str, schema_map: &SchemaMap) -> (String, String) {
    schema_map
        .get(&(schema.to_string(), table.to_string()))
        .cloned()
        .unwrap_or_else(|| (schema.to_string(), table.to_string()))
}

fn gen_insert(
    schema: &str,
    table: &str,
    new: &Row,
    schema_map: &SchemaMap,
    on_conflict: OnConflict,
) -> Sql {
    let (tgt_schema, tgt_table) = map_table(schema, table, schema_map);

    let mut cols: Vec<&String> = new
        .iter()
        .filter(|(_, v)| !matches!(v, ColVal::Unchanged))
        .map(|(c, _)| c)
        .collect();
    cols.sort();

    if cols.is_empty() {
        return Sql::Skipped {
            op: "insert",
            reason: "row has no sendable columns (all Unchanged); set REPLICA IDENTITY FULL",
        };
    }

    let col_names: Vec<String> = cols.iter().map(|c| quote_ident(c)).collect();
    let col_vals: Vec<String> = cols.iter().map(|c| colval_to_sql(&new[*c])).collect();

    // No conflict target: DO NOTHING then covers every unique index on the
    // target (primary key, secondary uniques) without needing replica-
    // identity key columns, and never errors on tables that have no unique
    // index matching a named target. A redelivered INSERT whose row is
    // already applied is skipped; the ordered replay of any later UPDATE /
    // DELETE in the same stream still converges the row.
    let conflict = match on_conflict {
        OnConflict::DoNothing => " ON CONFLICT DO NOTHING",
        OnConflict::Error => "",
    };
    Sql::Stmt(format!(
        "INSERT INTO {}.{} ({}) VALUES ({}){}",
        quote_ident(&tgt_schema),
        quote_ident(&tgt_table),
        col_names.join(", "),
        col_vals.join(", "),
        conflict,
    ))
}

fn gen_update(
    schema: &str,
    table: &str,
    old: Option<&Row>,
    new: &Row,
    schema_map: &SchemaMap,
) -> Sql {
    let (tgt_schema, tgt_table) = map_table(schema, table, schema_map);
    let qualified = format!("{}.{}", quote_ident(&tgt_schema), quote_ident(&tgt_table));

    let mut set_cols: Vec<&String> = new
        .iter()
        .filter(|(_, v)| !matches!(v, ColVal::Unchanged))
        .map(|(c, _)| c)
        .collect();
    set_cols.sort();
    let set_clauses: Vec<String> = set_cols
        .iter()
        .map(|c| format!("{} = {}", quote_ident(c), colval_to_sql(&new[*c])))
        .collect();

    let where_clauses: Vec<String> = match old {
        Some(old_row) => old_row
            .iter()
            .filter(|(_, v)| !matches!(v, ColVal::Unchanged))
            .map(|(c, v)| format!("{} = {}", quote_ident(c), colval_to_sql(v)))
            .collect(),
        None => Vec::new(),
    };

    if set_clauses.is_empty() {
        return Sql::Skipped {
            op: "update",
            reason: "new tuple has no sendable columns (all Unchanged)",
        };
    }

    if where_clauses.is_empty() {
        return Sql::Skipped {
            op: "update",
            reason: "old tuple has no usable WHERE columns; set REPLICA IDENTITY FULL",
        };
    }

    Sql::Stmt(format!(
        "UPDATE {} SET {} WHERE {}",
        qualified,
        set_clauses.join(", "),
        where_clauses.join(" AND "),
    ))
}

fn gen_delete(schema: &str, table: &str, old: &Row, schema_map: &SchemaMap) -> Sql {
    let (tgt_schema, tgt_table) = map_table(schema, table, schema_map);
    let qualified = format!("{}.{}", quote_ident(&tgt_schema), quote_ident(&tgt_table));

    let where_clauses: Vec<String> = old
        .iter()
        .filter(|(_, v)| !matches!(v, ColVal::Unchanged))
        .map(|(c, v)| format!("{} = {}", quote_ident(c), colval_to_sql(v)))
        .collect();

    if where_clauses.is_empty() {
        return Sql::Skipped {
            op: "delete",
            reason: "old tuple has no usable WHERE columns; set REPLICA IDENTITY FULL",
        };
    }

    Sql::Stmt(format!(
        "DELETE FROM {} WHERE {}",
        qualified,
        where_clauses.join(" AND ")
    ))
}

fn gen_truncate(
    tables: &[String],
    cascade: bool,
    restart_seqs: bool,
    schema_map: &SchemaMap,
) -> Sql {
    // Table names arrive as flat `schema.table` strings. Anything else is
    // ambiguous and must not be guessed at: the decoder's `<rel:N>`
    // placeholder for an uncached relation previously became a quoted
    // table name, and a schema/table identifier containing `.` was
    // mis-split — both truncate the wrong table (or fail confusingly) on
    // the target. Skip the whole statement loudly instead of truncating
    // a subset, which would diverge silently.
    let mut qualified: Vec<String> = Vec::with_capacity(tables.len());
    for t in tables {
        let mut parts = t.split('.');
        let (Some(schema), Some(table), None) = (parts.next(), parts.next(), parts.next()) else {
            return Sql::Skipped {
                op: "truncate",
                reason: "table name is not unambiguous schema.table \
                         (unknown relation or identifier containing '.')",
            };
        };
        if schema.is_empty() || table.is_empty() {
            return Sql::Skipped {
                op: "truncate",
                reason: "table name has an empty schema or table part",
            };
        }
        let (ts, tt) = map_table(schema, table, schema_map);
        qualified.push(format!("{}.{}", quote_ident(&ts), quote_ident(&tt)));
    }
    if qualified.is_empty() {
        return Sql::Skipped {
            op: "truncate",
            reason: "truncate event lists no tables",
        };
    }

    let mut sql = format!("TRUNCATE {}", qualified.join(", "));
    if restart_seqs {
        sql.push_str(" RESTART IDENTITY");
    }
    if cascade {
        sql.push_str(" CASCADE");
    }
    Sql::Stmt(sql)
}

fn quote_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

fn quote_literal(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('\'');
    for c in s.chars() {
        if c == '\'' {
            out.push_str("''");
        } else {
            out.push(c);
        }
    }
    out.push('\'');
    out
}

fn colval_to_sql(val: &ColVal) -> String {
    match val {
        ColVal::Text(s) => quote_literal(s),
        ColVal::Null | ColVal::Unchanged => "NULL".to_string(),
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Apply (D4.2): one source WAL transaction applies as one target transaction.
// ─────────────────────────────────────────────────────────────────────────────

/// Executes statements against the target as a single transaction. The fake in
/// tests records the txn boundary; a dead target returns an error that the
/// session surfaces as a reconnect outcome.
#[async_trait]
pub(crate) trait StatementExecutor: Send {
    async fn with_txn(&mut self, statements: &[String]) -> Result<()>;
}

/// Apply one source WAL transaction's events to the target in a single target
/// transaction. Skipped statements are never executed. When every statement is
/// skipped the target is not touched at all. (Production goes through
/// `PostgresApplier::with_txn_retry`; this seam is exercised by tests.)
#[cfg(test)]
pub(crate) async fn apply<E: StatementExecutor + ?Sized>(
    events: &[WalEvent],
    schema_map: &SchemaMap,
    on_conflict: OnConflict,
    executor: &mut E,
) -> Result<()> {
    let statements = gen_statements(events, schema_map, on_conflict);
    if statements.is_empty() {
        return Ok(());
    }
    executor.with_txn(&statements).await
}

/// The single target statement for a standalone event (DLQ replay):
/// `Ok(Some(sql))` for applicable DML/TRUNCATE, `Ok(None)` for
/// boundary/relation/keepalive events with no target effect, and `Err`
/// for DML that cannot be applied — replay must surface that instead of
/// dropping the record.
pub(crate) fn statement_for(
    event: &WalEvent,
    schema_map: &SchemaMap,
    on_conflict: OnConflict,
) -> Result<Option<String>> {
    match gen_sql(event, schema_map, on_conflict) {
        Sql::Stmt(sql) => Ok(Some(sql)),
        Sql::Skipped { op: "event", .. } => Ok(None),
        Sql::Skipped { op, reason } => {
            anyhow::bail!("cannot apply {op} event to target: {reason}")
        }
    }
}

struct PgExecutor<'a> {
    client: &'a mut tokio_postgres::Client,
    timeout: Duration,
}

/// The target stopped answering at the network level (partition, dead
/// host, no FIN): the server-side `statement_timeout` may well have
/// cancelled the statement, but its error can never reach this client,
/// so waiting on the socket would wedge the stream forever with the
/// source slot held. Treated as a connection error: the connection's
/// protocol state is unknown after abandoning the future, so the only
/// safe move is reconnect and retry the whole transaction once (safe
/// under the redelivery terms in `with_txn_retry`).
#[derive(Debug)]
struct ClientDeadlineExceeded {
    what: &'static str,
    deadline: Duration,
}

impl std::fmt::Display for ClientDeadlineExceeded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "target PostgreSQL did not answer {} within {:?} (client-side deadline; connection presumed blackholed)",
            self.what, self.deadline
        )
    }
}

impl std::error::Error for ClientDeadlineExceeded {}

/// Client-side deadline for one target round-trip: the server-side
/// statement bound plus grace for the cancellation error to travel
/// back. Only a blackholed connection should ever hit this; a live
/// target answers (or errors) within `timeout`.
fn client_deadline(timeout: Duration) -> Duration {
    timeout + timeout / 3
}

async fn bounded<T>(
    deadline: Duration,
    what: &'static str,
    fut: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    match tokio::time::timeout(deadline, fut).await {
        Ok(result) => result,
        Err(_) => Err(ClientDeadlineExceeded { what, deadline }.into()),
    }
}

#[async_trait]
impl StatementExecutor for PgExecutor<'_> {
    async fn with_txn(&mut self, statements: &[String]) -> Result<()> {
        let deadline = client_deadline(self.timeout);
        let txn = bounded(deadline, "BEGIN", async {
            self.client
                .transaction()
                .await
                .context("Failed to begin transaction on target")
        })
        .await?;
        // Bound every statement in this transaction (lock waits included:
        // statement_timeout counts time waiting for a lock). SET LOCAL
        // scopes it to this transaction, so nothing leaks into the pooled
        // session for other users of the connection.
        let ms = self.timeout.as_millis();
        bounded(deadline, "SET LOCAL timeouts", async {
            txn.batch_execute(&format!(
                "SET LOCAL lock_timeout = {ms}; SET LOCAL statement_timeout = {ms}"
            ))
            .await
            .context("Failed to set apply timeouts on target")
        })
        .await?;
        for sql in statements {
            bounded(deadline, "an apply statement", async {
                txn.execute(sql, &[])
                    .await
                    .with_context(|| format!("Failed to execute on target: {sql:.200}"))
            })
            .await?;
        }
        bounded(deadline, "COMMIT", async {
            txn.commit()
                .await
                .context("Failed to commit transaction on target")
        })
        .await?;
        Ok(())
    }
}

/// True when the failure means the target connection itself is gone
/// (server restart, terminated backend, dropped network), as opposed to
/// the target answering with a SQL error. Only the former is worth a
/// reconnect-and-retry: a SQL error would fail identically on a fresh
/// connection.
fn is_connection_error(err: &anyhow::Error) -> bool {
    err.chain()
        .any(|cause| cause.downcast_ref::<ClientDeadlineExceeded>().is_some())
        || crate::utils::db::is_connection_error(err)
}

// ─────────────────────────────────────────────────────────────────────────────
// The applier: buffers one source transaction's events and applies them at the
// source commit boundary. `batch_size` pre-sizes the buffer; target transaction
// boundaries always follow source boundaries, so a mid-transaction flush is
// never used.
// ─────────────────────────────────────────────────────────────────────────────

pub(crate) struct PostgresApplier {
    client: tokio_postgres::Client,
    /// Kept so a dead target connection can be re-established in-process:
    /// the applier outlives source reconnects, so without this a target
    /// restart wedged every later transaction until pgx itself restarted.
    url: String,
    timeout: Duration,
    buffer: Vec<WalEvent>,
    schema_map: SchemaMap,
    on_conflict: OnConflict,
}

async fn connect_target(url: &str) -> Result<tokio_postgres::Client> {
    // Shared bounded connect: 30 s establishment deadline plus tightened
    // TCP keepalive (see utils::db::parse_config). TLS follows the
    // target URL's sslmode, like every other connect path: this used to
    // hard-code NoTls, so `sslmode=require` on a managed target could
    // never connect and `prefer` silently stayed plain. With the `tls`
    // feature built the rustls connector is offered (prefer attempts
    // TLS, disable stays plain, PGX_TLS_CA roots apply); without it,
    // sslmode=require fails loudly instead of downgrading.
    let connector = crate::utils::tls::build_tls(crate::utils::db::sslmode_requires_tls(url)?)?;
    let (client, conn) = crate::utils::db::connect_bounded(url, connector)
        .await
        .context("Failed to connect to target PostgreSQL database")?;

    tokio::spawn(async move {
        if let Err(e) = conn.await {
            tracing::error!(error = %e, "Target PG connection error");
        }
    });

    let version: String =
        tokio::time::timeout(CONNECT_TIMEOUT, client.query_one("SELECT version()", &[]))
            .await
            .map_err(|_| anyhow::anyhow!("Target PostgreSQL version query timed out"))??
            .get(0);
    tracing::info!(version = %version, "Connected to target PostgreSQL");
    Ok(client)
}

/// Cap on the event buffer's initial allocation; see `connect`.
const MAX_PREALLOC_EVENTS: usize = 8192;

fn prealloc_capacity(batch_size: u32) -> usize {
    (batch_size as usize).min(MAX_PREALLOC_EVENTS)
}

impl PostgresApplier {
    pub(crate) async fn connect(args: &PostgresArgs) -> Result<Self> {
        let url = args
            .target_url
            .as_deref()
            .context("Postgres sink: --target-url is required (or set PGX_REPLICATE_TARGET_URL)")?
            .to_string();

        // Validate mappings before connecting: a bad --schema-map should
        // fail at startup, not after a target connection is established.
        let schema_map = parse_schema_map(&args.schema_map)?;

        let client = connect_target(&url).await?;

        Ok(Self {
            client,
            url,
            timeout: APPLY_TIMEOUT,
            // `batch_size` is operator-controlled (CLI/config) and only a
            // pre-sizing hint — transactions follow source boundaries and
            // the buffer grows as events arrive. Preallocating it verbatim
            // lets a typo abort the process on a huge allocation.
            buffer: Vec::with_capacity(prealloc_capacity(args.batch_size.unwrap_or(1000))),
            schema_map,
            on_conflict: args.on_conflict.unwrap_or_default(),
        })
    }

    pub(crate) fn handle_begin(&mut self) {
        self.buffer.clear();
    }

    /// Buffer a forwarded DML / TRUNCATE event for the current source
    /// transaction. SQL is generated later, in `apply`, at the commit boundary.
    pub(crate) async fn handle_event(&mut self, event: &WalEvent) -> Result<()> {
        match event {
            WalEvent::Begin { .. }
            | WalEvent::Commit { .. }
            | WalEvent::Relation { .. }
            | WalEvent::Keepalive { .. } => {}
            _ => self.buffer.push(event.clone()),
        }
        Ok(())
    }

    /// Apply one standalone event (DLQ replay) in its own target
    /// transaction. Unlike the streaming path — where a skipped DML is
    /// logged and the stream moves on — a replayed DML that cannot be
    /// applied (e.g. an UPDATE/DELETE with no usable WHERE columns) is an
    /// error, so the DLQ record is kept instead of silently dropped.
    /// Transaction-boundary / relation / keepalive events have no target
    /// effect and succeed as a no-op.
    pub(crate) async fn apply_event(&mut self, event: &WalEvent) -> Result<()> {
        let Some(sql) = statement_for(event, &self.schema_map, self.on_conflict)? else {
            return Ok(());
        };
        self.with_txn_retry(&[sql]).await
    }

    /// Run one target transaction; if the target connection turns out to
    /// be dead, reconnect once and retry the whole transaction once.
    /// Retrying is safe under the same terms as source redelivery: the
    /// failed transaction either never committed (dead connection rolls
    /// back server-side) or committed with its response lost, in which
    /// case INSERTs no-op via ON CONFLICT DO NOTHING (default) and
    /// UPDATE/DELETE re-apply harmlessly. SQL errors are not retried.
    async fn with_txn_retry(&mut self, statements: &[String]) -> Result<()> {
        let result = PgExecutor {
            client: &mut self.client,
            timeout: self.timeout,
        }
        .with_txn(statements)
        .await;
        match result {
            Err(e) if is_connection_error(&e) => {
                warn!(error = %e, "Target PG connection lost; reconnecting and retrying transaction once");
                self.client = connect_target(&self.url).await?;
                PgExecutor {
                    client: &mut self.client,
                    timeout: self.timeout,
                }
                .with_txn(statements)
                .await
            }
            other => other,
        }
    }

    /// Apply the buffered source transaction to the target as one transaction.
    pub(crate) async fn handle_commit(&mut self) -> Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        let events = std::mem::take(&mut self.buffer);
        let statements = gen_statements(&events, &self.schema_map, self.on_conflict);
        if statements.is_empty() {
            return Ok(());
        }
        let result = self.with_txn_retry(&statements).await;
        result.map(|()| tracing::debug!(applied = events.len(), "Applied transaction to target"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::bail;

    #[test]
    fn huge_batch_size_does_not_preallocate() {
        // Regression: `--batch-size` flowed straight into
        // `Vec::with_capacity`, so an absurd value aborted the process
        // allocating instead of merely hinting a larger buffer.
        assert_eq!(prealloc_capacity(u32::MAX), MAX_PREALLOC_EVENTS);
        assert_eq!(prealloc_capacity(1000), 1000);
        assert_eq!(prealloc_capacity(0), 0);
    }

    fn row(pairs: &[(&str, &str)]) -> Row {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), ColVal::Text(v.to_string())))
            .collect()
    }

    fn row_unchanged(pairs: &[(&str, &str)]) -> Row {
        pairs
            .iter()
            .map(|(k, _)| (k.to_string(), ColVal::Unchanged))
            .collect()
    }

    fn empty_map() -> SchemaMap {
        SchemaMap::new()
    }

    fn insert(schema: &str, table: &str, new: Row) -> WalEvent {
        WalEvent::Insert {
            event_id: None,
            rel_id: 1,
            schema: schema.to_string(),
            table: table.to_string(),
            schema_version: None,
            snapshot: false,
            new,
        }
    }

    fn update(schema: &str, table: &str, old: Option<Row>, new: Row) -> WalEvent {
        WalEvent::Update {
            event_id: None,
            rel_id: 1,
            schema: schema.to_string(),
            table: table.to_string(),
            schema_version: None,
            old,
            new,
        }
    }

    fn delete(schema: &str, table: &str, old: Row) -> WalEvent {
        WalEvent::Delete {
            event_id: None,
            rel_id: 1,
            schema: schema.to_string(),
            table: table.to_string(),
            schema_version: None,
            old,
        }
    }

    // ── SQL generation (D4.1) ────────────────────────────────────────────────

    #[test]
    fn insert_sql_quotes_identifiers_and_values() {
        let event = insert(
            "public",
            "orders",
            row(&[("amount", "100"), ("status", "O'Brien")]),
        );
        let Sql::Stmt(sql) = gen_sql(&event, &empty_map(), OnConflict::DoNothing) else {
            panic!("expected Stmt");
        };
        assert!(sql.starts_with("INSERT INTO \"public\".\"orders\""));
        assert!(sql.contains("(\"amount\", \"status\")"));
        assert!(sql.contains("('100', 'O''Brien')"), "sql: {sql}");
    }

    #[test]
    fn insert_skips_when_all_columns_unchanged() {
        let event = insert("public", "orders", row_unchanged(&[("a", "1")]));
        assert_eq!(
            gen_sql(&event, &empty_map(), OnConflict::DoNothing),
            Sql::Skipped {
                op: "insert",
                reason: "row has no sendable columns (all Unchanged); set REPLICA IDENTITY FULL",
            }
        );
    }

    #[test]
    fn update_sql_uses_old_as_where() {
        let event = update(
            "public",
            "orders",
            Some(row(&[("id", "42")])),
            row(&[("status", "active")]),
        );
        assert_eq!(
            gen_sql(&event, &empty_map(), OnConflict::DoNothing),
            Sql::Stmt(
                "UPDATE \"public\".\"orders\" SET \"status\" = 'active' WHERE \"id\" = '42'"
                    .to_string()
            )
        );
    }

    #[test]
    fn update_skips_without_old_tuple() {
        let event = update("public", "orders", None, row(&[("status", "active")]));
        assert!(matches!(
            gen_sql(&event, &empty_map(), OnConflict::DoNothing),
            Sql::Skipped { op: "update", .. }
        ));
    }

    #[test]
    fn update_skips_when_new_all_unchanged() {
        let event = update(
            "public",
            "orders",
            Some(row(&[("id", "42")])),
            row_unchanged(&[("status", "active")]),
        );
        assert!(matches!(
            gen_sql(&event, &empty_map(), OnConflict::DoNothing),
            Sql::Skipped { op: "update", .. }
        ));
    }

    #[test]
    fn update_skips_when_old_has_no_where_columns() {
        let event = update(
            "public",
            "orders",
            Some(row_unchanged(&[("id", "1")])),
            row(&[("status", "active")]),
        );
        assert!(matches!(
            gen_sql(&event, &empty_map(), OnConflict::DoNothing),
            Sql::Skipped { op: "update", .. }
        ));
    }

    #[test]
    fn delete_sql() {
        let event = delete("public", "orders", row(&[("id", "42")]));
        assert_eq!(
            gen_sql(&event, &empty_map(), OnConflict::DoNothing),
            Sql::Stmt("DELETE FROM \"public\".\"orders\" WHERE \"id\" = '42'".to_string())
        );
    }

    #[test]
    fn delete_skips_when_old_has_no_where_columns() {
        let event = delete("public", "orders", row_unchanged(&[("id", "1")]));
        assert!(matches!(
            gen_sql(&event, &empty_map(), OnConflict::DoNothing),
            Sql::Skipped { op: "delete", .. }
        ));
    }

    #[test]
    fn truncate_sql() {
        let event = WalEvent::Truncate {
            event_id: None,
            rel_ids: vec![1],
            tables: vec!["public.orders".to_string(), "public.inventory".to_string()],
            cascade: true,
            restart_seqs: true,
        };
        assert_eq!(
            gen_sql(&event, &empty_map(), OnConflict::DoNothing),
            Sql::Stmt(
                "TRUNCATE \"public\".\"orders\", \"public\".\"inventory\" RESTART IDENTITY CASCADE"
                    .to_string()
            )
        );
    }

    #[test]
    fn truncate_skips_ambiguous_table_names_instead_of_guessing() {
        // `<rel:N>` is the decoder placeholder for an uncached relation;
        // `my.schema.my.table` is a dotted identifier flattened into the
        // same string form. Both previously produced a TRUNCATE against
        // a guessed (wrong) table. One bad entry skips the whole
        // statement: truncating only the parseable subset would diverge
        // silently.
        for tables in [
            vec!["<rel:42>".to_string()],
            vec!["public.orders".to_string(), "<rel:42>".to_string()],
            vec!["my.schema.my.table".to_string()],
            vec![".orders".to_string()],
            vec!["public.".to_string()],
            vec![],
        ] {
            let event = WalEvent::Truncate {
                event_id: None,
                rel_ids: vec![1],
                tables,
                cascade: false,
                restart_seqs: false,
            };
            assert!(
                matches!(
                    gen_sql(&event, &empty_map(), OnConflict::DoNothing),
                    Sql::Skipped { op: "truncate", .. }
                ),
                "expected skip for {:?}",
                match &event {
                    WalEvent::Truncate { tables, .. } => tables,
                    _ => unreachable!(),
                }
            );
        }
    }

    #[test]
    fn schema_map_remaps_target_table() {
        let mut m = SchemaMap::new();
        m.insert(
            ("public".to_string(), "orders".to_string()),
            ("archive".to_string(), "orders_2026".to_string()),
        );
        let event = insert("public", "orders", row(&[("id", "1")]));
        let Sql::Stmt(sql) = gen_sql(&event, &m, OnConflict::DoNothing) else {
            panic!("expected Stmt");
        };
        assert!(
            sql.starts_with("INSERT INTO \"archive\".\"orders_2026\""),
            "sql: {sql}"
        );
    }

    #[test]
    fn parse_schema_map_rejects_mappings_that_can_never_match() {
        let ok = parse_schema_map(&["public.orders=archive.orders_2026".to_string()]).unwrap();
        assert_eq!(
            ok.get(&("public".to_string(), "orders".to_string())),
            Some(&("archive".to_string(), "orders_2026".to_string()))
        );
        // Each of these previously parsed and then silently never matched
        // (or last-won), sending rows to the unmapped target table.
        for bad in [
            ".orders=archive.orders_2026",
            "public.=archive.orders_2026",
            "public.orders=archive.",
            "public.orders.extra=archive.orders_2026",
            "public.orders=archive.orders_2026.extra",
            "public.orders=archive.orders_2026=other",
            "public .orders=archive.orders_2026",
            "public.orders =archive.orders_2026",
            "publicorders=archive.orders_2026",
            "public.orders",
            "=archive.orders_2026",
        ] {
            assert!(
                parse_schema_map(&[bad.to_string()]).is_err(),
                "expected rejection: {bad}"
            );
        }
        let dup = parse_schema_map(&[
            "public.orders=archive.a".to_string(),
            "public.orders=archive.b".to_string(),
        ]);
        assert!(dup.unwrap_err().to_string().contains("duplicate"));
    }

    #[test]
    fn non_dml_events_are_skipped() {
        let begin = WalEvent::Begin {
            lsn: "0/1".into(),
            commit_time: 0,
            xid: 1,
        };
        assert!(matches!(
            gen_sql(&begin, &empty_map(), OnConflict::DoNothing),
            Sql::Skipped { op: "event", .. }
        ));
    }

    #[test]
    fn gen_statements_drops_skips() {
        let events = vec![
            insert("public", "orders", row_unchanged(&[("a", "1")])),
            update("public", "orders", None, row(&[("status", "x")])),
            insert("public", "orders", row(&[("id", "1")])),
        ];
        let stmts = gen_statements(&events, &empty_map(), OnConflict::DoNothing);
        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].starts_with("INSERT INTO"));
    }

    // ── apply / transaction boundaries (D4.2, D4.3) ─────────────────────────

    struct FakeExecutor {
        txns: Vec<Vec<String>>,
    }

    #[async_trait]
    impl StatementExecutor for FakeExecutor {
        async fn with_txn(&mut self, statements: &[String]) -> Result<()> {
            self.txns.push(statements.to_vec());
            Ok(())
        }
    }

    struct DeadExecutor;

    #[async_trait]
    impl StatementExecutor for DeadExecutor {
        async fn with_txn(&mut self, _statements: &[String]) -> Result<()> {
            bail!("target is dead")
        }
    }

    #[tokio::test]
    async fn apply_runs_one_target_txn_per_call() {
        let events = vec![
            insert("public", "orders", row(&[("id", "1")])),
            insert("public", "orders", row(&[("id", "2")])),
            delete("public", "orders", row(&[("id", "3")])),
        ];
        let mut ex = FakeExecutor { txns: Vec::new() };
        apply(&events, &empty_map(), OnConflict::DoNothing, &mut ex)
            .await
            .unwrap();
        assert_eq!(ex.txns.len(), 1, "one source txn must be one target txn");
        assert_eq!(ex.txns[0].len(), 3);
    }

    #[tokio::test]
    async fn apply_skips_without_opening_a_txn() {
        let events = vec![
            insert("public", "orders", row_unchanged(&[("a", "1")])),
            update("public", "orders", None, row(&[("status", "x")])),
        ];
        let mut ex = FakeExecutor { txns: Vec::new() };
        apply(&events, &empty_map(), OnConflict::DoNothing, &mut ex)
            .await
            .unwrap();
        assert!(ex.txns.is_empty(), "an all-skipped txn touches no target");
    }

    #[tokio::test]
    async fn bounded_deadline_fires_on_a_silent_target() {
        // A blackholed target never answers: the client-side deadline
        // must fire and classify as a connection error so the applier
        // reconnects and retries instead of wedging the stream.
        let err = bounded(Duration::from_millis(50), "an apply statement", async {
            std::future::pending::<Result<()>>().await
        })
        .await
        .unwrap_err();
        assert!(format!("{err:#}").contains("blackholed"), "err: {err:#}");
        assert!(is_connection_error(&err));
        // A live target answering inside the deadline passes through.
        let ok = bounded(Duration::from_secs(5), "COMMIT", async { Ok(7) })
            .await
            .unwrap();
        assert_eq!(ok, 7);
        // Deadline leaves grace beyond the server-side statement bound
        // so a live target's cancellation error wins the race.
        assert_eq!(
            client_deadline(Duration::from_secs(30)),
            Duration::from_secs(40)
        );
    }

    #[tokio::test]
    async fn apply_surfaces_a_dead_target() {
        let events = vec![insert("public", "orders", row(&[("id", "1")]))];
        let mut ex = DeadExecutor;
        let err = apply(&events, &empty_map(), OnConflict::DoNothing, &mut ex)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("target is dead"));
    }

    // ── Redelivery idempotence (A1) ──────────────────────────────────────────
    //
    // Delivery is at-least-once: a crash after the target committed but
    // before the source LSN was acknowledged redelivers the whole source
    // transaction. INSERTs must not wedge the stream on the primary key.

    #[test]
    fn insert_defaults_to_on_conflict_do_nothing() {
        let event = insert("public", "orders", row(&[("id", "1"), ("status", "new")]));
        let Sql::Stmt(sql) = gen_sql(&event, &empty_map(), OnConflict::DoNothing) else {
            panic!("expected Stmt");
        };
        assert!(sql.ends_with(" ON CONFLICT DO NOTHING"), "sql: {sql}");
    }

    #[test]
    fn insert_error_mode_is_plain_insert() {
        let event = insert("public", "orders", row(&[("id", "1"), ("status", "new")]));
        let Sql::Stmt(sql) = gen_sql(&event, &empty_map(), OnConflict::Error) else {
            panic!("expected Stmt");
        };
        assert!(!sql.contains("ON CONFLICT"), "sql: {sql}");
    }

    /// Simulates a target with a unique constraint: re-executing an INSERT
    /// statement that already landed fails unless it carries
    /// ON CONFLICT DO NOTHING, mirroring PostgreSQL semantics.
    struct UniqueTarget {
        landed: std::collections::HashSet<String>,
    }

    #[async_trait]
    impl StatementExecutor for UniqueTarget {
        async fn with_txn(&mut self, statements: &[String]) -> Result<()> {
            for sql in statements {
                if sql.starts_with("INSERT") && !self.landed.insert(sql.clone()) {
                    if sql.contains("ON CONFLICT DO NOTHING") {
                        continue;
                    }
                    bail!("duplicate key value violates unique constraint");
                }
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn redelivered_txn_is_noop_with_do_nothing() {
        let events = vec![
            insert("public", "orders", row(&[("id", "1"), ("status", "new")])),
            insert("public", "orders", row(&[("id", "2"), ("status", "new")])),
        ];
        let mut ex = UniqueTarget {
            landed: Default::default(),
        };
        apply(&events, &empty_map(), OnConflict::DoNothing, &mut ex)
            .await
            .unwrap();
        // Crash after target commit, before source ack: same txn again.
        apply(&events, &empty_map(), OnConflict::DoNothing, &mut ex)
            .await
            .expect("redelivery must not fail on the primary key");
    }

    #[tokio::test]
    async fn redelivered_txn_fails_in_error_mode() {
        let events = vec![insert(
            "public",
            "orders",
            row(&[("id", "1"), ("status", "new")]),
        )];
        let mut ex = UniqueTarget {
            landed: Default::default(),
        };
        apply(&events, &empty_map(), OnConflict::Error, &mut ex)
            .await
            .unwrap();
        let err = apply(&events, &empty_map(), OnConflict::Error, &mut ex)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("duplicate key"), "err: {err}");
    }

    /// Real-target proof, run when PGX_TEST_TARGET_URL points at a throwaway
    /// PostgreSQL (CI service or local host process). Skipped otherwise.
    #[tokio::test]
    async fn redelivery_against_real_postgres() {
        let Ok(url) = std::env::var("PGX_TEST_TARGET_URL") else {
            return;
        };
        let (mut client, conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
            .await
            .expect("connect PGX_TEST_TARGET_URL");
        tokio::spawn(async move {
            let _ = conn.await;
        });
        client
            .batch_execute(
                "DROP TABLE IF EXISTS public.pgx_applier_redelivery_test; \
                 CREATE TABLE public.pgx_applier_redelivery_test \
                 (id int PRIMARY KEY, status text)",
            )
            .await
            .unwrap();

        let events = vec![insert(
            "public",
            "pgx_applier_redelivery_test",
            row(&[("id", "1"), ("status", "new")]),
        )];
        let mut ex = PgExecutor {
            client: &mut client,
            timeout: APPLY_TIMEOUT,
        };
        apply(&events, &empty_map(), OnConflict::DoNothing, &mut ex)
            .await
            .unwrap();
        apply(&events, &empty_map(), OnConflict::DoNothing, &mut ex)
            .await
            .expect("redelivered INSERT must be a no-op on a real target");
        let err = apply(&events, &empty_map(), OnConflict::Error, &mut ex)
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("duplicate key"),
            "error mode must surface the conflict: {err:#}"
        );

        let count: i64 = client
            .query_one(
                "SELECT count(*) FROM public.pgx_applier_redelivery_test",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(count, 1, "redelivery must not duplicate the row");
        client
            .batch_execute("DROP TABLE public.pgx_applier_redelivery_test")
            .await
            .unwrap();
    }

    /// Real-target proof that a dead target connection (restart /
    /// terminated backend) no longer wedges the applier for the life of
    /// the process, and that a lock wait is bounded instead of hanging
    /// the stream. Run when PGX_TEST_TARGET_URL is set; skipped otherwise.
    #[tokio::test]
    async fn applier_reconnects_after_backend_termination_and_bounds_lock_wait() {
        let Ok(url) = std::env::var("PGX_TEST_TARGET_URL") else {
            return;
        };
        let (admin, conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
            .await
            .expect("connect PGX_TEST_TARGET_URL");
        tokio::spawn(async move {
            let _ = conn.await;
        });
        admin
            .batch_execute(
                "DROP TABLE IF EXISTS public.pgx_applier_reconnect_test; \
                 CREATE TABLE public.pgx_applier_reconnect_test \
                 (id int PRIMARY KEY, status text)",
            )
            .await
            .unwrap();

        let args = PostgresArgs {
            target_url: Some(url.clone()),
            schema_map: Vec::new(),
            batch_size: Some(1000),
            on_conflict: Some(OnConflict::DoNothing),
        };
        let mut applier = PostgresApplier::connect(&args).await.unwrap();
        let ev = insert(
            "public",
            "pgx_applier_reconnect_test",
            row(&[("id", "1"), ("status", "new")]),
        );
        applier.apply_event(&ev).await.unwrap();

        // Kill the applier's backend out from under it (target restart
        // shape). The next apply must reconnect and land, not fail for
        // the rest of the process lifetime.
        let pid: i32 = applier
            .client
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .unwrap()
            .get(0);
        admin
            .query_one("SELECT pg_terminate_backend($1)", &[&pid])
            .await
            .unwrap();
        let ev2 = insert(
            "public",
            "pgx_applier_reconnect_test",
            row(&[("id", "2"), ("status", "new")]),
        );
        applier
            .apply_event(&ev2)
            .await
            .expect("apply after backend termination must reconnect and land");

        // Lock wait bound: hold an ACCESS EXCLUSIVE lock from admin, then
        // an apply with a short injected timeout must error promptly
        // instead of waiting for the lock forever.
        applier.timeout = Duration::from_millis(300);
        let mut admin = admin;
        let lock_txn = admin.transaction().await.unwrap();
        lock_txn
            .batch_execute("LOCK TABLE public.pgx_applier_reconnect_test IN ACCESS EXCLUSIVE MODE")
            .await
            .unwrap();
        let ev3 = insert(
            "public",
            "pgx_applier_reconnect_test",
            row(&[("id", "3"), ("status", "new")]),
        );
        let started = std::time::Instant::now();
        let err = applier.apply_event(&ev3).await.unwrap_err();
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "lock wait must be bounded, took {:?}",
            started.elapsed()
        );
        assert!(
            format!("{err:#}").contains("lock timeout")
                || format!("{err:#}").contains("statement timeout")
                || format!("{err:#}").contains("canceling statement"),
            "expected a timeout error: {err:#}"
        );
        lock_txn.rollback().await.unwrap();

        let count: i64 = admin
            .query_one(
                "SELECT count(*) FROM public.pgx_applier_reconnect_test",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(count, 2, "rows 1 and 2 landed; timed-out row 3 did not");
        admin
            .batch_execute("DROP TABLE public.pgx_applier_reconnect_test")
            .await
            .unwrap();
    }
}
