//! Initial snapshot copy for `pgx replicate --snapshot`.
//!
//! The slot is created with `EXPORT_SNAPSHOT` on a replication connection
//! (see `replication::client::SnapshotSlot`); this module imports that
//! snapshot in a REPEATABLE READ transaction on an ordinary connection and
//! delivers every published table's rows as `insert` events marked
//! `"snapshot": true`. Streaming then starts at the slot's consistent
//! point, so rows committed before the point come from the copy and rows
//! committed after it (including during the copy) come from the WAL —
//! no gaps, no duplicates. See docs/replication-snapshot-health-schema.md.
//!
//! The same copy machinery also serves `--backfill` (partial backfill):
//! re-send a WHERE-selected subset of published tables as `snapshot: true`
//! insert events before streaming resumes from the existing slot position.
//! Unlike the initial snapshot there is no consistent point tying the copy
//! to the stream, so a row changed around the backfill can arrive both as
//! a backfill row and as a WAL event; the stable snapshot `event_id` and
//! idempotent sinks (ES `_id`, PG `ON CONFLICT DO NOTHING`, downstream
//! dedupe on `event_id`) make the re-send converge instead of duplicating.

use anyhow::{bail, Context, Result};
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;
use tracing::{info, warn};

use crate::replication::event::{
    derive_snapshot_event_id, schema_version, ColVal, ColumnDef, Row, WalEvent,
};
use crate::replication::lsn::Lsn;

use super::filter::RowFilter;
use super::metrics::Metrics;
use super::replicate_session::{
    deliver_to_sink, event_env, log_event, should_forward, Applier, ReplicateSessionConfig,
};
use super::sinks::WalSink;
use super::transforms::ColumnTransforms;
use crate::dlq::{DlqStore, RetryPolicy};

/// Rows per applier transaction chunk during the copy. Bounds the applier's
/// in-memory buffer for large tables; the snapshot as a whole is not one
/// atomic target transaction.
const APPLIER_CHUNK_ROWS: usize = 1000;

/// One published table to copy, with the columns the publication exposes.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct PublicationTable {
    pub rel_id: u32,
    pub schema: String,
    pub table: String,
    /// `None` = all columns; `Some` = publication column list.
    pub attnames: Option<Vec<String>>,
    /// Publication row filter (`WHERE (...)`), if any.
    pub row_filter: Option<String>,
}

/// One `--backfill` request: re-send the rows of one published table that
/// match an optional raw SQL WHERE expression.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct BackfillSpec {
    pub schema: String,
    pub table: String,
    /// Raw SQL predicate supplied by the operator (same trust level as a
    /// publication row filter; it is interpolated, not parameterized).
    pub where_clause: Option<String>,
}

fn valid_ident(s: &str) -> bool {
    !s.is_empty()
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$')
}

/// Parse `--backfill` values: `schema.table`, `table` (schema `public`),
/// each optionally followed by `:WHERE-expression` (the expression may
/// itself contain `:` and `.`, e.g. casts). One spec per table: combine
/// conditions with OR in a single expression instead of repeating a table,
/// which would re-send overlapping rows.
pub(crate) fn parse_backfill_specs(values: &[String]) -> Result<Vec<BackfillSpec>> {
    let mut specs: Vec<BackfillSpec> = Vec::new();
    for value in values {
        let value = value.trim();
        // Table part ends at the first ':'; a schema.table dot must come
        // before it.
        let (name_part, where_clause) = match value.split_once(':') {
            Some((name, expr)) => (name.trim(), Some(expr.trim().to_string())),
            None => (value, None),
        };
        let (schema, table) = match name_part.split_once('.') {
            Some((schema, table)) => (schema.trim(), table.trim()),
            None => ("public", name_part),
        };
        if !valid_ident(schema) || !valid_ident(table) {
            bail!(
                "invalid --backfill '{value}': expected [schema.]table[:WHERE-expression] \
                 with plain identifiers"
            );
        }
        if let Some(expr) = &where_clause {
            if expr.is_empty() {
                bail!("invalid --backfill '{value}': empty WHERE expression after ':'");
            }
            if expr.contains(';') {
                bail!(
                    "invalid --backfill '{value}': WHERE expression must be a single \
                     predicate, not multiple statements"
                );
            }
        }
        if specs
            .iter()
            .any(|s: &BackfillSpec| s.schema == schema && s.table == table)
        {
            bail!(
                "duplicate --backfill for {schema}.{table}: combine the conditions \
                 with OR in one expression"
            );
        }
        specs.push(BackfillSpec {
            schema: schema.to_string(),
            table: table.to_string(),
            where_clause,
        });
    }
    Ok(specs)
}

/// Persisted resume cursor for `--backfill-state`: one JSON file, written
/// atomically (tmp + rename) at chunk boundaries, deleted when the whole
/// backfill completes. This is opt-in local state, not a state store: the
/// slot remains the only stream position, and deleting the file simply
/// restarts the backfill from the beginning (safe under event_id dedupe).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct BackfillState {
    pub version: u32,
    /// Keyed by `schema.table`.
    pub tables: BTreeMap<String, BackfillCursor>,
}

impl Default for BackfillState {
    fn default() -> Self {
        Self {
            version: 1,
            tables: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct BackfillCursor {
    /// The `--backfill` WHERE the cursor was built under; a different
    /// WHERE on resume is an error, not a silent mix of two subsets.
    pub where_clause: Option<String>,
    pub key_columns: Vec<String>,
    /// Primary-key values (text form) of the last delivered row; resume
    /// copies rows strictly after this key, in key order.
    pub last_key: Option<Vec<String>>,
    pub rows_done: u64,
    pub done: bool,
}

fn load_backfill_state(path: &Path) -> Result<BackfillState> {
    match crate::utils::fs::read_text_capped(path, crate::utils::fs::OPERATOR_FILE_CAP) {
        Ok(raw) => {
            let state: BackfillState = serde_json::from_str(&raw).with_context(|| {
                format!(
                    "backfill state {} is not valid JSON; delete it to restart                      the backfill from the beginning",
                    path.display()
                )
            })?;
            if state.version != 1 {
                bail!(
                    "backfill state {} has unsupported version {}; delete it to                      restart the backfill from the beginning",
                    path.display(),
                    state.version
                );
            }
            Ok(state)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(BackfillState::default()),
        Err(e) => {
            Err(e).with_context(|| format!("Failed to read backfill state {}", path.display()))
        }
    }
}

fn save_backfill_state(path: &Path, state: &BackfillState) -> Result<()> {
    let tmp = PathBuf::from(format!("{}.tmp", path.display()));
    let raw = serde_json::to_string_pretty(state).context("serialize backfill state")?;
    {
        use std::io::Write;
        let mut f = std::fs::File::create(&tmp)
            .with_context(|| format!("Failed to write backfill state {}", tmp.display()))?;
        f.write_all(raw.as_bytes())
            .with_context(|| format!("Failed to write backfill state {}", tmp.display()))?;
        f.sync_all()
            .with_context(|| format!("Failed to fsync backfill state {}", tmp.display()))?;
    }
    std::fs::rename(&tmp, path)
        .with_context(|| format!("Failed to replace backfill state {}", path.display()))?;
    // The cursor is only advanced after delivery + commit; make the
    // rename itself durable too, or power loss can resurrect the
    // previous cursor and re-send already-delivered chunks (safe via
    // event_id dedupe, but the resume guarantee should not depend on
    // it) — or lose the file and restart the whole backfill.
    crate::utils::fs::sync_parent_dir(path).with_context(|| {
        format!(
            "Failed to fsync backfill state directory {}",
            path.display()
        )
    })?;
    Ok(())
}

/// SQL string literal for a cursor key value. `E''` form with backslash
/// and quote escaping is independent of `standard_conforming_strings`.
fn quote_literal(s: &str) -> String {
    format!("E'{}'", s.replace('\\', "\\\\").replace('\'', "''"))
}

/// Resume position for one table: key columns with their SQL type names
/// (for casting the text cursor values back) and the last delivered key.
pub(crate) struct ResumeCursor {
    pub key_columns: Vec<(String, String)>,
    pub last_key: Option<Vec<String>>,
}

/// Restrict the publication's tables to the backfill specs, pairing each
/// with its WHERE expression. A spec naming a table the publication does
/// not expose is an error, not a silent no-op: the operator asked for rows
/// the stream would never deliver either.
fn select_backfill_tables(
    tables: Vec<PublicationTable>,
    specs: &[BackfillSpec],
) -> Result<Vec<(PublicationTable, Option<String>)>> {
    let mut selected = Vec::new();
    for spec in specs {
        match tables
            .iter()
            .find(|t| t.schema == spec.schema && t.table == spec.table)
        {
            Some(table) => selected.push((table.clone(), spec.where_clause.clone())),
            None => bail!(
                "--backfill table {}.{} is not in the publication(s); \
                 add it to the publication or drop the --backfill",
                spec.schema,
                spec.table
            ),
        }
    }
    Ok(selected)
}

/// Predicates for a table copy: publication row filter AND backfill WHERE
/// AND (when resuming) strictly-after-the-cursor key comparison.
fn copy_predicates(
    table: &PublicationTable,
    backfill_where: Option<&str>,
    resume: Option<&ResumeCursor>,
) -> Vec<String> {
    let mut predicates: Vec<String> = Vec::new();
    if let Some(filter) = &table.row_filter {
        predicates.push(format!("({filter})"));
    }
    if let Some(expr) = backfill_where {
        predicates.push(format!("({expr})"));
    }
    if let Some(resume) = resume {
        if let Some(last_key) = &resume.last_key {
            let cols: Vec<String> = resume
                .key_columns
                .iter()
                .map(|(name, _)| quote_ident(name))
                .collect();
            let vals: Vec<String> = resume
                .key_columns
                .iter()
                .zip(last_key)
                .map(|((_, ty), v)| format!("{}::{ty}", quote_literal(v)))
                .collect();
            predicates.push(format!("({}) > ({})", cols.join(", "), vals.join(", ")));
        }
    }
    predicates
}

/// Copy query for one table: published columns as `::text` (the same
/// representation pgoutput streams). With a resume cursor the copy is
/// ordered by primary key so the cursor is a stable watermark; without
/// one there is no ORDER BY (initial snapshot / plain backfill keep the
/// cheaper unordered scan).
fn build_copy_sql(
    table: &PublicationTable,
    columns: &[ColumnDef],
    backfill_where: Option<&str>,
    resume: Option<&ResumeCursor>,
) -> String {
    let select_cols: Vec<String> = columns
        .iter()
        .map(|c| format!("{}::text", quote_ident(&c.name)))
        .collect();
    let mut sql = format!(
        "SELECT {} FROM {}.{}",
        select_cols.join(", "),
        quote_ident(&table.schema),
        quote_ident(&table.table)
    );
    let predicates = copy_predicates(table, backfill_where, resume);
    if !predicates.is_empty() {
        sql.push_str(&format!(" WHERE {}", predicates.join(" AND ")));
    }
    if let Some(resume) = resume {
        let cols: Vec<String> = resume
            .key_columns
            .iter()
            .map(|(name, _)| quote_ident(name))
            .collect();
        sql.push_str(&format!(" ORDER BY {}", cols.join(", ")));
    }
    sql
}

/// Remaining-row count for progress/ETA in resumable mode. Approximate:
/// counts rows matching the SQL predicates, before client-side
/// `--where` filtering.
fn build_count_sql(
    table: &PublicationTable,
    backfill_where: Option<&str>,
    resume: Option<&ResumeCursor>,
) -> String {
    let mut sql = format!(
        "SELECT count(*) FROM {}.{}",
        quote_ident(&table.schema),
        quote_ident(&table.table)
    );
    let predicates = copy_predicates(table, backfill_where, resume);
    if !predicates.is_empty() {
        sql.push_str(&format!(" WHERE {}", predicates.join(" AND ")));
    }
    sql
}

/// Seconds remaining at the observed rate; `None` until at least one row
/// has been delivered this run (no rate yet) or nothing remains.
fn eta_secs(done_this_run: u64, remaining: u64, elapsed_secs: f64) -> Option<f64> {
    if done_this_run == 0 || remaining == 0 || elapsed_secs <= 0.0 {
        return None;
    }
    Some(remaining as f64 / (done_this_run as f64 / elapsed_secs))
}

/// Verify every named publication exists, so a typo fails before a slot is
/// created rather than after.
pub(crate) async fn ensure_publications_exist(
    client: &tokio_postgres::Client,
    publications: &[String],
) -> Result<()> {
    let rows = client
        .query(
            "SELECT pubname FROM pg_publication WHERE pubname = ANY($1)",
            &[&publications],
        )
        .await
        .context("Failed to query pg_publication")?;
    let found: Vec<String> = rows.iter().map(|r| r.get::<_, String>(0)).collect();
    for pub_name in publications {
        if !found.contains(pub_name) {
            bail!(
                "publication '{pub_name}' does not exist; create it with \
                 CREATE PUBLICATION {pub_name} FOR TABLE ..."
            );
        }
    }
    Ok(())
}

/// Merge `pg_publication_tables` rows: a table in several publications is
/// copied once, with the union of its published columns (any publication
/// without a column list means all columns) and the OR of its row filters
/// (a publication without a filter means all rows) — matching what
/// pgoutput would stream for the same publication set.
fn merge_publication_tables(rows: Vec<PublicationTable>) -> Vec<PublicationTable> {
    let mut merged: Vec<PublicationTable> = Vec::new();
    for row in rows {
        match merged
            .iter_mut()
            .find(|t| t.schema == row.schema && t.table == row.table)
        {
            None => merged.push(row),
            Some(existing) => {
                existing.attnames = match (existing.attnames.take(), row.attnames) {
                    (None, _) | (_, None) => None,
                    (Some(mut a), Some(b)) => {
                        for col in b {
                            if !a.contains(&col) {
                                a.push(col);
                            }
                        }
                        Some(a)
                    }
                };
                existing.row_filter = match (existing.row_filter.take(), row.row_filter) {
                    (None, _) | (_, None) => None,
                    (Some(a), Some(b)) if a == b => Some(a),
                    (Some(a), Some(b)) => Some(format!("({a}) OR ({b})")),
                };
            }
        }
    }
    merged
}

/// List the tables (and published columns / row filters) for the given
/// publications. Run inside the snapshot transaction so the list is
/// consistent with the data being copied.
async fn publication_tables(
    client: &impl tokio_postgres::GenericClient,
    publications: &[String],
) -> Result<Vec<PublicationTable>> {
    // attnames / rowfilter exist only on PostgreSQL 15+; on older servers
    // publications always expose all columns and rows.
    let version_row = client
        .query_one("SELECT current_setting('server_version_num')::int", &[])
        .await
        .context("Failed to read server_version_num")?;
    let server_version_num: i32 = version_row.get(0);
    let (attnames_expr, rowfilter_expr) = if server_version_num >= 150_000 {
        ("attnames::text[]", "rowfilter")
    } else {
        ("NULL::text[]", "NULL::text")
    };
    let rows = client
        .query(
            &format!(
                "SELECT schemaname, tablename, {attnames_expr} AS attnames, \
                        {rowfilter_expr} AS rowfilter \
                 FROM pg_publication_tables WHERE pubname = ANY($1) \
                 ORDER BY schemaname, tablename"
            ),
            &[&publications],
        )
        .await
        .context("Failed to list publication tables")?;
    let tables = rows
        .into_iter()
        .map(|row| PublicationTable {
            rel_id: 0, // filled in by table_columns
            schema: row.get("schemaname"),
            table: row.get("tablename"),
            attnames: row.get("attnames"),
            row_filter: row.get("rowfilter"),
        })
        .collect();
    Ok(merge_publication_tables(tables))
}

/// Order copy tables so a foreign-key parent is copied before its
/// children. The publication listing is alphabetical, which copies
/// e.g. `orders` before the `users` its FK references; applied to a
/// Postgres target table-by-table (chunk commits between tables),
/// every child row then fails the FK check and the snapshot aborts —
/// and a plain rerun hits the same wall. `deps` holds
/// (parent, child) table keys; edges to tables outside the copy set
/// and self-references are ignored (row order inside one table is
/// not something a table ordering can fix). Stable: tables with no
/// ordering constraint keep their incoming order. A dependency cycle
/// (mutual FKs) cannot be ordered; the remaining tables keep their
/// incoming order and the cycle is warned about, since only a
/// deferrable FK or pre-seeded parents can copy such a set into an
/// empty target.
type TableKey = (String, String);
/// (parent, child) foreign-key table pairs.
type FkDeps = Vec<(TableKey, TableKey)>;

fn order_by_fk_dependencies(
    tables: Vec<(PublicationTable, Option<String>)>,
    deps: &[(TableKey, TableKey)],
) -> Vec<(PublicationTable, Option<String>)> {
    let key = |t: &PublicationTable| (t.schema.clone(), t.table.clone());
    let in_set: std::collections::HashSet<TableKey> = tables.iter().map(|(t, _)| key(t)).collect();
    let mut remaining = tables;
    let mut ordered: Vec<(PublicationTable, Option<String>)> = Vec::with_capacity(remaining.len());
    while !remaining.is_empty() {
        let emitted: std::collections::HashSet<TableKey> =
            ordered.iter().map(|(t, _)| key(t)).collect();
        let ready = remaining.iter().position(|(t, _)| {
            !deps.iter().any(|(parent, child)| {
                *child == key(t)
                    && parent != child
                    && in_set.contains(parent)
                    && !emitted.contains(parent)
            })
        });
        match ready {
            Some(idx) => ordered.push(remaining.remove(idx)),
            None => {
                warn!(
                    tables = ?remaining.iter().map(|(t, _)| format!("{}.{}", t.schema, t.table)).collect::<Vec<_>>(),
                    "foreign-key cycle among copy tables; copying in listed order \
                     (a Postgres target needs deferrable FKs or pre-seeded parents for these)"
                );
                ordered.append(&mut remaining);
            }
        }
    }
    ordered
}

/// Foreign-key (parent, child) table pairs from the source catalog,
/// read inside the snapshot transaction so the ordering matches the
/// schema being copied.
async fn fk_dependencies(client: &impl tokio_postgres::GenericClient) -> Result<FkDeps> {
    let rows = client
        .query(
            "SELECT pn.nspname, pc.relname, cn.nspname, cc.relname \
             FROM pg_constraint con \
             JOIN pg_class cc ON cc.oid = con.conrelid \
             JOIN pg_namespace cn ON cn.oid = cc.relnamespace \
             JOIN pg_class pc ON pc.oid = con.confrelid \
             JOIN pg_namespace pn ON pn.oid = pc.relnamespace \
             WHERE con.contype = 'f'",
            &[],
        )
        .await
        .context("Failed to read foreign-key dependencies for copy ordering")?;
    Ok(rows
        .into_iter()
        .map(|row| {
            (
                (row.get::<_, String>(0), row.get::<_, String>(1)),
                (row.get::<_, String>(2), row.get::<_, String>(3)),
            )
        })
        .collect())
}

/// Column metadata for one table, in attribute order, restricted to the
/// publication column list when present. Also returns the table OID, which
/// is the `rel_id` pgoutput will use for the same table.
async fn table_columns(
    client: &impl tokio_postgres::GenericClient,
    table: &PublicationTable,
) -> Result<(u32, Vec<ColumnDef>)> {
    let rows = client
        .query(
            "SELECT c.oid::bigint AS rel_id, a.attname, a.atttypid::bigint AS type_id, \
                    a.atttypmod AS type_modifier, \
                    EXISTS (SELECT 1 FROM pg_index i \
                            WHERE i.indrelid = c.oid AND i.indisprimary \
                              AND a.attnum = ANY (i.indkey)) AS is_key \
             FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             JOIN pg_attribute a ON a.attrelid = c.oid \
             WHERE n.nspname = $1 AND c.relname = $2 \
               AND a.attnum > 0 AND NOT a.attisdropped \
             ORDER BY a.attnum",
            &[&table.schema, &table.table],
        )
        .await
        .with_context(|| format!("Failed to read columns of {}.{}", table.schema, table.table))?;
    if rows.is_empty() {
        bail!(
            "published table {}.{} not found (dropped?)",
            table.schema,
            table.table
        );
    }
    let rel_id = rows[0].get::<_, i64>("rel_id") as u32;
    let columns = rows
        .into_iter()
        .map(|row| ColumnDef {
            name: row.get("attname"),
            is_key: row.get("is_key"),
            type_id: row.get::<_, i64>("type_id") as u32,
            type_modifier: row.get("type_modifier"),
        })
        .filter(|col| match &table.attnames {
            None => true,
            Some(attnames) => attnames.contains(&col.name),
        })
        .collect();
    Ok((rel_id, columns))
}

/// SQL type names (`format_type`) for the given key columns, aligned to
/// the input order, so text cursor values can be cast back for the
/// strictly-after comparison.
async fn key_column_types(
    client: &impl tokio_postgres::GenericClient,
    table: &PublicationTable,
    key_columns: &[String],
) -> Result<Vec<(String, String)>> {
    let rows = client
        .query(
            "SELECT a.attname, format_type(a.atttypid, a.atttypmod) AS type_name \
             FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             JOIN pg_attribute a ON a.attrelid = c.oid \
             WHERE n.nspname = $1 AND c.relname = $2 AND a.attname = ANY($3)",
            &[&table.schema, &table.table, &key_columns],
        )
        .await
        .with_context(|| {
            format!(
                "Failed to read key column types of {}.{}",
                table.schema, table.table
            )
        })?;
    let mut out = Vec::with_capacity(key_columns.len());
    for name in key_columns {
        let ty = rows
            .iter()
            .find(|r| r.get::<_, String>("attname") == *name)
            .map(|r| r.get::<_, String>("type_name"))
            .with_context(|| {
                format!(
                    "key column {name} of {}.{} not found",
                    table.schema, table.table
                )
            })?;
        out.push((name.clone(), ty));
    }
    Ok(out)
}

fn quote_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

/// Everything the copy needs to deliver rows exactly like the streaming
/// session does (same gate, transforms, sink, and applier).
pub(crate) struct SnapshotDelivery<'a> {
    pub config: &'a ReplicateSessionConfig,
    pub row_filter: &'a RowFilter,
    pub transforms: &'a ColumnTransforms,
    pub sink: &'a Arc<dyn WalSink>,
    pub applier: &'a Arc<tokio::sync::Mutex<Option<Box<dyn Applier>>>>,
    /// Same retry/DLQ treatment as streamed events: a transient sink
    /// failure is retried, a final failure dead-letters a copy
    /// (deduplicated by the row's stable snapshot `event_id`) and fails
    /// the copy, so the slot is dropped and a retry re-sends the rows.
    pub dlq: &'a Option<Arc<DlqStore>>,
    pub retry: RetryPolicy,
    pub metrics: &'a Option<Arc<Metrics>>,
}

/// Copy published tables to the sink; returns rows delivered (after
/// filters).
///
/// Initial snapshot (`backfill` is `None`): import `snapshot_name` (the
/// exporting replication connection must stay open for the whole call)
/// and copy every published table; events carry `consistent_point` as
/// their LSN.
///
/// Partial backfill (`backfill` is `Some`): no exported snapshot; copy
/// only the spec tables' WHERE-matching rows from a REPEATABLE READ
/// transaction, stamping events with the current WAL LSN. The slot and
/// its stream position are untouched.
///
/// With `backfill_state`, the backfill is resumable: rows copy in
/// primary-key order and a JSON cursor file records the last delivered
/// key per table at chunk boundaries (after the applier chunk commits,
/// so a crash re-sends at most one chunk, deduplicated downstream).
/// Tables must expose their primary key in the publication. The state
/// file is deleted when the whole backfill completes; deleting it
/// manually restarts from the beginning.
pub(crate) async fn copy_snapshot(
    client: &mut tokio_postgres::Client,
    snapshot_name: Option<&str>,
    consistent_point: Option<Lsn>,
    publications: &[String],
    backfill: Option<&[BackfillSpec]>,
    backfill_state: Option<&Path>,
    delivery: &SnapshotDelivery<'_>,
) -> Result<u64> {
    if backfill_state.is_some() && backfill.is_none() {
        bail!("--backfill-state requires --backfill");
    }
    let mut state = match backfill_state {
        Some(path) => load_backfill_state(path)?,
        None => BackfillState::default(),
    };
    // Snapshot names are server-generated (e.g. 00000003-0000001A-1); reject
    // anything else rather than interpolating it into SQL unchecked.
    if let Some(snapshot_name) = snapshot_name {
        if snapshot_name.is_empty()
            || !snapshot_name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-')
        {
            bail!("refusing to import malformed snapshot name '{snapshot_name}'");
        }
    }

    let txn = client
        .build_transaction()
        .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await
        .context("Failed to begin snapshot transaction")?;
    if let Some(snapshot_name) = snapshot_name {
        txn.execute(&format!("SET TRANSACTION SNAPSHOT '{snapshot_name}'"), &[])
            .await
            .context(
                "Failed to import exported snapshot (is the exporting connection still open?)",
            )?;
    }

    // COPY renders values with this session's output settings; pin the
    // canonical forms (see CANONICAL_VALUE_SETTINGS) so snapshot and
    // backfill rows match the streamed text form regardless of source
    // database/role defaults. After SET TRANSACTION SNAPSHOT, which
    // must be the transaction's first statement.
    txn.batch_execute(&crate::replication::canonical_value_settings_sql(true))
        .await
        .context("Failed to pin canonical value settings for snapshot copy")?;

    let tables = publication_tables(&txn, publications).await?;
    let tables: Vec<(PublicationTable, Option<String>)> = match backfill {
        Some(specs) => select_backfill_tables(tables, specs)?,
        None => {
            if tables.is_empty() {
                warn!(
                    publications = %publications.join(", "),
                    "Publication has no tables; snapshot copy is empty, streaming will still start"
                );
            }
            tables.into_iter().map(|t| (t, None)).collect()
        }
    };
    // Parent tables before FK children (see order_by_fk_dependencies):
    // alphabetical/spec order alone can copy a child into a Postgres
    // target before its parent exists there.
    let tables = if tables.len() > 1 {
        let deps = fk_dependencies(&txn).await?;
        order_by_fk_dependencies(tables, &deps)
    } else {
        tables
    };

    let lsn_str = match consistent_point {
        Some(lsn) => lsn.to_string(),
        None => {
            // Backfill: stamp rows with the WAL position at copy start so
            // downstream can order them against the stream approximately.
            let row = txn
                .query_one("SELECT pg_current_wal_lsn()::text", &[])
                .await
                .context("Failed to read pg_current_wal_lsn for backfill")?;
            let raw: String = row.get(0);
            Lsn::parse(&raw).map(|lsn| lsn.to_string()).unwrap_or(raw)
        }
    };
    let mut applier_guard = delivery.applier.lock().await;
    let mut applier = applier_guard.as_mut();
    let mut delivered: u64 = 0;

    for (table, backfill_where) in &tables {
        let (rel_id, columns) = table_columns(&txn, table).await?;
        let version = schema_version(&table.schema, &table.table, &columns);

        // Resumable backfill: validate/build this table's cursor.
        let state_key = format!("{}.{}", table.schema, table.table);
        let mut resume: Option<ResumeCursor> = None;
        let mut prev_rows_done: u64 = 0;
        let mut already_done = false;
        if backfill_state.is_some() {
            let key_columns: Vec<String> = columns
                .iter()
                .filter(|c| c.is_key)
                .map(|c| c.name.clone())
                .collect();
            if key_columns.is_empty() {
                bail!(
                    "--backfill-state needs a primary key published for {}.{} \
                     to resume by; drop --backfill-state for a plain restart-from-\
                     scratch backfill, or publish the key columns",
                    table.schema,
                    table.table
                );
            }
            let entry = state
                .tables
                .entry(state_key.clone())
                .or_insert_with(|| BackfillCursor {
                    where_clause: backfill_where.clone(),
                    key_columns: key_columns.clone(),
                    last_key: None,
                    rows_done: 0,
                    done: false,
                });
            if entry.where_clause != *backfill_where || entry.key_columns != key_columns {
                bail!(
                    "backfill state for {state_key} was built for a different \
                     WHERE/key (state: where={:?} key={:?}); delete the state \
                     file to restart this backfill from the beginning",
                    entry.where_clause,
                    entry.key_columns
                );
            }
            prev_rows_done = entry.rows_done;
            already_done = entry.done;
            resume = Some(ResumeCursor {
                key_columns: key_column_types(&txn, table, &key_columns).await?,
                last_key: entry.last_key.clone(),
            });
            if prev_rows_done > 0 || already_done {
                info!(
                    schema = %table.schema, table = %table.table,
                    rows_done = prev_rows_done, done = already_done,
                    "Resuming backfill from state cursor"
                );
            }
        }

        // Relation event first, gated exactly as in streaming.
        let relation = WalEvent::Relation {
            rel_id,
            schema: table.schema.clone(),
            table: table.table.clone(),
            columns: columns.clone(),
            schema_version: version.clone(),
            changes: Vec::new(),
        };
        if should_forward(&relation, delivery.config, delivery.row_filter) {
            log_event(&relation, &lsn_str);
            let env = event_env(&relation, &lsn_str);
            deliver_to_sink(
                delivery.sink,
                delivery.dlq,
                &delivery.retry,
                delivery.metrics,
                &relation.to_json(),
                &env,
                &lsn_str,
                "snapshot relation",
            )
            .await
            .map_err(|()| anyhow::anyhow!("Downstream send failed (snapshot relation)"))?;
        }

        if columns.is_empty() {
            warn!(
                schema = %table.schema, table = %table.table,
                "Published table exposes no columns; skipping snapshot copy"
            );
            continue;
        }

        if already_done {
            info!(
                schema = %table.schema, table = %table.table, rows = prev_rows_done,
                "Backfill table already complete in state; skipping"
            );
            continue;
        }

        let sql = build_copy_sql(table, &columns, backfill_where.as_deref(), resume.as_ref());

        // Progress total (resumable mode only: the count query is worth it
        // for a backfill long enough to need a cursor).
        let mut progress_total: Option<u64> = None;
        if resume.is_some() {
            let count_sql = build_count_sql(table, backfill_where.as_deref(), resume.as_ref());
            match txn.query_one(&count_sql, &[]).await {
                Ok(row) => {
                    let remaining: i64 = row.get(0);
                    progress_total = Some(prev_rows_done + remaining.max(0) as u64);
                }
                Err(e) => {
                    warn!(error = %e, "Backfill progress count failed; continuing without ETA")
                }
            }
        }
        let table_started = Instant::now();

        info!(
            schema = %table.schema, table = %table.table,
            backfill_where = backfill_where.as_deref().unwrap_or(""),
            progress_total = progress_total.unwrap_or(0),
            "Copying snapshot rows"
        );
        let mut rows = Box::pin(
            txn.query_raw(&sql, std::iter::empty::<&str>())
                .await
                .with_context(|| {
                    format!(
                        "Snapshot copy query failed for {}.{}",
                        table.schema, table.table
                    )
                })?,
        );

        if let Some(applier) = applier.as_deref_mut() {
            applier.handle_begin();
        }
        let mut in_chunk: usize = 0;
        let mut table_rows: u64 = 0;
        let mut pending_key: Option<Vec<String>> = None;
        // Index of the row within this table's copy, counting rows the
        // filter later drops, so filtering does not shift later ids.
        let mut row_seq: u64 = 0;
        while let Some(row) = rows.try_next().await.context("Snapshot copy read failed")? {
            let mut new = Row::new();
            for (i, col) in columns.iter().enumerate() {
                let value: Option<String> = row.get(i);
                new.insert(
                    col.name.clone(),
                    match value {
                        Some(v) => ColVal::Text(v),
                        None => ColVal::Null,
                    },
                );
            }
            // Stable idempotency key, assigned from the untransformed row
            // before filtering (like streamed changes), so a retried copy
            // re-derives the same ids and consumers can dedupe the resend.
            let event_id =
                derive_snapshot_event_id(&table.schema, &table.table, &columns, &new, row_seq);
            row_seq += 1;
            // Cursor key from the untransformed row (PK columns are
            // non-null; a missing value just leaves the cursor behind,
            // which re-sends rather than skips).
            let row_key: Option<Vec<String>> = resume.as_ref().and_then(|r| {
                r.key_columns
                    .iter()
                    .map(|(name, _)| match new.get(name) {
                        Some(ColVal::Text(v)) => Some(v.clone()),
                        _ => None,
                    })
                    .collect()
            });
            let mut event = WalEvent::Insert {
                event_id: Some(event_id),
                rel_id,
                schema: table.schema.clone(),
                table: table.table.clone(),
                schema_version: Some(version.clone()),
                snapshot: true,
                new,
            };
            let forward = should_forward(&event, delivery.config, delivery.row_filter);
            delivery.transforms.apply(&mut event);
            if !forward {
                continue;
            }
            log_event(&event, &lsn_str);
            if let Some(applier) = applier.as_deref_mut() {
                applier
                    .handle_event(&event)
                    .await
                    .context("PG applier event failed (snapshot)")?;
            }
            let env = event_env(&event, &lsn_str);
            deliver_to_sink(
                delivery.sink,
                delivery.dlq,
                &delivery.retry,
                delivery.metrics,
                &event.to_json(),
                &env,
                &lsn_str,
                "snapshot row",
            )
            .await
            .map_err(|()| anyhow::anyhow!("Downstream send failed (snapshot row)"))?;
            delivered += 1;
            table_rows += 1;
            in_chunk += 1;
            if row_key.is_some() {
                pending_key = row_key;
            }
            if in_chunk >= APPLIER_CHUNK_ROWS {
                if let Some(applier) = applier.as_deref_mut() {
                    applier
                        .handle_commit()
                        .await
                        .context("PG applier commit failed (snapshot chunk)")?;
                    applier.handle_begin();
                }
                in_chunk = 0;
                // A buffering sink (parquet/iceberg) has only taken the
                // chunk into memory at this point; flush before the
                // cursor advances past it, or a crash would resume after
                // rows that never reached a file.
                if backfill_state.is_some() {
                    delivery
                        .sink
                        .flush()
                        .await
                        .context("Sink flush failed (backfill chunk)")?;
                }
                // Cursor advances only past rows whose sink delivery
                // succeeded and whose applier chunk committed.
                if let (Some(path), Some(key)) = (backfill_state, &pending_key) {
                    if let Some(entry) = state.tables.get_mut(&state_key) {
                        entry.last_key = Some(key.clone());
                        entry.rows_done = prev_rows_done + table_rows;
                    }
                    save_backfill_state(path, &state)?;
                    if let Some(total) = progress_total {
                        let done_total = prev_rows_done + table_rows;
                        info!(
                            schema = %table.schema, table = %table.table,
                            rows_done = done_total, rows_total = total,
                            eta_secs = eta_secs(
                                table_rows,
                                total.saturating_sub(done_total),
                                table_started.elapsed().as_secs_f64()
                            )
                            .unwrap_or(0.0),
                            "Backfill progress"
                        );
                    }
                }
            }
        }
        if let Some(applier) = applier.as_deref_mut() {
            applier
                .handle_commit()
                .await
                .context("PG applier commit failed (snapshot table)")?;
        }
        if backfill_state.is_some() {
            delivery
                .sink
                .flush()
                .await
                .context("Sink flush failed (backfill table)")?;
        }
        if let Some(path) = backfill_state {
            if let Some(entry) = state.tables.get_mut(&state_key) {
                if pending_key.is_some() {
                    entry.last_key = pending_key.clone();
                }
                entry.rows_done = prev_rows_done + table_rows;
                entry.done = true;
            }
            save_backfill_state(path, &state)?;
        }
        info!(
            schema = %table.schema, table = %table.table, rows = table_rows,
            "Snapshot table copied"
        );
    }

    // Snapshot/backfill completion is the point after which streaming
    // (or a cursor resume) assumes these rows were delivered. Flush a
    // buffering sink now; on failure the caller drops the fresh slot /
    // keeps the cursor, and a retry re-sends under the same event_ids.
    delivery
        .sink
        .flush()
        .await
        .context("Sink flush failed (snapshot complete)")?;
    drop(applier_guard);
    txn.commit()
        .await
        .context("Failed to commit snapshot transaction")?;
    if let Some(path) = backfill_state {
        // Whole backfill complete: the cursor has served its purpose.
        // A crash before streaming starts re-runs the backfill, which
        // dedupe makes safe.
        match std::fs::remove_file(path) {
            Ok(()) => {
                // Make the removal durable so a power loss does not
                // resurrect a completed cursor (re-running it is
                // dedupe-safe, but confusing); best-effort like the
                // removal itself.
                let _ = crate::utils::fs::sync_parent_dir(path);
                info!(state = %path.display(), "Backfill complete; state file removed")
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => warn!(
                state = %path.display(), error = %e,
                "Backfill complete but state file could not be removed; \
                 delete it before the next backfill"
            ),
        }
    }
    Ok(delivered)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(
        schema: &str,
        name: &str,
        attnames: Option<Vec<&str>>,
        filter: Option<&str>,
    ) -> PublicationTable {
        PublicationTable {
            rel_id: 0,
            schema: schema.into(),
            table: name.into(),
            attnames: attnames.map(|v| v.into_iter().map(str::to_string).collect()),
            row_filter: filter.map(str::to_string),
        }
    }

    #[test]
    fn merge_same_table_unions_columns_and_ors_filters() {
        let merged = merge_publication_tables(vec![
            table("public", "t", Some(vec!["id"]), Some("id > 1")),
            table("public", "t", Some(vec!["id", "v"]), Some("v IS NOT NULL")),
            table("public", "u", None, None),
        ]);
        assert_eq!(merged.len(), 2);
        assert_eq!(
            merged[0].attnames,
            Some(vec!["id".to_string(), "v".to_string()])
        );
        assert_eq!(
            merged[0].row_filter.as_deref(),
            Some("(id > 1) OR (v IS NOT NULL)")
        );
    }

    #[test]
    fn merge_all_columns_or_all_rows_wins() {
        let merged = merge_publication_tables(vec![
            table("public", "t", Some(vec!["id"]), Some("id > 1")),
            table("public", "t", None, None),
        ]);
        assert_eq!(merged.len(), 1);
        assert_eq!(merged[0].attnames, None);
        assert_eq!(merged[0].row_filter, None);
    }

    #[test]
    fn quote_ident_escapes_quotes() {
        assert_eq!(quote_ident("a\"b"), "\"a\"\"b\"");
    }

    #[test]
    fn parse_backfill_specs_forms() {
        let specs = parse_backfill_specs(&[
            "public.orders:id > 1000".to_string(),
            "users".to_string(),
            "app.events:created_at > now() - interval '1 day' AND kind::text = 'x.y'".to_string(),
        ])
        .unwrap();
        assert_eq!(specs[0].schema, "public");
        assert_eq!(specs[0].table, "orders");
        assert_eq!(specs[0].where_clause.as_deref(), Some("id > 1000"));
        assert_eq!(specs[1].schema, "public");
        assert_eq!(specs[1].where_clause, None);
        // Casts and dots inside the expression survive parsing.
        assert_eq!(
            specs[2].where_clause.as_deref(),
            Some("created_at > now() - interval '1 day' AND kind::text = 'x.y'")
        );
    }

    #[test]
    fn parse_backfill_specs_rejects_bad_input() {
        for bad in [
            "",
            "public.orders:",
            "public.orders:id > 1; DROP TABLE orders",
            "public.orders;DROP",
            "a.b.c",
            "public.or ders:id > 1",
        ] {
            assert!(
                parse_backfill_specs(&[bad.to_string()]).is_err(),
                "expected rejection: {bad:?}"
            );
        }
        // Same table twice (even via the bare-name default schema).
        assert!(parse_backfill_specs(&[
            "public.orders:id > 1".to_string(),
            "orders:id > 2".to_string(),
        ])
        .is_err());
    }

    #[test]
    fn select_backfill_tables_requires_published_table() {
        let tables = vec![table("public", "orders", None, Some("id > 0"))];
        let specs = parse_backfill_specs(&["public.orders:id > 1000".to_string()]).unwrap();
        let selected = select_backfill_tables(tables.clone(), &specs).unwrap();
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].1.as_deref(), Some("id > 1000"));

        let specs = parse_backfill_specs(&["public.missing".to_string()]).unwrap();
        assert!(select_backfill_tables(tables, &specs).is_err());
    }

    #[test]
    fn fk_ordering_copies_parents_before_children() {
        // Alphabetical publication order puts the child (orders)
        // before its FK parent (users): applied table-by-table to a
        // Postgres target, every child row would fail the FK check.
        let tables = vec![
            (table("public", "orders", None, None), None),
            (table("public", "users", None, None), None),
            (table("public", "audit", None, None), None),
        ];
        let deps = vec![(
            ("public".to_string(), "users".to_string()),
            ("public".to_string(), "orders".to_string()),
        )];
        let ordered = order_by_fk_dependencies(tables, &deps);
        let names: Vec<&str> = ordered.iter().map(|(t, _)| t.table.as_str()).collect();
        // users first; unconstrained audit keeps its relative place
        // after the tables it was listed behind that could move.
        assert_eq!(names, ["users", "orders", "audit"]);
    }

    #[test]
    fn fk_ordering_ignores_outside_and_self_edges_and_survives_cycles() {
        let tables = vec![
            (table("public", "a", None, None), None),
            (table("public", "b", None, None), None),
        ];
        // Parent outside the copy set and a self-reference impose no
        // ordering; incoming order is preserved.
        let deps = vec![
            (
                ("public".to_string(), "elsewhere".to_string()),
                ("public".to_string(), "a".to_string()),
            ),
            (
                ("public".to_string(), "a".to_string()),
                ("public".to_string(), "a".to_string()),
            ),
        ];
        let ordered = order_by_fk_dependencies(tables.clone(), &deps);
        let names: Vec<&str> = ordered.iter().map(|(t, _)| t.table.as_str()).collect();
        assert_eq!(names, ["a", "b"]);

        // Mutual FKs cannot be ordered: keep incoming order instead
        // of looping or dropping a table.
        let cycle = vec![
            (
                ("public".to_string(), "a".to_string()),
                ("public".to_string(), "b".to_string()),
            ),
            (
                ("public".to_string(), "b".to_string()),
                ("public".to_string(), "a".to_string()),
            ),
        ];
        let ordered = order_by_fk_dependencies(tables, &cycle);
        let names: Vec<&str> = ordered.iter().map(|(t, _)| t.table.as_str()).collect();
        assert_eq!(names, ["a", "b"]);
    }

    #[test]
    fn build_copy_sql_ands_publication_filter_and_backfill_where() {
        let cols = vec![
            ColumnDef {
                name: "id".into(),
                is_key: true,
                type_id: 23,
                type_modifier: -1,
            },
            ColumnDef {
                name: "v".into(),
                is_key: false,
                type_id: 25,
                type_modifier: -1,
            },
        ];
        let t = table("public", "orders", None, Some("tenant_id = 7"));
        assert_eq!(
            build_copy_sql(&t, &cols, Some("id > 1000"), None),
            "SELECT \"id\"::text, \"v\"::text FROM \"public\".\"orders\" \
             WHERE (tenant_id = 7) AND (id > 1000)"
        );
        let t = table("public", "orders", None, None);
        assert_eq!(
            build_copy_sql(&t, &cols, None, None),
            "SELECT \"id\"::text, \"v\"::text FROM \"public\".\"orders\""
        );
    }

    #[test]
    fn build_copy_sql_resume_predicate_and_order() {
        let cols = vec![
            ColumnDef {
                name: "tenant".into(),
                is_key: true,
                type_id: 25,
                type_modifier: -1,
            },
            ColumnDef {
                name: "id".into(),
                is_key: true,
                type_id: 23,
                type_modifier: -1,
            },
            ColumnDef {
                name: "v".into(),
                is_key: false,
                type_id: 25,
                type_modifier: -1,
            },
        ];
        let t = table("public", "orders", None, None);
        let resume = ResumeCursor {
            key_columns: vec![
                ("tenant".into(), "text".into()),
                ("id".into(), "integer".into()),
            ],
            last_key: Some(vec!["o'brien\\x".into(), "42".into()]),
        };
        assert_eq!(
            build_copy_sql(&t, &cols, Some("id > 1"), Some(&resume)),
            "SELECT \"tenant\"::text, \"id\"::text, \"v\"::text FROM \"public\".\"orders\" \
             WHERE (id > 1) AND (\"tenant\", \"id\") > (E'o''brien\\\\x'::text, E'42'::integer) \
             ORDER BY \"tenant\", \"id\""
        );
        // No cursor yet: ordered scan, no resume predicate.
        let fresh = ResumeCursor {
            last_key: None,
            ..ResumeCursor {
                key_columns: resume.key_columns.clone(),
                last_key: None,
            }
        };
        assert!(
            build_copy_sql(&t, &cols, None, Some(&fresh)).ends_with("ORDER BY \"tenant\", \"id\"")
        );
        assert_eq!(
            build_count_sql(&t, None, Some(&resume)),
            "SELECT count(*) FROM \"public\".\"orders\" \
             WHERE (\"tenant\", \"id\") > (E'o''brien\\\\x'::text, E'42'::integer)"
        );
    }

    #[test]
    fn backfill_state_roundtrip_and_corrupt_file() {
        let dir = std::env::temp_dir().join(format!("pgx-backfill-state-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("state.json");
        // Missing file = fresh state.
        assert_eq!(
            load_backfill_state(&path).unwrap(),
            BackfillState::default()
        );
        let mut state = BackfillState::default();
        state.tables.insert(
            "public.orders".into(),
            BackfillCursor {
                where_clause: Some("id > 1".into()),
                key_columns: vec!["id".into()],
                last_key: Some(vec!["42".into()]),
                rows_done: 41,
                done: false,
            },
        );
        save_backfill_state(&path, &state).unwrap();
        assert_eq!(load_backfill_state(&path).unwrap(), state);
        assert!(!dir.join("state.json.tmp").exists(), "tmp renamed away");
        // Corrupt file fails loud instead of silently restarting.
        std::fs::write(&path, "{not json").unwrap();
        assert!(load_backfill_state(&path).is_err());
        std::fs::write(&path, "{\"version\": 99, \"tables\": {}}").unwrap();
        assert!(load_backfill_state(&path).is_err());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn eta_needs_rate_and_remaining() {
        assert_eq!(eta_secs(0, 100, 10.0), None);
        assert_eq!(eta_secs(100, 0, 10.0), None);
        assert_eq!(eta_secs(100, 100, 10.0), Some(10.0));
    }

    /// Real-source proof, run when PGX_TEST_SOURCE_URL points at a
    /// throwaway PostgreSQL where the test may create/drop a table and
    /// publication: backfill delivers only the WHERE subset, marked
    /// snapshot, and a re-run derives the same event_ids.
    #[tokio::test]
    async fn backfill_subset_env_gated() {
        let Ok(url) = std::env::var("PGX_TEST_SOURCE_URL") else {
            return;
        };
        let (mut client, conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
            .await
            .expect("connect PGX_TEST_SOURCE_URL");
        tokio::spawn(async move {
            let _ = conn.await;
        });
        client
            .batch_execute(
                "DROP PUBLICATION IF EXISTS pgx_backfill_test_pub; \
                 DROP TABLE IF EXISTS pgx_backfill_test; \
                 CREATE TABLE pgx_backfill_test (id int PRIMARY KEY, v text); \
                 INSERT INTO pgx_backfill_test VALUES (1,'a'),(2,'b'),(3,'c'); \
                 CREATE PUBLICATION pgx_backfill_test_pub FOR TABLE pgx_backfill_test;",
            )
            .await
            .expect("seed backfill test table");

        #[derive(Default)]
        struct CollectSink(std::sync::Mutex<Vec<String>>);
        #[async_trait::async_trait]
        impl WalSink for CollectSink {
            fn name(&self) -> &str {
                "collect"
            }
            async fn send_wal(
                &self,
                event_json: &str,
                _env: &std::collections::HashMap<String, String>,
            ) -> Result<()> {
                self.0.lock().unwrap().push(event_json.to_string());
                Ok(())
            }
        }

        let mut runs = Vec::new();
        for _ in 0..2 {
            let sink = Arc::new(CollectSink::default());
            let sink_dyn: Arc<dyn WalSink> = sink.clone();
            let config = ReplicateSessionConfig::default();
            let row_filter = RowFilter::new();
            let transforms = ColumnTransforms::default();
            let applier: Arc<tokio::sync::Mutex<Option<Box<dyn Applier>>>> =
                Arc::new(tokio::sync::Mutex::new(None));
            let specs =
                parse_backfill_specs(&["public.pgx_backfill_test:id >= 2".to_string()]).unwrap();
            let delivery = SnapshotDelivery {
                config: &config,
                row_filter: &row_filter,
                transforms: &transforms,
                sink: &sink_dyn,
                applier: &applier,
                dlq: &None,
                retry: RetryPolicy::default(),
                metrics: &None,
            };
            let rows = copy_snapshot(
                &mut client,
                None,
                None,
                &["pgx_backfill_test_pub".to_string()],
                Some(&specs),
                None,
                &delivery,
            )
            .await
            .expect("backfill copy");
            runs.push((rows, sink.0.lock().unwrap().clone()));
        }
        let (rows, events) = &runs[0];
        assert_eq!(*rows, 2, "only id >= 2 rows: {events:?}");
        assert!(events.iter().all(|e| e.contains("\"snapshot\":true")));
        assert!(!events.iter().any(|e| e.contains("\"id\":\"1\"")));
        assert_eq!(runs[0], runs[1], "re-run derives identical event_ids");

        client
            .batch_execute("DROP PUBLICATION pgx_backfill_test_pub; DROP TABLE pgx_backfill_test;")
            .await
            .expect("cleanup backfill test table");
    }

    /// Real-source resume proof (same env gate): a state cursor at id=2
    /// delivers only id=3 for `id >= 2`, and the state file is removed on
    /// completion.
    #[tokio::test]
    async fn backfill_resume_env_gated() {
        let Ok(url) = std::env::var("PGX_TEST_SOURCE_URL") else {
            return;
        };
        let (mut client, conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
            .await
            .expect("connect PGX_TEST_SOURCE_URL");
        tokio::spawn(async move {
            let _ = conn.await;
        });
        client
            .batch_execute(
                "DROP PUBLICATION IF EXISTS pgx_backfill_resume_pub; \
                 DROP TABLE IF EXISTS pgx_backfill_resume_test; \
                 CREATE TABLE pgx_backfill_resume_test (id int PRIMARY KEY, v text); \
                 INSERT INTO pgx_backfill_resume_test VALUES (1,'a'),(2,'b'),(3,'c'); \
                 CREATE PUBLICATION pgx_backfill_resume_pub FOR TABLE pgx_backfill_resume_test;",
            )
            .await
            .expect("seed backfill test table");

        #[derive(Default)]
        struct CollectSink(std::sync::Mutex<Vec<String>>);
        #[async_trait::async_trait]
        impl WalSink for CollectSink {
            fn name(&self) -> &str {
                "collect"
            }
            async fn send_wal(
                &self,
                event_json: &str,
                _env: &std::collections::HashMap<String, String>,
            ) -> Result<()> {
                self.0.lock().unwrap().push(event_json.to_string());
                Ok(())
            }
        }

        let dir = std::env::temp_dir().join(format!("pgx-backfill-resume-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let state_path = dir.join("state.json");
        let mut state = BackfillState::default();
        state.tables.insert(
            "public.pgx_backfill_resume_test".into(),
            BackfillCursor {
                where_clause: Some("id >= 2".into()),
                key_columns: vec!["id".into()],
                last_key: Some(vec!["2".into()]),
                rows_done: 1,
                done: false,
            },
        );
        save_backfill_state(&state_path, &state).unwrap();

        let sink = Arc::new(CollectSink::default());
        let sink_dyn: Arc<dyn WalSink> = sink.clone();
        let config = ReplicateSessionConfig::default();
        let row_filter = RowFilter::new();
        let transforms = ColumnTransforms::default();
        let applier: Arc<tokio::sync::Mutex<Option<Box<dyn Applier>>>> =
            Arc::new(tokio::sync::Mutex::new(None));
        let specs =
            parse_backfill_specs(&["public.pgx_backfill_resume_test:id >= 2".to_string()]).unwrap();
        let delivery = SnapshotDelivery {
            config: &config,
            row_filter: &row_filter,
            transforms: &transforms,
            sink: &sink_dyn,
            applier: &applier,
            dlq: &None,
            retry: RetryPolicy::default(),
            metrics: &None,
        };
        let rows = copy_snapshot(
            &mut client,
            None,
            None,
            &["pgx_backfill_resume_pub".to_string()],
            Some(&specs),
            Some(&state_path),
            &delivery,
        )
        .await
        .expect("resumed backfill copy");
        assert_eq!(rows, 1, "only id=3 after cursor id=2");
        assert!(!state_path.exists(), "state removed on completion");
        std::fs::remove_dir_all(&dir).unwrap();
        client
            .batch_execute(
                "DROP PUBLICATION pgx_backfill_resume_pub; DROP TABLE pgx_backfill_resume_test;",
            )
            .await
            .expect("cleanup backfill test table");
    }
}
