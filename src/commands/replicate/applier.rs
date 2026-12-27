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

use super::metrics::{ApplierDivergence, Metrics};
use super::{OnConflict, PostgresArgs};
use crate::replication::event::{ColVal, Row, WalEvent};
use std::sync::Arc;

// ─────────────────────────────────────────────────────────────────────────────
// Pure SQL layer (D4.1): every WAL event maps to a statement or an explicit,
// verified skip. This layer is unit-tested directly; no I/O.
// ─────────────────────────────────────────────────────────────────────────────

pub(crate) type SchemaMap = HashMap<(String, String), (String, String)>;

/// Replica-identity key columns per (schema, table), learned from Relation
/// events. pgoutput sends an UPDATE old tuple only when the key changed
/// (or REPLICA IDENTITY FULL); with the key unchanged the new tuple's key
/// values ARE the old key values, so the applier can still address the
/// target row. Without this, every non-key UPDATE under the default
/// REPLICA IDENTITY DEFAULT was skipped and the target silently diverged.
pub(crate) type KeyColumns = HashMap<(String, String), Vec<String>>;

/// GENERATED ALWAYS AS IDENTITY columns per (source schema, table),
/// learned from the target catalog. An UPDATE may not SET such a column
/// to anything but DEFAULT, and its value can never change on the
/// source (the same restriction applies there), so the applier drops
/// it from the SET list; without this every UPDATE on an identity
/// table fails on the target and the slot redelivers forever. INSERTs
/// need no such list: OVERRIDING SYSTEM VALUE covers them.
pub(crate) type IdentityColumns = HashMap<(String, String), Vec<String>>;

/// Whether the target table carries a DEFERRABLE unique / primary-key /
/// exclusion constraint, per (source schema, table), learned from the
/// target catalog. PostgreSQL rejects `ON CONFLICT DO NOTHING` (no
/// arbiter) outright on such tables — "ON CONFLICT does not support
/// deferrable unique constraints/exclusion constraints as arbiters" —
/// so the default conflict clause wedged the stream on the first
/// INSERT. Those tables get a plain INSERT instead: redelivery of an
/// already-applied row then errors like `--on-conflict error`, which
/// is strictly better than never applying at all.
pub(crate) type DeferrableUniqueTables = HashMap<(String, String), bool>;

/// Generated columns (GENERATED ALWAYS AS (...) STORED, and virtual
/// generated columns on PostgreSQL 18+) per (source schema, table),
/// learned from the target catalog. The target rejects any explicit
/// value for such a column — INSERT naming it and UPDATE SETting it
/// both error — so when the source sends the column as a plain value
/// (plain source column mapped onto a generated target column, or a
/// publication with publish_generated_columns) every transaction
/// wedged the stream on redelivery. The applier drops the column and
/// lets the target compute it from its own expression. (When both
/// sides declare it generated, pgoutput and the snapshot copy already
/// omit it; this covers the asymmetric shape.)
pub(crate) type GeneratedColumns = HashMap<(String, String), Vec<String>>;

/// Columns present on the target table, per (source schema, table),
/// learned from the target catalog. A target table may carry a subset
/// of the source columns (native logical replication ignores publisher
/// columns missing on the subscriber); naming a missing column in
/// INSERT/UPDATE/DELETE made PostgreSQL reject every statement, so
/// the snapshot failed outright and the stream wedged on redelivery.
/// Source columns absent on the target are dropped from INSERT and
/// UPDATE SET, and from WHERE addressing only when the remaining
/// clauses still cover the full replica-identity key.
pub(crate) type TargetColumns = HashMap<(String, String), Vec<String>>;

/// Target-table shape the SQL generation depends on, learned from the
/// target catalog per source table (see `ensure_target_shape`) and
/// invalidated by a fresh Relation event.
#[derive(Debug, Default)]
pub(crate) struct TargetShape {
    pub(crate) identity: IdentityColumns,
    pub(crate) generated: GeneratedColumns,
    pub(crate) deferrable_unique: DeferrableUniqueTables,
    pub(crate) columns: TargetColumns,
}

impl TargetShape {
    fn identity_cols(&self, schema: &str, table: &str) -> &[String] {
        self.identity
            .get(&(schema.to_string(), table.to_string()))
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    fn generated_cols(&self, schema: &str, table: &str) -> &[String] {
        self.generated
            .get(&(schema.to_string(), table.to_string()))
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    fn has_deferrable_unique(&self, schema: &str, table: &str) -> bool {
        self.deferrable_unique
            .get(&(schema.to_string(), table.to_string()))
            .copied()
            .unwrap_or(false)
    }

    /// Whether this table's shape has been learned (identity map is
    /// the marker: all three maps are filled together).
    fn is_learned(&self, key: &(String, String)) -> bool {
        self.identity.contains_key(key)
    }

    /// Whether `col` exists on the target table. `true` when the shape
    /// has not been learned (missing table, or a path that never
    /// queries the catalog): generation then names the column and the
    /// target's own error surfaces, instead of silently dropping data.
    fn has_column(&self, schema: &str, table: &str, col: &str) -> bool {
        match self.columns.get(&(schema.to_string(), table.to_string())) {
            Some(cols) => cols.iter().any(|c| c == col),
            None => true,
        }
    }

    fn invalidate(&mut self, key: &(String, String)) {
        self.identity.remove(key);
        self.generated.remove(key);
        self.deferrable_unique.remove(key);
        self.columns.remove(key);
    }
}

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
/// One generated target statement plus what its row count proves.
/// `expect_row` is set only where affecting zero rows cannot be an
/// already-applied redelivery — an UPDATE addressed by the new tuple's
/// (unchanged) key values: redelivering it matches the same row again,
/// so zero rows means the row is missing on the target and it has
/// diverged. INSERT (ON CONFLICT DO NOTHING), DELETE (already deleted),
/// key-changing / REPLICA IDENTITY FULL UPDATE (old values no longer
/// match after apply), and TRUNCATE can all legitimately affect zero
/// rows on redelivery, so they never set it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ApplyStatement {
    pub(crate) sql: String,
    pub(crate) expect_row: bool,
    pub(crate) op: &'static str,
    pub(crate) schema: String,
    pub(crate) table: String,
}

impl ApplyStatement {
    fn new(sql: String, op: &'static str, schema: &str, table: &str) -> Self {
        Self {
            sql,
            expect_row: false,
            op,
            schema: schema.to_string(),
            table: table.to_string(),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Sql {
    Stmt(ApplyStatement),
    /// The event needs no target statement and nothing diverged: an
    /// UPDATE whose new tuple carries only identity / generated /
    /// unchanged-TOAST columns present on the target. The target row
    /// already holds the correct values (identity never changes,
    /// generated recomputes from its inputs, unchanged means the
    /// source did not modify the column), so this must not count as
    /// divergence or block DLQ replay the way a real skip does.
    NoOp {
        op: &'static str,
        reason: &'static str,
    },
    Skipped {
        op: &'static str,
        reason: &'static str,
    },
}

/// Map every event in a source WAL transaction to its target statement,
/// dropping skips. A skip is logged with the table context so it is visible,
/// not silent data loss. Returns the statements plus how many DML events
/// were skipped (boundary/relation no-ops excluded) so the caller can
/// count target divergence in metrics, not just logs.
pub(crate) fn gen_statements(
    events: &[WalEvent],
    schema_map: &SchemaMap,
    key_columns: &KeyColumns,
    shape: &TargetShape,
    on_conflict: OnConflict,
) -> (Vec<ApplyStatement>, usize) {
    let mut statements = Vec::new();
    let mut skipped = 0;
    for event in events {
        match gen_sql(event, schema_map, key_columns, shape, on_conflict) {
            Sql::Stmt(stmt) => statements.push(stmt),
            Sql::NoOp { op, reason } => {
                tracing::debug!(op, reason, "WAL event needs no target statement");
            }
            Sql::Skipped { op, reason } => {
                if op != "event" {
                    skipped += 1;
                }
                if let Some((schema, table)) = event.table_name() {
                    warn!(op, schema = %schema, table = %table, reason, "Skipping WAL event on target");
                } else {
                    warn!(op, reason, "Skipping WAL event on target");
                }
            }
        }
    }
    (statements, skipped)
}

pub(crate) fn gen_sql(
    event: &WalEvent,
    schema_map: &SchemaMap,
    key_columns: &KeyColumns,
    shape: &TargetShape,
    on_conflict: OnConflict,
) -> Sql {
    match event {
        WalEvent::Insert {
            schema, table, new, ..
        } => gen_insert(schema, table, new, schema_map, shape, on_conflict),
        WalEvent::Update {
            schema,
            table,
            old,
            new,
            ..
        } => gen_update(
            schema,
            table,
            old.as_ref(),
            new,
            schema_map,
            key_columns,
            shape,
        ),
        WalEvent::Delete {
            schema, table, old, ..
        } => gen_delete(schema, table, old, schema_map, key_columns, shape),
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
    shape: &TargetShape,
    on_conflict: OnConflict,
) -> Sql {
    let (tgt_schema, tgt_table) = map_table(schema, table, schema_map);

    // Generated target columns reject explicit values (see
    // GeneratedColumns); drop them and let the target compute them.
    let generated = shape.generated_cols(schema, table);
    let mut cols: Vec<&String> = new
        .iter()
        .filter(|(c, v)| {
            !matches!(v, ColVal::Unchanged)
                && !generated.contains(c)
                && shape.has_column(schema, table, c)
        })
        .map(|(c, _)| c)
        .collect();
    cols.sort();

    if cols.is_empty() {
        return Sql::Skipped {
            op: "insert",
            reason: "row has no sendable columns (all Unchanged, generated, or missing on target); set REPLICA IDENTITY FULL",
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
    // A deferrable unique/PK/exclusion constraint on the target makes
    // PostgreSQL reject the arbiter-less ON CONFLICT clause itself
    // (see DeferrableUniqueTables), so omit it for those tables.
    let has_deferrable_unique = shape.has_deferrable_unique(schema, table);
    let conflict = match on_conflict {
        OnConflict::DoNothing if !has_deferrable_unique => " ON CONFLICT DO NOTHING",
        _ => "",
    };
    // OVERRIDING SYSTEM VALUE: the WAL row carries the source's identity
    // value, and a target column declared GENERATED ALWAYS AS IDENTITY
    // rejects an explicit value without it — every INSERT then fails,
    // the slot redelivers forever, and the stream wedges on the first
    // row. The clause is a no-op on tables without an identity column.
    Sql::Stmt(ApplyStatement::new(
        format!(
            "INSERT INTO {}.{} ({}) OVERRIDING SYSTEM VALUE VALUES ({}){}",
            quote_ident(&tgt_schema),
            quote_ident(&tgt_table),
            col_names.join(", "),
            col_vals.join(", "),
            conflict,
        ),
        "insert",
        schema,
        table,
    ))
}

fn gen_update(
    schema: &str,
    table: &str,
    old: Option<&Row>,
    new: &Row,
    schema_map: &SchemaMap,
    key_columns: &KeyColumns,
    shape: &TargetShape,
) -> Sql {
    let (tgt_schema, tgt_table) = map_table(schema, table, schema_map);
    let qualified = format!("{}.{}", quote_ident(&tgt_schema), quote_ident(&tgt_table));

    // GENERATED ALWAYS AS IDENTITY columns cannot be SET (only
    // DEFAULT) and never change on the source; including one fails
    // every UPDATE on the target and wedges the stream.
    let identity = shape.identity_cols(schema, table);
    // Generated columns likewise cannot be SET (see GeneratedColumns);
    // they recompute from the columns that did change.
    let generated = shape.generated_cols(schema, table);
    let mut set_cols: Vec<&String> = new
        .iter()
        .filter(|(c, v)| {
            !matches!(v, ColVal::Unchanged)
                && !identity.contains(c)
                && !generated.contains(c)
                && shape.has_column(schema, table, c)
        })
        .map(|(c, _)| c)
        .collect();
    set_cols.sort();
    let set_clauses: Vec<String> = set_cols
        .iter()
        .map(|c| format!("{} = {}", quote_ident(c), colval_to_sql(&new[*c])))
        .collect();

    let mut expect_row = false;
    let mut where_clauses: Vec<String> = match old {
        Some(old_row) => match addressing_clauses(old_row, schema, table, key_columns, shape) {
            Some(clauses) => clauses,
            None => {
                return Sql::Skipped {
                    op: "update",
                    reason: "replica-identity key column missing on target table",
                }
            }
        },
        None => Vec::new(),
    };
    if where_clauses.is_empty() {
        // No old tuple: pgoutput omits it when the replica-identity key
        // did not change, so the new tuple's key values address the row.
        // A table with no key columns (no PK / REPLICA IDENTITY NOTHING)
        // stays unaddressable and is skipped below, as before.
        if let Some(keys) = key_columns.get(&(schema.to_string(), table.to_string())) {
            where_clauses = keys
                .iter()
                .filter_map(|c| new.get(c).and_then(|v| where_clause(c, v)))
                .collect();
            // Partial key (a key column missing/Unchanged in the new
            // tuple) must not address by a subset: that could update
            // rows the source transaction never touched.
            if where_clauses.len() != keys.len()
                || !keys.iter().all(|k| shape.has_column(schema, table, k))
            {
                where_clauses.clear();
            } else if !keys.is_empty() {
                // Addressed by the new tuple's unchanged key: a
                // redelivery matches the same row, so zero rows
                // affected proves the row is missing on the target.
                expect_row = true;
            }
        }
    }

    if set_clauses.is_empty() {
        // Nothing to SET. If every column is present on the target,
        // the exclusions are only identity / generated / unchanged
        // TOAST, whose target values are already correct — a no-op,
        // not divergence. A column missing on the target (subset
        // table) means source data has nowhere to land: keep that a
        // loud skip so it counts as divergence.
        if new.keys().all(|c| shape.has_column(schema, table, c)) {
            return Sql::NoOp {
                op: "update",
                reason: "new tuple has only identity, generated, or unchanged columns; target already correct",
            };
        }
        return Sql::Skipped {
            op: "update",
            reason: "new tuple has no sendable columns (all Unchanged, identity, generated, or missing on target)",
        };
    }

    if where_clauses.is_empty() {
        return Sql::Skipped {
            op: "update",
            reason: "old tuple has no usable WHERE columns; set REPLICA IDENTITY FULL",
        };
    }

    let mut stmt = ApplyStatement::new(
        format!(
            "UPDATE {} SET {} WHERE {}",
            qualified,
            set_clauses.join(", "),
            where_clauses.join(" AND "),
        ),
        "update",
        schema,
        table,
    );
    stmt.expect_row = expect_row;
    Sql::Stmt(stmt)
}

/// WHERE clauses addressing the target row from an old tuple. Clauses
/// naming columns missing on the target (subset target table) are
/// dropped only when the remaining clauses still cover the full
/// replica-identity key — otherwise the statement could match rows
/// the source transaction never touched, so `None` tells the caller
/// to skip loudly instead.
fn addressing_clauses(
    old: &Row,
    schema: &str,
    table: &str,
    key_columns: &KeyColumns,
    shape: &TargetShape,
) -> Option<Vec<String>> {
    let pairs: Vec<(&String, String)> = old
        .iter()
        .filter_map(|(c, v)| where_clause(c, v).map(|clause| (c, clause)))
        .collect();
    let kept: Vec<(&String, String)> = pairs
        .iter()
        .filter(|(c, _)| shape.has_column(schema, table, c))
        .cloned()
        .collect();
    if kept.len() != pairs.len() {
        let keys = key_columns.get(&(schema.to_string(), table.to_string()))?;
        if keys.is_empty() || !keys.iter().all(|k| kept.iter().any(|(c, _)| *c == k)) {
            return None;
        }
    }
    Some(kept.into_iter().map(|(_, clause)| clause).collect())
}

fn gen_delete(
    schema: &str,
    table: &str,
    old: &Row,
    schema_map: &SchemaMap,
    key_columns: &KeyColumns,
    shape: &TargetShape,
) -> Sql {
    let (tgt_schema, tgt_table) = map_table(schema, table, schema_map);
    let qualified = format!("{}.{}", quote_ident(&tgt_schema), quote_ident(&tgt_table));

    let Some(where_clauses) = addressing_clauses(old, schema, table, key_columns, shape) else {
        return Sql::Skipped {
            op: "delete",
            reason: "replica-identity key column missing on target table",
        };
    };

    if where_clauses.is_empty() {
        return Sql::Skipped {
            op: "delete",
            reason: "old tuple has no usable WHERE columns; set REPLICA IDENTITY FULL",
        };
    }

    Sql::Stmt(ApplyStatement::new(
        format!(
            "DELETE FROM {} WHERE {}",
            qualified,
            where_clauses.join(" AND ")
        ),
        "delete",
        schema,
        table,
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
    Sql::Stmt(ApplyStatement::new(sql, "truncate", "", &tables.join(",")))
}

fn quote_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

/// SQL string literal for a column value. `E''` form with backslash and
/// quote escaping is independent of the target session's
/// `standard_conforming_strings`: with it off (legacy target database or
/// role setting), a plain literal reinterprets backslash escapes, so a
/// bytea value (`\xdeadbeef`) failed bytea input and wedged the stream
/// on redelivery, and text like `C:\temp` silently landed with a tab.
/// Same form as the snapshot resume cursor's literal.
fn quote_literal(s: &str) -> String {
    format!("E'{}'", s.replace('\\', "\\\\").replace('\'', "''"))
}

/// One WHERE equality for addressing a target row. NULL must be
/// `IS NULL`: `col = NULL` is never true, so a REPLICA IDENTITY FULL
/// old tuple containing a NULL column (or a nullable replica-identity
/// index key) addressed zero rows and the target silently diverged.
/// Unchanged (unchanged TOAST) cannot address anything: `None`.
fn where_clause(col: &str, val: &ColVal) -> Option<String> {
    match val {
        ColVal::Text(v) => Some(format!("{} = {}", quote_ident(col), quote_literal(v))),
        ColVal::Null => Some(format!("{} IS NULL", quote_ident(col))),
        ColVal::Unchanged => None,
    }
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
    async fn with_txn(&mut self, statements: &[ApplyStatement]) -> Result<()>;
}

/// Apply one source WAL transaction's events to the target in a single target
/// transaction. Skipped statements are never executed. When every statement is
/// skipped the target is not touched at all. (Production goes through
/// `PostgresApplier::with_txn_retry`; this seam is exercised by tests.)
#[cfg(test)]
pub(crate) async fn apply<E: StatementExecutor + ?Sized>(
    events: &[WalEvent],
    schema_map: &SchemaMap,
    key_columns: &KeyColumns,
    shape: &TargetShape,
    on_conflict: OnConflict,
    executor: &mut E,
) -> Result<()> {
    let (statements, _skipped) =
        gen_statements(events, schema_map, key_columns, shape, on_conflict);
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
    key_columns: &KeyColumns,
    shape: &TargetShape,
    on_conflict: OnConflict,
) -> Result<Option<ApplyStatement>> {
    match gen_sql(event, schema_map, key_columns, shape, on_conflict) {
        Sql::Stmt(stmt) => Ok(Some(stmt)),
        Sql::NoOp { .. } => Ok(None),
        Sql::Skipped { op: "event", .. } => Ok(None),
        Sql::Skipped { op, reason } => {
            anyhow::bail!("cannot apply {op} event to target: {reason}")
        }
    }
}

struct PgExecutor<'a> {
    client: &'a mut tokio_postgres::Client,
    timeout: Duration,
    metrics: Option<&'a Metrics>,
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
    async fn with_txn(&mut self, statements: &[ApplyStatement]) -> Result<()> {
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
            // SET CONSTRAINTS ALL DEFERRED: the source transaction may
            // legally insert a child row before its parent (or delete a
            // parent before its children) under a deferrable FK; the
            // WAL order is replayed verbatim, so an initially-immediate
            // deferrable FK on the target would reject the first
            // statement and wedge the stream on redelivery. Deferring
            // checks to the target COMMIT restores the source
            // transaction's semantics; non-deferrable constraints are
            // unaffected.
            // Canonical value settings: literals carry the source's
            // canonical text form (see CANONICAL_VALUE_SETTINGS); parse
            // them under the same settings, not the target database's
            // defaults, or an ambiguous date/interval silently lands as
            // a different value.
            txn.batch_execute(&format!(
                "SET LOCAL lock_timeout = {ms}; SET LOCAL statement_timeout = {ms}; \
                 SET CONSTRAINTS ALL DEFERRED; {}",
                crate::replication::canonical_value_settings_sql(true)
            ))
            .await
            .context("Failed to set apply timeouts on target")
        })
        .await?;
        for stmt in statements {
            let sql = &stmt.sql;
            let affected = bounded(deadline, "an apply statement", async {
                txn.execute(sql.as_str(), &[])
                    .await
                    .with_context(|| format!("Failed to execute on target: {sql:.200}"))
            })
            .await?;
            if affected == 0 && stmt.expect_row {
                // Not an error: failing the transaction would wedge the
                // stream on a row only a re-sync can restore. But acking
                // silently is how the target diverged unnoticed before,
                // so name it loudly for the operator to re-sync/backfill.
                if let Some(m) = self.metrics {
                    m.inc_applier_divergence(ApplierDivergence::ZeroRowUpdate);
                }
                warn!(
                    op = stmt.op,
                    schema = %stmt.schema,
                    table = %stmt.table,
                    "target UPDATE affected 0 rows; row is missing on target (diverged — re-sync or backfill this table)"
                );
            }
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
    key_columns: KeyColumns,
    shape: TargetShape,
    on_conflict: OnConflict,
    metrics: Option<Arc<Metrics>>,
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
            key_columns: KeyColumns::new(),
            shape: TargetShape::default(),
            on_conflict: args.on_conflict.unwrap_or_default(),
            metrics: None,
        })
    }

    /// Attach the ops metrics so target divergence (skipped events,
    /// zero-row UPDATEs) is countable/alertable, not only a WARN line.
    /// DLQ replay leaves this unset: it has no metrics endpoint.
    pub(crate) fn set_metrics(&mut self, metrics: Option<Arc<Metrics>>) {
        self.metrics = metrics;
    }

    pub(crate) fn handle_begin(&mut self) {
        self.buffer.clear();
    }

    /// Buffer a forwarded DML / TRUNCATE event for the current source
    /// transaction. SQL is generated later, in `apply`, at the commit boundary.
    pub(crate) async fn handle_event(&mut self, event: &WalEvent) -> Result<()> {
        match event {
            WalEvent::Relation {
                schema,
                table,
                columns,
                ..
            } => {
                // Learn the replica-identity key columns so UPDATEs
                // without an old tuple (key unchanged) can still be
                // addressed on the target; see KeyColumns.
                let keys: Vec<String> = columns
                    .iter()
                    .filter(|c| c.is_key)
                    .map(|c| c.name.clone())
                    .collect();
                self.key_columns
                    .insert((schema.clone(), table.clone()), keys);
                // A fresh Relation means the schema may have changed;
                // re-learn the target shape on next use.
                self.shape.invalidate(&(schema.clone(), table.clone()));
            }
            WalEvent::Begin { .. } | WalEvent::Commit { .. } | WalEvent::Keepalive { .. } => {}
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
        if let WalEvent::Relation {
            schema,
            table,
            columns,
            ..
        } = event
        {
            // A replayed relation record teaches the key columns for the
            // DML records that follow it, same as the streaming path.
            let keys: Vec<String> = columns
                .iter()
                .filter(|c| c.is_key)
                .map(|c| c.name.clone())
                .collect();
            self.key_columns
                .insert((schema.clone(), table.clone()), keys);
            self.shape.invalidate(&(schema.clone(), table.clone()));
            return Ok(());
        }
        self.ensure_target_shape(std::slice::from_ref(event))
            .await?;
        let Some(stmt) = statement_for(
            event,
            &self.schema_map,
            &self.key_columns,
            &self.shape,
            self.on_conflict,
        )?
        else {
            return Ok(());
        };
        match self.with_txn_retry(std::slice::from_ref(&stmt)).await {
            Ok(()) => Ok(()),
            Err(e) if !is_connection_error(&e) => {
                // Same target-DDL-drift refresh as the streaming path
                // (see handle_commit): a long replay can outlive a
                // target schema change. Retry once only when the
                // refreshed shape changes the SQL.
                self.refresh_target_shape(std::slice::from_ref(event))
                    .await?;
                match statement_for(
                    event,
                    &self.schema_map,
                    &self.key_columns,
                    &self.shape,
                    self.on_conflict,
                )? {
                    Some(retry) if retry.sql != stmt.sql => {
                        warn!(
                            error = %e,
                            "target apply failed; refreshed target shape changed the SQL \
                             (target DDL drift?) — retrying event once"
                        );
                        self.with_txn_retry(&[retry]).await
                    }
                    _ => Err(e),
                }
            }
            Err(e) => Err(e),
        }
    }

    /// Run one target transaction; if the target connection turns out to
    /// be dead, reconnect once and retry the whole transaction once.
    /// Retrying is safe under the same terms as source redelivery: the
    /// failed transaction either never committed (dead connection rolls
    /// back server-side) or committed with its response lost, in which
    /// case INSERTs no-op via ON CONFLICT DO NOTHING (default) and
    /// UPDATE/DELETE re-apply harmlessly. SQL errors are not retried.
    async fn with_txn_retry(&mut self, statements: &[ApplyStatement]) -> Result<()> {
        let result = PgExecutor {
            client: &mut self.client,
            timeout: self.timeout,
            metrics: self.metrics.as_deref(),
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
                    metrics: self.metrics.as_deref(),
                }
                .with_txn(statements)
                .await
            }
            other => other,
        }
    }

    /// Learn target-table shape the SQL generation depends on, for
    /// every table an INSERT, UPDATE, or DELETE in `events` touches,
    /// from the target catalog (mapped names), caching per source
    /// table until a fresh Relation event invalidates it: GENERATED
    /// ALWAYS AS IDENTITY columns (excluded from UPDATE SET),
    /// generated columns (excluded from INSERT and UPDATE SET),
    /// whether a deferrable unique/PK/exclusion constraint forbids
    /// the arbiter-less ON CONFLICT clause on INSERT, and the full
    /// target column set (source columns missing on a subset target
    /// are dropped, with a warning naming them once per learn). A
    /// table missing on the target is not cached: the apply itself
    /// fails with the real error, and creating the table later must
    /// not leave a stale verdict behind.
    async fn ensure_target_shape(&mut self, events: &[WalEvent]) -> Result<()> {
        let mut tables: Vec<(String, String)> = Vec::new();
        for event in events {
            let key = match event {
                WalEvent::Insert { schema, table, .. }
                | WalEvent::Update { schema, table, .. }
                | WalEvent::Delete { schema, table, .. } => (schema.clone(), table.clone()),
                _ => continue,
            };
            if !self.shape.is_learned(&key) && !tables.contains(&key) {
                tables.push(key);
            }
        }
        for (schema, table) in tables {
            let (tgt_schema, tgt_table) = map_table(&schema, &table, &self.schema_map);
            let deadline = client_deadline(self.timeout);
            let rows = bounded(deadline, "target shape lookup", async {
                self.client
                    .query(
                        "SELECT a.attname, a.attidentity = 'a', a.attgenerated <> '', \
                           EXISTS ( \
                             SELECT 1 FROM pg_constraint c \
                             WHERE c.conrelid = t.oid AND c.condeferrable \
                               AND c.contype IN ('p', 'u', 'x')) \
                         FROM (SELECT to_regclass(format('%I.%I', $1::text, $2::text)) AS oid) t \
                         LEFT JOIN pg_attribute a ON a.attrelid = t.oid \
                           AND a.attnum > 0 AND NOT a.attisdropped \
                         WHERE t.oid IS NOT NULL",
                        &[&tgt_schema, &tgt_table],
                    )
                    .await
                    .context("Failed to read target table shape")
            })
            .await?;
            if rows.is_empty() {
                continue;
            }
            let pick = |col: usize| -> Vec<String> {
                rows.iter()
                    .filter(|row| row.get::<_, Option<bool>>(col) == Some(true))
                    .filter_map(|row| row.get::<_, Option<String>>(0))
                    .collect()
            };
            let deferrable_unique = rows[0].get::<_, bool>(3);
            let columns: Vec<String> = rows
                .iter()
                .filter_map(|row| row.get::<_, Option<String>>(0))
                .collect();
            // Name subset-target drops once per learn, not per event:
            // silently discarding a column the operator expected to
            // land (typo'd schema-map, forgotten target DDL) is how
            // targets diverge unnoticed.
            let mut dropped: Vec<&str> = Vec::new();
            for event in events {
                let rows_of = match event {
                    WalEvent::Insert {
                        schema: s,
                        table: t,
                        new,
                        ..
                    } if *s == schema && *t == table => vec![new],
                    WalEvent::Update {
                        schema: s,
                        table: t,
                        old,
                        new,
                        ..
                    } if *s == schema && *t == table => {
                        let mut v = vec![new];
                        if let Some(old) = old {
                            v.push(old);
                        }
                        v
                    }
                    WalEvent::Delete {
                        schema: s,
                        table: t,
                        old,
                        ..
                    } if *s == schema && *t == table => vec![old],
                    _ => continue,
                };
                for row in rows_of {
                    for col in row.keys() {
                        if !columns.contains(col) && !dropped.contains(&col.as_str()) {
                            dropped.push(col.as_str());
                        }
                    }
                }
            }
            if !dropped.is_empty() {
                warn!(
                    schema = %schema,
                    table = %table,
                    target_schema = %tgt_schema,
                    target_table = %tgt_table,
                    dropped_columns = ?dropped,
                    "source columns missing on target table; their values are not replicated (subset target)"
                );
            }
            self.shape
                .identity
                .insert((schema.clone(), table.clone()), pick(1));
            self.shape
                .generated
                .insert((schema.clone(), table.clone()), pick(2));
            self.shape
                .columns
                .insert((schema.clone(), table.clone()), columns);
            self.shape
                .deferrable_unique
                .insert((schema, table), deferrable_unique);
        }
        Ok(())
    }

    /// Forget the cached target shape for every table `events` touches
    /// and re-learn it from the target catalog.
    async fn refresh_target_shape(&mut self, events: &[WalEvent]) -> Result<()> {
        for event in events {
            if let WalEvent::Insert { schema, table, .. }
            | WalEvent::Update { schema, table, .. }
            | WalEvent::Delete { schema, table, .. } = event
            {
                self.shape.invalidate(&(schema.clone(), table.clone()));
            }
        }
        self.ensure_target_shape(events).await
    }

    /// Apply the buffered source transaction to the target as one transaction.
    pub(crate) async fn handle_commit(&mut self) -> Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        let events = std::mem::take(&mut self.buffer);
        self.ensure_target_shape(&events).await?;
        let (statements, mut skipped) = gen_statements(
            &events,
            &self.schema_map,
            &self.key_columns,
            &self.shape,
            self.on_conflict,
        );
        if statements.is_empty() {
            self.count_skipped(skipped);
            return Ok(());
        }
        let result = match self.with_txn_retry(&statements).await {
            Ok(()) => Ok(()),
            Err(e) if !is_connection_error(&e) => {
                // Target-side DDL drift (a column dropped/added, a
                // column made generated/identity, a deferrable unique
                // added) leaves the cached shape stale: the generated
                // SQL names columns the target no longer has, or omits
                // clauses it now needs. Native logical replication
                // invalidates its relcache on subscriber DDL; the
                // equivalent here is to re-learn the shape and retry
                // once in-process, instead of failing the transaction
                // into a full source-session reconnect + redelivery
                // (which also burns --max-reconnect-attempts budget).
                // Only retry when the refreshed shape actually changes
                // the SQL — an identical regeneration is a genuine SQL
                // error and must surface as-is.
                self.refresh_target_shape(&events).await?;
                let (retry, retry_skipped) = gen_statements(
                    &events,
                    &self.schema_map,
                    &self.key_columns,
                    &self.shape,
                    self.on_conflict,
                );
                if same_sql(&statements, &retry) {
                    Err(e)
                } else {
                    warn!(
                        error = %e,
                        "target apply failed; refreshed target shape changed the SQL \
                         (target DDL drift?) — retrying transaction once"
                    );
                    skipped = retry_skipped;
                    if retry.is_empty() {
                        Ok(())
                    } else {
                        self.with_txn_retry(&retry).await
                    }
                }
            }
            Err(e) => Err(e),
        };
        // Count skipped events only for the generation that landed:
        // counting before a failed apply double-counts on redelivery.
        if result.is_ok() {
            self.count_skipped(skipped);
        }
        result.map(|()| tracing::debug!(applied = events.len(), "Applied transaction to target"))
    }

    fn count_skipped(&self, skipped: usize) {
        if let Some(m) = &self.metrics {
            for _ in 0..skipped {
                m.inc_applier_divergence(ApplierDivergence::SkippedEvent);
            }
        }
    }
}

/// Whether two generated statement lists carry identical SQL (the
/// shape-refresh retry gate in `handle_commit`).
fn same_sql(a: &[ApplyStatement], b: &[ApplyStatement]) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(x, y)| x.sql == y.sql)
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
        let Sql::Stmt(stmt) = gen_sql(
            &event,
            &empty_map(),
            &KeyColumns::new(),
            &TargetShape::default(),
            OnConflict::DoNothing,
        ) else {
            panic!("expected Stmt");
        };
        let sql = &stmt.sql;
        assert!(sql.starts_with("INSERT INTO \"public\".\"orders\""));
        assert!(sql.contains("(\"amount\", \"status\")"));
        assert!(sql.contains("(E'100', E'O''Brien')"), "sql: {sql}");
    }

    #[test]
    fn insert_omits_on_conflict_for_deferrable_unique_target() {
        // PostgreSQL rejects arbiter-less ON CONFLICT DO NOTHING on a
        // table with a deferrable unique/PK/exclusion constraint, so
        // the default clause wedged the stream on the first INSERT.
        let event = insert("public", "orders", row(&[("id", "42")]));
        let mut shape = TargetShape::default();
        shape
            .deferrable_unique
            .insert(("public".to_string(), "orders".to_string()), true);
        let Sql::Stmt(stmt) = gen_sql(
            &event,
            &empty_map(),
            &KeyColumns::new(),
            &shape,
            OnConflict::DoNothing,
        ) else {
            panic!("expected Stmt")
        };
        assert!(!stmt.sql.contains("ON CONFLICT"), "sql: {}", stmt.sql);
    }

    #[test]
    fn subset_target_drops_missing_columns() {
        // Target carries a subset of the source columns (native
        // logical replication ignores publisher columns missing on
        // the subscriber). Naming the missing column rejected every
        // statement: the snapshot failed outright and the stream
        // wedged on redelivery. INSERT/UPDATE SET drop it; WHERE
        // addressing drops it only while the key stays covered.
        let mut shape = TargetShape::default();
        shape.columns.insert(
            ("public".to_string(), "orders".to_string()),
            vec!["id".to_string(), "name".to_string()],
        );
        let mut keys = KeyColumns::new();
        keys.insert(
            ("public".to_string(), "orders".to_string()),
            vec!["id".to_string()],
        );

        let event = insert(
            "public",
            "orders",
            row(&[("id", "1"), ("name", "a"), ("secret", "s1")]),
        );
        let Sql::Stmt(stmt) = gen_sql(&event, &empty_map(), &keys, &shape, OnConflict::DoNothing)
        else {
            panic!("expected Stmt");
        };
        assert_eq!(
            stmt.sql,
            "INSERT INTO \"public\".\"orders\" (\"id\", \"name\") OVERRIDING SYSTEM VALUE VALUES (E'1', E'a') ON CONFLICT DO NOTHING"
        );

        // REPLICA IDENTITY FULL old tuple names the missing column;
        // the key clause remains, so addressing stays exact.
        let event = update(
            "public",
            "orders",
            Some(row(&[("id", "1"), ("name", "a"), ("secret", "s1")])),
            row(&[("id", "1"), ("name", "b"), ("secret", "s2")]),
        );
        let Sql::Stmt(stmt) = gen_sql(&event, &empty_map(), &keys, &shape, OnConflict::DoNothing)
        else {
            panic!("expected Stmt");
        };
        assert_eq!(
            stmt.sql,
            "UPDATE \"public\".\"orders\" SET \"id\" = E'1', \"name\" = E'b' WHERE \"id\" = E'1' AND \"name\" = E'a'"
        );

        let event = delete(
            "public",
            "orders",
            row(&[("id", "1"), ("name", "b"), ("secret", "s2")]),
        );
        let Sql::Stmt(stmt) = gen_sql(&event, &empty_map(), &keys, &shape, OnConflict::DoNothing)
        else {
            panic!("expected Stmt");
        };
        assert_eq!(
            stmt.sql,
            "DELETE FROM \"public\".\"orders\" WHERE \"id\" = E'1' AND \"name\" = E'b'"
        );
    }

    #[test]
    fn subset_target_missing_key_column_skips_loudly() {
        // The replica-identity key itself is missing on the target:
        // addressing by the remaining columns could match rows the
        // source never touched, so UPDATE/DELETE skip (counted as
        // divergence) instead of guessing.
        let mut shape = TargetShape::default();
        shape.columns.insert(
            ("public".to_string(), "orders".to_string()),
            vec!["name".to_string()],
        );
        let mut keys = KeyColumns::new();
        keys.insert(
            ("public".to_string(), "orders".to_string()),
            vec!["id".to_string()],
        );

        let event = delete("public", "orders", row(&[("id", "1"), ("name", "a")]));
        assert_eq!(
            gen_sql(&event, &empty_map(), &keys, &shape, OnConflict::DoNothing),
            Sql::Skipped {
                op: "delete",
                reason: "replica-identity key column missing on target table",
            }
        );

        let event = update(
            "public",
            "orders",
            Some(row(&[("id", "1"), ("name", "a")])),
            row(&[("id", "1"), ("name", "b")]),
        );
        assert_eq!(
            gen_sql(&event, &empty_map(), &keys, &shape, OnConflict::DoNothing),
            Sql::Skipped {
                op: "update",
                reason: "replica-identity key column missing on target table",
            }
        );
    }

    #[test]
    fn insert_skips_when_all_columns_unchanged() {
        let event = insert("public", "orders", row_unchanged(&[("a", "1")]));
        assert_eq!(
            gen_sql(
                &event,
                &empty_map(),
                &KeyColumns::new(),
                &TargetShape::default(),
                OnConflict::DoNothing
            ),
            Sql::Skipped {
                op: "insert",
                reason: "row has no sendable columns (all Unchanged, generated, or missing on target); set REPLICA IDENTITY FULL",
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
        let Sql::Stmt(stmt) = gen_sql(
            &event,
            &empty_map(),
            &KeyColumns::new(),
            &TargetShape::default(),
            OnConflict::DoNothing,
        ) else {
            panic!("expected Stmt")
        };
        assert_eq!(
            stmt.sql,
            "UPDATE \"public\".\"orders\" SET \"status\" = E'active' WHERE \"id\" = E'42'"
        );
        // Old-tuple addressing: zero rows can be an already-applied
        // redelivery, so it must not be reported as divergence.
        assert!(!stmt.expect_row);
    }

    #[test]
    fn update_excludes_identity_columns_from_set() {
        // GENERATED ALWAYS AS IDENTITY: SET "id" = E'42' is rejected by
        // the target ("can only be updated to DEFAULT") and wedges the
        // stream; the value never changes on the source either.
        let event = update(
            "public",
            "orders",
            None,
            row(&[("id", "42"), ("status", "active")]),
        );
        let mut keys = KeyColumns::new();
        keys.insert(
            ("public".to_string(), "orders".to_string()),
            vec!["id".to_string()],
        );
        let mut shape = TargetShape::default();
        shape.identity.insert(
            ("public".to_string(), "orders".to_string()),
            vec!["id".to_string()],
        );
        let Sql::Stmt(stmt) = gen_sql(&event, &empty_map(), &keys, &shape, OnConflict::DoNothing)
        else {
            panic!("expected Stmt");
        };
        assert_eq!(
            stmt.sql,
            "UPDATE \"public\".\"orders\" SET \"status\" = E'active' WHERE \"id\" = E'42'"
        );
    }

    #[test]
    fn insert_and_update_exclude_generated_target_columns() {
        // A generated target column rejects explicit values in both
        // INSERT and UPDATE SET; when the source sends it as a plain
        // value the stream wedged on redelivery. It is dropped and
        // the target computes it; WHERE addressing may still use it.
        let mut shape = TargetShape::default();
        shape.generated.insert(
            ("public".to_string(), "orders".to_string()),
            vec!["total".to_string()],
        );
        let event = insert(
            "public",
            "orders",
            row(&[("id", "1"), ("amount", "10"), ("total", "999")]),
        );
        let Sql::Stmt(stmt) = gen_sql(
            &event,
            &empty_map(),
            &KeyColumns::new(),
            &shape,
            OnConflict::DoNothing,
        ) else {
            panic!("expected Stmt");
        };
        assert_eq!(
            stmt.sql,
            "INSERT INTO \"public\".\"orders\" (\"amount\", \"id\") OVERRIDING SYSTEM VALUE \
             VALUES (E'10', E'1') ON CONFLICT DO NOTHING"
        );

        let event = update(
            "public",
            "orders",
            Some(row(&[("id", "1"), ("total", "20")])),
            row(&[("id", "1"), ("amount", "11"), ("total", "22")]),
        );
        let Sql::Stmt(stmt) = gen_sql(
            &event,
            &empty_map(),
            &KeyColumns::new(),
            &shape,
            OnConflict::DoNothing,
        ) else {
            panic!("expected Stmt");
        };
        assert_eq!(
            stmt.sql,
            "UPDATE \"public\".\"orders\" SET \"amount\" = E'11', \"id\" = E'1' \
             WHERE \"id\" = E'1' AND \"total\" = E'20'"
        );
    }

    #[test]
    fn update_skips_without_old_tuple() {
        let event = update("public", "orders", None, row(&[("status", "active")]));
        assert!(matches!(
            gen_sql(
                &event,
                &empty_map(),
                &KeyColumns::new(),
                &TargetShape::default(),
                OnConflict::DoNothing
            ),
            Sql::Skipped { op: "update", .. }
        ));
    }

    #[test]
    fn update_all_unchanged_is_noop_not_divergence() {
        let event = update(
            "public",
            "orders",
            Some(row(&[("id", "42")])),
            row_unchanged(&[("status", "active")]),
        );
        assert!(matches!(
            gen_sql(
                &event,
                &empty_map(),
                &KeyColumns::new(),
                &TargetShape::default(),
                OnConflict::DoNothing
            ),
            Sql::NoOp { op: "update", .. }
        ));
        // And it must not count toward the divergence metric.
        let (stmts, skipped) = gen_statements(
            std::slice::from_ref(&event),
            &empty_map(),
            &KeyColumns::new(),
            &TargetShape::default(),
            OnConflict::DoNothing,
        );
        assert!(stmts.is_empty());
        assert_eq!(skipped, 0);
    }

    #[test]
    fn update_set_empty_with_missing_target_column_still_skips() {
        // Subset target: the only new-tuple column has nowhere to
        // land, so this is real divergence, not a no-op.
        let mut shape = TargetShape::default();
        shape.columns.insert(
            ("public".to_string(), "orders".to_string()),
            vec!["id".to_string()],
        );
        let event = update(
            "public",
            "orders",
            Some(row(&[("id", "42")])),
            row(&[("secret", "x")]),
        );
        let (stmts, skipped) = gen_statements(
            std::slice::from_ref(&event),
            &empty_map(),
            &KeyColumns::new(),
            &shape,
            OnConflict::DoNothing,
        );
        assert!(stmts.is_empty());
        assert_eq!(skipped, 1);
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
            gen_sql(
                &event,
                &empty_map(),
                &KeyColumns::new(),
                &TargetShape::default(),
                OnConflict::DoNothing
            ),
            Sql::Skipped { op: "update", .. }
        ));
    }

    #[test]
    fn update_without_old_tuple_uses_learned_key_columns() {
        // pgoutput omits the old tuple when the replica-identity key did
        // not change (the common REPLICA IDENTITY DEFAULT case): the new
        // tuple's key values address the target row. Regression: these
        // updates were all skipped and the target silently diverged.
        let event = update(
            "public",
            "orders",
            None,
            row(&[("id", "42"), ("status", "shipped")]),
        );
        let mut keys = KeyColumns::new();
        keys.insert(
            ("public".to_string(), "orders".to_string()),
            vec!["id".to_string()],
        );
        let Sql::Stmt(stmt) = gen_sql(
            &event,
            &empty_map(),
            &keys,
            &TargetShape::default(),
            OnConflict::DoNothing,
        ) else {
            panic!("expected Stmt")
        };
        assert_eq!(stmt.sql, "UPDATE \"public\".\"orders\" SET \"id\" = E'42', \"status\" = E'shipped' WHERE \"id\" = E'42'");
        // Addressed by the unchanged key: zero rows on the target
        // proves the row is missing there (redelivery would match).
        assert!(stmt.expect_row);
        // Without learned keys the same event stays unaddressable.
        assert!(matches!(
            gen_sql(
                &event,
                &empty_map(),
                &KeyColumns::new(),
                &TargetShape::default(),
                OnConflict::DoNothing
            ),
            Sql::Skipped { op: "update", .. }
        ));
    }

    #[test]
    fn update_without_old_tuple_never_addresses_by_partial_key() {
        // Composite key with one column Unchanged in the new tuple:
        // addressing by the remaining column could update rows the
        // source transaction never touched, so it must skip.
        let mut new = row(&[("tenant", "7"), ("status", "shipped")]);
        new.insert("id".to_string(), ColVal::Unchanged);
        let event = update("public", "orders", None, new);
        let mut keys = KeyColumns::new();
        keys.insert(
            ("public".to_string(), "orders".to_string()),
            vec!["tenant".to_string(), "id".to_string()],
        );
        assert!(matches!(
            gen_sql(
                &event,
                &empty_map(),
                &keys,
                &TargetShape::default(),
                OnConflict::DoNothing
            ),
            Sql::Skipped { op: "update", .. }
        ));
    }

    #[test]
    fn delete_sql() {
        let event = delete("public", "orders", row(&[("id", "42")]));
        assert_eq!(
            gen_sql(
                &event,
                &empty_map(),
                &KeyColumns::new(),
                &TargetShape::default(),
                OnConflict::DoNothing
            ),
            Sql::Stmt(ApplyStatement::new(
                "DELETE FROM \"public\".\"orders\" WHERE \"id\" = E'42'".to_string(),
                "delete",
                "public",
                "orders",
            ))
        );
    }

    #[test]
    fn null_old_tuple_columns_use_is_null_in_where() {
        // REPLICA IDENTITY FULL sends every column in the old tuple,
        // NULLs included. `col = NULL` is never true in SQL, so an
        // UPDATE/DELETE addressed that way affected zero rows and the
        // target silently diverged. NULL must become IS NULL.
        let mut old = row(&[("id", "42")]);
        old.insert("note".to_string(), ColVal::Null);
        let event = update(
            "public",
            "orders",
            Some(old.clone()),
            row(&[("id", "42"), ("note", "x"), ("status", "shipped")]),
        );
        let Sql::Stmt(stmt) = gen_sql(
            &event,
            &empty_map(),
            &KeyColumns::new(),
            &TargetShape::default(),
            OnConflict::DoNothing,
        ) else {
            panic!("expected Stmt")
        };
        assert!(stmt.sql.contains("\"note\" IS NULL"), "sql: {}", stmt.sql);
        assert!(!stmt.sql.contains("= NULL"), "sql: {}", stmt.sql);

        let event = delete("public", "orders", old);
        let Sql::Stmt(stmt) = gen_sql(
            &event,
            &empty_map(),
            &KeyColumns::new(),
            &TargetShape::default(),
            OnConflict::DoNothing,
        ) else {
            panic!("expected Stmt")
        };
        assert!(stmt.sql.contains("\"note\" IS NULL"), "sql: {}", stmt.sql);
        assert!(!stmt.sql.contains("= NULL"), "sql: {}", stmt.sql);
    }

    #[test]
    fn literals_escape_backslashes_for_scs_off_targets() {
        // With standard_conforming_strings=off on the target, a plain
        // literal reinterprets backslash escapes: bytea text output
        // (`\xdeadbeef`) failed bytea input and wedged the stream, and
        // `C:\temp` landed with a tab. E'' literals parse identically
        // either way.
        assert_eq!(quote_literal(r"\xdeadbeef"), r"E'\\xdeadbeef'");
        assert_eq!(quote_literal(r"C:\temp"), r"E'C:\\temp'");
        assert_eq!(quote_literal(r"a\';b"), r"E'a\\'';b'");
        assert_eq!(quote_literal("plain"), "E'plain'");
    }

    #[test]
    fn delete_skips_when_old_has_no_where_columns() {
        let event = delete("public", "orders", row_unchanged(&[("id", "1")]));
        assert!(matches!(
            gen_sql(
                &event,
                &empty_map(),
                &KeyColumns::new(),
                &TargetShape::default(),
                OnConflict::DoNothing
            ),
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
            gen_sql(
                &event,
                &empty_map(),
                &KeyColumns::new(),
                &TargetShape::default(),
                OnConflict::DoNothing
            ),
            Sql::Stmt(ApplyStatement::new(
                "TRUNCATE \"public\".\"orders\", \"public\".\"inventory\" RESTART IDENTITY CASCADE"
                    .to_string(),
                "truncate",
                "",
                "public.orders,public.inventory",
            ))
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
                    gen_sql(
                        &event,
                        &empty_map(),
                        &KeyColumns::new(),
                        &TargetShape::default(),
                        OnConflict::DoNothing
                    ),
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
        let Sql::Stmt(stmt) = gen_sql(
            &event,
            &m,
            &KeyColumns::new(),
            &TargetShape::default(),
            OnConflict::DoNothing,
        ) else {
            panic!("expected Stmt");
        };
        let sql = &stmt.sql;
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
            gen_sql(
                &begin,
                &empty_map(),
                &KeyColumns::new(),
                &TargetShape::default(),
                OnConflict::DoNothing
            ),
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
        let (stmts, skipped) = gen_statements(
            &events,
            &empty_map(),
            &KeyColumns::new(),
            &TargetShape::default(),
            OnConflict::DoNothing,
        );
        assert_eq!(skipped, 2);
        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].sql.starts_with("INSERT INTO"));
    }

    // ── apply / transaction boundaries (D4.2, D4.3) ─────────────────────────

    struct FakeExecutor {
        txns: Vec<Vec<String>>,
    }

    #[async_trait]
    impl StatementExecutor for FakeExecutor {
        async fn with_txn(&mut self, statements: &[ApplyStatement]) -> Result<()> {
            self.txns
                .push(statements.iter().map(|s| s.sql.clone()).collect());
            Ok(())
        }
    }

    struct DeadExecutor;

    #[async_trait]
    impl StatementExecutor for DeadExecutor {
        async fn with_txn(&mut self, _statements: &[ApplyStatement]) -> Result<()> {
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
        apply(
            &events,
            &empty_map(),
            &KeyColumns::new(),
            &TargetShape::default(),
            OnConflict::DoNothing,
            &mut ex,
        )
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
        apply(
            &events,
            &empty_map(),
            &KeyColumns::new(),
            &TargetShape::default(),
            OnConflict::DoNothing,
            &mut ex,
        )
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
        let err = apply(
            &events,
            &empty_map(),
            &KeyColumns::new(),
            &TargetShape::default(),
            OnConflict::DoNothing,
            &mut ex,
        )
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
        let Sql::Stmt(stmt) = gen_sql(
            &event,
            &empty_map(),
            &KeyColumns::new(),
            &TargetShape::default(),
            OnConflict::DoNothing,
        ) else {
            panic!("expected Stmt");
        };
        let sql = &stmt.sql;
        assert!(sql.ends_with(" ON CONFLICT DO NOTHING"), "sql: {sql}");
        // A GENERATED ALWAYS AS IDENTITY target column rejects the
        // source's explicit identity value without this clause, wedging
        // the stream on redelivery; it is a no-op without one.
        assert!(
            sql.contains(") OVERRIDING SYSTEM VALUE VALUES ("),
            "sql: {sql}"
        );
    }

    #[test]
    fn insert_error_mode_is_plain_insert() {
        let event = insert("public", "orders", row(&[("id", "1"), ("status", "new")]));
        let Sql::Stmt(stmt) = gen_sql(
            &event,
            &empty_map(),
            &KeyColumns::new(),
            &TargetShape::default(),
            OnConflict::Error,
        ) else {
            panic!("expected Stmt");
        };
        let sql = &stmt.sql;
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
        async fn with_txn(&mut self, statements: &[ApplyStatement]) -> Result<()> {
            for stmt in statements {
                let sql = &stmt.sql;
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
        apply(
            &events,
            &empty_map(),
            &KeyColumns::new(),
            &TargetShape::default(),
            OnConflict::DoNothing,
            &mut ex,
        )
        .await
        .unwrap();
        // Crash after target commit, before source ack: same txn again.
        apply(
            &events,
            &empty_map(),
            &KeyColumns::new(),
            &TargetShape::default(),
            OnConflict::DoNothing,
            &mut ex,
        )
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
        apply(
            &events,
            &empty_map(),
            &KeyColumns::new(),
            &TargetShape::default(),
            OnConflict::Error,
            &mut ex,
        )
        .await
        .unwrap();
        let err = apply(
            &events,
            &empty_map(),
            &KeyColumns::new(),
            &TargetShape::default(),
            OnConflict::Error,
            &mut ex,
        )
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
            metrics: None,
        };
        apply(
            &events,
            &empty_map(),
            &KeyColumns::new(),
            &TargetShape::default(),
            OnConflict::DoNothing,
            &mut ex,
        )
        .await
        .unwrap();
        apply(
            &events,
            &empty_map(),
            &KeyColumns::new(),
            &TargetShape::default(),
            OnConflict::DoNothing,
            &mut ex,
        )
        .await
        .expect("redelivered INSERT must be a no-op on a real target");
        let err = apply(
            &events,
            &empty_map(),
            &KeyColumns::new(),
            &TargetShape::default(),
            OnConflict::Error,
            &mut ex,
        )
        .await
        .unwrap_err();
        assert!(
            format!("{err:#}").contains("duplicate key"),
            "error mode must surface the conflict: {err:#}"
        );

        // Key-unchanged UPDATE (no old tuple, learned key) against a
        // row the target does not have: zero rows affected. It must
        // not wedge the stream (only a re-sync can restore the row);
        // the executor warns loudly instead of acking silently.
        let mut keys = KeyColumns::new();
        keys.insert(
            (
                "public".to_string(),
                "pgx_applier_redelivery_test".to_string(),
            ),
            vec!["id".to_string()],
        );
        let missing = vec![update(
            "public",
            "pgx_applier_redelivery_test",
            None,
            row(&[("id", "99"), ("status", "ghost")]),
        )];
        apply(
            &missing,
            &empty_map(),
            &keys,
            &TargetShape::default(),
            OnConflict::DoNothing,
            &mut ex,
        )
        .await
        .expect("zero-row key-unchanged UPDATE must warn, not fail");
        let present = vec![update(
            "public",
            "pgx_applier_redelivery_test",
            None,
            row(&[("id", "1"), ("status", "shipped")]),
        )];
        apply(
            &present,
            &empty_map(),
            &keys,
            &TargetShape::default(),
            OnConflict::DoNothing,
            &mut ex,
        )
        .await
        .unwrap();
        let status: String = client
            .query_one(
                "SELECT status FROM public.pgx_applier_redelivery_test WHERE id = 1",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(status, "shipped");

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

    #[test]
    fn same_sql_gates_shape_refresh_retry() {
        let a = vec![ApplyStatement::new(
            "INSERT 1".into(),
            "insert",
            "public",
            "t",
        )];
        let b = vec![ApplyStatement::new(
            "INSERT 1".into(),
            "insert",
            "public",
            "t",
        )];
        let c = vec![ApplyStatement::new(
            "INSERT 2".into(),
            "insert",
            "public",
            "t",
        )];
        assert!(same_sql(&a, &b));
        assert!(!same_sql(&a, &c));
        assert!(!same_sql(&a, &[]));
        assert!(same_sql(&[], &[]));
    }

    /// Real-target proof that target-side DDL drift mid-stream (column
    /// dropped on the target only) is absorbed in-process by the
    /// shape-refresh retry instead of failing the transaction into a
    /// source-session reconnect. Run when PGX_TEST_TARGET_URL is set.
    #[tokio::test]
    async fn applier_absorbs_target_ddl_drift_via_shape_refresh() {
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
                "DROP TABLE IF EXISTS public.pgx_applier_drift_test; \
                 CREATE TABLE public.pgx_applier_drift_test \
                 (id int PRIMARY KEY, a text, b int)",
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
        let ev1 = insert(
            "public",
            "pgx_applier_drift_test",
            row(&[("id", "1"), ("a", "one"), ("b", "10")]),
        );
        applier.handle_begin();
        applier.handle_event(&ev1).await.unwrap();
        applier.handle_commit().await.unwrap();

        // Target-side DDL drift: b disappears on the target only. The
        // cached shape still names b, so the first generated INSERT
        // fails; the refresh must re-learn the subset shape and land
        // the row without surfacing an error.
        admin
            .batch_execute("ALTER TABLE public.pgx_applier_drift_test DROP COLUMN b")
            .await
            .unwrap();
        let ev2 = insert(
            "public",
            "pgx_applier_drift_test",
            row(&[("id", "2"), ("a", "two"), ("b", "20")]),
        );
        applier.handle_begin();
        applier.handle_event(&ev2).await.unwrap();
        applier
            .handle_commit()
            .await
            .expect("drift must be absorbed by shape refresh, not fail the txn");

        let rows = admin
            .query(
                "SELECT id, a FROM public.pgx_applier_drift_test ORDER BY id",
                &[],
            )
            .await
            .unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1].get::<_, String>(1), "two");
        admin
            .batch_execute("DROP TABLE public.pgx_applier_drift_test")
            .await
            .unwrap();
    }
}
