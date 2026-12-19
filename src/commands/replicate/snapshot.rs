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

use anyhow::{bail, Context, Result};
use futures::TryStreamExt;
use std::sync::Arc;
use tracing::{info, warn};

use crate::replication::event::{
    derive_snapshot_event_id, schema_version, ColVal, ColumnDef, Row, WalEvent,
};
use crate::replication::lsn::Lsn;

use super::filter::RowFilter;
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
}

/// Import `snapshot_name` and copy every published table to the sink.
/// Returns the number of rows delivered (after filters).
///
/// The exporting replication connection must stay open for the whole call.
pub(crate) async fn copy_snapshot(
    client: &mut tokio_postgres::Client,
    snapshot_name: &str,
    consistent_point: Lsn,
    publications: &[String],
    delivery: &SnapshotDelivery<'_>,
) -> Result<u64> {
    // Snapshot names are server-generated (e.g. 00000003-0000001A-1); reject
    // anything else rather than interpolating it into SQL unchecked.
    if snapshot_name.is_empty()
        || !snapshot_name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-')
    {
        bail!("refusing to import malformed snapshot name '{snapshot_name}'");
    }

    let txn = client
        .build_transaction()
        .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await
        .context("Failed to begin snapshot transaction")?;
    txn.execute(&format!("SET TRANSACTION SNAPSHOT '{snapshot_name}'"), &[])
        .await
        .context("Failed to import exported snapshot (is the exporting connection still open?)")?;

    let tables = publication_tables(&txn, publications).await?;
    if tables.is_empty() {
        warn!(
            publications = %publications.join(", "),
            "Publication has no tables; snapshot copy is empty, streaming will still start"
        );
    }

    let lsn_str = consistent_point.to_string();
    let mut applier_guard = delivery.applier.lock().await;
    let mut applier = applier_guard.as_mut();
    let mut delivered: u64 = 0;

    for table in &tables {
        let (rel_id, columns) = table_columns(&txn, table).await?;
        let version = schema_version(&table.schema, &table.table, &columns);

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

        // Values as ::text: the same representation pgoutput streams.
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
        if let Some(filter) = &table.row_filter {
            sql.push_str(&format!(" WHERE ({filter})"));
        }

        info!(
            schema = %table.schema, table = %table.table,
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
        // Index of the row within this table's copy, counting rows the
        // filter later drops, so filtering does not shift later ids.
        let mut row_seq: u64 = 0;
        while let Some(row) = rows.try_next().await.context("Snapshot copy read failed")? {
            let mut new = Row::with_capacity(columns.len());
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
            if in_chunk >= APPLIER_CHUNK_ROWS {
                if let Some(applier) = applier.as_deref_mut() {
                    applier
                        .handle_commit()
                        .await
                        .context("PG applier commit failed (snapshot chunk)")?;
                    applier.handle_begin();
                }
                in_chunk = 0;
            }
        }
        if let Some(applier) = applier.as_deref_mut() {
            applier
                .handle_commit()
                .await
                .context("PG applier commit failed (snapshot table)")?;
        }
        info!(
            schema = %table.schema, table = %table.table, rows = table_rows,
            "Snapshot table copied"
        );
    }

    drop(applier_guard);
    txn.commit()
        .await
        .context("Failed to commit snapshot transaction")?;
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
}
