use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use tracing::{debug, error};

use super::sinks::{WalSink, MAX_BUFFERED_BYTES};
use super::PGX_LSN;
use crate::replication::event::{qualified_name, ColVal, WalEvent};
use crate::replication::lsn::Lsn;

#[derive(Debug, Clone, clap::Args)]
pub(crate) struct IcebergArgs {
    /// Warehouse directory (default: ./iceberg_warehouse).
    #[arg(long)]
    pub warehouse_path: Option<String>,
    /// Iceberg namespace (default: default).
    #[arg(long)]
    pub namespace: Option<String>,
    /// Commit after this many buffered rows (default: 100000).
    #[arg(long)]
    pub max_rows: Option<usize>,
    /// Commit at least this often, in seconds (default: 300).
    #[arg(long)]
    pub flush_interval: Option<u64>,
    /// Compression: snappy, zstd, none, or uncompressed
    /// (default: snappy).
    #[arg(long)]
    pub compression: Option<String>,
}

struct AccumulatedEvent {
    lsn: String,
    event: WalEvent,
    /// Source JSON length, counted against the byte budget.
    bytes: usize,
}

pub(crate) struct IcebergSink {
    pub(crate) catalog: iceberg::memory::MemoryCatalog,
    inner: Mutex<IcebergSinkInner>,
    max_rows: usize,
    max_buffer_bytes: usize,
    flush_interval: Duration,
    compression: String,
    namespace: String,
    warehouse_path: String,
}

struct IcebergSinkInner {
    buffers: HashMap<(String, String), Vec<AccumulatedEvent>>,
    /// Sum of `bytes` over every buffered event, all tables.
    buffered_bytes: usize,
    last_flush: Instant,
    /// Highest WAL position ever buffered; a flush that empties the
    /// buffers makes everything up to here durable.
    max_buffered_lsn: Lsn,
    /// Highest WAL position covered by a successful flush. While the
    /// buffers are non-empty the session must not ack past this.
    durable_lsn: Lsn,
}

impl IcebergSink {
    pub(crate) async fn new(args: &IcebergArgs) -> Result<Self> {
        // Defaults resolve here, not in clap, so an explicit CLI
        // flag is distinguishable from an unset one.
        let warehouse_path = args
            .warehouse_path
            .as_deref()
            .unwrap_or("./iceberg_warehouse");
        let namespace = args.namespace.as_deref().unwrap_or("default");
        let max_rows = args.max_rows.unwrap_or(100_000);
        let flush_interval = args.flush_interval.unwrap_or(300);
        let compression = args.compression.as_deref().unwrap_or("snappy");
        crate::utils::validate_parquet_compression(compression)?;
        // Backstop for every construction path (CLI, DLQ replay): an
        // empty warehouse path resolves into the current directory.
        crate::utils::validate_destination_name("--warehouse-path", Some(warehouse_path))?;
        crate::utils::validate_destination_name("--namespace", Some(namespace))?;
        crate::utils::validate_batch_threshold("--max-rows", max_rows as u64)?;
        crate::utils::validate_batch_threshold("--flush-interval", flush_interval)?;
        // Shared builder: guarantees files land on disk (see
        // utils::iceberg_catalog for the in-memory-storage trap).
        let catalog = crate::utils::iceberg_catalog::local_catalog(warehouse_path).await?;

        Ok(IcebergSink {
            catalog,
            inner: Mutex::new(IcebergSinkInner {
                buffers: HashMap::new(),
                buffered_bytes: 0,
                last_flush: Instant::now(),
                max_buffered_lsn: Lsn::ZERO,
                durable_lsn: Lsn::ZERO,
            }),
            max_rows,
            max_buffer_bytes: MAX_BUFFERED_BYTES,
            flush_interval: Duration::from_secs(flush_interval),
            compression: compression.to_string(),
            namespace: namespace.to_string(),
            warehouse_path: warehouse_path.to_string(),
        })
    }

    /// Override the byte budget. DLQ batch replay sets it unbounded and
    /// bounds each flush itself by chunking the selection; streaming
    /// keeps the default bound.
    pub(crate) fn with_max_buffer_bytes(mut self, max_buffer_bytes: usize) -> Self {
        self.max_buffer_bytes = max_buffer_bytes;
        self
    }

    fn accumulate(&self, event: WalEvent, lsn: String, bytes: usize) {
        let mut inner = self.inner.lock().unwrap();
        let key = match &event {
            WalEvent::Insert { schema, table, .. }
            | WalEvent::Update { schema, table, .. }
            | WalEvent::Delete { schema, table, .. } => (schema.clone(), table.clone()),
            _ => return,
        };
        if let Ok(parsed) = Lsn::parse(&lsn) {
            inner.max_buffered_lsn = inner.max_buffered_lsn.max(parsed);
        }
        inner.buffered_bytes = inner.buffered_bytes.saturating_add(bytes);
        inner
            .buffers
            .entry(key)
            .or_default()
            .push(AccumulatedEvent { lsn, event, bytes });
    }

    fn should_flush(&self, inner: &IcebergSinkInner) -> bool {
        if inner.buffers.is_empty() {
            return false;
        }
        // Total rows across tables, not per table: many tables each
        // just under max_rows must not multiply the buffer. The byte
        // budget bounds what row count cannot (large rows).
        let total_rows: usize = inner.buffers.values().map(|v| v.len()).sum();
        let full = total_rows >= self.max_rows || inner.buffered_bytes >= self.max_buffer_bytes;
        let elapsed = inner.last_flush.elapsed() >= self.flush_interval;
        full || elapsed
    }

    async fn do_flush(&self) -> Result<()> {
        let buffers = {
            let mut inner = self.inner.lock().unwrap();
            if !self.should_flush(&inner) {
                return Ok(());
            }
            inner.buffered_bytes = 0;
            std::mem::take(&mut inner.buffers)
        };
        self.flush_buffers(buffers).await
    }

    async fn flush_all(&self) -> Result<()> {
        let buffers = {
            let mut inner = self.inner.lock().unwrap();
            inner.buffered_bytes = 0;
            std::mem::take(&mut inner.buffers)
        };
        self.flush_buffers(buffers).await
    }

    /// Write every buffered table. On failure the failed table and every
    /// table not yet attempted go back into the buffers instead of being
    /// dropped. Only a flush that leaves the buffers empty advances
    /// `durable_lsn`.
    async fn flush_buffers(
        &self,
        buffers: HashMap<(String, String), Vec<AccumulatedEvent>>,
    ) -> Result<()> {
        let mut pending: Vec<((String, String), Vec<AccumulatedEvent>)> =
            buffers.into_iter().collect();
        while let Some(((schema, table), events)) = pending.pop() {
            let full_name = qualified_name(&schema, &table);
            if let Err(e) = flush_table_to_iceberg(
                &self.catalog,
                &schema,
                &full_name,
                &events,
                &self.namespace,
                &self.compression,
                &self.warehouse_path,
            )
            .await
            {
                error!(
                    error = %e,
                    schema = %schema,
                    table = %full_name,
                    "Failed to flush iceberg table; rebuffering"
                );
                pending.push(((schema, table), events));
                self.rebuffer(pending);
                return Err(e);
            }
        }
        let mut inner = self.inner.lock().unwrap();
        inner.last_flush = Instant::now();
        if inner.buffers.values().all(|v| v.is_empty()) {
            inner.durable_lsn = inner.max_buffered_lsn;
        }
        Ok(())
    }

    fn rebuffer(&self, pending: Vec<((String, String), Vec<AccumulatedEvent>)>) {
        let mut inner = self.inner.lock().unwrap();
        inner.buffered_bytes = inner.buffered_bytes.saturating_add(
            pending
                .iter()
                .flat_map(|(_, events)| events)
                .map(|e| e.bytes)
                .sum(),
        );
        for (key, mut events) in pending {
            events.extend(inner.buffers.remove(&key).unwrap_or_default());
            inner.buffers.insert(key, events);
        }
    }
}

#[async_trait::async_trait]
impl WalSink for IcebergSink {
    fn name(&self) -> &str {
        "iceberg"
    }

    async fn send_wal(&self, event_json: &str, _env: &HashMap<String, String>) -> Result<()> {
        let event: WalEvent = serde_json::from_str(event_json)
            .with_context(|| "Failed to parse WAL event JSON in iceberg sink")?;
        let lsn = _env.get(PGX_LSN).cloned().unwrap_or_default();
        self.accumulate(event, lsn, event_json.len());
        self.do_flush().await
    }

    async fn flush(&self) -> Result<()> {
        self.flush_all().await
    }

    fn durable_lsn(&self) -> Option<Lsn> {
        let inner = self.inner.lock().unwrap();
        if inner.buffers.values().all(|v| v.is_empty()) {
            None
        } else {
            Some(inner.durable_lsn)
        }
    }

    async fn flush_if_due(&self) -> Result<()> {
        let due = {
            let inner = self.inner.lock().unwrap();
            !inner.buffers.values().all(|v| v.is_empty())
                && inner.last_flush.elapsed() >= self.flush_interval
        };
        if due {
            self.flush_all().await
        } else {
            Ok(())
        }
    }

    fn flush_check_interval(&self) -> Option<Duration> {
        Some(
            self.flush_interval
                .clamp(Duration::from_secs(1), Duration::from_secs(30)),
        )
    }
}

#[cfg(feature = "iceberg")]
async fn flush_table_to_iceberg(
    catalog: &iceberg::memory::MemoryCatalog,
    schema: &str,
    table: &str,
    events: &[AccumulatedEvent],
    namespace: &str,
    compression: &str,
    warehouse_path: &str,
) -> Result<()> {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, StringBuilder};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use iceberg::arrow::{arrow_schema_to_schema_auto_assign_ids, schema_to_arrow_schema};
    use iceberg::spec::{DataFileFormat, FormatVersion};
    use iceberg::transaction::{ApplyTransactionAction, Transaction};
    use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
    use iceberg::writer::file_writer::location_generator::{
        DefaultFileNameGenerator, DefaultLocationGenerator,
    };
    use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
    use iceberg::writer::file_writer::ParquetWriterBuilder;
    use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
    use iceberg::{Catalog, TableCreation, TableIdent};
    use parquet::file::properties::WriterProperties;

    // Collect column names from the events.
    let mut columns: Vec<String> = Vec::new();
    for ae in events {
        let row = match &ae.event {
            WalEvent::Insert { new, .. } | WalEvent::Update { new, .. } => Some(new),
            WalEvent::Delete { old, .. } => Some(old),
            _ => None,
        };
        if let Some(r) = row {
            if columns.is_empty() {
                let mut keys: Vec<&String> = r.keys().collect();
                keys.sort();
                columns = keys.into_iter().cloned().collect();
            }
        }
    }

    // Build Arrow schema fields.
    let mut fields: Vec<Field> = Vec::with_capacity(columns.len() + 3);
    let meta_field = |name: &str, nullable: bool| Field::new(name, DataType::Utf8, nullable);
    fields.push(meta_field("_pgx_op", false));
    fields.push(meta_field("_pgx_lsn", false));
    fields.push(meta_field("_pgx_event_id", true));
    fields.push(meta_field("_pgx_old", true));
    for col in &columns {
        fields.push(meta_field(col, true));
    }
    let num_fields = fields.len();
    let schema_no_ids = Schema::new(fields);

    // Convert to Iceberg schema (auto-assigns field IDs) and back to Arrow schema,
    // which embeds PARQUET:field_id metadata — required by the Iceberg writer pipeline.
    let iceberg_schema = arrow_schema_to_schema_auto_assign_ids(&schema_no_ids)
        .context("Failed to convert Arrow schema to Iceberg schema")?;
    let arrow_schema = Arc::new(
        schema_to_arrow_schema(&iceberg_schema)
            .context("Failed to convert Iceberg schema back to Arrow schema")?,
    );

    // Build RecordBatch using the ID-annotated Arrow schema.
    let num_events = events.len();
    let mut op_builder = StringBuilder::with_capacity(num_events, num_events * 8);
    let mut lsn_builder = StringBuilder::with_capacity(num_events, num_events * 16);
    let mut event_id_builder = StringBuilder::with_capacity(num_events, num_events * 16);
    let mut old_builder = StringBuilder::with_capacity(num_events, num_events * 32);
    let mut col_builders: Vec<StringBuilder> = (0..columns.len())
        .map(|_| StringBuilder::with_capacity(num_events, num_events * 16))
        .collect();

    for ae in events {
        let (op, new_row, old_row) = match &ae.event {
            WalEvent::Insert { new, .. } => ("insert", Some(new), None),
            WalEvent::Update { new, old, .. } => ("update", Some(new), old.as_ref()),
            WalEvent::Delete { old, .. } => ("delete", None, Some(old)),
            _ => unreachable!(),
        };

        op_builder.append_value(op);
        lsn_builder.append_value(&ae.lsn);
        match ae.event.event_id() {
            Some(id) => event_id_builder.append_value(id),
            None => event_id_builder.append_null(),
        }

        if let Some(old) = old_row {
            let old_json = serde_json::to_string(old).unwrap_or_default();
            old_builder.append_value(&old_json);
        } else {
            old_builder.append_null();
        }

        for (i, col) in columns.iter().enumerate() {
            if let Some(new_row) = new_row {
                match new_row.get(col) {
                    Some(ColVal::Text(v)) => col_builders[i].append_value(v),
                    _ => col_builders[i].append_null(),
                }
            } else if let Some(old_row) = old_row {
                match old_row.get(col) {
                    Some(ColVal::Text(v)) => col_builders[i].append_value(v),
                    _ => col_builders[i].append_null(),
                }
            } else {
                col_builders[i].append_null();
            }
        }
    }

    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(num_fields);
    arrays.push(Arc::new(op_builder.finish()));
    arrays.push(Arc::new(lsn_builder.finish()));
    arrays.push(Arc::new(event_id_builder.finish()));
    arrays.push(Arc::new(old_builder.finish()));
    for mut builder in col_builders {
        arrays.push(Arc::new(builder.finish()));
    }

    let batch = RecordBatch::try_new(Arc::clone(&arrow_schema), arrays)
        .context("Failed to create RecordBatch")?;

    // Load or create the Iceberg table. Hold the table lock across
    // register/load/commit: another writer over this warehouse must
    // not commit between our metadata refresh and our commit.
    let table_ident = TableIdent::from_strs([namespace, table])?;
    let _table_lock =
        crate::utils::iceberg_catalog::lock_table(warehouse_path, &table_ident).await?;
    let ns_ident = table_ident.namespace().clone();

    if !catalog.namespace_exists(&ns_ident).await? {
        catalog
            .create_namespace(&ns_ident, HashMap::new())
            .await
            .context("Failed to create namespace")?;
    }

    // A fresh process has an empty catalog over a warehouse that may
    // already hold this table; re-register it or create_table below
    // orphans every previously flushed row.
    crate::utils::iceberg_catalog::register_existing(catalog, warehouse_path, &table_ident).await?;
    let iceberg_table = if catalog.table_exists(&table_ident).await? {
        catalog.load_table(&table_ident).await?
    } else {
        let table_creation = TableCreation {
            name: table.to_string(),
            location: None,
            schema: iceberg_schema,
            partition_spec: None,
            sort_order: None,
            properties: HashMap::new(),
            format_version: FormatVersion::V2,
        };
        catalog
            .create_table(&ns_ident, table_creation)
            .await
            .context("Failed to create table")?
    };

    // Build writer pipeline.
    let location_generator = DefaultLocationGenerator::new(iceberg_table.metadata().clone())
        .context("Failed to create location generator")?;
    // Unique suffix per flush: the generator's sequence restarts at
    // 00000 every flush, so a deterministic name collides with the
    // file a previous flush (or previous process) already committed.
    let file_name_generator = DefaultFileNameGenerator::new(
        qualified_name(schema, table),
        Some(uuid::Uuid::new_v4().to_string()),
        DataFileFormat::Parquet,
    );

    crate::utils::validate_parquet_compression(compression)?;
    let writer_props = if compression == "zstd" {
        WriterProperties::builder()
            .set_compression(parquet::basic::Compression::ZSTD(
                parquet::basic::ZstdLevel::try_new(3).unwrap_or_default(),
            ))
            .build()
    } else if compression == "none" || compression == "uncompressed" {
        WriterProperties::builder()
            .set_compression(parquet::basic::Compression::UNCOMPRESSED)
            .build()
    } else {
        WriterProperties::builder()
            .set_compression(parquet::basic::Compression::SNAPPY)
            .build()
    };

    let parquet_writer_builder = ParquetWriterBuilder::new(
        writer_props,
        iceberg_table.metadata().current_schema().clone(),
    );

    let rolling_writer_builder = RollingFileWriterBuilder::new_with_default_file_size(
        parquet_writer_builder,
        iceberg_table.file_io().clone(),
        location_generator.clone(),
        file_name_generator.clone(),
    );

    let data_file_writer_builder = DataFileWriterBuilder::new(rolling_writer_builder);

    let mut writer = data_file_writer_builder.build(None).await?;
    writer.write(batch).await?;
    let data_files = writer.close().await?;

    // Commit.
    let tx = Transaction::new(&iceberg_table);
    let action = tx.fast_append().add_data_files(data_files);
    let tx = action.apply(tx)?;
    let _ = tx.commit(catalog).await?;
    // The crate does not fsync the metadata JSON or any directory;
    // sync before returning so the slot ack this flush enables is
    // backed by durable files, not page cache.
    crate::utils::iceberg_catalog::sync_table(warehouse_path, &table_ident)?;

    debug!(
        schema = %schema,
        table = %table,
        rows = num_events,
        "Committed iceberg snapshot"
    );

    Ok(())
}

#[cfg(not(feature = "iceberg"))]
async fn flush_table_to_iceberg(
    _catalog: &iceberg::memory::MemoryCatalog,
    _schema: &str,
    _table: &str,
    _events: &[AccumulatedEvent],
    _namespace: &str,
    _compression: &str,
    _warehouse_path: &str,
) -> Result<()> {
    anyhow::bail!("Iceberg sink requires 'iceberg' feature");
}

#[cfg(all(test, feature = "iceberg"))]
mod tests {
    use std::collections::HashMap;

    use anyhow::{Context, Result};
    use arrow::array::StringArray;
    use futures::TryStreamExt;
    use iceberg::Catalog;

    use crate::replication::event::{ColVal, Row, WalEvent};

    use super::*;

    fn make_insert(table: &str, cols: &[(&str, &str)]) -> String {
        let mut row = Row::new();
        for (k, v) in cols {
            row.insert(k.to_string(), ColVal::Text(v.to_string()));
        }
        WalEvent::Insert {
            event_id: None,
            rel_id: 1,
            schema: "public".to_string(),
            table: table.to_string(),
            schema_version: None,
            snapshot: false,
            new: row,
        }
        .to_json()
    }

    fn make_update(table: &str, old_cols: &[(&str, &str)], new_cols: &[(&str, &str)]) -> String {
        let mut old = Row::new();
        for (k, v) in old_cols {
            old.insert(k.to_string(), ColVal::Text(v.to_string()));
        }
        let mut new = Row::new();
        for (k, v) in new_cols {
            new.insert(k.to_string(), ColVal::Text(v.to_string()));
        }
        WalEvent::Update {
            event_id: None,
            rel_id: 1,
            schema: "public".to_string(),
            table: table.to_string(),
            schema_version: None,
            old: Some(old),
            new,
        }
        .to_json()
    }

    fn make_delete(table: &str, cols: &[(&str, &str)]) -> String {
        let mut row = Row::new();
        for (k, v) in cols {
            row.insert(k.to_string(), ColVal::Text(v.to_string()));
        }
        WalEvent::Delete {
            event_id: None,
            rel_id: 1,
            schema: "public".to_string(),
            table: table.to_string(),
            schema_version: None,
            old: row,
        }
        .to_json()
    }

    #[tokio::test]
    async fn test_iceberg_sink_insert_read_back() -> Result<()> {
        let dir = tempfile::tempdir().context("Failed to create temp dir")?;

        let args = IcebergArgs {
            warehouse_path: Some(dir.path().to_str().unwrap().to_string()),
            namespace: Some("test".to_string()),
            max_rows: Some(100),
            flush_interval: Some(3600),
            compression: Some("none".to_string()),
        };

        let sink = IcebergSink::new(&args).await?;

        let mut env = HashMap::new();
        env.insert(PGX_LSN.into(), "0/12345".into());

        sink.send_wal(
            &make_insert("users", &[("name", "Alice"), ("city", "NYC")]),
            &env,
        )
        .await?;
        sink.send_wal(
            &make_insert("users", &[("name", "Bob"), ("city", "SF")]),
            &env,
        )
        .await?;
        sink.send_wal(
            &make_update(
                "users",
                &[("name", "Alice"), ("city", "NYC")],
                &[("name", "Alice"), ("city", "LA")],
            ),
            &env,
        )
        .await?;
        sink.send_wal(
            &make_delete("users", &[("name", "Bob"), ("city", "SF")]),
            &env,
        )
        .await?;

        sink.flush().await?;

        // Read back via scan
        let table_ident = iceberg::TableIdent::from_strs(["test", "public.users"])?;
        let table = sink.catalog.load_table(&table_ident).await?;
        let stream = table
            .scan()
            .select_all()
            .build()
            .context("Failed to build scan")?
            .to_arrow()
            .await?;
        let batches: Vec<arrow::record_batch::RecordBatch> = stream.try_collect().await?;

        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(
            total_rows, 4,
            "expected 4 rows (2 inserts + 1 update + 1 delete)"
        );

        // Verify schema has expected columns
        let schema = batches[0].schema();
        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert!(field_names.contains(&"_pgx_op"));
        assert!(field_names.contains(&"_pgx_event_id"));
        assert!(field_names.contains(&"name"));
        assert!(field_names.contains(&"city"));

        // Check ops are in order
        let ops = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(ops.value(0), "insert");
        assert_eq!(ops.value(1), "insert");
        assert_eq!(ops.value(2), "update");
        assert_eq!(ops.value(3), "delete");

        Ok(())
    }

    #[tokio::test]
    async fn test_iceberg_sink_multiple_tables() -> Result<()> {
        let dir = tempfile::tempdir().context("Failed to create temp dir")?;

        let args = IcebergArgs {
            warehouse_path: Some(dir.path().to_str().unwrap().to_string()),
            namespace: Some("test".to_string()),
            max_rows: Some(100),
            flush_interval: Some(3600),
            compression: Some("snappy".to_string()),
        };

        let sink = IcebergSink::new(&args).await?;

        let mut env = HashMap::new();
        env.insert(PGX_LSN.into(), "0/AAA".into());

        sink.send_wal(
            &make_insert("orders", &[("id", "1"), ("amount", "100")]),
            &env,
        )
        .await?;
        sink.send_wal(
            &make_insert("products", &[("sku", "P1"), ("price", "50")]),
            &env,
        )
        .await?;
        sink.send_wal(
            &make_insert("orders", &[("id", "2"), ("amount", "200")]),
            &env,
        )
        .await?;

        sink.flush().await?;

        // Verify orders table has 2 rows, products has 1
        let orders_ident = iceberg::TableIdent::from_strs(["test", "public.orders"])?;
        let orders_table = sink.catalog.load_table(&orders_ident).await?;
        let orders_stream = orders_table.scan().select_all().build()?.to_arrow().await?;
        let orders_batches: Vec<_> = orders_stream.try_collect().await?;
        let orders_rows: usize = orders_batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(orders_rows, 2);

        let products_ident = iceberg::TableIdent::from_strs(["test", "public.products"])?;
        let products_table = sink.catalog.load_table(&products_ident).await?;
        let products_stream = products_table
            .scan()
            .select_all()
            .build()?
            .to_arrow()
            .await?;
        let products_batches: Vec<_> = products_stream.try_collect().await?;
        let products_rows: usize = products_batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(products_rows, 1);

        Ok(())
    }

    /// Row count and flush interval alone do not bound memory (large
    /// rows, many tables): reaching the byte budget flushes even when
    /// neither trigger is near.
    #[tokio::test]
    async fn byte_budget_flushes_before_row_or_time_trigger() -> Result<()> {
        let dir = tempfile::tempdir().context("Failed to create temp dir")?;
        let json = make_insert("users", &[("name", "Alice")]);
        let args = IcebergArgs {
            warehouse_path: Some(dir.path().to_str().unwrap().to_string()),
            namespace: Some("test".to_string()),
            max_rows: Some(100_000),
            flush_interval: Some(3600),
            compression: Some("none".to_string()),
        };
        let sink = IcebergSink::new(&args)
            .await?
            .with_max_buffer_bytes(json.len());
        let env = HashMap::from([(PGX_LSN.to_string(), "0/2A".to_string())]);
        sink.send_wal(&json, &env).await?;
        assert_eq!(
            sink.durable_lsn(),
            None,
            "byte budget reached: flushed without waiting for rows/time"
        );
        Ok(())
    }

    /// A restart builds a fresh in-memory catalog over the same
    /// warehouse: previously flushed (and slot-acked) rows must still
    /// be part of the table after the next flush, not orphaned by a
    /// fresh create_table over the same location.
    #[tokio::test]
    async fn restart_preserves_previously_flushed_rows() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let args = IcebergArgs {
            warehouse_path: Some(dir.path().to_str().unwrap().to_string()),
            namespace: Some("test".to_string()),
            max_rows: Some(100),
            flush_interval: Some(3600),
            compression: Some("none".to_string()),
        };
        let env = HashMap::from([(PGX_LSN.to_string(), "0/2A".to_string())]);
        {
            let sink = IcebergSink::new(&args).await?;
            sink.send_wal(&make_insert("users", &[("name", "Alice")]), &env)
                .await?;
            sink.flush().await?;
        }
        let sink = IcebergSink::new(&args).await?;
        sink.send_wal(&make_insert("users", &[("name", "Bob")]), &env)
            .await?;
        sink.flush().await?;
        let ident = iceberg::TableIdent::from_strs(["test", "public.users"])?;
        let table = sink.catalog.load_table(&ident).await?;
        let batches: Vec<_> = table
            .scan()
            .select_all()
            .build()?
            .to_arrow()
            .await?
            .try_collect()
            .await?;
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 2, "pre-restart flushed row must not be orphaned");
        Ok(())
    }

    /// Two live sinks over one warehouse (two processes): each holds
    /// its own in-memory catalog, so a flush must re-read the latest
    /// on-disk metadata or the second writer's commit is based on a
    /// stale snapshot and silently drops the first writer's rows.
    #[tokio::test]
    async fn concurrent_writers_do_not_drop_each_others_rows() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let args = IcebergArgs {
            warehouse_path: Some(dir.path().to_str().unwrap().to_string()),
            namespace: Some("test".to_string()),
            max_rows: Some(100),
            flush_interval: Some(3600),
            compression: Some("none".to_string()),
        };
        let env = HashMap::from([(PGX_LSN.to_string(), "0/2A".to_string())]);
        let sink_a = IcebergSink::new(&args).await?;
        let sink_b = IcebergSink::new(&args).await?;
        sink_a
            .send_wal(&make_insert("users", &[("name", "Alice")]), &env)
            .await?;
        sink_a.flush().await?;
        sink_b
            .send_wal(&make_insert("users", &[("name", "Bob")]), &env)
            .await?;
        sink_b.flush().await?;
        sink_a
            .send_wal(&make_insert("users", &[("name", "Carol")]), &env)
            .await?;
        sink_a.flush().await?;
        // Fresh catalog over the warehouse sees the on-disk truth.
        let catalog =
            crate::utils::iceberg_catalog::local_catalog(args.warehouse_path.as_deref().unwrap())
                .await?;
        let ident = iceberg::TableIdent::from_strs(["test", "public.users"])?;
        catalog
            .create_namespace(ident.namespace(), HashMap::new())
            .await?;
        crate::utils::iceberg_catalog::register_existing(
            &catalog,
            args.warehouse_path.as_deref().unwrap(),
            &ident,
        )
        .await?;
        let table = catalog.load_table(&ident).await?;
        let batches: Vec<_> = table
            .scan()
            .select_all()
            .build()?
            .to_arrow()
            .await?
            .try_collect()
            .await?;
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 3, "no writer's flushed row may be dropped");
        Ok(())
    }
}
