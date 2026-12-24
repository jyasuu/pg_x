use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use chrono::Utc;
use tracing::{debug, error};
use uuid::Uuid;

use super::sinks::WalSink;
use super::PGX_LSN;
use crate::replication::event::{ColVal, WalEvent};
use crate::replication::lsn::Lsn;

#[derive(Debug, Clone, clap::Args)]
pub(crate) struct ParquetArgs {
    #[arg(long, default_value = "./parquet_output")]
    pub output_dir: String,
    #[arg(long, default_value = "100000")]
    pub max_rows: usize,
    #[arg(long, default_value = "300")]
    pub flush_interval: u64,
    #[arg(long, default_value = "snappy")]
    pub compression: String,
}

struct AccumulatedEvent {
    lsn: String,
    event: WalEvent,
}

pub(crate) struct ParquetSink {
    inner: Mutex<ParquetSinkInner>,
    max_rows: usize,
    flush_interval: Duration,
    compression: String,
    output_dir: PathBuf,
}

struct ParquetSinkInner {
    buffers: HashMap<(String, String), Vec<AccumulatedEvent>>,
    last_flush: Instant,
    /// Highest WAL position ever buffered; a flush that empties the
    /// buffers makes everything up to here durable.
    max_buffered_lsn: Lsn,
    /// Highest WAL position covered by a successful flush. While the
    /// buffers are non-empty the session must not ack past this.
    durable_lsn: Lsn,
}

impl ParquetSink {
    pub(crate) fn new(args: &ParquetArgs) -> Self {
        ParquetSink {
            inner: Mutex::new(ParquetSinkInner {
                buffers: HashMap::new(),
                last_flush: Instant::now(),
                max_buffered_lsn: Lsn::ZERO,
                durable_lsn: Lsn::ZERO,
            }),
            max_rows: args.max_rows,
            flush_interval: Duration::from_secs(args.flush_interval),
            compression: args.compression.clone(),
            output_dir: PathBuf::from(&args.output_dir),
        }
    }

    fn accumulate(&self, event: WalEvent, lsn: String) -> Result<()> {
        let mut inner = self.inner.lock().unwrap();
        let key = match &event {
            WalEvent::Insert { schema, table, .. }
            | WalEvent::Update { schema, table, .. }
            | WalEvent::Delete { schema, table, .. } => (schema.clone(), table.clone()),
            _ => return Ok(()),
        };
        if let Ok(parsed) = Lsn::parse(&lsn) {
            inner.max_buffered_lsn = inner.max_buffered_lsn.max(parsed);
        }
        inner
            .buffers
            .entry(key)
            .or_default()
            .push(AccumulatedEvent { lsn, event });
        Ok(())
    }

    fn maybe_flush(&self) -> Result<()> {
        let buffers = {
            let mut inner = self.inner.lock().unwrap();
            let elapsed = inner.last_flush.elapsed();
            let total_rows: usize = inner.buffers.values().map(|v| v.len()).sum();
            if total_rows == 0 {
                return Ok(());
            }
            let any_full = inner.buffers.values().any(|v| v.len() >= self.max_rows);
            if !any_full && elapsed < self.flush_interval {
                return Ok(());
            }
            std::mem::take(&mut inner.buffers)
        };
        self.flush_buffers(buffers)
    }

    fn flush_all(&self) -> Result<()> {
        let buffers = {
            let mut inner = self.inner.lock().unwrap();
            std::mem::take(&mut inner.buffers)
        };
        self.flush_buffers(buffers)
    }

    /// Write every buffered table. On failure the failed table and every
    /// table not yet attempted go back into the buffers — taking them out
    /// and dropping them on error would silently lose events the slot
    /// may already have been acked for up to `durable_lsn`, and events
    /// past it would never be redelivered within this process. Only a
    /// flush that leaves the buffers empty advances `durable_lsn`.
    fn flush_buffers(
        &self,
        buffers: HashMap<(String, String), Vec<AccumulatedEvent>>,
    ) -> Result<()> {
        let mut pending: Vec<((String, String), Vec<AccumulatedEvent>)> =
            buffers.into_iter().collect();
        while let Some(((schema, table), events)) = pending.pop() {
            if let Err(e) = flush_table(
                &self.output_dir,
                &schema,
                &table,
                &events,
                &self.compression,
            ) {
                error!(error = %e, schema = %schema, table = %table, "Failed to flush parquet table; rebuffering");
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
        for (key, mut events) in pending {
            // Rebuffered events are older than anything accumulated while
            // the flush ran; keep them first.
            events.extend(inner.buffers.remove(&key).unwrap_or_default());
            inner.buffers.insert(key, events);
        }
    }
}

#[async_trait::async_trait]
impl WalSink for ParquetSink {
    fn name(&self) -> &str {
        "parquet"
    }

    async fn send_wal(&self, event_json: &str, _env: &HashMap<String, String>) -> Result<()> {
        let event: WalEvent = serde_json::from_str(event_json)
            .with_context(|| "Failed to parse WAL event JSON in parquet sink")?;
        let lsn = _env.get(PGX_LSN).cloned().unwrap_or_default();
        self.accumulate(event, lsn)?;
        self.maybe_flush()
    }

    async fn flush(&self) -> Result<()> {
        self.flush_all()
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
            self.flush_all()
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

fn flush_table(
    base_dir: &Path,
    schema: &str,
    table: &str,
    events: &[AccumulatedEvent],
    compression: &str,
) -> Result<()> {
    #[cfg(feature = "parquet")]
    {
        use std::fs::{self, File};
        use std::sync::Arc;

        use arrow::array::{ArrayRef, StringBuilder};
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use parquet::basic::{Compression as ParquetCompression, ZstdLevel};
        use parquet::file::properties::WriterProperties;

        let now = Utc::now();
        let part_dir = base_dir
            .join(schema)
            .join(table)
            .join(format!("year={}", now.format("%Y")))
            .join(format!("month={}", now.format("%m")))
            .join(format!("day={}", now.format("%d")));
        fs::create_dir_all(&part_dir)
            .with_context(|| format!("Failed to create part dir: {}", part_dir.display()))?;

        // Collect all column names from the events, preserving order of first event.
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

        // Build columns: metadata + user columns
        let mut fields: Vec<Field> = Vec::with_capacity(columns.len() + 3);
        let field_meta = |name: &str, nullable: bool| Field::new(name, DataType::Utf8, nullable);
        fields.push(field_meta("_pgx_op", false));
        fields.push(field_meta("_pgx_lsn", false));
        fields.push(field_meta("_pgx_event_id", true));
        fields.push(field_meta("_pgx_old", true));
        for col in &columns {
            fields.push(field_meta(col, true));
        }
        let num_fields = fields.len();
        let num_events = events.len();
        let schema = Arc::new(Schema::new(fields));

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

        let batch = RecordBatch::try_new(Arc::clone(&schema), arrays)
            .context("Failed to create RecordBatch")?;

        let file_name = format!(
            "part-{}-{}.parquet",
            now.format("%Y%m%d%H%M%S%3f"),
            Uuid::new_v4().to_string().split('-').next().unwrap()
        );
        let file_path = part_dir.join(&file_name);
        let file = File::create(&file_path)
            .with_context(|| format!("Failed to create parquet file: {}", file_path.display()))?;

        let parquet_compression = match compression {
            "zstd" => ParquetCompression::ZSTD(ZstdLevel::try_new(3).unwrap_or_default()),
            "none" | "uncompressed" => ParquetCompression::UNCOMPRESSED,
            _ => ParquetCompression::SNAPPY,
        };
        let props = WriterProperties::builder()
            .set_compression(parquet_compression)
            .build();
        let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(props))
            .context("Failed to create ArrowWriter")?;
        writer
            .write(&batch)
            .context("Failed to write RecordBatch to parquet")?;
        writer.close().context("Failed to close parquet writer")?;

        let row_count = events.len();
        debug!(path = %file_path.display(), rows = row_count, schema = %schema, table = %table, "Wrote parquet file");

        Ok(())
    }

    #[cfg(not(feature = "parquet"))]
    {
        let _ = (base_dir, schema, table, events, compression);
        anyhow::bail!("Parquet sink requires 'parquet' feature");
    }
}

#[cfg(all(test, feature = "parquet"))]
mod tests {
    use super::*;
    use crate::replication::event::Row;

    fn insert_json(event_id: &str) -> String {
        let mut row = Row::new();
        row.insert("id".to_string(), ColVal::Text("1".to_string()));
        WalEvent::Insert {
            event_id: Some(event_id.to_string()),
            rel_id: 1,
            schema: "public".to_string(),
            table: "orders".to_string(),
            schema_version: None,
            snapshot: false,
            new: row,
        }
        .to_json()
    }

    fn find_parquet(dir: &Path) -> PathBuf {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                let found = find_parquet(&path);
                if !found.as_os_str().is_empty() {
                    return found;
                }
            } else if path.extension().is_some_and(|e| e == "parquet") {
                return path;
            }
        }
        PathBuf::new()
    }

    /// README guarantee table: parquet rows carry `_pgx_event_id`, and a
    /// redelivery appends another row with the same id (dedupe on read).
    #[tokio::test]
    async fn redelivery_appends_row_with_same_pgx_event_id() {
        use arrow::array::{Array, StringArray};
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let dir = tempfile::tempdir().unwrap();
        let sink = ParquetSink::new(&ParquetArgs {
            output_dir: dir.path().to_string_lossy().into_owned(),
            max_rows: 100,
            flush_interval: 3600,
            compression: "none".to_string(),
        });
        let env = HashMap::from([(PGX_LSN.to_string(), "0/1A2B3C".to_string())]);
        let json = insert_json("0/1A2B3C#0");
        sink.send_wal(&json, &env).await.unwrap();
        sink.send_wal(&json, &env).await.unwrap(); // redelivery
        sink.flush().await.unwrap();

        let file = std::fs::File::open(find_parquet(dir.path())).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .unwrap()
            .build()
            .unwrap();
        let mut ids = Vec::new();
        for batch in reader {
            let batch = batch.unwrap();
            let col = batch
                .column_by_name("_pgx_event_id")
                .expect("_pgx_event_id column")
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for i in 0..col.len() {
                ids.push(col.value(i).to_string());
            }
        }
        assert_eq!(ids, ["0/1A2B3C#0", "0/1A2B3C#0"]);
    }

    /// Buffered events are not durable: the session ack must stay capped
    /// at the last flushed position until a flush empties the buffers.
    #[tokio::test]
    async fn buffered_events_cap_durable_lsn_until_flush() {
        let dir = tempfile::tempdir().unwrap();
        let sink = ParquetSink::new(&ParquetArgs {
            output_dir: dir.path().to_string_lossy().into_owned(),
            max_rows: 100,
            flush_interval: 3600,
            compression: "none".to_string(),
        });
        assert_eq!(sink.durable_lsn(), None, "empty buffers cap nothing");
        let env = HashMap::from([(PGX_LSN.to_string(), "0/2A".to_string())]);
        sink.send_wal(&insert_json("0/2A#0"), &env).await.unwrap();
        assert_eq!(
            sink.durable_lsn(),
            Some(Lsn::ZERO),
            "buffered event must hold the ack at the last flush"
        );
        sink.flush().await.unwrap();
        assert_eq!(sink.durable_lsn(), None, "flush lifts the cap");
    }

    /// A failed flush must not drop the buffered events: they stay
    /// buffered (ack still capped) and a later flush writes them.
    #[tokio::test]
    async fn failed_flush_rebuffers_instead_of_dropping() {
        let dir = tempfile::tempdir().unwrap();
        let blocker = dir.path().join("not-a-dir");
        std::fs::write(&blocker, b"x").unwrap();
        let mut sink = ParquetSink::new(&ParquetArgs {
            output_dir: blocker.to_string_lossy().into_owned(),
            max_rows: 1,
            flush_interval: 3600,
            compression: "none".to_string(),
        });
        let env = HashMap::from([(PGX_LSN.to_string(), "0/2A".to_string())]);
        assert!(
            sink.send_wal(&insert_json("0/2A#0"), &env).await.is_err(),
            "flush into a file path must fail"
        );
        assert_eq!(sink.durable_lsn(), Some(Lsn::ZERO));
        sink.output_dir = dir.path().join("out");
        sink.flush().await.unwrap();
        assert_eq!(sink.durable_lsn(), None);
        assert!(
            !find_parquet(dir.path()).as_os_str().is_empty(),
            "rebuffered event is written by the retry flush"
        );
    }
}
