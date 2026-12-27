use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use chrono::Utc;
use tracing::{debug, error};
use uuid::Uuid;

use super::sinks::{WalSink, MAX_BUFFERED_BYTES};
use super::PGX_LSN;
use crate::replication::event::{ColVal, WalEvent};
use crate::replication::lsn::Lsn;

#[derive(Debug, Clone, clap::Args)]
pub(crate) struct ParquetArgs {
    /// Output directory (default: ./parquet_output).
    #[arg(long)]
    pub output_dir: Option<String>,
    /// Flush after this many buffered rows (default: 100000).
    #[arg(long)]
    pub max_rows: Option<usize>,
    /// Flush at least this often, in seconds (default: 300).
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

pub(crate) struct ParquetSink {
    inner: Mutex<ParquetSinkInner>,
    max_rows: usize,
    max_buffer_bytes: usize,
    flush_interval: Duration,
    compression: String,
    output_dir: PathBuf,
}

struct ParquetSinkInner {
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

impl ParquetSink {
    pub(crate) fn new(args: &ParquetArgs) -> Result<Self> {
        // Defaults resolve here, not in clap, so config merging can
        // tell an explicit CLI flag from an unset one (config used
        // to overwrite `--output-dir prod` with its own value).
        let output_dir = args.output_dir.as_deref().unwrap_or("./parquet_output");
        let max_rows = args.max_rows.unwrap_or(100_000);
        let flush_interval = args.flush_interval.unwrap_or(300);
        let compression = args.compression.as_deref().unwrap_or("snappy");
        crate::utils::validate_parquet_compression(compression)?;
        // Backstop for every construction path (CLI, --sink, config,
        // DLQ replay): PathBuf("") joins into the current directory.
        crate::utils::validate_destination_name("--output-dir", Some(output_dir))?;
        crate::utils::validate_batch_threshold("--max-rows", max_rows as u64)?;
        crate::utils::validate_batch_threshold("--flush-interval", flush_interval)?;
        Ok(ParquetSink {
            inner: Mutex::new(ParquetSinkInner {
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
            output_dir: PathBuf::from(output_dir),
        })
    }

    /// Override the byte budget. DLQ batch replay sets it unbounded and
    /// bounds each flush itself by chunking the selection; streaming
    /// keeps the default bound.
    pub(crate) fn with_max_buffer_bytes(mut self, max_buffer_bytes: usize) -> Self {
        self.max_buffer_bytes = max_buffer_bytes;
        self
    }

    fn accumulate(&self, event: WalEvent, lsn: String, bytes: usize) -> Result<()> {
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
        inner.buffered_bytes = inner.buffered_bytes.saturating_add(bytes);
        inner
            .buffers
            .entry(key)
            .or_default()
            .push(AccumulatedEvent { lsn, event, bytes });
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
            // Total rows across tables, not per table: many tables each
            // just under max_rows must not multiply the buffer. The byte
            // budget bounds what row count cannot (large rows).
            let full = total_rows >= self.max_rows || inner.buffered_bytes >= self.max_buffer_bytes;
            if !full && elapsed < self.flush_interval {
                return Ok(());
            }
            inner.buffered_bytes = 0;
            std::mem::take(&mut inner.buffers)
        };
        self.flush_buffers(buffers)
    }

    fn flush_all(&self) -> Result<()> {
        let buffers = {
            let mut inner = self.inner.lock().unwrap();
            inner.buffered_bytes = 0;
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
        inner.buffered_bytes = inner.buffered_bytes.saturating_add(
            pending
                .iter()
                .flat_map(|(_, events)| events)
                .map(|e| e.bytes)
                .sum(),
        );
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
        self.accumulate(event, lsn, event_json.len())?;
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

        // Write to a temp name and rename into place only after the
        // writer closed and the file is fsynced: the session acks past
        // these rows once flush returns Ok, so a crash mid-write must
        // not leave a partial .parquet that readers treat as a batch,
        // and the renamed file must survive power loss. The full uuid
        // keeps concurrent writers (and same-millisecond flushes) from
        // truncating each other's file.
        let unique = Uuid::new_v4();
        let file_name = format!("part-{}-{}.parquet", now.format("%Y%m%d%H%M%S%3f"), unique);
        let file_path = part_dir.join(&file_name);
        let tmp_path = part_dir.join(format!(".{file_name}.tmp-{unique}"));
        let file = File::create_new(&tmp_path)
            .with_context(|| format!("Failed to create parquet file: {}", tmp_path.display()))?;

        let parquet_compression = match compression {
            "zstd" => ParquetCompression::ZSTD(ZstdLevel::try_new(3).unwrap_or_default()),
            "none" | "uncompressed" => ParquetCompression::UNCOMPRESSED,
            "snappy" => ParquetCompression::SNAPPY,
            other => anyhow::bail!(
                "invalid compression {other:?}: expected snappy, zstd, none, or uncompressed"
            ),
        };
        let props = WriterProperties::builder()
            .set_compression(parquet_compression)
            .build();
        let write_result = (|| -> Result<()> {
            // ArrowWriter::close consumes the file and returns metadata,
            // so keep a cloned handle for the fsync.
            let sync_handle = file.try_clone().context("Failed to clone parquet file")?;
            let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(props))
                .context("Failed to create ArrowWriter")?;
            writer
                .write(&batch)
                .context("Failed to write RecordBatch to parquet")?;
            writer.close().context("Failed to close parquet writer")?;
            sync_handle
                .sync_all()
                .with_context(|| format!("Failed to fsync parquet file: {}", tmp_path.display()))?;
            std::fs::rename(&tmp_path, &file_path).with_context(|| {
                format!("Failed to publish parquet file: {}", file_path.display())
            })?;
            // Fsync the directory so the rename itself is durable.
            #[cfg(unix)]
            File::open(&part_dir)
                .and_then(|dir| dir.sync_all())
                .with_context(|| format!("Failed to fsync parquet dir: {}", part_dir.display()))?;
            Ok(())
        })();
        if write_result.is_err() {
            let _ = std::fs::remove_file(&tmp_path);
        }
        write_result?;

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
            output_dir: Some(dir.path().to_string_lossy().into_owned()),
            max_rows: Some(100),
            flush_interval: Some(3600),
            compression: Some("none".to_string()),
        })
        .unwrap();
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

    /// Flush publishes atomically (tmp + fsync + rename): after a
    /// successful flush only the final .parquet remains, no temp file
    /// a reader could mistake for a batch.
    #[tokio::test]
    async fn flush_publishes_atomically_without_temp_files() {
        fn collect(dir: &Path, out: &mut Vec<PathBuf>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    collect(&path, out);
                } else {
                    out.push(path);
                }
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let sink = ParquetSink::new(&ParquetArgs {
            output_dir: Some(dir.path().to_string_lossy().into_owned()),
            max_rows: Some(100),
            flush_interval: Some(3600),
            compression: Some("none".to_string()),
        })
        .unwrap();
        let env = HashMap::from([(PGX_LSN.to_string(), "0/2A".to_string())]);
        sink.send_wal(&insert_json("0/2A#0"), &env).await.unwrap();
        sink.flush().await.unwrap();
        let mut files = Vec::new();
        collect(dir.path(), &mut files);
        assert_eq!(files.len(), 1, "only the published file: {files:?}");
        assert_eq!(files[0].extension().unwrap(), "parquet");
    }

    /// Buffered events are not durable: the session ack must stay capped
    /// at the last flushed position until a flush empties the buffers.
    #[tokio::test]
    async fn buffered_events_cap_durable_lsn_until_flush() {
        let dir = tempfile::tempdir().unwrap();
        let sink = ParquetSink::new(&ParquetArgs {
            output_dir: Some(dir.path().to_string_lossy().into_owned()),
            max_rows: Some(100),
            flush_interval: Some(3600),
            compression: Some("none".to_string()),
        })
        .unwrap();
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
            output_dir: Some(blocker.to_string_lossy().into_owned()),
            max_rows: Some(1),
            flush_interval: Some(3600),
            compression: Some("none".to_string()),
        })
        .unwrap();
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

    /// Row count and flush interval alone do not bound memory (large
    /// rows, many tables): reaching the byte budget flushes even when
    /// neither trigger is near.
    #[tokio::test]
    async fn byte_budget_flushes_before_row_or_time_trigger() {
        let dir = tempfile::tempdir().unwrap();
        let json = insert_json("0/2A#0");
        let sink = ParquetSink::new(&ParquetArgs {
            output_dir: Some(dir.path().to_string_lossy().into_owned()),
            max_rows: Some(100_000),
            flush_interval: Some(3600),
            compression: Some("none".to_string()),
        })
        .unwrap()
        .with_max_buffer_bytes(json.len());
        let env = HashMap::from([(PGX_LSN.to_string(), "0/2A".to_string())]);
        sink.send_wal(&json, &env).await.unwrap();
        assert_eq!(
            sink.durable_lsn(),
            None,
            "byte budget reached: flushed without waiting for rows/time"
        );
        assert!(!find_parquet(dir.path()).as_os_str().is_empty());
    }

    #[test]
    fn invalid_compression_is_rejected_at_construction() {
        // A typo used to silently fall back to snappy at flush time.
        let args = ParquetArgs {
            output_dir: Some("./unused".to_string()),
            max_rows: Some(1),
            flush_interval: Some(1),
            compression: Some("gzip".to_string()),
        };
        assert!(ParquetSink::new(&args).is_err());
    }
}
