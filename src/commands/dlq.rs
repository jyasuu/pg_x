//! `pgx dlq` — inspect, replay, and purge the dead-letter queue.
//!
//! Replay never reconstructs credentials: DLQ records deliberately store no
//! secrets, so replaying to the *original* sink only works when the stored
//! non-secret target is sufficient (a webhook URL without auth/query
//! tokens, stdout). For every other sink the operator names an explicit
//! replay sink (`stdout`, `webhook --url …`, `shell --command …`,
//! `rabbitmq`, `kafka`, `nats`, `elasticsearch`, `postgres`, `parquet`,
//! `iceberg`) and
//! supplies any credentials there. A shell command is only ever taken from
//! the operator's own command line, never from the DLQ file; the payload is
//! passed via environment variables, never interpolated into the command.

use anyhow::{Context, Result};
use clap::{Args, Subcommand};
use serde_json::Value;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use tracing::warn;

use crate::dlq::{
    default_dlq_path, deliver_with_retry, DeliveryOutcome, DlqRecord, DlqStore, RetryPolicy,
};
use crate::utils::config::DlqConfig;
use crate::utils::signal::parse_key_val;

#[derive(Args)]
pub struct DlqArgs {
    /// DLQ file to operate on (default: [dlq].path from config, else
    /// ~/.pgx/dlq.jsonl).
    #[arg(long = "path", env = "PGX_DLQ_PATH", global = true)]
    pub path: Option<PathBuf>,

    #[command(subcommand)]
    pub command: DlqCommand,
}

#[derive(Subcommand)]
pub enum DlqCommand {
    /// List dead-lettered events.
    List(ListArgs),
    /// Replay dead-lettered events to a sink. Successfully replayed records
    /// are removed; failures stay with an incremented replay count.
    Replay(ReplayArgs),
    /// Remove dead-lettered events without replaying them.
    Purge(PurgeArgs),
}

#[derive(Args)]
pub struct ListArgs {
    /// Maximum records to show (default: all).
    #[arg(long)]
    pub limit: Option<usize>,
    /// Emit records as JSON instead of a table.
    #[arg(long, default_value_t = false)]
    pub json: bool,
}

#[derive(Args)]
pub struct ReplayArgs {
    /// Replay only the record with this id.
    #[arg(long)]
    pub id: Option<String>,
    /// Maximum records to replay (default: all).
    #[arg(long)]
    pub limit: Option<usize>,
    /// Retries after the first replay attempt per record (default 3).
    #[arg(long = "max-retries")]
    pub max_retries: Option<u32>,
    /// Base replay-retry delay in milliseconds (default 500).
    #[arg(long = "retry-base-ms")]
    pub retry_base_ms: Option<u64>,
    /// Cap for the replay-retry delay in milliseconds (default 30000).
    #[arg(long = "retry-max-ms")]
    pub retry_max_ms: Option<u64>,

    /// Replay sink. Omit to replay to the original sink when its stored
    /// non-secret target is sufficient (webhook/stdout only).
    #[command(subcommand)]
    pub sink: Option<ReplaySink>,
}

#[derive(Subcommand, Clone)]
pub enum ReplaySink {
    /// Print each payload as JSON to stdout.
    Stdout,
    /// POST each payload as JSON to a webhook URL. An `Idempotency-Key`
    /// header carries the event's idempotency key (or DLQ record id).
    #[cfg(feature = "webhook")]
    Webhook(ReplayWebhookArgs),
    /// Run a shell command per record; payload in $PGX_PAYLOAD, plus
    /// $PGX_DLQ_ID / $PGX_SOURCE / $PGX_SINK_KIND (and $PGX_CHANNEL /
    /// $PGX_TOPIC / $PGX_LSN when recorded).
    Shell(ReplayShellArgs),
    /// Publish each payload to RabbitMQ; AMQP `message_id` and the
    /// `pgx-event-id` header carry the event's stable id.
    #[cfg(feature = "rabbitmq")]
    Rabbitmq(ReplayRabbitmqArgs),
    /// Produce each payload to Kafka (idempotent producer); the
    /// `pgx-event-id` header carries the event's stable id.
    #[cfg(feature = "kafka")]
    Kafka(ReplayKafkaArgs),
    /// Publish each payload to NATS JetStream; `Nats-Msg-Id` carries the
    /// event's stable id (JetStream duplicate window).
    #[cfg(feature = "nats")]
    Nats(ReplayNatsArgs),
    /// Index each payload in Elasticsearch under the event's stable id
    /// as `_id` (replay overwrites, never duplicates).
    #[cfg(feature = "elasticsearch")]
    Elasticsearch(ReplayElasticsearchArgs),
    /// Apply each payload as a WAL event to a PostgreSQL target, through
    /// the same applier as `replicate postgres` (INSERTs default to
    /// ON CONFLICT DO NOTHING, so a redelivered replay is a no-op).
    /// Payloads that are not WAL events fail and stay in the DLQ.
    Postgres(ReplayPostgresArgs),
    /// Write all selected records as one batch of Parquet files (grouped
    /// by table, `_pgx_event_id` column carried). Records are removed
    /// only after the batch flush succeeds; a failed flush keeps every
    /// record. Payloads that are not WAL events fail and stay in the DLQ.
    #[cfg(feature = "parquet")]
    Parquet(ReplayParquetArgs),
    /// Write all selected records as one Iceberg batch (in-memory
    /// catalog, same as `replicate iceberg`: data files are written,
    /// table metadata does not survive the process). Records are
    /// removed only after the batch flush succeeds.
    #[cfg(feature = "iceberg")]
    Iceberg(ReplayIcebergArgs),
}

#[cfg(feature = "parquet")]
#[derive(Args, Clone)]
pub struct ReplayParquetArgs {
    /// Output directory for the Parquet files (same layout as
    /// `replicate parquet`).
    #[arg(long, default_value = "./parquet_output")]
    pub output_dir: String,
    #[arg(long, default_value = "snappy")]
    pub compression: String,
}

#[cfg(feature = "iceberg")]
#[derive(Args, Clone)]
pub struct ReplayIcebergArgs {
    /// Warehouse path for the Iceberg data files.
    #[arg(long, default_value = "./iceberg_warehouse")]
    pub warehouse_path: String,
    #[arg(long, default_value = "default")]
    pub namespace: String,
    #[arg(long, default_value = "snappy")]
    pub compression: String,
}

#[derive(Args, Clone)]
pub struct ReplayPostgresArgs {
    /// Target PostgreSQL connection URL.
    #[arg(long = "target-url", env = "PGX_REPLICATE_TARGET_URL")]
    pub target_url: String,
    /// Schema/table mapping (src_schema.src_table=tgt_schema.tgt_table, repeatable).
    #[arg(long = "schema-map")]
    pub schema_map: Vec<String>,
    /// INSERT conflict behaviour on the target (same as `replicate postgres`).
    #[arg(long = "on-conflict", value_enum, default_value_t = crate::commands::replicate::OnConflict::DoNothing)]
    pub on_conflict: crate::commands::replicate::OnConflict,
}

#[cfg(feature = "rabbitmq")]
#[derive(Args, Clone)]
pub struct ReplayRabbitmqArgs {
    #[arg(
        long,
        env = "AMQP_URL",
        default_value = "amqp://guest:guest@localhost:5672/%2F"
    )]
    pub amqp_url: String,
    #[arg(long, default_value = "pgx")]
    pub exchange: String,
    #[arg(long, default_value = "pgx.wal")]
    pub routing_key: String,
}

#[cfg(feature = "kafka")]
#[derive(Args, Clone)]
pub struct ReplayKafkaArgs {
    #[arg(long, env = "KAFKA_BROKERS", default_value = "localhost:9092")]
    pub brokers: String,
    #[arg(long, default_value = "pgx-wal")]
    pub topic: String,
}

#[cfg(feature = "nats")]
#[derive(Args, Clone)]
pub struct ReplayNatsArgs {
    #[arg(long, env = "NATS_URL", default_value = "nats://localhost:4222")]
    pub nats_url: String,
    #[arg(long, default_value = "pgx.wal")]
    pub subject: String,
    /// Create the JetStream stream capturing the subject if missing.
    #[arg(long)]
    pub create_stream: bool,
    /// JetStream stream capturing the subject (used with
    /// --create-stream; default: pgx-events).
    #[arg(long)]
    pub stream: Option<String>,
}

#[cfg(feature = "elasticsearch")]
#[derive(Args, Clone)]
pub struct ReplayElasticsearchArgs {
    #[arg(
        long,
        env = "ELASTICSEARCH_URL",
        default_value = "http://localhost:9200"
    )]
    pub es_url: String,
    #[arg(long, default_value = "pgx-events")]
    pub index: String,
}

#[cfg(feature = "webhook")]
#[derive(Args, Clone)]
pub struct ReplayWebhookArgs {
    // Distinct id from the global -U/--url; see replicate WebhookArgs.
    #[arg(long = "url", id = "webhook_url", env = "WEBHOOK_URL")]
    pub url: String,
    #[arg(long = "header", value_parser = parse_key_val)]
    pub headers: Vec<(String, String)>,
}

#[derive(Args, Clone)]
pub struct ReplayShellArgs {
    #[arg(long)]
    pub command: String,
    #[arg(long = "env", value_parser = parse_key_val)]
    pub envs: Vec<(String, String)>,
}

#[derive(Args)]
pub struct PurgeArgs {
    /// Purge only the record with this id.
    #[arg(long)]
    pub id: Option<String>,
    /// Confirm purging all records (required without --id).
    #[arg(long, default_value_t = false)]
    pub yes: bool,
}

pub async fn run(args: DlqArgs, cfg: Option<&DlqConfig>) -> Result<()> {
    if args.path.as_deref() == Some(std::path::Path::new("")) {
        anyhow::bail!(
            "invalid --path: must not be empty (check for an unset env var; \
             omit --path for the configured/default DLQ file)"
        );
    }
    let path = args
        .path
        .clone()
        .or_else(|| {
            cfg.and_then(|c| c.path.as_ref()).map(|p| {
                if let Some(rest) = p.strip_prefix("~/") {
                    if let Some(home) = dirs::home_dir() {
                        return home.join(rest);
                    }
                }
                PathBuf::from(p)
            })
        })
        .or_else(default_dlq_path)
        .context("Cannot resolve DLQ path (no home directory); pass --path")?;
    let store = Arc::new(DlqStore::new(path));

    match args.command {
        DlqCommand::List(a) => list(&store, &a),
        DlqCommand::Purge(a) => purge(&store, &a),
        DlqCommand::Replay(a) => replay(&store, &a).await,
    }
}

/// `--limit 0` selects nothing: list would show a count with no records
/// and replay would print "Nothing to replay" and exit 0 over a non-empty
/// DLQ, which scripts read as success. Omit `--limit` for "all".
fn validate_limit(limit: Option<usize>) -> Result<()> {
    if limit == Some(0) {
        anyhow::bail!("--limit must be at least 1 (omit --limit to select all records)");
    }
    Ok(())
}

/// An empty `--id` (unset env var expanded into the flag) matches no
/// record; name the flag instead of reporting a missing record.
fn validate_id(id: Option<&str>) -> Result<()> {
    crate::utils::validate_destination_name("--id", id)
}

/// Empty replay destination names/URLs fail before connecting (and
/// before the empty-DLQ early return): `--exchange ''` is AMQP's
/// default exchange, silently rerouting replayed records to the
/// queue named by the routing key; the rest fail only after
/// connecting, or report "Nothing to replay" exit 0 over a
/// misconfigured sink. An empty `--routing-key` stays legal AMQP,
/// matching replicate/listen.
fn validate_replay_sink(sink: Option<&ReplaySink>) -> Result<()> {
    use crate::utils::validate_destination_name as v;
    match sink {
        None | Some(ReplaySink::Stdout) => {}
        #[cfg(feature = "webhook")]
        Some(ReplaySink::Webhook(a)) => v("--url", Some(&a.url))?,
        Some(ReplaySink::Shell(a)) => {
            crate::downstream::delivery::shell::validate_shell_command(&a.command)?;
        }
        #[cfg(feature = "rabbitmq")]
        Some(ReplaySink::Rabbitmq(a)) => {
            v("--amqp-url", Some(&a.amqp_url))?;
            v("--exchange", Some(&a.exchange))?;
        }
        #[cfg(feature = "kafka")]
        Some(ReplaySink::Kafka(a)) => {
            v("--brokers", Some(&a.brokers))?;
            v("--topic", Some(&a.topic))?;
        }
        #[cfg(feature = "nats")]
        Some(ReplaySink::Nats(a)) => {
            v("--nats-url", Some(&a.nats_url))?;
            v("--subject", Some(&a.subject))?;
            v("--stream", a.stream.as_deref())?;
            if a.stream.is_some() && !a.create_stream {
                anyhow::bail!(
                    "--stream has no effect without --create-stream: \
                     publishing goes to the subject, and the stream name is only \
                     used when provisioning it. Add --create-stream or drop --stream"
                );
            }
        }
        #[cfg(feature = "elasticsearch")]
        Some(ReplaySink::Elasticsearch(a)) => {
            v("--es-url", Some(&a.es_url))?;
            v("--index", Some(&a.index))?;
        }
        Some(ReplaySink::Postgres(a)) => {
            v("--target-url", Some(&a.target_url))?;
            crate::commands::replicate::parse_schema_map(&a.schema_map)?;
        }
        #[cfg(feature = "parquet")]
        Some(ReplaySink::Parquet(a)) => {
            v("--output-dir", Some(&a.output_dir))?;
            crate::utils::validate_parquet_compression(&a.compression)?;
        }
        #[cfg(feature = "iceberg")]
        Some(ReplaySink::Iceberg(a)) => {
            v("--warehouse-path", Some(&a.warehouse_path))?;
            v("--namespace", Some(&a.namespace))?;
            crate::utils::validate_parquet_compression(&a.compression)?;
        }
    }
    Ok(())
}

fn list(store: &DlqStore, args: &ListArgs) -> Result<()> {
    validate_limit(args.limit)?;
    // Index only (summaries + offsets): listing a huge DLQ must not load
    // every payload. JSON output loads just the shown records.
    let (entries, corrupt) = store.index()?;
    if corrupt > 0 {
        warn!(corrupt, path = %store.path().display(),
            "Skipped corrupt DLQ lines (torn write?)");
    }
    let shown: Vec<_> = entries
        .iter()
        .take(args.limit.unwrap_or(usize::MAX))
        .collect();
    if args.json {
        let records: Vec<DlqRecord> = shown.iter().map(|e| store.load(e)).collect::<Result<_>>()?;
        crate::println_or_exit!("{}", serde_json::to_string_pretty(&records)?);
        return Ok(());
    }
    if entries.is_empty() {
        crate::println_or_exit!("DLQ is empty ({})", store.path().display());
        return Ok(());
    }
    crate::println_or_exit!(
        "{} dead-lettered event(s) in {}",
        entries.len(),
        store.path().display()
    );
    for r in shown {
        crate::println_or_exit!(
            "{}  {}  source={} sink={}{} attempts={} replay_attempts={} error={}",
            r.id,
            r.created_at,
            r.source,
            r.sink_kind,
            r.sink_target
                .as_deref()
                .map(|t| format!(" target={t}"))
                .unwrap_or_default(),
            r.attempts,
            r.replay_attempts,
            r.last_error,
        );
    }
    Ok(())
}

fn purge(store: &DlqStore, args: &PurgeArgs) -> Result<()> {
    validate_id(args.id.as_deref())?;
    match &args.id {
        Some(id) => {
            let (entries, _) = store.index()?;
            if !entries.iter().any(|r| &r.id == id) {
                anyhow::bail!("No DLQ record with id {id}");
            }
            store.remove(id)?;
            crate::println_or_exit!("Purged DLQ record {id}");
            Ok(())
        }
        None => {
            if !args.yes {
                anyhow::bail!(
                    "Refusing to purge all DLQ records without --yes \
                     (or purge one record with --id)"
                );
            }
            let n = store.purge()?;
            crate::println_or_exit!("Purged {n} DLQ record(s)");
            Ok(())
        }
    }
}

async fn replay(store: &Arc<DlqStore>, args: &ReplayArgs) -> Result<()> {
    validate_limit(args.limit)?;
    // Validate sink options before the empty-DLQ early return: a typo'd
    // --compression must fail even when there is nothing to replay,
    // or scripts read exit 0 as "replay configured correctly".
    validate_id(args.id.as_deref())?;
    validate_replay_sink(args.sink.as_ref())?;
    let policy = RetryPolicy {
        max_retries: args.max_retries.unwrap_or(3),
        base_ms: args.retry_base_ms.unwrap_or(500),
        max_ms: args.retry_max_ms.unwrap_or(30_000),
    };
    crate::utils::backoff::validate(
        policy.base_ms,
        policy.max_ms,
        "--retry-base-ms",
        "--retry-max-ms",
    )?;
    // Select from the index, then load only the selected payloads:
    // `--id` / `--limit` replay of a huge DLQ stays bounded.
    let (entries, corrupt) = store.index()?;
    if corrupt > 0 {
        warn!(corrupt, "Skipped corrupt DLQ lines during replay");
    }
    // An explicit --id that matches nothing is an operator error (typo,
    // already replayed/purged), not a successful no-op: scripts must not
    // read exit 0 as "that record was replayed". Same contract as purge.
    if let Some(id) = &args.id {
        if !entries.iter().any(|r| &r.id == id) {
            anyhow::bail!("No DLQ record with id {id}");
        }
    }
    let selected: Vec<DlqRecord> = entries
        .iter()
        .filter(|r| args.id.as_deref().is_none_or(|id| r.id == id))
        .take(args.limit.unwrap_or(usize::MAX))
        .map(|e| store.load(e))
        .collect::<Result<_>>()?;
    if selected.is_empty() {
        crate::println_or_exit!("Nothing to replay");
        return Ok(());
    }

    // Parquet/iceberg are batch sinks: bounded chunks, records removed
    // only after their chunk's flush succeeds (per-record removal would
    // either write a file per record or remove records still buffered).
    #[cfg(any(feature = "parquet", feature = "iceberg"))]
    if let Some(batch_sink) = prepare_batch_replay_sink(args.sink.as_ref()).await? {
        let summary = replay_batch(store, &selected, &policy, batch_sink).await;
        crate::println_or_exit!(
            "Replayed {} record(s): {} delivered, {} failed (kept in DLQ)",
            selected.len(),
            summary.delivered,
            summary.failed
        );
        if summary.failed > 0 {
            anyhow::bail!("{} DLQ record(s) failed to replay", summary.failed);
        }
        return Ok(());
    }

    let sink = Arc::new(prepare_replay_sink(args.sink.as_ref()).await?);
    let summary = replay_records(store, &selected, &policy, |record| {
        let sink = Arc::clone(&sink);
        async move { deliver_to_replay_sink(&sink, &record).await }
    })
    .await;

    crate::println_or_exit!(
        "Replayed {} record(s): {} delivered, {} failed (kept in DLQ)",
        selected.len(),
        summary.delivered,
        summary.failed
    );
    if summary.failed > 0 {
        anyhow::bail!("{} DLQ record(s) failed to replay", summary.failed);
    }
    Ok(())
}

pub struct ReplaySummary {
    pub delivered: usize,
    pub failed: usize,
}

/// Replay `records` through `deliver`, with retry/backoff per record.
/// Success removes the record (tombstone); failure keeps it with
/// `replay_attempts` incremented and `last_error` updated. One record's
/// failure does not stop the rest.
pub async fn replay_records<F, Fut>(
    store: &Arc<DlqStore>,
    records: &[DlqRecord],
    policy: &RetryPolicy,
    mut deliver: F,
) -> ReplaySummary
where
    F: FnMut(DlqRecord) -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    let mut summary = ReplaySummary {
        delivered: 0,
        failed: 0,
    };
    for record in records {
        let record_for_attempt = record.clone();
        let outcome = deliver_with_retry(policy, &record.sink_kind, || {
            deliver(record_for_attempt.clone())
        })
        .await;
        match outcome {
            DeliveryOutcome::Delivered { .. } => {
                match store.remove(&record.id) {
                    Ok(()) => summary.delivered += 1,
                    Err(e) => {
                        // Delivered but not removed: a later replay would
                        // redeliver. Surface loudly; idempotency keys are
                        // the receiver-side guard.
                        warn!(id = %record.id, error = %e,
                            "Replay delivered but DLQ removal failed; record kept and may redeliver");
                        summary.failed += 1;
                    }
                }
            }
            DeliveryOutcome::Failed { error, .. } => {
                let mut updated = record.clone();
                updated.replay_attempts += 1;
                updated.last_error = crate::dlq::redact_secrets(&format!("{error:#}"));
                if let Err(e) = store.update(&updated) {
                    warn!(id = %record.id, error = %e,
                        "Failed to update DLQ record after failed replay");
                }
                warn!(id = %record.id, error = %error, "DLQ replay failed; record kept");
                summary.failed += 1;
            }
        }
    }
    summary
}

/// Build the batch sink for `parquet`/`iceberg` replay, or `None` for
/// per-record sinks. `max_rows`/`flush_interval`/byte budget are set so
/// nothing flushes early: `replay_batch` chunks the selection itself
/// (bounded rows/bytes per flush) and calls `flush` per chunk.
#[cfg(any(feature = "parquet", feature = "iceberg"))]
async fn prepare_batch_replay_sink(
    sink: Option<&ReplaySink>,
) -> Result<Option<Arc<dyn crate::commands::replicate::WalSink>>> {
    Ok(match sink {
        #[cfg(feature = "parquet")]
        Some(ReplaySink::Parquet(a)) => Some(Arc::new(
            crate::commands::replicate::ParquetSink::new(
                &crate::commands::replicate::ParquetArgs {
                    output_dir: Some(a.output_dir.clone()),
                    max_rows: Some(usize::MAX),
                    flush_interval: Some(3600),
                    compression: Some(a.compression.clone()),
                },
            )?
            .with_max_buffer_bytes(usize::MAX),
        )
            as Arc<dyn crate::commands::replicate::WalSink>),
        #[cfg(feature = "iceberg")]
        Some(ReplaySink::Iceberg(a)) => {
            // The memory catalog does not create the warehouse directory.
            std::fs::create_dir_all(&a.warehouse_path)?;
            Some(Arc::new(
                crate::commands::replicate::IcebergSink::new(
                    &crate::commands::replicate::IcebergArgs {
                        warehouse_path: Some(a.warehouse_path.clone()),
                        namespace: Some(a.namespace.clone()),
                        max_rows: Some(usize::MAX),
                        flush_interval: Some(3600),
                        compression: Some(a.compression.clone()),
                    },
                )
                .await?
                .with_max_buffer_bytes(usize::MAX),
            )
                as Arc<dyn crate::commands::replicate::WalSink>)
        }
        _ => None,
    })
}

/// Chunk bounds for batch replay, mirroring the streaming sinks'
/// defaults: one flush holds at most this many rows / payload bytes, so
/// replaying a huge DLQ cannot buffer the whole selection in memory.
/// A single record larger than the byte bound forms its own chunk.
#[cfg(any(feature = "parquet", feature = "iceberg"))]
const BATCH_REPLAY_MAX_ROWS: usize = 100_000;
#[cfg(any(feature = "parquet", feature = "iceberg"))]
const BATCH_REPLAY_MAX_BYTES: usize = 64 * 1024 * 1024;

/// Split `records` into chunk ranges bounded by rows and estimated
/// payload bytes (serialized JSON length). Pure for testability.
#[cfg(any(feature = "parquet", feature = "iceberg"))]
fn batch_replay_chunks(
    records: &[DlqRecord],
    max_rows: usize,
    max_bytes: usize,
) -> Vec<std::ops::Range<usize>> {
    let mut chunks = Vec::new();
    let mut start = 0;
    let mut bytes = 0usize;
    for (i, record) in records.iter().enumerate() {
        let size = serde_json::to_string(&record.payload).map_or(0, |j| j.len());
        if i > start && (i - start >= max_rows || bytes.saturating_add(size) > max_bytes) {
            chunks.push(start..i);
            start = i;
            bytes = 0;
        }
        bytes = bytes.saturating_add(size);
    }
    if start < records.len() {
        chunks.push(start..records.len());
    }
    chunks
}

/// Batch replay for parquet/iceberg: parse every selected record as a WAL
/// event first (non-WAL payloads fail individually and stay), then write
/// the rest in bounded chunks (see `BATCH_REPLAY_MAX_*`), one flush per
/// chunk. Records are removed only after their chunk's flush succeeds; a
/// failed chunk (after retries) keeps its records with
/// `replay_attempts` incremented, earlier chunks stay delivered. A retry
/// after a partially written flush can rewrite a table — rows carry
/// `_pgx_event_id`, dedupe on read, the same contract as streaming
/// redelivery.
#[cfg(any(feature = "parquet", feature = "iceberg"))]
async fn replay_batch(
    store: &Arc<DlqStore>,
    records: &[DlqRecord],
    policy: &RetryPolicy,
    sink: Arc<dyn crate::commands::replicate::WalSink>,
) -> ReplaySummary {
    let mut summary = ReplaySummary {
        delivered: 0,
        failed: 0,
    };
    let mut valid: Vec<DlqRecord> = Vec::new();
    for record in records {
        match replay_wal_event(record) {
            Ok(_) => valid.push(record.clone()),
            Err(e) => {
                let mut updated = record.clone();
                updated.replay_attempts += 1;
                updated.last_error = crate::dlq::redact_secrets(&format!("{e:#}"));
                if let Err(err) = store.update(&updated) {
                    warn!(id = %record.id, error = %err,
                        "Failed to update DLQ record after failed replay");
                }
                warn!(id = %record.id, error = %e, "DLQ replay failed; record kept");
                summary.failed += 1;
            }
        }
    }
    for range in batch_replay_chunks(&valid, BATCH_REPLAY_MAX_ROWS, BATCH_REPLAY_MAX_BYTES) {
        let chunk = &valid[range];
        let outcome = deliver_with_retry(policy, sink.name(), || {
            let sink = Arc::clone(&sink);
            let chunk: Vec<DlqRecord> = chunk.to_vec();
            async move {
                for record in &chunk {
                    let mut env = HashMap::new();
                    if let Some(lsn) = record.metadata.get("lsn") {
                        env.insert(crate::commands::replicate::PGX_LSN.to_string(), lsn.clone());
                    }
                    sink.send_wal(&serde_json::to_string(&record.payload)?, &env)
                        .await?;
                }
                sink.flush().await
            }
        })
        .await;
        match outcome {
            DeliveryOutcome::Delivered { .. } => {
                for record in chunk {
                    match store.remove(&record.id) {
                        Ok(()) => summary.delivered += 1,
                        Err(e) => {
                            warn!(id = %record.id, error = %e,
                                "Replay delivered but DLQ removal failed; record kept and may redeliver");
                            summary.failed += 1;
                        }
                    }
                }
            }
            DeliveryOutcome::Failed { error, .. } => {
                for record in chunk {
                    let mut updated = record.clone();
                    updated.replay_attempts += 1;
                    updated.last_error = crate::dlq::redact_secrets(&format!("{error:#}"));
                    if let Err(e) = store.update(&updated) {
                        warn!(id = %record.id, error = %e,
                            "Failed to update DLQ record after failed replay");
                    }
                    summary.failed += 1;
                }
                warn!(error = %error, "DLQ batch replay chunk failed; records kept");
            }
        }
    }
    summary
}

/// The body a replay sink receives for a record. For `listen` contract-mode
/// records the original sink received only the contract `data`, so replay
/// unwraps it the same way; everything else replays the stored payload.
fn replay_body(record: &DlqRecord) -> Value {
    if record.source == "listen"
        && record.metadata.get("mode").map(|m| m.as_str()) == Some("contract")
    {
        if let Some(payload) = record.payload.get("payload").and_then(|p| p.as_str()) {
            if let Some(contract) = crate::downstream::contract::ContractMessage::try_parse(payload)
            {
                return contract.data;
            }
        }
    }
    record.payload.clone()
}

/// A replay sink with its client connected once for the whole run
/// (per-record reconnects would multiply connection setup by DLQ depth
/// and, for Kafka, reset the idempotent-producer session per record).
enum PreparedSink {
    Original,
    Stdout,
    #[cfg(feature = "webhook")]
    Webhook(ReplayWebhookArgs),
    Shell(ReplayShellArgs),
    #[cfg(feature = "rabbitmq")]
    Rabbitmq {
        client: Box<crate::downstream::delivery::rabbitmq::Rabbitmq>,
        exchange: String,
        routing_key: String,
    },
    #[cfg(feature = "kafka")]
    Kafka {
        client: crate::downstream::delivery::kafka::Kafka,
        topic: String,
    },
    #[cfg(feature = "nats")]
    Nats {
        client: Box<crate::downstream::delivery::nats::Nats>,
        subject: String,
    },
    #[cfg(feature = "elasticsearch")]
    Elasticsearch {
        client: crate::downstream::delivery::elasticsearch::Elasticsearch,
        index: String,
    },
    Postgres(Box<tokio::sync::Mutex<crate::commands::replicate::PostgresApplier>>),
}

async fn prepare_replay_sink(sink: Option<&ReplaySink>) -> Result<PreparedSink> {
    Ok(match sink {
        None => PreparedSink::Original,
        Some(ReplaySink::Stdout) => PreparedSink::Stdout,
        #[cfg(feature = "webhook")]
        Some(ReplaySink::Webhook(a)) => {
            let headers: std::collections::HashMap<String, String> =
                a.headers.iter().cloned().collect();
            crate::downstream::delivery::webhook::validate_headers(&headers)?;
            PreparedSink::Webhook(a.clone())
        }
        Some(ReplaySink::Shell(a)) => {
            crate::downstream::delivery::shell::validate_shell_command(&a.command)?;
            crate::downstream::delivery::shell::validate_shell_envs(
                &a.envs,
                &[
                    "PGX_PAYLOAD",
                    "PGX_DLQ_ID",
                    "PGX_SOURCE",
                    "PGX_SINK_KIND",
                    "PGX_CHANNEL",
                    "PGX_TOPIC",
                    "PGX_LSN",
                ],
            )?;
            PreparedSink::Shell(a.clone())
        }
        #[cfg(feature = "rabbitmq")]
        Some(ReplaySink::Rabbitmq(a)) => {
            let client =
                crate::downstream::delivery::rabbitmq::Rabbitmq::connect(&a.amqp_url).await?;
            client.declare_exchange(&a.exchange).await?;
            PreparedSink::Rabbitmq {
                client: Box::new(client),
                exchange: a.exchange.clone(),
                routing_key: a.routing_key.clone(),
            }
        }
        #[cfg(feature = "kafka")]
        Some(ReplaySink::Kafka(a)) => PreparedSink::Kafka {
            client: crate::downstream::delivery::kafka::Kafka::connect(&a.brokers)?,
            topic: a.topic.clone(),
        },
        #[cfg(feature = "nats")]
        Some(ReplaySink::Nats(a)) => {
            let client = crate::downstream::delivery::nats::Nats::connect(&a.nats_url).await?;
            if a.create_stream {
                client
                    .ensure_stream(a.stream.as_deref().unwrap_or("pgx-events"), &a.subject)
                    .await?;
            }
            PreparedSink::Nats {
                client: Box::new(client),
                subject: a.subject.clone(),
            }
        }
        #[cfg(feature = "elasticsearch")]
        Some(ReplaySink::Elasticsearch(a)) => PreparedSink::Elasticsearch {
            client: crate::downstream::delivery::elasticsearch::Elasticsearch::new(&a.es_url)?,
            index: a.index.clone(),
        },
        #[cfg(feature = "parquet")]
        Some(ReplaySink::Parquet(_)) => {
            anyhow::bail!("parquet replay is a batch sink; handled in replay()")
        }
        #[cfg(feature = "iceberg")]
        Some(ReplaySink::Iceberg(_)) => {
            anyhow::bail!("iceberg replay is a batch sink; handled in replay()")
        }
        Some(ReplaySink::Postgres(a)) => {
            let args = crate::commands::replicate::PostgresArgs {
                target_url: Some(a.target_url.clone()),
                schema_map: a.schema_map.clone(),
                batch_size: Some(1),
                on_conflict: Some(a.on_conflict),
            };
            PreparedSink::Postgres(Box::new(tokio::sync::Mutex::new(
                crate::commands::replicate::PostgresApplier::connect(&args).await?,
            )))
        }
    })
}

/// The stable per-event identity a replay carries so receivers dedupe a
/// redelivered replay: the WAL `event_id` metadata wins, then the stored
/// idempotency key, then the DLQ record id.
#[cfg(any(
    test,
    feature = "rabbitmq",
    feature = "kafka",
    feature = "nats",
    feature = "elasticsearch",
    feature = "webhook"
))]
fn replay_event_id(record: &DlqRecord) -> &str {
    record
        .metadata
        .get("event_id")
        .map(String::as_str)
        .or(record.idempotency_key.as_deref())
        .unwrap_or(&record.id)
}

/// Parse a DLQ record's payload as a WAL event for `postgres` replay.
/// Only `replicate` records carry WAL-event payloads; anything else
/// (consume/listen payloads, contract-unwrapped data) is an error so the
/// record stays in the DLQ instead of being silently dropped.
fn replay_wal_event(record: &DlqRecord) -> Result<crate::replication::event::WalEvent> {
    serde_json::from_value(record.payload.clone()).with_context(|| {
        format!(
            "DLQ record {} payload is not a WAL event; postgres replay only \
             applies replicate records",
            record.id
        )
    })
}

async fn deliver_to_replay_sink(sink: &PreparedSink, record: &DlqRecord) -> Result<()> {
    match sink {
        PreparedSink::Stdout => {
            // Flush before Ok: replay removes the record on Ok, and
            // `println!` is block-buffered on pipes/files, so a crash
            // could lose a record already removed from the DLQ.
            crate::utils::write_stdout_line(&serde_json::to_string(&replay_body(record))?)
        }
        #[cfg(feature = "webhook")]
        PreparedSink::Webhook(a) => {
            let headers: HashMap<String, String> = a.headers.iter().cloned().collect();
            // Retries are handled by replay_records; one attempt here.
            let webhook = crate::downstream::delivery::webhook::Webhook::with_retries(0);
            // Same key the original delivery carried (event_id), not
            // the DLQ-internal dedupe key.
            let key = replay_event_id(record);
            webhook
                .post(&a.url, &headers, &replay_body(record), Some(key))
                .await
        }
        PreparedSink::Shell(a) => {
            let mut env: HashMap<String, String> = a.envs.iter().cloned().collect();
            let body = replay_body(record);
            env.insert(
                "PGX_PAYLOAD".to_string(),
                match &body {
                    Value::String(s) => s.clone(),
                    other => serde_json::to_string(other)?,
                },
            );
            env.insert("PGX_DLQ_ID".to_string(), record.id.clone());
            env.insert("PGX_SOURCE".to_string(), record.source.clone());
            env.insert("PGX_SINK_KIND".to_string(), record.sink_kind.clone());
            if let Some(channel) = record
                .payload
                .get("channel")
                .and_then(|c| c.as_str())
                .map(|s| s.to_string())
                .or_else(|| record.metadata.get("channel").cloned())
            {
                env.insert("PGX_CHANNEL".to_string(), channel);
            }
            if let Some(topic) = record.metadata.get("topic") {
                env.insert("PGX_TOPIC".to_string(), topic.clone());
            }
            if let Some(lsn) = record.metadata.get("lsn") {
                env.insert("PGX_LSN".to_string(), lsn.clone());
            }
            crate::downstream::delivery::shell::Shell::new(a.command.clone())
                .run(&env)
                .await
        }
        #[cfg(feature = "rabbitmq")]
        PreparedSink::Rabbitmq {
            client,
            exchange,
            routing_key,
        } => {
            let id = replay_event_id(record);
            let headers = vec![("pgx-event-id".to_string(), id.to_string())];
            let body = serde_json::to_string(&replay_body(record))?;
            client
                .publish_with_message_id(exchange, routing_key, &headers, body.as_bytes(), Some(id))
                .await
        }
        #[cfg(feature = "kafka")]
        PreparedSink::Kafka { client, topic } => {
            let id = replay_event_id(record);
            let headers = vec![("pgx-event-id".to_string(), id.to_string())];
            let key = record.metadata.get("table").map(String::as_str);
            let body = serde_json::to_string(&replay_body(record))?;
            client.send(topic, key, &headers, &body).await
        }
        #[cfg(feature = "nats")]
        PreparedSink::Nats { client, subject } => {
            let id = replay_event_id(record);
            let headers = vec![
                ("pgx-event-id".to_string(), id.to_string()),
                ("Nats-Msg-Id".to_string(), id.to_string()),
            ];
            let body = serde_json::to_string(&replay_body(record))?;
            client.publish(subject, &headers, body).await
        }
        #[cfg(feature = "elasticsearch")]
        PreparedSink::Elasticsearch { client, index } => {
            let body = replay_body(record);
            let doc = if body.is_object() {
                body
            } else {
                serde_json::json!({ "payload": body })
            };
            client
                .push(index, Some(replay_event_id(record)), &doc)
                .await
        }
        PreparedSink::Postgres(applier) => {
            let event = replay_wal_event(record)?;
            applier.lock().await.apply_event(&event).await
        }
        PreparedSink::Original => deliver_to_original_sink(record).await,
    }
}

/// Replay to the original sink using only the stored non-secret target.
/// Only webhook (URL without credentials/query) and stdout qualify; every
/// other sink needs an explicit replay sink so credentials come from the
/// operator, not the DLQ file.
async fn deliver_to_original_sink(record: &DlqRecord) -> Result<()> {
    if record.sink_kind == "stdout" {
        crate::utils::write_stdout_line(&serde_json::to_string(&replay_body(record))?)?;
        return Ok(());
    }
    #[cfg(feature = "webhook")]
    if record.sink_kind.starts_with("webhook") {
        let url = record.sink_target.as_deref().with_context(|| {
            format!(
                "DLQ record {} has no stored webhook target; specify a replay sink, \
                 e.g. `pgx dlq replay webhook --url <url>`",
                record.id
            )
        })?;
        let webhook = crate::downstream::delivery::webhook::Webhook::with_retries(0);
        let key = replay_event_id(record);
        return webhook
            .post(url, &HashMap::new(), &replay_body(record), Some(key))
            .await;
    }
    anyhow::bail!(
        "Cannot replay DLQ record {} to its original '{}' sink: credentials are \
         not stored in the DLQ. Specify a replay sink, e.g. \
         `pgx dlq replay webhook --url <url>`, `pgx dlq replay rabbitmq`, \
         `pgx dlq replay kafka`, `pgx dlq replay nats`, \
         `pgx dlq replay elasticsearch`, \
         `pgx dlq replay postgres --target-url <url>`, \
         `pgx dlq replay parquet --output-dir <dir>`, \
         `pgx dlq replay shell --command <cmd>`, \
         or `pgx dlq replay stdout`",
        record.id,
        record.sink_kind
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dlq::{deliver_with_retry, DeliveryOutcome};
    use serde_json::json;
    use std::sync::atomic::{AtomicU32, Ordering};

    fn fast_policy() -> RetryPolicy {
        RetryPolicy {
            max_retries: 2,
            base_ms: 1,
            max_ms: 2,
        }
    }

    /// End-to-end: sink fails → retries exhaust → DLQ → replay succeeds →
    /// DLQ empty. Then: replay failure keeps the record with the count
    /// incremented.
    #[tokio::test]
    async fn failure_to_dlq_to_successful_replay_clears_dlq() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(DlqStore::new(dir.path().join("dlq.jsonl")));
        let policy = fast_policy();

        // Sink is down: delivery fails after retries.
        let outcome = deliver_with_retry(&policy, "webhook-simple", || async {
            anyhow::bail!("connection refused")
        })
        .await;
        let DeliveryOutcome::Failed { attempts, error } = outcome else {
            panic!("delivery must fail");
        };
        assert_eq!(attempts, 3);
        let record = DlqRecord::new(
            "listen",
            "webhook-simple",
            json!({"channel": "orders", "payload": "{}", "pid": 1}),
            attempts,
            &format!("{error:#}"),
        )
        .with_target(Some("https://hooks.example.com/x".to_string()));
        store.append(&record).unwrap();
        assert_eq!(store.list().unwrap().0.len(), 1);

        // Sink recovers: replay delivers and clears the DLQ.
        let delivered = Arc::new(AtomicU32::new(0));
        let delivered2 = Arc::clone(&delivered);
        let records = store.list().unwrap().0;
        let summary = replay_records(&store, &records, &policy, |_r| {
            let delivered = Arc::clone(&delivered2);
            async move {
                delivered.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        })
        .await;
        assert_eq!(summary.delivered, 1);
        assert_eq!(summary.failed, 0);
        assert_eq!(delivered.load(Ordering::SeqCst), 1);
        assert!(store.list().unwrap().0.is_empty(), "DLQ must be empty");
    }

    #[tokio::test]
    async fn failed_replay_keeps_record_and_increments_count() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(DlqStore::new(dir.path().join("dlq.jsonl")));
        let policy = fast_policy();
        let record = DlqRecord::new("consume", "webhook", json!({"a": 1}), 4, "down")
            .with_idempotency_key(Some("msg-42".to_string()));
        store.append(&record).unwrap();

        let records = store.list().unwrap().0;
        let summary = replay_records(&store, &records, &policy, |_r| async {
            anyhow::bail!("still down")
        })
        .await;
        assert_eq!(summary.delivered, 0);
        assert_eq!(summary.failed, 1);

        let (records, _) = store.list().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].id, record.id);
        assert_eq!(records[0].replay_attempts, 1);
        assert!(records[0].last_error.contains("still down"));
        assert_eq!(records[0].idempotency_key.as_deref(), Some("msg-42"));
    }

    /// `replay --id <missing>` must fail loudly (exit 1 via main), not
    /// print "Nothing to replay" and exit 0 — a typo'd id in a script
    /// would otherwise read as a successful replay. Purge --id already
    /// behaves this way. An empty DLQ without --id stays a clean no-op.
    #[tokio::test]
    async fn replay_with_unknown_id_fails_instead_of_silent_noop() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(DlqStore::new(dir.path().join("dlq.jsonl")));
        let record = DlqRecord::new("consume", "webhook", json!({"a": 1}), 4, "down");
        store.append(&record).unwrap();

        let args = |id: Option<String>| ReplayArgs {
            id,
            limit: None,
            max_retries: Some(0),
            retry_base_ms: Some(1),
            retry_max_ms: Some(1),
            sink: Some(ReplaySink::Stdout),
        };
        let err = replay(&store, &args(Some("no-such-id".to_string())))
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("No DLQ record with id no-such-id"));
        // The real record is untouched by the failed lookup.
        assert_eq!(store.list().unwrap().0.len(), 1);
        // Known id replays (stdout sink) and clears the record.
        replay(&store, &args(Some(record.id.clone())))
            .await
            .unwrap();
        assert!(store.list().unwrap().0.is_empty());
        // No --id on an empty DLQ is still a successful no-op.
        replay(&store, &args(None)).await.unwrap();
    }

    #[test]
    fn zero_limit_is_rejected_instead_of_silent_noop() {
        let err = validate_limit(Some(0)).unwrap_err().to_string();
        assert!(err.contains("--limit"), "{err}");
        assert!(validate_limit(None).is_ok());
        assert!(validate_limit(Some(1)).is_ok());
    }

    #[test]
    fn replay_event_id_prefers_wal_event_id_then_key_then_record() {
        let with_meta = DlqRecord::new("replicate", "kafka", json!({}), 4, "down")
            .with_idempotency_key(Some("replicate:0/1#0:kafka".to_string()))
            .with_metadata("event_id", "0/1#0");
        assert_eq!(replay_event_id(&with_meta), "0/1#0");
        let key_only = DlqRecord::new("consume", "nats", json!({}), 4, "down")
            .with_idempotency_key(Some("msg-42".to_string()));
        assert_eq!(replay_event_id(&key_only), "msg-42");
        let bare = DlqRecord::new("consume", "rabbitmq", json!({}), 4, "down");
        assert_eq!(replay_event_id(&bare), bare.id);
    }

    /// ES replay indexes under the stable event id as `_id`, so replaying
    /// twice overwrites instead of duplicating. Mock ES captures the
    /// `_bulk` request body.
    #[cfg(feature = "elasticsearch")]
    #[tokio::test]
    async fn elasticsearch_replay_uses_stable_doc_id() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel::<String>();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = Vec::new();
            let mut chunk = [0u8; 4096];
            let mut need = None;
            loop {
                let n = sock.read(&mut chunk).await.unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&chunk[..n]);
                if need.is_none() {
                    let text = String::from_utf8_lossy(&buf);
                    if let Some(pos) = text.find("\r\n\r\n") {
                        let len: usize = text[..pos]
                            .lines()
                            .find_map(|l| {
                                l.to_lowercase()
                                    .strip_prefix("content-length:")
                                    .map(|v| v.trim().parse().unwrap_or(0))
                            })
                            .unwrap_or(0);
                        need = Some(pos + 4 + len);
                    }
                }
                if need.is_some_and(|need| buf.len() >= need) {
                    break;
                }
            }
            let body = r#"{"errors":false,"items":[{"index":{"status":201}}]}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            sock.write_all(resp.as_bytes()).await.unwrap();
            let _ = tx.send(String::from_utf8_lossy(&buf).into_owned());
        });

        let sink = prepare_replay_sink(Some(&ReplaySink::Elasticsearch(ReplayElasticsearchArgs {
            es_url: format!("http://{addr}"),
            index: "pgx-events".to_string(),
        })))
        .await
        .unwrap();
        let record = DlqRecord::new("replicate", "elasticsearch", json!({"id": 7}), 4, "down")
            .with_metadata("event_id", "0/1A2B#0");
        deliver_to_replay_sink(&sink, &record).await.unwrap();
        let request = rx.await.unwrap();
        assert!(
            request.contains(r#""_id":"0/1A2B#0""#),
            "bulk request must carry stable _id: {request}"
        );
        assert!(request.contains(r#""_index":"pgx-events""#));
    }

    fn insert_record() -> DlqRecord {
        DlqRecord::new(
            "replicate",
            "webhook",
            json!({"op": "insert", "event_id": "0/1#0", "rel_id": 1,
                   "schema": "public", "table": "orders",
                   "new": {"id": "1", "status": "new"}}),
            4,
            "down",
        )
    }

    /// Postgres replay goes through the applier SQL layer: INSERTs carry
    /// ON CONFLICT DO NOTHING by default, so replaying the same record
    /// twice (crash after apply, before DLQ removal) is a no-op.
    #[test]
    fn postgres_replay_insert_is_idempotent_by_default() {
        use crate::commands::replicate::{
            statement_for, KeyColumns, OnConflict, SchemaMap, TargetShape,
        };
        let event = replay_wal_event(&insert_record()).unwrap();
        let stmt = statement_for(
            &event,
            &SchemaMap::new(),
            &KeyColumns::new(),
            &TargetShape::default(),
            OnConflict::DoNothing,
        )
        .unwrap()
        .expect("insert must produce a statement");
        assert!(
            stmt.sql.contains("ON CONFLICT DO NOTHING"),
            "sql: {}",
            stmt.sql
        );
        let strict = statement_for(
            &event,
            &SchemaMap::new(),
            &KeyColumns::new(),
            &TargetShape::default(),
            OnConflict::Error,
        )
        .unwrap()
        .unwrap();
        assert!(!strict.sql.contains("ON CONFLICT"), "sql: {}", strict.sql);
    }

    /// Non-WAL payloads and unapplicable DML fail loudly so the record
    /// stays in the DLQ; boundary events are a no-op success.
    #[test]
    fn postgres_replay_rejects_non_wal_and_unapplicable() {
        use crate::commands::replicate::{
            statement_for, KeyColumns, OnConflict, SchemaMap, TargetShape,
        };
        let consume = DlqRecord::new("consume", "webhook", json!({"a": 1}), 4, "down");
        assert!(replay_wal_event(&consume).is_err());

        let update_no_old = DlqRecord::new(
            "replicate",
            "webhook",
            json!({"op": "update", "rel_id": 1, "schema": "public",
                   "table": "orders", "new": {"id": "1", "status": "paid"}}),
            4,
            "down",
        );
        let event = replay_wal_event(&update_no_old).unwrap();
        let err = statement_for(
            &event,
            &SchemaMap::new(),
            &KeyColumns::new(),
            &TargetShape::default(),
            OnConflict::DoNothing,
        )
        .unwrap_err();
        assert!(err.to_string().contains("WHERE"), "err: {err}");

        let begin = DlqRecord::new(
            "replicate",
            "webhook",
            json!({"op": "begin", "lsn": "0/1", "commit_time": 0, "xid": 1}),
            4,
            "down",
        );
        let event = replay_wal_event(&begin).unwrap();
        assert!(statement_for(
            &event,
            &SchemaMap::new(),
            &KeyColumns::new(),
            &TargetShape::default(),
            OnConflict::DoNothing
        )
        .unwrap()
        .is_none());
    }

    /// Real-target proof, run when PGX_TEST_TARGET_URL points at a
    /// throwaway PostgreSQL (CI service or local host process).
    #[tokio::test]
    async fn postgres_replay_against_real_postgres() {
        let Ok(url) = std::env::var("PGX_TEST_TARGET_URL") else {
            return;
        };
        let (client, conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
            .await
            .expect("connect PGX_TEST_TARGET_URL");
        tokio::spawn(async move {
            let _ = conn.await;
        });
        client
            .batch_execute(
                "DROP TABLE IF EXISTS public.pgx_dlq_replay_test; \
                 CREATE TABLE public.pgx_dlq_replay_test \
                 (id int PRIMARY KEY, status text)",
            )
            .await
            .unwrap();

        let sink = prepare_replay_sink(Some(&ReplaySink::Postgres(ReplayPostgresArgs {
            target_url: url,
            schema_map: vec!["public.orders=public.pgx_dlq_replay_test".to_string()],
            on_conflict: crate::commands::replicate::OnConflict::DoNothing,
        })))
        .await
        .unwrap();
        let record = insert_record();
        deliver_to_replay_sink(&sink, &record).await.unwrap();
        // Crash after apply, before DLQ removal: same record again.
        deliver_to_replay_sink(&sink, &record).await.unwrap();

        let row = client
            .query_one("SELECT count(*) FROM public.pgx_dlq_replay_test", &[])
            .await
            .unwrap();
        assert_eq!(row.get::<_, i64>(0), 1);
        client
            .batch_execute("DROP TABLE public.pgx_dlq_replay_test")
            .await
            .unwrap();
    }

    /// Real-broker proof, run when PGX_TEST_AMQP_URL points at a
    /// throwaway RabbitMQ (CI service or local host process). Replaying
    /// the same record twice (crash after publish, before DLQ removal)
    /// must carry the same AMQP message_id and pgx-event-id header both
    /// times, so `consume --idempotent` can dedupe the redelivery.
    #[cfg(feature = "rabbitmq")]
    #[tokio::test]
    async fn rabbitmq_replay_against_real_broker() {
        use lapin::{
            options::{
                BasicGetOptions, ExchangeDeclareOptions, QueueBindOptions, QueueDeclareOptions,
            },
            types::{AMQPValue, FieldTable, ShortString},
            Connection, ConnectionProperties, ExchangeKind,
        };
        let Ok(url) = std::env::var("PGX_TEST_AMQP_URL") else {
            return;
        };
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let exchange = format!("pgx-test-{suffix}");
        let queue = format!("pgx-test-q-{suffix}");
        let routing_key = "pgx.wal".to_string();

        let conn = Connection::connect(&url, ConnectionProperties::default())
            .await
            .expect("connect PGX_TEST_AMQP_URL");
        let channel = conn.create_channel().await.unwrap();
        channel
            .exchange_declare(
                &exchange,
                ExchangeKind::Topic,
                ExchangeDeclareOptions {
                    durable: true,
                    ..Default::default()
                },
                FieldTable::default(),
            )
            .await
            .unwrap();
        channel
            .queue_declare(
                &queue,
                QueueDeclareOptions {
                    // RabbitMQ 4.x rejects transient non-exclusive queues.
                    durable: true,
                    auto_delete: true,
                    ..Default::default()
                },
                FieldTable::default(),
            )
            .await
            .unwrap();
        channel
            .queue_bind(
                &queue,
                &exchange,
                &routing_key,
                QueueBindOptions::default(),
                FieldTable::default(),
            )
            .await
            .unwrap();

        let sink = prepare_replay_sink(Some(&ReplaySink::Rabbitmq(ReplayRabbitmqArgs {
            amqp_url: url,
            exchange: exchange.clone(),
            routing_key,
        })))
        .await
        .unwrap();
        let record = DlqRecord::new("replicate", "rabbitmq", json!({"id": 7}), 4, "down")
            .with_metadata("event_id", "0/1A2B#0");
        deliver_to_replay_sink(&sink, &record).await.unwrap();
        deliver_to_replay_sink(&sink, &record).await.unwrap();

        for _ in 0..2 {
            let msg = channel
                .basic_get(&queue, BasicGetOptions { no_ack: true })
                .await
                .unwrap()
                .expect("replayed message must be in the queue");
            assert_eq!(
                msg.delivery
                    .properties
                    .message_id()
                    .as_ref()
                    .map(|s| s.as_str()),
                Some("0/1A2B#0")
            );
            let headers = msg.delivery.properties.headers().as_ref().expect("headers");
            match headers.inner().get(&ShortString::from("pgx-event-id")) {
                Some(AMQPValue::LongString(v)) => {
                    assert_eq!(String::from_utf8_lossy(v.as_bytes()), "0/1A2B#0")
                }
                other => panic!("unexpected pgx-event-id header: {other:?}"),
            }
        }
        channel
            .queue_delete(&queue, Default::default())
            .await
            .unwrap();
        channel
            .exchange_delete(&exchange, Default::default())
            .await
            .unwrap();
    }

    /// Real-service proof, run when PGX_TEST_ES_URL points at a
    /// throwaway Elasticsearch. Replaying the same record twice must
    /// leave exactly one document: the stable event id is the `_id`.
    #[cfg(feature = "elasticsearch")]
    #[tokio::test]
    async fn elasticsearch_replay_against_real_broker() {
        let Ok(url) = std::env::var("PGX_TEST_ES_URL") else {
            return;
        };
        let index = format!("pgx-test-{}", uuid::Uuid::new_v4().simple());
        let sink = prepare_replay_sink(Some(&ReplaySink::Elasticsearch(ReplayElasticsearchArgs {
            es_url: url.clone(),
            index: index.clone(),
        })))
        .await
        .unwrap();
        let record = DlqRecord::new("replicate", "elasticsearch", json!({"id": 7}), 4, "down")
            .with_metadata("event_id", "0/1A2B#0");
        deliver_to_replay_sink(&sink, &record).await.unwrap();
        deliver_to_replay_sink(&sink, &record).await.unwrap();

        let http = reqwest::Client::new();
        http.post(format!("{url}/{index}/_refresh"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        let count: Value = http
            .get(format!("{url}/{index}/_count"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(count["count"], json!(1), "count body: {count}");
        let _ = http.delete(format!("{url}/{index}")).send().await;
    }

    /// Real-broker proof, run when PGX_TEST_NATS_URL points at a
    /// throwaway NATS with JetStream. Replaying the same record twice
    /// inside the duplicate window must store one message: the stable
    /// event id rides in `Nats-Msg-Id`.
    #[cfg(feature = "nats")]
    #[tokio::test]
    async fn nats_replay_against_real_broker() {
        let Ok(url) = std::env::var("PGX_TEST_NATS_URL") else {
            return;
        };
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let stream = format!("pgx-test-{suffix}");
        let subject = format!("pgx.test.{suffix}");
        let sink = prepare_replay_sink(Some(&ReplaySink::Nats(ReplayNatsArgs {
            nats_url: url.clone(),
            subject,
            create_stream: true,
            stream: Some(stream.clone()),
        })))
        .await
        .unwrap();
        let record = DlqRecord::new("replicate", "nats", json!({"id": 7}), 4, "down")
            .with_metadata("event_id", "0/1A2B#0");
        deliver_to_replay_sink(&sink, &record).await.unwrap();
        deliver_to_replay_sink(&sink, &record).await.unwrap();

        let client = async_nats::connect(&url).await.unwrap();
        let jetstream = async_nats::jetstream::new(client);
        let mut handle = jetstream.get_stream(&stream).await.unwrap();
        let info = handle.info().await.unwrap();
        assert_eq!(info.state.messages, 1, "duplicate window must dedupe");
        jetstream.delete_stream(&stream).await.unwrap();
    }

    #[test]
    fn contract_mode_replay_unwraps_data() {
        let record = DlqRecord::new(
            "listen",
            "webhook-contract",
            json!({
                "channel": "orders",
                "payload": "{\"meta\":{\"event_type\":\"order.created\"},\"data\":{\"id\":7}}",
                "pid": 1
            }),
            4,
            "down",
        )
        .with_metadata("mode", "contract");
        assert_eq!(replay_body(&record), json!({"id": 7}));
    }

    #[cfg(feature = "parquet")]
    fn wal_insert_record(event_id: &str, id: &str) -> DlqRecord {
        use crate::replication::event::{ColVal, Row, WalEvent};
        let mut row = Row::new();
        row.insert("id".to_string(), ColVal::Text(id.to_string()));
        let event = WalEvent::Insert {
            event_id: Some(event_id.to_string()),
            rel_id: 1,
            schema: "public".to_string(),
            table: "orders".to_string(),
            schema_version: None,
            snapshot: false,
            new: row,
        };
        DlqRecord::new(
            "replicate",
            "parquet",
            serde_json::from_str(&event.to_json()).unwrap(),
            4,
            "disk full",
        )
        .with_metadata("event_id", event_id)
        .with_metadata("lsn", "0/1A2B")
    }

    #[cfg(feature = "parquet")]
    fn count_parquet_files(dir: &std::path::Path) -> usize {
        let mut n = 0;
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                n += count_parquet_files(&path);
            } else if path.extension().is_some_and(|e| e == "parquet") {
                n += 1;
            }
        }
        n
    }

    /// Batch replay chunks are bounded by rows and payload bytes; a
    /// single oversized record forms its own chunk instead of being
    /// dropped or merged unboundedly.
    #[cfg(any(feature = "parquet", feature = "iceberg"))]
    #[test]
    fn batch_replay_chunks_are_bounded() {
        let rec = |n: usize| {
            DlqRecord::new(
                "replicate",
                "parquet",
                json!({"data": "x".repeat(n)}),
                1,
                "down",
            )
        };
        let records = vec![rec(10), rec(10), rec(10), rec(10)];
        assert_eq!(
            batch_replay_chunks(&records, 2, usize::MAX),
            vec![0..2, 2..4],
            "row bound"
        );
        let one = serde_json::to_string(&records[0].payload).unwrap().len();
        assert_eq!(
            batch_replay_chunks(&records, 100, one * 2),
            vec![0..2, 2..4],
            "byte bound"
        );
        let big = vec![rec(1000), rec(1)];
        assert_eq!(
            batch_replay_chunks(&big, 100, 10),
            vec![0..1, 1..2],
            "oversized record alone"
        );
        assert!(batch_replay_chunks(&[], 100, 100).is_empty());
    }

    /// Parquet replay writes the selection in bounded batch flushes and
    /// removes records only after it succeeds; a non-WAL record fails
    /// individually and stays.
    #[cfg(feature = "parquet")]
    #[tokio::test]
    async fn parquet_batch_replay_writes_once_and_keeps_non_wal() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(DlqStore::new(dir.path().join("dlq.jsonl")));
        store.append(&wal_insert_record("0/1A2B#0", "1")).unwrap();
        store.append(&wal_insert_record("0/1A2B#1", "2")).unwrap();
        store
            .append(&DlqRecord::new(
                "consume",
                "webhook",
                json!({"a": 1}),
                4,
                "down",
            ))
            .unwrap();
        let records = store.list().unwrap().0;
        let out = dir.path().join("out");
        let sink = prepare_batch_replay_sink(Some(&ReplaySink::Parquet(ReplayParquetArgs {
            output_dir: out.to_string_lossy().into_owned(),
            compression: "none".to_string(),
        })))
        .await
        .unwrap()
        .unwrap();
        let summary = replay_batch(&store, &records, &fast_policy(), sink).await;
        assert_eq!(summary.delivered, 2);
        assert_eq!(summary.failed, 1, "non-WAL record stays");
        assert_eq!(count_parquet_files(&out), 1, "one batch file for one table");
        let (remaining, _) = store.list().unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].replay_attempts, 1);
    }

    /// A failed batch flush keeps every record (nothing removed for a
    /// write that did not land).
    #[cfg(feature = "parquet")]
    #[tokio::test]
    async fn parquet_batch_replay_failure_keeps_all_records() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(DlqStore::new(dir.path().join("dlq.jsonl")));
        store.append(&wal_insert_record("0/1A2B#0", "1")).unwrap();
        let blocker = dir.path().join("not-a-dir");
        std::fs::write(&blocker, b"x").unwrap();
        let records = store.list().unwrap().0;
        let sink = prepare_batch_replay_sink(Some(&ReplaySink::Parquet(ReplayParquetArgs {
            output_dir: blocker.to_string_lossy().into_owned(),
            compression: "none".to_string(),
        })))
        .await
        .unwrap()
        .unwrap();
        let summary = replay_batch(&store, &records, &fast_policy(), sink).await;
        assert_eq!(summary.delivered, 0);
        assert_eq!(summary.failed, 1);
        let (remaining, _) = store.list().unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].replay_attempts, 1);
    }

    /// Iceberg replay writes data files under the warehouse and clears
    /// the DLQ (catalog is in-memory, same as replicate).
    #[cfg(feature = "iceberg")]
    #[tokio::test]
    async fn iceberg_batch_replay_clears_dlq() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(DlqStore::new(dir.path().join("dlq.jsonl")));
        store.append(&wal_insert_record("0/1A2B#0", "1")).unwrap();
        let records = store.list().unwrap().0;
        let warehouse = dir.path().to_path_buf();
        let sink = prepare_batch_replay_sink(Some(&ReplaySink::Iceberg(ReplayIcebergArgs {
            warehouse_path: warehouse.to_string_lossy().into_owned(),
            namespace: "default".to_string(),
            compression: "none".to_string(),
        })))
        .await
        .unwrap()
        .unwrap();
        let summary = replay_batch(&store, &records, &fast_policy(), sink).await;
        assert_eq!(summary.delivered, 1);
        assert_eq!(summary.failed, 0);
        assert!(store.list().unwrap().0.is_empty());
        fn count_files(dir: &std::path::Path) -> usize {
            std::fs::read_dir(dir)
                .map(|entries| {
                    entries
                        .map(|e| e.unwrap().path())
                        .map(|path| if path.is_dir() { count_files(&path) } else { 1 })
                        .sum()
                })
                .unwrap_or(0)
        }
        assert!(
            count_files(&warehouse) > 1,
            "iceberg data file written besides dlq.jsonl"
        );
    }

    #[test]
    fn empty_replay_destinations_fail_instead_of_rerouting() {
        assert!(validate_id(Some("")).is_err());
        assert!(validate_id(None).is_ok());
        assert!(validate_id(Some("abc")).is_ok());
        #[cfg(feature = "rabbitmq")]
        {
            let sink = ReplaySink::Rabbitmq(ReplayRabbitmqArgs {
                amqp_url: "amqp://localhost".into(),
                exchange: String::new(),
                routing_key: "pgx.wal".into(),
            });
            let err = validate_replay_sink(Some(&sink)).unwrap_err();
            assert!(err.to_string().contains("--exchange"), "{err}");
            // Empty routing key is legal AMQP and stays allowed.
            let sink = ReplaySink::Rabbitmq(ReplayRabbitmqArgs {
                amqp_url: "amqp://localhost".into(),
                exchange: "pgx".into(),
                routing_key: String::new(),
            });
            assert!(validate_replay_sink(Some(&sink)).is_ok());
        }
        let sink = ReplaySink::Postgres(ReplayPostgresArgs {
            target_url: String::new(),
            schema_map: vec![],
            on_conflict: crate::commands::replicate::OnConflict::DoNothing,
        });
        let err = validate_replay_sink(Some(&sink)).unwrap_err();
        assert!(err.to_string().contains("--target-url"), "{err}");
        #[cfg(feature = "nats")]
        {
            // --stream without --create-stream provisions nothing.
            let sink = ReplaySink::Nats(ReplayNatsArgs {
                nats_url: "nats://localhost:4222".into(),
                subject: "pgx.wal".into(),
                create_stream: false,
                stream: Some("pgx-events".into()),
            });
            let err = validate_replay_sink(Some(&sink)).unwrap_err();
            assert!(err.to_string().contains("--create-stream"), "{err}");
            let sink = ReplaySink::Nats(ReplayNatsArgs {
                nats_url: "nats://localhost:4222".into(),
                subject: "pgx.wal".into(),
                create_stream: true,
                stream: Some("pgx-events".into()),
            });
            assert!(validate_replay_sink(Some(&sink)).is_ok());
        }
        assert!(validate_replay_sink(None).is_ok());
        assert!(validate_replay_sink(Some(&ReplaySink::Stdout)).is_ok());
    }
}
