//! `pgx dlq` — inspect, replay, and purge the dead-letter queue.
//!
//! Replay never reconstructs credentials: DLQ records deliberately store no
//! secrets, so replaying to the *original* sink only works when the stored
//! non-secret target is sufficient (a webhook URL without auth/query
//! tokens, stdout). For every other sink the operator names an explicit
//! replay sink (`stdout`, `webhook --url …`, `shell --command …`) and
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
}

#[cfg(feature = "webhook")]
#[derive(Args, Clone)]
pub struct ReplayWebhookArgs {
    #[arg(long, env = "WEBHOOK_URL")]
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

fn list(store: &DlqStore, args: &ListArgs) -> Result<()> {
    let (records, corrupt) = store.list()?;
    if corrupt > 0 {
        warn!(corrupt, path = %store.path().display(),
            "Skipped corrupt DLQ lines (torn write?)");
    }
    let shown: Vec<&DlqRecord> = records
        .iter()
        .take(args.limit.unwrap_or(usize::MAX))
        .collect();
    if args.json {
        println!("{}", serde_json::to_string_pretty(&shown)?);
        return Ok(());
    }
    if records.is_empty() {
        println!("DLQ is empty ({})", store.path().display());
        return Ok(());
    }
    println!(
        "{} dead-lettered event(s) in {}",
        records.len(),
        store.path().display()
    );
    for r in shown {
        println!(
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
    match &args.id {
        Some(id) => {
            let (records, _) = store.list()?;
            if !records.iter().any(|r| &r.id == id) {
                anyhow::bail!("No DLQ record with id {id}");
            }
            store.remove(id)?;
            println!("Purged DLQ record {id}");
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
            println!("Purged {n} DLQ record(s)");
            Ok(())
        }
    }
}

async fn replay(store: &Arc<DlqStore>, args: &ReplayArgs) -> Result<()> {
    let policy = RetryPolicy {
        max_retries: args.max_retries.unwrap_or(3),
        base_ms: args.retry_base_ms.unwrap_or(500),
        max_ms: args.retry_max_ms.unwrap_or(30_000),
    };
    let (records, corrupt) = store.list()?;
    if corrupt > 0 {
        warn!(corrupt, "Skipped corrupt DLQ lines during replay");
    }
    let selected: Vec<DlqRecord> = records
        .into_iter()
        .filter(|r| args.id.as_deref().is_none_or(|id| r.id == id))
        .take(args.limit.unwrap_or(usize::MAX))
        .collect();
    if selected.is_empty() {
        println!("Nothing to replay");
        return Ok(());
    }

    let sink = args.sink.clone();
    let summary = replay_records(store, &selected, &policy, |record| {
        let sink = sink.clone();
        async move { deliver_to_replay_sink(sink.as_ref(), &record).await }
    })
    .await;

    println!(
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

async fn deliver_to_replay_sink(sink: Option<&ReplaySink>, record: &DlqRecord) -> Result<()> {
    match sink {
        Some(ReplaySink::Stdout) => {
            println!("{}", serde_json::to_string(&replay_body(record))?);
            Ok(())
        }
        #[cfg(feature = "webhook")]
        Some(ReplaySink::Webhook(a)) => {
            let headers: HashMap<String, String> = a.headers.iter().cloned().collect();
            // Retries are handled by replay_records; one attempt here.
            let webhook = crate::downstream::delivery::webhook::Webhook::with_retries(0);
            let key = record.idempotency_key.as_deref().unwrap_or(&record.id);
            webhook
                .post(&a.url, &headers, &replay_body(record), Some(key))
                .await
        }
        Some(ReplaySink::Shell(a)) => {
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
        None => deliver_to_original_sink(record).await,
    }
}

/// Replay to the original sink using only the stored non-secret target.
/// Only webhook (URL without credentials/query) and stdout qualify; every
/// other sink needs an explicit replay sink so credentials come from the
/// operator, not the DLQ file.
async fn deliver_to_original_sink(record: &DlqRecord) -> Result<()> {
    if record.sink_kind == "stdout" {
        println!("{}", serde_json::to_string(&replay_body(record))?);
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
        let key = record.idempotency_key.as_deref().unwrap_or(&record.id);
        return webhook
            .post(url, &HashMap::new(), &replay_body(record), Some(key))
            .await;
    }
    anyhow::bail!(
        "Cannot replay DLQ record {} to its original '{}' sink: credentials are \
         not stored in the DLQ. Specify a replay sink, e.g. \
         `pgx dlq replay webhook --url <url>`, `pgx dlq replay shell --command <cmd>`, \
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
}
