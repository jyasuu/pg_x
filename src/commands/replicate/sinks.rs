use anyhow::{Context, Result};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

#[cfg(any(
    feature = "rabbitmq",
    feature = "nats",
    feature = "kafka",
    feature = "webhook",
    feature = "elasticsearch"
))]
use super::PGX_EVENT_ID;
#[cfg(any(feature = "rabbitmq", feature = "nats", feature = "kafka"))]
use super::PGX_TABLE;
use super::{ReplicateArgs, ReplicateDownstreamCommand, PGX_PAYLOAD};
#[cfg(any(feature = "rabbitmq", feature = "nats"))]
use super::{PGX_LSN, PGX_OP, PGX_SCHEMA};
use crate::replication::lsn::Lsn;
use crate::utils::config::DownstreamSinkKind;

/// Byte budget for the batching sinks (parquet / iceberg): flush once
/// the buffered events' JSON reaches this size, whatever `max_rows`
/// and `flush_interval` say. Row-count and time triggers alone do not
/// bound memory — 100k rows of large TOAST values, or many tables each
/// just under `max_rows`, accumulate without limit inside one flush
/// interval. One event can overshoot the budget by at most the 64 MiB
/// replication framing cap, so worst-case buffered JSON stays ~128 MiB.
#[cfg(any(feature = "parquet", feature = "iceberg"))]
pub(crate) const MAX_BUFFERED_BYTES: usize = 64 * 1024 * 1024;

#[async_trait::async_trait]
pub(crate) trait WalSink: Send + Sync {
    fn name(&self) -> &str;
    async fn send_wal(&self, event_json: &str, env: &HashMap<String, String>) -> Result<()>;
    async fn flush(&self) -> Result<()> {
        Ok(())
    }
    /// Highest WAL position the session may acknowledge, for sinks that
    /// buffer events in memory before making them durable (parquet /
    /// iceberg batches). `None` means everything delivered so far is
    /// durable, so the session may ack freely; `Some(lsn)` caps the ack
    /// at the last position a successful flush covered. Without this cap
    /// the slot would be acked for events still only in a memory buffer,
    /// and a crash would lose them for good.
    fn durable_lsn(&self) -> Option<Lsn> {
        None
    }
    /// Flush if the sink's own batching interval has elapsed. The session
    /// calls this on a timer so an idle stream still flushes (and the
    /// ack cap lifts) without waiting for the next event.
    async fn flush_if_due(&self) -> Result<()> {
        Ok(())
    }
    /// How often the session should call `flush_if_due`, if ever.
    fn flush_check_interval(&self) -> Option<Duration> {
        None
    }
}

struct StdoutSink {
    pretty: bool,
}

/// Write one event and flush before returning. `println!` is
/// block-buffered when stdout is a pipe or file, so returning Ok after
/// it would let the caller ack the replication slot for events still
/// sitting in the buffer — a kill -9 then loses them. It also panics
/// on a broken pipe instead of surfacing an error the retry/DLQ path
/// can handle. Pretty mode falls back to the raw JSON rather than
/// silently dropping an event it cannot reformat.
fn write_stdout_event(out: &mut impl std::io::Write, event_json: &str, pretty: bool) -> Result<()> {
    let line = if pretty {
        serde_json::from_str::<serde_json::Value>(event_json)
            .ok()
            .and_then(|v| serde_json::to_string_pretty(&v).ok())
            .unwrap_or_else(|| event_json.to_string())
    } else {
        event_json.to_string()
    };
    writeln!(out, "{line}").context("Failed to write event to stdout")?;
    out.flush().context("Failed to flush stdout")?;
    Ok(())
}

#[async_trait::async_trait]
impl WalSink for StdoutSink {
    fn name(&self) -> &str {
        "stdout"
    }

    async fn send_wal(&self, event_json: &str, _env: &HashMap<String, String>) -> Result<()> {
        let stdout = std::io::stdout();
        let mut lock = stdout.lock();
        write_stdout_event(&mut lock, event_json, self.pretty)
    }
}

struct ShellWalSink {
    shell: crate::downstream::delivery::shell::Shell,
    base_env: HashMap<String, String>,
}

#[async_trait::async_trait]
impl WalSink for ShellWalSink {
    fn name(&self) -> &str {
        "shell"
    }

    async fn send_wal(&self, event_json: &str, extra_env: &HashMap<String, String>) -> Result<()> {
        let mut env = self.base_env.clone();
        env.extend(extra_env.clone());
        env.insert(PGX_PAYLOAD.to_string(), event_json.to_string());
        // Shared handle: 30s per-attempt timeout, child killed on expiry,
        // so a hanging command errors into retry/DLQ instead of wedging
        // the stream with the slot held.
        self.shell.run(&env).await
    }
}

#[cfg(feature = "webhook")]
struct WebhookWalSink {
    client: reqwest::Client,
    url: String,
    default_headers: HashMap<String, String>,
}

#[cfg(feature = "webhook")]
#[async_trait::async_trait]
impl WalSink for WebhookWalSink {
    fn name(&self) -> &str {
        "webhook"
    }

    async fn send_wal(&self, event_json: &str, env: &HashMap<String, String>) -> Result<()> {
        let hmap = webhook_headers(&self.default_headers, env);
        self.client
            .post(&self.url)
            .headers(hmap)
            .body(event_json.to_string())
            .send()
            .await
            .context("Webhook POST failed")?
            .error_for_status()
            .context("Webhook returned error status")?;
        Ok(())
    }
}

#[cfg(feature = "rabbitmq")]
struct RabbitmqWalSink {
    client: crate::downstream::delivery::rabbitmq::Rabbitmq,
    exchange: String,
    routing_key: String,
}

/// Connect, enable publisher confirms, and declare the durable topic
/// exchange. Shared by the CLI and config sink setup paths so the two
/// cannot drift (confirm mode is what makes `send_wal`'s awaited
/// confirmation mean the broker actually took the message).
#[cfg(feature = "rabbitmq")]
async fn connect_rabbitmq_sink(
    amqp_url: &str,
    exchange: &str,
    routing_key: &str,
) -> Result<RabbitmqWalSink> {
    // The shared delivery handle owns confirm mode, publish timeouts,
    // and reconnect-after-broker-outage; this sink used to hold a raw
    // lapin channel, so a broker restart wedged it on a dead channel
    // for the life of the process.
    let client = crate::downstream::delivery::rabbitmq::Rabbitmq::connect(amqp_url).await?;
    client.declare_exchange(exchange).await?;
    Ok(RabbitmqWalSink {
        client,
        exchange: exchange.to_string(),
        routing_key: routing_key.to_string(),
    })
}

#[cfg(feature = "rabbitmq")]
#[async_trait::async_trait]
impl WalSink for RabbitmqWalSink {
    fn name(&self) -> &str {
        "rabbitmq"
    }

    async fn send_wal(&self, event_json: &str, env: &HashMap<String, String>) -> Result<()> {
        // Mandatory + publisher confirms (in the shared handle): only a
        // broker ack for a routed message counts as delivered, so the
        // caller never acks the replication slot past an event the
        // broker dropped or never received. The AMQP message_id is the
        // stable event_id downstream dedupes on; marker events without
        // one send no message_id, as before.
        self.client
            .publish_with_optional_message_id(
                &self.exchange,
                &self.routing_key,
                &rabbitmq_headers(env),
                event_json.as_bytes(),
                env.get(PGX_EVENT_ID).map(|s| s.as_str()),
            )
            .await
    }
}

#[cfg(feature = "kafka")]
struct KafkaWalSink {
    producer: rdkafka::producer::FutureProducer,
    topic: String,
}

#[cfg(feature = "kafka")]
#[async_trait::async_trait]
impl WalSink for KafkaWalSink {
    fn name(&self) -> &str {
        "kafka"
    }

    async fn send_wal(&self, event_json: &str, env: &HashMap<String, String>) -> Result<()> {
        use rdkafka::producer::FutureRecord;

        let key = env.get(PGX_TABLE).map(|s| s.as_str()).unwrap_or("pgx-wal");
        let mut record = FutureRecord::to(&self.topic).key(key).payload(event_json);
        // The record key stays the table name (partitioning/ordering), so
        // the stable per-change key rides in a header; `consume
        // --idempotent` prefers it over the record key for dedupe.
        if let Some(headers) = kafka_event_headers(env) {
            record = record.headers(headers);
        }
        self.producer
            .send(record, std::time::Duration::from_secs(5))
            .await
            .map_err(|(e, _)| anyhow::anyhow!("Kafka send failed: {e}"))?;
        Ok(())
    }
}

#[cfg(feature = "nats")]
struct NatsWalSink {
    nats: crate::downstream::delivery::nats::Nats,
    subject: String,
}

#[cfg(feature = "nats")]
#[async_trait::async_trait]
impl WalSink for NatsWalSink {
    fn name(&self) -> &str {
        "nats"
    }

    async fn send_wal(&self, event_json: &str, env: &HashMap<String, String>) -> Result<()> {
        let headers = nats_headers(env);
        self.nats.publish(&self.subject, &headers, event_json).await
    }
}

#[cfg(feature = "elasticsearch")]
struct ElasticsearchWalSink {
    es: crate::downstream::delivery::elasticsearch::Elasticsearch,
    index: String,
    id_field: Option<String>,
}

/// Document `_id` for a WAL event: an explicit config `id_field` wins,
/// else the stable `event_id` (redelivery overwrites the same document
/// instead of appending a copy), else `None` for marker events without
/// an id (BEGIN/COMMIT/RELATION), which Elasticsearch auto-ids.
#[cfg(feature = "elasticsearch")]
fn es_doc_id(
    id_field: Option<&str>,
    event_json: &str,
    env: &HashMap<String, String>,
) -> Result<Option<String>> {
    crate::downstream::delivery::elasticsearch::Elasticsearch::doc_id_from_json(
        id_field,
        event_json,
        env.get(PGX_EVENT_ID).map(|s| s.as_str()),
    )
    .context("WAL event is not valid JSON")
}

#[cfg(feature = "elasticsearch")]
#[async_trait::async_trait]
impl WalSink for ElasticsearchWalSink {
    fn name(&self) -> &str {
        "elasticsearch"
    }

    async fn send_wal(&self, event_json: &str, env: &HashMap<String, String>) -> Result<()> {
        // Ack-safe: push returns only after Elasticsearch confirms the
        // bulk write, so the slot is never acked past an event that
        // exists only in this process's memory. The compact JSON we
        // serialized ourselves goes out as-is either way — with an
        // `id_field`, only that one field is scanned out of it; the
        // document is never parsed into a Value tree and re-serialized
        // per event.
        let doc_id = es_doc_id(self.id_field.as_deref(), event_json, env)?;
        self.es
            .push_raw(&self.index, doc_id.as_deref(), event_json)
            .await
    }
}

// Key-propagation builders, split out of the send paths so the README
// delivery-guarantee table's per-sink claims have direct unit tests
// (see `mod tests` below) instead of only end-to-end coverage.

/// Webhook headers: JSON content type, user defaults, and the stable
/// per-change `Idempotency-Key` (a user-supplied one wins).
#[cfg(feature = "webhook")]
fn webhook_headers(
    default_headers: &HashMap<String, String>,
    env: &HashMap<String, String>,
) -> reqwest::header::HeaderMap {
    use reqwest::header::{HeaderMap, HeaderName, HeaderValue, CONTENT_TYPE};
    use std::str::FromStr;

    let mut hmap = HeaderMap::new();
    hmap.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    for (k, v) in default_headers {
        if let (Ok(name), Ok(val)) = (HeaderName::from_str(k), HeaderValue::from_str(v)) {
            hmap.insert(name, val);
        }
    }
    if !hmap.contains_key("idempotency-key") {
        if let Some(id) = env.get(PGX_EVENT_ID) {
            if let Ok(val) = HeaderValue::from_str(id) {
                hmap.insert(HeaderName::from_static("idempotency-key"), val);
            }
        }
    }
    hmap
}

/// RabbitMQ headers: `pgx-*` metadata mirroring the env the shell sink
/// sees. Persistent delivery (`delivery_mode = 2`), JSON content type,
/// and the stable AMQP `message_id` = event_id are set by the shared
/// delivery handle.
#[cfg(feature = "rabbitmq")]
fn rabbitmq_headers(env: &HashMap<String, String>) -> Vec<(String, String)> {
    let mut headers: Vec<(String, String)> = Vec::new();
    for key in [PGX_OP, PGX_SCHEMA, PGX_TABLE, PGX_LSN, PGX_EVENT_ID] {
        if let Some(val) = env.get(key) {
            headers.push((key.to_lowercase().replace('_', "-"), val.clone()));
        }
    }
    headers
}

/// Kafka record headers carrying the stable per-change key, or `None`
/// when the event has no id (e.g. BEGIN/COMMIT markers).
#[cfg(feature = "kafka")]
fn kafka_event_headers(env: &HashMap<String, String>) -> Option<rdkafka::message::OwnedHeaders> {
    use rdkafka::message::{Header, OwnedHeaders};

    env.get(PGX_EVENT_ID).map(|id| {
        OwnedHeaders::new().insert(Header {
            key: "pgx-event-id",
            value: Some(id.as_bytes()),
        })
    })
}

/// NATS headers: `pgx-*` metadata plus `Nats-Msg-Id` = event_id, which
/// engages JetStream's duplicate window and is the identity
/// `consume --idempotent` dedupes on.
#[cfg(feature = "nats")]
fn nats_headers(env: &HashMap<String, String>) -> Vec<(String, String)> {
    let mut headers: Vec<(String, String)> = Vec::new();
    for key in [PGX_OP, PGX_SCHEMA, PGX_TABLE, PGX_LSN, PGX_EVENT_ID] {
        if let Some(val) = env.get(key) {
            let header_key = key.to_lowercase().replace('_', "-");
            headers.push((header_key, val.clone()));
        }
    }
    if let Some(id) = env.get(PGX_EVENT_ID) {
        headers.push(("Nats-Msg-Id".to_string(), id.clone()));
    }
    headers
}

struct NoopSink;

#[async_trait::async_trait]
impl WalSink for NoopSink {
    fn name(&self) -> &str {
        "postgres"
    }
    async fn send_wal(&self, _event_json: &str, _env: &HashMap<String, String>) -> Result<()> {
        Ok(())
    }
}

struct FanOutSink {
    sinks: Vec<Arc<dyn WalSink>>,
}

#[async_trait::async_trait]
impl WalSink for FanOutSink {
    fn name(&self) -> &str {
        "fan-out"
    }

    async fn send_wal(&self, event_json: &str, env: &HashMap<String, String>) -> Result<()> {
        let mut first_err: Option<anyhow::Error> = None;
        for sink in &self.sinks {
            if let Err(e) = sink.send_wal(event_json, env).await {
                tracing::error!(sink = sink.name(), error = %e, "Fan-out sink failed");
                if first_err.is_none() {
                    first_err = Some(e);
                }
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    async fn flush(&self) -> Result<()> {
        // Flush every sink even if one fails: the others' buffered events
        // should still become durable on shutdown.
        let mut first_err: Option<anyhow::Error> = None;
        for sink in &self.sinks {
            if let Err(e) = sink.flush().await {
                tracing::error!(sink = sink.name(), error = %e, "Fan-out sink flush failed");
                if first_err.is_none() {
                    first_err = Some(e);
                }
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    fn durable_lsn(&self) -> Option<Lsn> {
        // The ack may only advance as far as the least-durable sink.
        self.sinks.iter().filter_map(|s| s.durable_lsn()).min()
    }

    async fn flush_if_due(&self) -> Result<()> {
        let mut first_err: Option<anyhow::Error> = None;
        for sink in &self.sinks {
            if let Err(e) = sink.flush_if_due().await {
                if first_err.is_none() {
                    first_err = Some(e);
                }
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    fn flush_check_interval(&self) -> Option<Duration> {
        self.sinks
            .iter()
            .filter_map(|s| s.flush_check_interval())
            .min()
    }
}

pub(crate) async fn build_wal_sink(cmd: &ReplicateDownstreamCommand) -> Result<Arc<dyn WalSink>> {
    match cmd {
        ReplicateDownstreamCommand::Stdout(a) => Ok(Arc::new(StdoutSink { pretty: a.pretty })),

        ReplicateDownstreamCommand::Shell(a) => {
            let command = a.command.as_deref().unwrap_or_default();
            if command.is_empty() {
                anyhow::bail!(
                    "Shell command is required — provide --command or add sink.command in config"
                );
            }
            Ok(Arc::new(ShellWalSink {
                shell: crate::downstream::delivery::shell::Shell::new(command),
                base_env: a.envs.iter().cloned().collect(),
            }))
        }

        #[cfg(feature = "webhook")]
        ReplicateDownstreamCommand::Webhook(a) => {
            let url = a.url.as_deref().unwrap_or_default();
            if url.is_empty() {
                anyhow::bail!("Webhook URL is required — provide --url, set WEBHOOK_URL env, or add sink.url in config");
            }
            Ok(Arc::new(WebhookWalSink {
                client: crate::downstream::delivery::webhook::webhook_client(),
                url: url.to_string(),
                default_headers: a.headers.iter().cloned().collect(),
            }))
        }

        #[cfg(feature = "rabbitmq")]
        ReplicateDownstreamCommand::Rabbitmq(a) => Ok(Arc::new(
            connect_rabbitmq_sink(&a.amqp_url, &a.exchange, &a.routing_key).await?,
        )),

        #[cfg(feature = "kafka")]
        ReplicateDownstreamCommand::Kafka(a) => {
            let producer = crate::downstream::delivery::kafka::producer_config(&a.brokers)?
                .create()
                .context("Failed to create Kafka producer")?;
            Ok(Arc::new(KafkaWalSink {
                producer,
                topic: a.topic.clone(),
            }))
        }

        #[cfg(feature = "nats")]
        ReplicateDownstreamCommand::Nats(a) => {
            let nats = crate::downstream::delivery::nats::Nats::connect(&a.nats_url).await?;
            if a.nats_create_stream {
                nats.ensure_stream(&a.nats_stream, &a.nats_subject).await?;
            }
            Ok(Arc::new(NatsWalSink {
                nats,
                subject: a.nats_subject.clone(),
            }))
        }

        #[cfg(feature = "elasticsearch")]
        ReplicateDownstreamCommand::Elasticsearch(a) => Ok(Arc::new(ElasticsearchWalSink {
            es: crate::downstream::delivery::elasticsearch::Elasticsearch::new(&a.es_url)?,
            index: a.index.clone(),
            id_field: None,
        })),

        ReplicateDownstreamCommand::Postgres(_) => Ok(Arc::new(NoopSink)),

        #[cfg(feature = "parquet")]
        ReplicateDownstreamCommand::Parquet(a) => Ok(Arc::new(super::parquet::ParquetSink::new(a))),

        #[cfg(feature = "iceberg")]
        ReplicateDownstreamCommand::Iceberg(a) => {
            Ok(Arc::new(super::iceberg::IcebergSink::new(a).await?))
        }
    }
}

pub(crate) async fn build_sink_from_kind(kind: &DownstreamSinkKind) -> Result<Arc<dyn WalSink>> {
    match kind {
        DownstreamSinkKind::Stdout { pretty } => Ok(Arc::new(StdoutSink {
            pretty: pretty.unwrap_or(false),
        })),
        DownstreamSinkKind::Shell { command, envs, .. } => {
            if command.is_empty() {
                anyhow::bail!("Shell sink requires command");
            }
            let mut base_env = HashMap::new();
            if let Some(env_list) = envs {
                for e in env_list {
                    if let Some((k, v)) = e.split_once('=') {
                        base_env.insert(k.to_string(), v.to_string());
                    }
                }
            }
            Ok(Arc::new(ShellWalSink {
                shell: crate::downstream::delivery::shell::Shell::new(command.clone()),
                base_env,
            }))
        }
        DownstreamSinkKind::Webhook {
            url: _url, headers, ..
        } => {
            let mut h = Vec::new();
            if let Some(hdrs) = headers {
                for entry in hdrs {
                    if let Some((k, v)) = entry.split_once('=') {
                        h.push((k.to_string(), v.to_string()));
                    }
                }
            }
            #[cfg(feature = "webhook")]
            {
                let url = _url;
                Ok(Arc::new(WebhookWalSink {
                    client: crate::downstream::delivery::webhook::webhook_client(),
                    url: url.clone(),
                    default_headers: h.into_iter().collect(),
                }))
            }
            #[cfg(not(feature = "webhook"))]
            {
                let _ = h;
                anyhow::bail!("Webhook sink requires 'webhook' feature (reqwest)");
            }
        }
        DownstreamSinkKind::Kafka { brokers, topic, .. } => {
            #[cfg(feature = "kafka")]
            {
                let producer = crate::downstream::delivery::kafka::producer_config(
                    brokers.as_deref().unwrap_or("localhost:9092"),
                )?
                .create()
                .context("Failed to create Kafka producer")?;
                Ok(Arc::new(KafkaWalSink {
                    producer,
                    topic: topic.clone().unwrap_or_else(|| "pgx-wal".to_string()),
                }))
            }
            #[cfg(not(feature = "kafka"))]
            {
                let _ = (brokers, topic);
                anyhow::bail!("Kafka sink requires 'kafka' feature (rdkafka)");
            }
        }
        DownstreamSinkKind::Rabbitmq {
            amqp_url,
            exchange,
            routing_key,
            ..
        } => {
            #[cfg(feature = "rabbitmq")]
            {
                let url = amqp_url
                    .clone()
                    .unwrap_or_else(|| "amqp://guest:guest@localhost:5672/%2F".to_string());
                let exch = exchange.clone().unwrap_or_else(|| "pgx".to_string());
                let key = routing_key.clone().unwrap_or_else(|| "pgx.wal".to_string());
                Ok(Arc::new(connect_rabbitmq_sink(&url, &exch, &key).await?))
            }
            #[cfg(not(feature = "rabbitmq"))]
            {
                let _ = (amqp_url, exchange, routing_key);
                anyhow::bail!("RabbitMQ sink requires 'rabbitmq' feature (lapin)");
            }
        }
        DownstreamSinkKind::Nats {
            url,
            subject,
            stream,
            create_stream,
            ..
        } => {
            #[cfg(feature = "nats")]
            {
                let url = url
                    .clone()
                    .unwrap_or_else(|| "nats://localhost:4222".to_string());
                let subject = subject.clone().unwrap_or_else(|| "pgx.wal".to_string());
                let nats = crate::downstream::delivery::nats::Nats::connect(&url).await?;
                if create_stream.unwrap_or(false) {
                    let stream = stream.clone().unwrap_or_else(|| "pgx-events".to_string());
                    nats.ensure_stream(&stream, &subject).await?;
                }
                Ok(Arc::new(NatsWalSink { nats, subject }))
            }
            #[cfg(not(feature = "nats"))]
            {
                let _ = (url, subject, stream, create_stream);
                anyhow::bail!("NATS sink requires 'nats' feature (async-nats)");
            }
        }
        DownstreamSinkKind::Elasticsearch {
            url,
            index,
            id_field,
            ..
        } => {
            #[cfg(feature = "elasticsearch")]
            {
                Ok(Arc::new(ElasticsearchWalSink {
                    es: crate::downstream::delivery::elasticsearch::Elasticsearch::new(url)?,
                    index: index.clone(),
                    id_field: id_field.clone(),
                }))
            }
            #[cfg(not(feature = "elasticsearch"))]
            {
                let _ = (url, index, id_field);
                anyhow::bail!("Elasticsearch sink requires 'elasticsearch' feature (reqwest)");
            }
        }
        DownstreamSinkKind::Postgres { .. } => Ok(Arc::new(NoopSink)),
        DownstreamSinkKind::Parquet {
            output_dir,
            max_rows,
            flush_interval,
            compression,
        } => {
            #[cfg(feature = "parquet")]
            {
                let args = super::parquet::ParquetArgs {
                    output_dir: output_dir
                        .clone()
                        .unwrap_or_else(|| "./parquet_output".to_string()),
                    max_rows: max_rows.unwrap_or(100000),
                    flush_interval: flush_interval.unwrap_or(300),
                    compression: compression.clone().unwrap_or_else(|| "snappy".to_string()),
                };
                Ok(Arc::new(super::parquet::ParquetSink::new(&args)))
            }
            #[cfg(not(feature = "parquet"))]
            {
                let _ = (output_dir, max_rows, flush_interval, compression);
                anyhow::bail!("Parquet sink requires 'parquet' feature");
            }
        }
    }
}

pub(crate) async fn build_fan_out_sink(
    args: &ReplicateArgs,
    config_additional: &[DownstreamSinkKind],
) -> Result<Arc<dyn WalSink>> {
    let mut sinks: Vec<Arc<dyn WalSink>> = Vec::new();

    let primary = build_wal_sink(&args.downstream).await?;
    sinks.push(primary);

    for s in &args.additional_sinks {
        let kind = parse_sink_string(s)?;
        let sink = build_sink_from_kind(&kind).await?;
        sinks.push(sink);
    }

    for kind in config_additional {
        let sink = build_sink_from_kind(kind).await?;
        sinks.push(sink);
    }

    if sinks.len() == 1 {
        Ok(sinks.into_iter().next().unwrap())
    } else {
        Ok(Arc::new(FanOutSink { sinks }))
    }
}

fn parse_sink_string(s: &str) -> Result<DownstreamSinkKind> {
    let (sink_type, rest) = match s.split_once(':') {
        Some((t, r)) => (t.to_lowercase(), r),
        None => (s.to_lowercase(), ""),
    };

    let mut params: HashMap<String, String> = HashMap::new();
    if !rest.is_empty() {
        for pair in rest.split(',') {
            if let Some((k, v)) = pair.split_once('=') {
                params.insert(k.to_string(), v.to_string());
            }
        }
    }

    match sink_type.as_str() {
        "stdout" => Ok(DownstreamSinkKind::Stdout {
            pretty: params.get("pretty").map(|v| v == "true"),
        }),
        "shell" => {
            let command = params
                .get("command")
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("shell sink requires command=..."))?;
            Ok(DownstreamSinkKind::Shell {
                command,
                envs: params
                    .get("envs")
                    .map(|e| e.split(',').map(String::from).collect()),
                mode: params.get("mode").cloned(),
            })
        }
        "webhook" => {
            let url = params
                .get("url")
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("webhook sink requires url=..."))?;
            Ok(DownstreamSinkKind::Webhook {
                url,
                headers: params
                    .get("headers")
                    .map(|h| h.split(',').map(String::from).collect()),
                mode: params.get("mode").cloned(),
            })
        }
        "kafka" => Ok(DownstreamSinkKind::Kafka {
            brokers: params.get("brokers").cloned(),
            topic: params.get("topic").cloned(),
            mode: params.get("mode").cloned(),
        }),
        "rabbitmq" => Ok(DownstreamSinkKind::Rabbitmq {
            amqp_url: params.get("amqp_url").cloned(),
            exchange: params.get("exchange").cloned(),
            routing_key: params.get("routing_key").cloned(),
            mode: params.get("mode").cloned(),
        }),
        "nats" => Ok(DownstreamSinkKind::Nats {
            url: params.get("url").cloned(),
            subject: params.get("subject").cloned(),
            stream: params.get("stream").cloned(),
            create_stream: params.get("create_stream").map(|v| v != "false"),
            mode: None,
        }),
        "elasticsearch" => Ok(DownstreamSinkKind::Elasticsearch {
            url: params
                .get("url")
                .cloned()
                .unwrap_or_else(|| "http://localhost:9200".to_string()),
            index: params
                .get("index")
                .cloned()
                .unwrap_or_else(|| "pgx-wal".to_string()),
            id_field: params.get("id_field").cloned(),
            schema_dir: None,
        }),
        "parquet" => Ok(DownstreamSinkKind::Parquet {
            output_dir: params.get("output_dir").cloned(),
            max_rows: params.get("max_rows").and_then(|v| v.parse().ok()),
            flush_interval: params.get("flush_interval").and_then(|v| v.parse().ok()),
            compression: params.get("compression").cloned(),
        }),
        other => {
            anyhow::bail!(
                "Unknown sink type '{other}'. Supported: stdout, shell, webhook, kafka, rabbitmq, nats, elasticsearch, parquet"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env_with_id() -> HashMap<String, String> {
        HashMap::from([
            ("PGX_OP".to_string(), "insert".to_string()),
            ("PGX_SCHEMA".to_string(), "public".to_string()),
            ("PGX_TABLE".to_string(), "orders".to_string()),
            ("PGX_LSN".to_string(), "0/1A2B3C".to_string()),
            ("PGX_EVENT_ID".to_string(), "0/1A2B3C#0".to_string()),
        ])
    }

    #[test]
    fn stdout_sink_flushes_before_ack() {
        // The slot is acked when send_wal returns Ok, so the event must
        // have left the buffer by then: write + flush, in that order.
        struct CountingWriter {
            buf: Vec<u8>,
            flushes: usize,
        }
        impl std::io::Write for CountingWriter {
            fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
                self.buf.extend_from_slice(data);
                Ok(data.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                self.flushes += 1;
                Ok(())
            }
        }
        let mut w = CountingWriter {
            buf: Vec::new(),
            flushes: 0,
        };
        write_stdout_event(&mut w, "{\"op\":\"insert\"}", false).unwrap();
        assert_eq!(w.buf, b"{\"op\":\"insert\"}\n");
        assert_eq!(w.flushes, 1);
    }

    #[test]
    fn stdout_sink_broken_pipe_is_error_not_panic() {
        struct BrokenPipe;
        impl std::io::Write for BrokenPipe {
            fn write(&mut self, _data: &[u8]) -> std::io::Result<usize> {
                Err(std::io::Error::from(std::io::ErrorKind::BrokenPipe))
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        assert!(write_stdout_event(&mut BrokenPipe, "{}", false).is_err());
    }

    #[test]
    fn stdout_sink_pretty_falls_back_to_raw_json() {
        let mut buf: Vec<u8> = Vec::new();
        write_stdout_event(&mut buf, "not json", true).unwrap();
        assert_eq!(buf, b"not json\n");
        let mut buf: Vec<u8> = Vec::new();
        write_stdout_event(&mut buf, "{\"a\":1}", true).unwrap();
        assert_eq!(buf, b"{\n  \"a\": 1\n}\n");
    }

    #[tokio::test]
    async fn shell_sink_exposes_event_id_env() {
        let sink = ShellWalSink {
            shell: crate::downstream::delivery::shell::Shell::new(
                "test \"$PGX_EVENT_ID\" = '0/1A2B3C#0'",
            ),
            base_env: HashMap::new(),
        };
        sink.send_wal("{}", &env_with_id()).await.unwrap();
    }

    #[cfg(feature = "webhook")]
    #[test]
    fn webhook_headers_carry_idempotency_key() {
        let h = webhook_headers(&HashMap::new(), &env_with_id());
        assert_eq!(h["idempotency-key"], "0/1A2B3C#0");
        assert_eq!(h["content-type"], "application/json");
    }

    /// The replicate webhook sink must not wedge the stream on an
    /// endpoint that accepts and never answers: the shared client
    /// carries a per-attempt timeout, so send_wal errors (retry/DLQ)
    /// instead of hanging with the slot held.
    #[cfg(feature = "webhook")]
    #[tokio::test]
    async fn webhook_sink_blackhole_endpoint_times_out() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        std::thread::spawn(move || {
            let mut held = Vec::new();
            while let Ok((sock, _)) = listener.accept() {
                held.push(sock);
            }
        });
        let sink = WebhookWalSink {
            client: crate::downstream::delivery::webhook::webhook_client_with_timeout(
                std::time::Duration::from_millis(200),
            ),
            url: format!("http://{addr}"),
            default_headers: HashMap::new(),
        };
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            sink.send_wal("{}", &env_with_id()),
        )
        .await
        .expect("send_wal must return, not hang on a blackhole endpoint");
        assert!(result.is_err(), "blackhole send must error: {result:?}");
    }

    #[cfg(feature = "webhook")]
    #[test]
    fn webhook_user_idempotency_key_wins() {
        let defaults = HashMap::from([("Idempotency-Key".to_string(), "mine".to_string())]);
        let h = webhook_headers(&defaults, &env_with_id());
        assert_eq!(h["idempotency-key"], "mine");
    }

    #[cfg(feature = "webhook")]
    #[test]
    fn webhook_headers_omit_key_without_event_id() {
        let h = webhook_headers(&HashMap::new(), &HashMap::new());
        assert!(!h.contains_key("idempotency-key"));
    }

    #[cfg(feature = "rabbitmq")]
    #[test]
    fn rabbitmq_headers_carry_event_id_header() {
        let headers = rabbitmq_headers(&env_with_id());
        assert!(headers.contains(&("pgx-event-id".to_string(), "0/1A2B3C#0".to_string())));
        assert!(rabbitmq_headers(&HashMap::new()).is_empty());
    }

    #[cfg(feature = "kafka")]
    #[test]
    fn kafka_headers_carry_pgx_event_id() {
        use rdkafka::message::Headers;
        let headers = kafka_event_headers(&env_with_id()).expect("headers");
        let h = headers.get(0);
        assert_eq!(h.key, "pgx-event-id");
        assert_eq!(h.value, Some("0/1A2B3C#0".as_bytes()));
        assert!(kafka_event_headers(&HashMap::new()).is_none());
    }

    #[cfg(feature = "nats")]
    #[test]
    fn nats_headers_carry_msg_id_and_event_id() {
        let headers = nats_headers(&env_with_id());
        assert!(headers.contains(&("Nats-Msg-Id".to_string(), "0/1A2B3C#0".to_string())));
        assert!(headers.contains(&("pgx-event-id".to_string(), "0/1A2B3C#0".to_string())));
        assert!(nats_headers(&HashMap::new()).is_empty());
    }

    #[cfg(feature = "elasticsearch")]
    #[test]
    fn es_doc_id_defaults_to_event_id() {
        let doc = r#"{"op":"insert","event_id":"0/1A2B3C#0"}"#;
        assert_eq!(
            es_doc_id(None, doc, &env_with_id()).unwrap().as_deref(),
            Some("0/1A2B3C#0")
        );
        // Marker events carry no event_id: auto-id, not an error.
        assert_eq!(es_doc_id(None, doc, &HashMap::new()).unwrap(), None);
        // Explicit id_field wins over the event_id.
        assert_eq!(
            es_doc_id(Some("id"), r#"{"id":42}"#, &env_with_id())
                .unwrap()
                .as_deref(),
            Some("42")
        );
        // Invalid JSON with an id_field is an error, not a silent
        // fallback to the event_id.
        assert!(es_doc_id(Some("id"), "{not json", &env_with_id()).is_err());
    }

    #[cfg(feature = "elasticsearch")]
    #[test]
    fn parse_sink_string_elasticsearch() {
        match parse_sink_string("elasticsearch:url=http://es:9200,index=events").unwrap() {
            DownstreamSinkKind::Elasticsearch { url, index, .. } => {
                assert_eq!(url, "http://es:9200");
                assert_eq!(index, "events");
            }
            other => panic!("expected elasticsearch kind, got {other:?}"),
        }
    }
}
