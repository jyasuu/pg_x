#[cfg(feature = "embed")]
use anyhow::bail;
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use clap::{Args, ValueEnum};
use serde_json::Value;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use tracing::{error, info, warn};

use crate::commands::consume_session::{Compose, ConsumeSession};
use crate::consumer::r#trait::{ConsumeSink, Consumer};
use crate::dlq::DlqArgs;
use crate::embed::{default_template, EmbedApi, MAX_EMBEDDING_DIM};
#[cfg(feature = "embed")]
use crate::embed::{interpolate, Embed, EmbedClient};
use crate::graphql::query::{NamedQuery, QueryLoader};
use crate::graphql::{executor, pool::QueryConn, schema::SchemaRegistry};
use crate::utils::config::{
    Connection, ConsumeConfig, ConsumeSinkKind, ConsumeSourceKind, DlqConfig, EmbedConfig,
    MutationConfig, ResolverConfig,
};
use crate::utils::session_loop::{self, ReconnectConfig, SessionExit};
use crate::utils::signal::shutdown_signal;

// ── CLI args ─────────────────────────────────────────────────────────────────

#[derive(Args)]
pub struct ConsumeArgs {
    /// Source type: rabbitmq, kafka, or nats (default: rabbitmq, or the
    /// config's consume.source when set; an explicit flag wins over config)
    #[arg(long, value_enum)]
    pub source: Option<ConsumeSourceType>,

    /// Sink type(s): stdout, elasticsearch, webhook, kv, postgres-vector, or
    /// graphql-mutate.
    /// Repeatable; with more than one, the composed document fans out to all.
    #[arg(long, value_enum)]
    pub sink: Vec<ConsumeSinkType>,

    // ── Source: RabbitMQ ──
    #[arg(long, env = "AMQP_URL")]
    pub amqp_url: Option<String>,
    #[arg(long)]
    pub queue: Option<String>,
    #[arg(long)]
    pub exchange: Option<String>,
    #[arg(long)]
    pub routing_key: Option<String>,
    /// Max unacknowledged messages per consumer. Limits how many messages
    /// RabbitMQ delivers before awaiting an ack, preventing an unbounded
    /// unacked backlog when processing is slower than publishing.
    /// Default: 100. Explicit 0 = no limit (opt-in; the broker may push
    /// an unbounded backlog into this process).
    #[arg(long)]
    pub prefetch_count: Option<u16>,

    // ── Source: Kafka ──
    #[arg(long, env = "KAFKA_BROKERS")]
    pub brokers: Option<String>,
    #[arg(long)]
    pub topic: Option<String>,
    #[arg(long)]
    pub group_id: Option<String>,

    // ── Source: NATS (JetStream) ──
    /// NATS server URL.
    #[arg(long, env = "NATS_URL")]
    pub nats_url: Option<String>,
    /// JetStream stream name.
    #[arg(long)]
    pub nats_stream: Option<String>,
    /// Subject filter within the stream, if the stream covers more than one
    /// subject (wildcards allowed).
    #[arg(long)]
    pub nats_subject: Option<String>,
    /// Durable consumer name; survives restarts and reuses the consumer's
    /// cursor instead of starting from the stream default.
    #[arg(long)]
    pub nats_consumer: Option<String>,
    /// Create the stream (and durable consumer) on startup if missing —
    /// dev/test convenience; off by default so prod does not silently create
    /// infrastructure.
    #[arg(long, default_value_t = false)]
    pub nats_create_stream: bool,

    // ── Query ──
    /// Query mode: contract (name from message event_type) or simple (fixed --query)
    #[arg(long, value_enum)]
    pub query_mode: Option<ConsumeQueryMode>,
    /// Query name (required in simple mode)
    #[arg(long)]
    pub query: Option<String>,
    /// Max resolver recursion depth
    #[arg(long)]
    pub max_depth: Option<u32>,
    /// Schema directory (defaults to ~/.pgx/schema)
    #[arg(long)]
    pub schema_dir: Option<String>,

    // ── Error handling ──
    /// Error mode: lenient (log + continue) or strict (nack + abort)
    #[arg(long, value_enum)]
    pub on_error: Option<ConsumeErrorMode>,

    // ── Idempotence ──
    /// Make redelivered messages harmless: dedupe recently seen message ids and
    /// derive stable sink keys from the message id.
    #[arg(long, default_value_t = false)]
    pub idempotent: bool,
    /// How long (seconds) to remember seen message ids for dedupe (default 900).
    #[arg(long)]
    pub dedup_ttl: Option<u64>,

    // ── Reconnection ──
    /// Max reconnect attempts (0 = infinite)
    #[arg(long, default_value_t = 0)]
    pub max_reconnect_attempts: u32,
    /// Reconnect backoff base in milliseconds
    #[arg(long, default_value_t = 1000)]
    pub reconnect_base_ms: u64,
    /// Reconnect backoff max in milliseconds
    #[arg(long, default_value_t = 30000)]
    pub reconnect_max_ms: u64,

    // ── Sink: Elasticsearch ──
    #[arg(long, env = "ES_URL")]
    pub es_url: Option<String>,
    #[arg(long)]
    pub index: Option<String>,
    #[arg(long)]
    pub id_field: Option<String>,

    // ── Sink: Webhook ──
    #[arg(long, env = "WEBHOOK_URL")]
    pub webhook_url: Option<String>,

    // ── Sink: KV (Redis / Memcached) ──
    /// KV store URL (redis://... or memcached://...; default redis://localhost:6379)
    #[arg(long, env = "KV_URL")]
    pub kv_url: Option<String>,
    /// Field in the document to use as the cache key
    #[arg(long)]
    pub key_field: Option<String>,
    /// Prefix to prepend to the cache key (default "pgx:")
    #[arg(long)]
    pub key_prefix: Option<String>,
    /// TTL in seconds (0 = no expiry)
    #[arg(long)]
    pub ttl: Option<u64>,

    // ── Embedding stage ──
    /// Embedding API base URL (e.g. http://localhost:11434). Enables the
    /// embedding stage: each composed document is embedded and the vector is
    /// attached before delivery.
    #[arg(long, env = "EMBED_URL")]
    pub embed_url: Option<String>,
    /// Embedding wire format: ollama or openai (default ollama)
    #[arg(long)]
    pub embed_api: Option<String>,
    /// Embedding model name (required when the stage is enabled)
    #[arg(long)]
    pub embed_model: Option<String>,
    /// Field embedded when no --embed-template is set (default "content")
    #[arg(long)]
    pub embed_field: Option<String>,
    /// Template interpolating {{field}} / {{a.b}} from the composed document
    /// (default "{{content}}", i.e. the --embed-field value)
    #[arg(long)]
    pub embed_template: Option<String>,
    /// Document field receiving the vector (default "embedding")
    #[arg(long)]
    pub embed_output_field: Option<String>,
    /// Expected vector dimension; mismatches fail the sink stage
    #[arg(long)]
    pub embed_dim: Option<usize>,
    /// Table name for the postgres-vector sink (default "chunk_embeddings")
    #[arg(long)]
    pub vector_table: Option<String>,

    // ── Sink: GraphQL mutate ──
    /// Named mutation from [mutations.*] in ~/.pgx/config.toml; required by the
    /// graphql-mutate sink.
    #[arg(long)]
    pub mutation: Option<String>,
    /// Target Postgres URL for the graphql-mutate sink; used when the mutation
    /// has no target_url of its own.
    #[arg(long, env = "MUTATE_TARGET_URL")]
    pub mutate_target_url: Option<String>,

    #[command(flatten)]
    pub dlq: DlqArgs,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum ConsumeSourceType {
    Rabbitmq,
    Kafka,
    Nats,
}

#[derive(Clone, ValueEnum)]
pub enum ConsumeSinkType {
    Stdout,
    Elasticsearch,
    Webhook,
    /// Key-value store (Redis / Memcached). Requires the 'kv' feature.
    Kv,
    /// Upsert the document's embedding into a Postgres pgvector table.
    PostgresVector,
    /// Execute a configured SQL mutation against a second Postgres database
    /// (DB B), binding composed-document fields to positional parameters.
    GraphqlMutate,
}

#[derive(Debug, Clone, PartialEq, ValueEnum)]
pub enum ConsumeQueryMode {
    Simple,
    Contract,
}

#[derive(Debug, Clone, PartialEq, ValueEnum)]
pub enum ConsumeErrorMode {
    Lenient,
    Strict,
}

/// The stage of the per-message pipeline where a failure occurred.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ErrorStage {
    /// The payload did not parse as a contract message (contract mode only).
    Parse,
    /// No named query matched the message's event type.
    Lookup,
    /// GraphQL execution failed while composing the document.
    Compose,
    /// Delivery to the sink failed.
    Sink,
}

/// The control-flow decision produced by the error policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ErrorAction {
    /// Nack without requeue and continue; the message is dropped.
    Discard,
    /// Nack with requeue and continue; the broker redelivers the message.
    Requeue,
    /// Nack with requeue and stop the session with the caller's error.
    Abort,
}

impl ConsumeErrorMode {
    /// One error policy for the consume session. Stage × mode → decision.
    ///
    /// | stage   | lenient | strict |
    /// |---------|---------|--------|
    /// | Parse   | Discard | Abort  |
    /// | Lookup  | Discard | Abort  |
    /// | Compose | Discard | Abort  |
    /// | Sink    | Requeue | Abort  |
    ///
    /// Per-message failures (parse, lookup, compose) are dropped in lenient
    /// mode: the message itself is unusable, so redelivering it would fail
    /// identically. A sink failure is transient, so lenient mode requeues
    /// rather than silently discarding a durable event. Strict mode aborts
    /// the session on any failure so nothing is dropped unseen.
    pub(crate) fn handle(&self, stage: ErrorStage) -> ErrorAction {
        match (self, stage) {
            (ConsumeErrorMode::Lenient, ErrorStage::Sink) => ErrorAction::Requeue,
            (ConsumeErrorMode::Lenient, _) => ErrorAction::Discard,
            (ConsumeErrorMode::Strict, _) => ErrorAction::Abort,
        }
    }
}

// ── Sink implementations ──────────────────────────────────────────────────────

struct StdoutConsumeSink;

#[async_trait]
impl ConsumeSink for StdoutConsumeSink {
    fn name(&self) -> &str {
        "stdout"
    }

    async fn send(&self, doc: &Value, _msg_id: Option<&str>) -> Result<()> {
        // Flush before Ok: the caller acks the broker message on Ok,
        // and `println!` is block-buffered on pipes/files (kill -9
        // would lose acked messages) and panics on a broken pipe
        // instead of returning an error the requeue/DLQ path handles.
        crate::utils::write_stdout_line(&serde_json::to_string_pretty(doc)?)
    }
}

#[cfg(feature = "elasticsearch")]
struct ElasticsearchConsumeSink {
    index: String,
    id_field: Option<String>,
    es: crate::downstream::delivery::elasticsearch::Elasticsearch,
}

#[cfg(feature = "elasticsearch")]
#[async_trait]
impl ConsumeSink for ElasticsearchConsumeSink {
    fn name(&self) -> &str {
        "elasticsearch"
    }

    async fn send(&self, doc: &Value, msg_id: Option<&str>) -> Result<()> {
        use crate::downstream::delivery::elasticsearch::Elasticsearch;

        if Elasticsearch::is_delete_signal(doc) {
            // Source row is gone (DELETE): remove the indexed document
            // instead of indexing the empty composition. The empty
            // document carries no --id-field value, so only a message-id
            // keyed index can be deleted from here; fail loudly otherwise
            // rather than silently leaving a stale document.
            return match msg_id {
                Some(id) if self.id_field.is_none() => self.es.delete(&self.index, id).await,
                _ => anyhow::bail!(
                    "Elasticsearch delete: composed document is empty (source row gone) \
                     but no document id is available to delete (id_field={:?}); \
                     the stale document was NOT removed",
                    self.id_field
                ),
            };
        }

        let doc_id = Elasticsearch::doc_id(self.id_field.as_deref(), doc, msg_id);

        self.es.push(&self.index, doc_id.as_deref(), doc).await
    }
}

#[cfg(feature = "webhook")]
struct WebhookConsumeSink {
    url: String,
    headers: HashMap<String, String>,
    webhook: crate::downstream::delivery::webhook::Webhook,
}

/// Parse config webhook `headers` (`NAME=value` entries) for the consume
/// sink. These were previously accepted in config and silently never
/// sent, so deliveries went out unauthenticated. Malformed entries fail
/// at startup without echoing the entry (it may be a bare secret), and
/// duplicate names fail instead of one silently winning.
#[cfg(feature = "webhook")]
fn parse_consume_webhook_headers(entries: &Option<Vec<String>>) -> Result<HashMap<String, String>> {
    let mut headers = HashMap::new();
    if let Some(list) = entries {
        for entry in list {
            let (k, v) = entry.split_once('=').ok_or_else(|| {
                anyhow::anyhow!("invalid consume webhook header in config: expected NAME=value")
            })?;
            if headers.insert(k.to_string(), v.to_string()).is_some() {
                anyhow::bail!("duplicate consume webhook header '{k}' in config");
            }
        }
    }
    crate::downstream::delivery::webhook::validate_headers(&headers)?;
    Ok(headers)
}

#[cfg(feature = "webhook")]
#[async_trait]
impl ConsumeSink for WebhookConsumeSink {
    fn name(&self) -> &str {
        "webhook"
    }

    async fn send(&self, doc: &Value, msg_id: Option<&str>) -> Result<()> {
        // No retry here: the consume session nacks and redelivers via the
        // broker when delivery fails. Idempotency-Key lets the receiver dedupe.
        self.webhook
            .post(&self.url, &self.headers, doc, msg_id)
            .await
    }
}

/// Decorator that embeds each composed document and attaches the vector under
/// `output_field` before forwarding to the wrapped sink. An embed failure is a
/// sink-stage failure and obeys the consume session's existing error policy.
#[cfg(feature = "embed")]
struct EmbeddingSink {
    inner: Arc<dyn ConsumeSink>,
    embedder: Arc<dyn Embed>,
    template: String,
    output_field: String,
    dim: Option<usize>,
}

#[cfg(feature = "embed")]
#[async_trait]
impl ConsumeSink for EmbeddingSink {
    fn name(&self) -> &str {
        "embedding"
    }

    async fn send(&self, doc: &Value, msg_id: Option<&str>) -> Result<()> {
        let text = interpolate(&self.template, doc)
            .with_context(|| format!("embedding template '{}' is invalid", self.template))?;
        if text.trim().is_empty() {
            bail!(
                "embedding template '{0}' rendered empty text ({1} chars) — check the field it references",
                self.template,
                text.len()
            );
        }
        let vec = self.embedder.embed(&text).await?;
        if let Some(dim) = self.dim {
            if vec.len() != dim {
                bail!(
                    "embedding dimension mismatch: got {}, expected {}",
                    vec.len(),
                    dim
                );
            }
        }
        let mut enriched = doc.clone();
        enriched[self.output_field.as_str()] = Value::from(vec);
        self.inner.send(&enriched, msg_id).await
    }
}

/// Fan-out delivery: forwards each document to every sink in order. The first
/// failure short-circuits the rest.
struct FanoutConsumeSink {
    sinks: Vec<Arc<dyn ConsumeSink>>,
}

#[async_trait]
impl ConsumeSink for FanoutConsumeSink {
    fn name(&self) -> &str {
        "fanout"
    }

    async fn send(&self, doc: &Value, msg_id: Option<&str>) -> Result<()> {
        for sink in &self.sinks {
            sink.send(doc, msg_id).await?;
        }
        Ok(())
    }
}

/// Upserts the document's embedding into a Postgres pgvector table
/// (`id` + `embedding`), using the consume session's query pool.
struct PostgresVectorConsumeSink {
    pool: Arc<QueryConn>,
    table: String,
    id_field: Option<String>,
    embedding_field: String,
}

impl PostgresVectorConsumeSink {
    /// Derive the table `id` for a document: the explicit `--id-field` string
    /// wins, then the message id (idempotent mode), then `None`.
    fn doc_id(id_field: Option<&str>, doc: &Value, msg_id: Option<&str>) -> Option<String> {
        let explicit = id_field.and_then(|idf| match doc {
            Value::Object(m) => m.get(idf).and_then(|v| v.as_str().map(|s| s.to_string())),
            _ => None,
        });
        explicit.or_else(|| msg_id.map(|s| s.to_string()))
    }

    /// Render a float vector as a pgvector literal: `[0.1,0.2,…]`. The caller
    /// binds it as a text parameter cast to `vector` at the SQL level
    /// (`$2::text::vector`), so the value must be the bare array without
    /// quotes or a cast suffix.
    fn vector_literal(v: &[f32]) -> String {
        let nums: Vec<String> = v.iter().map(|f| f.to_string()).collect();
        format!("[{}]", nums.join(","))
    }

    /// Quote an identifier for safe interpolation into SQL, mirroring
    /// Postgres' `quote_ident`: identifiers that are safe unquoted are
    /// returned as-is; everything else is double-quoted with embedded quotes
    /// doubled.
    fn quote_ident(name: &str) -> String {
        let safe = !name.is_empty()
            && !name.as_bytes()[0].is_ascii_digit()
            && name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
        if safe {
            name.to_string()
        } else {
            format!("\"{}\"", name.replace('"', "\"\""))
        }
    }

    /// The upsert statement. The vector is bound as a `text` parameter and
    /// cast via `$2::text::vector`: binding it as a `vector` parameter
    /// directly fails client-side, because tokio-postgres rejects a `String`
    /// value for a non-text parameter type.
    fn upsert_sql(table: &str) -> String {
        format!(
            "INSERT INTO {} (id, embedding) VALUES ($1, $2::text::vector) \
             ON CONFLICT (id) DO UPDATE SET embedding = EXCLUDED.embedding",
            Self::quote_ident(table)
        )
    }
}

#[async_trait]
impl ConsumeSink for PostgresVectorConsumeSink {
    fn name(&self) -> &str {
        "postgres-vector"
    }

    async fn send(&self, doc: &Value, msg_id: Option<&str>) -> Result<()> {
        let id = Self::doc_id(self.id_field.as_deref(), doc, msg_id).ok_or_else(|| {
            anyhow!(
                "postgres-vector sink needs a stable id — provide --id-field or run with --idempotent"
            )
        })?;
        let embedding = doc
            .get(self.embedding_field.as_str())
            .and_then(Value::as_array)
            .ok_or_else(|| {
                anyhow!(
                    "document has no '{}' array; is the embedding stage enabled?",
                    self.embedding_field
                )
            })?;
        let floats: Vec<f32> = embedding
            .iter()
            .map(|v| {
                v.as_f64()
                    .map(|f| f as f32)
                    .ok_or_else(|| anyhow!("embedding contains a non-numeric value"))
            })
            .collect::<Result<_>>()?;
        let literal = Self::vector_literal(&floats);
        let sql = Self::upsert_sql(&self.table);
        let params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = vec![&id, &literal];
        self.pool
            .execute_cached(&sql, &params)
            .await
            .with_context(|| format!("pgvector upsert failed on table {}", self.table))?;
        Ok(())
    }
}

/// A composed-document field rendered as a positional SQL parameter. Scalars
/// bind as their natural Postgres type; arrays and objects bind as their JSON
/// serialization so user SQL can cast (`$3::jsonb`).
#[derive(Debug)]
enum SqlParam {
    Null,
    Bool(bool),
    Int(i64),
    Real(f64),
    Text(String),
}

impl SqlParam {
    fn from_value(v: &Value) -> Self {
        match v {
            Value::Null => Self::Null,
            Value::Bool(b) => Self::Bool(*b),
            Value::Number(n) => match n.as_i64() {
                Some(i) => Self::Int(i),
                None => Self::Real(n.as_f64().unwrap_or_default()),
            },
            Value::String(s) => Self::Text(s.clone()),
            other => Self::Text(other.to_string()),
        }
    }

    fn as_dyn(&self) -> &(dyn tokio_postgres::types::ToSql + Sync) {
        match self {
            Self::Null => &Option::<String>::None,
            Self::Bool(b) => b,
            Self::Int(i) => i,
            Self::Real(f) => f,
            Self::Text(s) => s,
        }
    }

    /// Postgres type used when the server cannot infer a parameter's type on
    /// its own (see `prepared`).
    fn pg_type(&self) -> tokio_postgres::types::Type {
        use tokio_postgres::types::Type;
        match self {
            // NULL has no type of its own; TEXT is a safe default since the
            // server coerces it in typed positions.
            Self::Null | Self::Text(_) => Type::TEXT,
            Self::Bool(_) => Type::BOOL,
            Self::Int(_) => Type::INT8,
            Self::Real(_) => Type::FLOAT8,
        }
    }
}

/// Executes a configured mutation's SQL against a second Postgres database
/// ("DB B"), binding composed-document fields to the statement's positional
/// `$1…$n` parameters. One message → one composed doc → one execution;
/// cross-message batching is a known v1 limitation.
///
/// A single-statement mutation runs in autocommit. A multi-statement mutation
/// (`statements = […]`) wraps each message's writes in one explicit
/// transaction: all statements commit or none do, so a failure mid-way leaves
/// DB B untouched and redelivery starts clean.
/// Per-round-trip deadline for a mutation statement. Matches the
/// replicate applier's client-side bound (30s server-side + grace):
/// only a blackholed target (accepts TCP, never answers) or a lock
/// wait longer than this should ever hit it, and either must fail the
/// message in bounded time instead of wedging consume forever.
const MUTATE_DEADLINE: std::time::Duration = std::time::Duration::from_secs(40);

#[derive(Debug)]
struct MutateDeadlineExceeded {
    what: &'static str,
    deadline: std::time::Duration,
}

impl std::fmt::Display for MutateDeadlineExceeded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "mutation target PostgreSQL did not answer {} within {:?} (client-side deadline; connection presumed blackholed)",
            self.what, self.deadline
        )
    }
}

impl std::error::Error for MutateDeadlineExceeded {}

async fn mutate_bounded<T>(
    deadline: std::time::Duration,
    what: &'static str,
    fut: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    match tokio::time::timeout(deadline, fut).await {
        Ok(result) => result,
        Err(_) => Err(MutateDeadlineExceeded { what, deadline }.into()),
    }
}

/// True when the failure means the target connection itself is gone
/// (server restart, terminated backend, dropped/blackholed network),
/// as opposed to the target answering with a SQL error. Only the
/// former is worth a reconnect-and-retry: a SQL error would fail
/// identically on a fresh connection.
fn mutate_is_connection_error(err: &anyhow::Error) -> bool {
    err.chain()
        .any(|cause| cause.downcast_ref::<MutateDeadlineExceeded>().is_some())
        || crate::utils::db::is_connection_error(err)
}

/// One dedicated target connection, shared by every mutation pointing
/// at the same URL. The prepared-statement cache lives here, not on
/// the sink: statements are prepared on this client, so a reconnect
/// must invalidate the cache for every sink sharing the connection —
/// a per-sink cache would hand a fresh client statement handles from
/// the dead one.
struct MutateTarget {
    url: String,
    use_tls: bool,
    client: tokio_postgres::Client,
    cache: HashMap<String, tokio_postgres::Statement>,
}

impl MutateTarget {
    async fn reconnect(&mut self) -> Result<()> {
        self.client = crate::utils::db::connect(&self.url, self.use_tls)
            .await
            .context("reconnecting mutation target database")?;
        self.cache.clear();
        Ok(())
    }
}

type MutateClients = HashMap<String, Arc<tokio::sync::Mutex<MutateTarget>>>;

struct GraphqlMutateConsumeSink {
    /// One dedicated connection per target URL; consume processes messages
    /// serially, so a pool would sit idle.
    target: Arc<tokio::sync::Mutex<MutateTarget>>,
    mutation: String,
    params: Vec<String>,
    statements: Vec<String>,
    deadline: std::time::Duration,
}

impl GraphqlMutateConsumeSink {
    /// Resolve the named mutation: `name_in_kind` (config sink) falls back to
    /// `name_from_cli` (`--mutation`). Fails when unnamed, unknown to config,
    /// or invalid (must set exactly one of `sql` / `statements`).
    fn resolve<'a>(
        name: Option<&'a str>,
        mutations: &'a HashMap<String, MutationConfig>,
    ) -> Result<(&'a str, &'a MutationConfig)> {
        let name = name.ok_or_else(|| {
            anyhow!(
                "graphql-mutate sink requires --mutation <name> \
                 naming a [mutations.<name>] entry in ~/.pgx/config.toml"
            )
        })?;
        let cfg = mutations.get(name).ok_or_else(|| {
            anyhow!(
                "unknown mutation '{name}' — define it under [mutations.{name}] \
                 in ~/.pgx/config.toml"
            )
        })?;
        cfg.validate()
            .with_context(|| format!("mutation '{name}' config is invalid"))?;
        Ok((name, cfg))
    }

    /// Target database URL for the mutation: its own target_url wins, else the
    /// `--mutate-target-url` override.
    fn target_url<'a>(mcfg: &'a MutationConfig, url_override: Option<&'a str>) -> Result<&'a str> {
        mcfg.target_url.as_deref().or(url_override).ok_or_else(|| {
            anyhow!(
                "mutation has no target database — set target_url under [mutations.*] \
                 or pass --mutate-target-url"
            )
        })
    }

    /// Bind the configured field names against the composed document in
    /// positional order ($1, $2, …). A missing top-level field fails the
    /// message rather than silently binding NULL.
    fn bind_params(doc: &Value, fields: &[String], mutation: &str) -> Result<Vec<SqlParam>> {
        let obj = doc.as_object().ok_or_else(|| {
            anyhow!(
                "mutation '{mutation}' expected an object document, got {}",
                doc
            )
        })?;
        fields
            .iter()
            .map(|field| {
                obj.get(field).map(SqlParam::from_value).ok_or_else(|| {
                    anyhow!("mutation '{mutation}' missing field '{field}' in composed document")
                })
            })
            .collect()
    }

    /// The highest positional parameter (`$n`) a statement references, outside
    /// single-quoted literals. Each statement binds only up to that count, so
    /// one statement can use a prefix of the mutation's params (e.g. a DELETE
    /// keyed on `$1` alone). Known blind spot: `$n` inside dollar-quoted
    /// bodies inflates the count.
    fn max_param(sql: &str) -> usize {
        let bytes = sql.as_bytes();
        let mut max = 0;
        let mut i = 0;
        let mut in_string = false;
        while i < bytes.len() {
            match bytes[i] {
                b'\'' => {
                    if in_string && bytes.get(i + 1) == Some(&b'\'') {
                        i += 1; // escaped '' inside a literal
                    } else {
                        in_string = !in_string;
                    }
                }
                b'$' if !in_string => {
                    let mut j = i + 1;
                    let mut n = 0usize;
                    while j < bytes.len() && bytes[j].is_ascii_digit() {
                        n = n * 10 + (bytes[j] - b'0') as usize;
                        j += 1;
                    }
                    if j > i + 1 {
                        max = max.max(n);
                    }
                    i = j.saturating_sub(1);
                }
                _ => {}
            }
            i += 1;
        }
        max
    }

    /// Look up (or prepare and cache) the statement for `sql` on this
    /// connection. If the server cannot infer a parameter's type (`42P18`,
    /// common when a `$n` only appears under casts or set-returning
    /// functions), retry with explicit types taken from the bound values.
    /// Any other prepare error propagates as-is: falling back on a dead
    /// connection would mask the connection error the caller needs to
    /// see to reconnect.
    async fn prepared(
        target: &mut MutateTarget,
        sql: &str,
        bound: &[SqlParam],
        deadline: std::time::Duration,
    ) -> Result<tokio_postgres::Statement> {
        if let Some(stmt) = target.cache.get(sql) {
            return Ok(stmt.clone());
        }
        let stmt = match mutate_bounded(deadline, "PREPARE", async {
            target
                .client
                .prepare(sql)
                .await
                .map_err(anyhow::Error::from)
        })
        .await
        {
            Ok(stmt) => stmt,
            Err(err)
                if err.chain().any(|cause| {
                    cause
                        .downcast_ref::<tokio_postgres::Error>()
                        .and_then(|e| e.code())
                        .is_some_and(|c| c.code() == "42P18")
                }) =>
            {
                let types: Vec<tokio_postgres::types::Type> = (0..Self::max_param(sql))
                    .map(|i| {
                        bound
                            .get(i)
                            .map(SqlParam::pg_type)
                            .unwrap_or(tokio_postgres::types::Type::TEXT)
                    })
                    .collect();
                mutate_bounded(deadline, "PREPARE", async {
                    target
                        .client
                        .prepare_typed(sql, &types)
                        .await
                        .map_err(anyhow::Error::from)
                })
                .await
                .with_context(|| format!("preparing statement failed: {}", sql.trim()))?
            }
            Err(err) => {
                return Err(err)
                    .with_context(|| format!("preparing statement failed: {}", sql.trim()))
            }
        };
        target.cache.insert(sql.to_string(), stmt.clone());
        Ok(stmt)
    }

    /// The parameter references (`$1…`) a statement binds: a prefix of the
    /// fully bound list, cut at the highest `$n` the statement mentions.
    fn bind_slice<'a>(
        sql: &str,
        bound: &'a [SqlParam],
    ) -> Vec<&'a (dyn tokio_postgres::types::ToSql + Sync)> {
        let n = Self::max_param(sql).min(bound.len());
        bound[..n].iter().map(|p| p.as_dyn()).collect()
    }
}

#[async_trait]
impl ConsumeSink for GraphqlMutateConsumeSink {
    fn name(&self) -> &str {
        "graphql-mutate"
    }

    async fn send(&self, doc: &Value, _msg_id: Option<&str>) -> Result<()> {
        // Idempotency comes from the session-level dedupe cache in
        // --idempotent mode; statements should still be written idempotently
        // (upserts) since that cache is per-process. That also covers the
        // reconnect retry below: a deadline can fire after the target
        // committed but before its answer arrived, so the retry may
        // re-execute a statement that already landed.
        let bound = Self::bind_params(doc, &self.params, &self.mutation)?;
        // Serialize access: opening a transaction needs &mut on the client,
        // and concurrent sends would interleave statements anyway.
        let mut target = self.target.lock().await;
        match self.execute_once(&mut target, &bound).await {
            Ok(()) => Ok(()),
            Err(err) if mutate_is_connection_error(&err) => {
                // The target connection is gone (restart, terminated
                // backend, blackhole). Without this the sink held one
                // client for the life of the process and every later
                // message failed until pgx itself restarted.
                warn!(
                    mutation = %self.mutation,
                    error = %crate::dlq::redact_secrets_full(&format!("{err:#}")),
                    "mutation target connection lost; reconnecting and retrying once"
                );
                target.reconnect().await?;
                self.execute_once(&mut target, &bound).await
            }
            Err(err) => Err(err),
        }
    }
}

impl GraphqlMutateConsumeSink {
    async fn execute_once(&self, target: &mut MutateTarget, bound: &[SqlParam]) -> Result<()> {
        if self.statements.len() == 1 {
            let sql = &self.statements[0];
            let stmt = Self::prepared(target, sql, bound, self.deadline).await?;
            let refs = Self::bind_slice(sql, bound);
            mutate_bounded(self.deadline, "mutation statement", async {
                target
                    .client
                    .execute(&stmt, &refs)
                    .await
                    .map_err(anyhow::Error::from)
            })
            .await
            .with_context(|| format!("mutation '{}' failed", self.mutation))?;
            return Ok(());
        }

        // Multi-statement: prepare everything up front (statements prepared on
        // the client stay valid inside its transactions), then run all inside
        // one transaction. A transaction dropped on error rolls back, so DB B
        // is untouched unless every statement succeeded.
        let mut prepared: Vec<tokio_postgres::Statement> =
            Vec::with_capacity(self.statements.len());
        for sql in &self.statements {
            prepared.push(Self::prepared(target, sql, bound, self.deadline).await?);
        }
        let tx = mutate_bounded(self.deadline, "BEGIN", async {
            target
                .client
                .transaction()
                .await
                .map_err(anyhow::Error::from)
        })
        .await
        .context("mutation transaction failed to start")?;
        for (sql, stmt) in self.statements.iter().zip(&prepared) {
            let refs = Self::bind_slice(sql, bound);
            mutate_bounded(self.deadline, "mutation statement", async {
                tx.execute(stmt, &refs).await.map_err(anyhow::Error::from)
            })
            .await
            .with_context(|| {
                format!(
                    "mutation '{}' failed on statement: {}",
                    self.mutation,
                    sql.trim()
                )
            })?;
        }
        mutate_bounded(self.deadline, "COMMIT", async {
            tx.commit().await.map_err(anyhow::Error::from)
        })
        .await
        .with_context(|| format!("mutation '{}' commit failed", self.mutation))?;
        Ok(())
    }
}

// ── KV sink (Redis / Memcached) ───────────────────────────────────────────────

#[cfg(feature = "kv")]
use crate::consumer::kv::KvConsumeSink;

// ── Builders ─────────────────────────────────────────────────────────────────

/// Embedding-stage settings after merging CLI flags with connection-level
/// config and defaults. `active` is true whenever an embedding URL was
/// resolved, which wraps the delivery sink in [`EmbeddingSink`].
/// The fields are only read by the `embed`-gated sink wrapper, so they appear
/// dead in a `--no-default-features` build.
#[allow(dead_code)]
struct EffectiveEmbedConfig {
    url: String,
    api: EmbedApi,
    model: String,
    template: String,
    output_field: String,
    dim: Option<usize>,
}

impl EffectiveEmbedConfig {
    /// Merge CLI flags (win) with `consume.embed` config and defaults. `None`
    /// when the stage is not configured at all. Fails fast on an embed
    /// configuration that is present but incomplete (no URL, or no model).
    fn resolve(cli: &ConsumeArgs, cfg: Option<&ConsumeConfig>) -> Result<Option<Self>> {
        let embed_cfg: Option<&EmbedConfig> = cfg.and_then(|c| c.embed.as_ref());
        let configured = cli.embed_url.is_some()
            || cli.embed_api.is_some()
            || cli.embed_model.is_some()
            || cli.embed_field.is_some()
            || cli.embed_template.is_some()
            || cli.embed_output_field.is_some()
            || cli.embed_dim.is_some()
            || embed_cfg.is_some();

        if !configured {
            return Ok(None);
        }

        let url = cli
            .embed_url
            .clone()
            .or_else(|| embed_cfg.and_then(|e| e.url.clone()))
            .ok_or_else(|| {
                anyhow!(
                    "Embedding stage is configured but has no URL — provide --embed-url or consume.embed.url"
                )
            })?;
        let model = cli
            .embed_model
            .clone()
            .or_else(|| embed_cfg.and_then(|e| e.model.clone()))
            .ok_or_else(|| {
                anyhow!(
                    "--embed-url requires a model — provide --embed-model or consume.embed.model"
                )
            })?;
        let api = cli
            .embed_api
            .as_deref()
            .or_else(|| embed_cfg.and_then(|e| e.api.as_deref()))
            .unwrap_or("ollama")
            .parse::<EmbedApi>()
            .map_err(anyhow::Error::msg)?;
        let field = cli
            .embed_field
            .clone()
            .or_else(|| embed_cfg.and_then(|e| e.field.clone()))
            .unwrap_or_else(|| "content".to_string());
        let template = cli
            .embed_template
            .clone()
            .or_else(|| embed_cfg.and_then(|e| e.template.clone()))
            .unwrap_or_else(|| default_template(&field));
        let output_field = cli
            .embed_output_field
            .clone()
            .or_else(|| embed_cfg.and_then(|e| e.output_field.clone()))
            .unwrap_or_else(|| "embedding".to_string());
        let dim = cli.embed_dim.or_else(|| embed_cfg.and_then(|e| e.dim));
        // An expected dimension no provider response can satisfy (0, or
        // above the response cap) would fail every message at the sink
        // stage — or, for 0, let an empty vector through — instead of
        // naming the typo at startup.
        if let Some(dim) = dim {
            if dim == 0 || dim > MAX_EMBEDDING_DIM {
                anyhow::bail!(
                    "invalid --embed-dim / consume.embed.dim: {dim} (must be between 1 and {MAX_EMBEDDING_DIM})"
                );
            }
        }

        // Empty values (an unset env var expanded into a flag, an empty
        // config value) are present-but-useless: an empty field or
        // template embeds the same empty text for every document, and
        // an empty output field writes the vector under "" — all
        // silently, while the stage looks configured.
        for (flag, value) in [
            ("--embed-url / consume.embed.url", &url),
            ("--embed-model / consume.embed.model", &model),
            ("--embed-field / consume.embed.field", &field),
            ("--embed-template / consume.embed.template", &template),
            (
                "--embed-output-field / consume.embed.output_field",
                &output_field,
            ),
        ] {
            if value.trim().is_empty() {
                anyhow::bail!("invalid {flag}: must not be empty");
            }
        }

        Ok(Some(Self {
            url,
            api,
            model,
            template,
            output_field,
            dim,
        }))
    }
}

/// Resolve the delivery sink list: explicit CLI `--sink` flags win; else the
/// connection's `sink` plus `additional_sinks`; else stdout.
fn resolve_sink_kinds(args: &ConsumeArgs, cfg: Option<&ConsumeConfig>) -> Vec<ConsumeSinkKind> {
    if !args.sink.is_empty() {
        args.sink
            .iter()
            .map(|t| cli_sink_to_kind(args, t.clone()))
            .collect()
    } else if let Some(cfg) = cfg {
        std::iter::once(cfg.sink.clone())
            .chain(cfg.additional_sinks.iter().cloned())
            .collect()
    } else {
        vec![ConsumeSinkKind::Stdout]
    }
}

/// Reject sink-option flags no resolved sink will consume. `--index prod`
/// with the default stdout sink (or `--vector-table` / `--mutation` /
/// `--ttl` without their sink) used to be silently ignored, so the run
/// looked configured for a destination it never wrote to. Config sinks
/// carry their own index/key options, so `--index`/`--key-*`/`--ttl` are
/// only consumed by a CLI-selected sink; `--id-field`, `--vector-table`
/// and `--mutation` fall back from the args for config sinks too.
/// Env-backed URL flags are exempt: an ambient `ES_URL` is not an
/// explicit per-run choice.
fn validate_sink_option_orphans(
    args: &ConsumeArgs,
    kinds: &[ConsumeSinkKind],
    cfg: Option<&ConsumeConfig>,
) -> Result<()> {
    let cli_sink = |t: ConsumeSinkType| {
        args.sink
            .iter()
            .any(|s| std::mem::discriminant(s) == std::mem::discriminant(&t))
    };
    let any_kind = |pred: fn(&ConsumeSinkKind) -> bool| kinds.iter().any(pred);
    let orphans: [(&str, bool, &str); 7] = [
        (
            "--index",
            args.index.is_some() && !cli_sink(ConsumeSinkType::Elasticsearch),
            "--sink elasticsearch",
        ),
        (
            "--id-field",
            args.id_field.is_some()
                && !cli_sink(ConsumeSinkType::Elasticsearch)
                && !any_kind(|k| matches!(k, ConsumeSinkKind::PostgresVector { .. })),
            "--sink elasticsearch or --sink postgres-vector",
        ),
        (
            "--key-field",
            args.key_field.is_some() && !cli_sink(ConsumeSinkType::Kv),
            "--sink kv",
        ),
        (
            "--key-prefix",
            args.key_prefix.is_some() && !cli_sink(ConsumeSinkType::Kv),
            "--sink kv",
        ),
        (
            "--ttl",
            args.ttl.is_some() && !cli_sink(ConsumeSinkType::Kv),
            "--sink kv",
        ),
        (
            "--vector-table / consume.vector_table",
            (args.vector_table.is_some() || cfg.and_then(|c| c.vector_table.as_ref()).is_some())
                && !any_kind(|k| matches!(k, ConsumeSinkKind::PostgresVector { .. })),
            "a postgres-vector sink",
        ),
        (
            "--mutation",
            args.mutation.is_some()
                && !any_kind(|k| matches!(k, ConsumeSinkKind::GraphqlMutate { .. })),
            "a graphql-mutate sink",
        ),
    ];
    for (flag, orphan, needs) in orphans {
        if orphan {
            anyhow::bail!(
                "invalid {flag}: has no effect without {needs} (no resolved sink consumes it)"
            );
        }
    }
    Ok(())
}

/// Reject source-option flags the resolved source will not consume.
/// `--topic prod` with the default rabbitmq source (or `--queue prod`
/// with `--source kafka`) used to be silently ignored, so the process
/// consumed a different broker than the operator named. Runs after
/// `apply_source_config`, which only merges config fields for the
/// resolved source kind, so a foreign field present here came from the
/// CLI. Env-backed URL flags are exempt: an ambient `AMQP_URL` is not
/// an explicit per-run choice.
fn validate_source_option_orphans(args: &ConsumeArgs) -> Result<()> {
    let source = args.source.unwrap_or(ConsumeSourceType::Rabbitmq);
    let orphans: [(&str, bool, &str); 9] = [
        (
            "--queue",
            args.queue.is_some() && source != ConsumeSourceType::Rabbitmq,
            "--source rabbitmq",
        ),
        (
            "--exchange",
            args.exchange.is_some() && source != ConsumeSourceType::Rabbitmq,
            "--source rabbitmq",
        ),
        (
            "--routing-key",
            args.routing_key.is_some() && source != ConsumeSourceType::Rabbitmq,
            "--source rabbitmq",
        ),
        (
            "--prefetch-count",
            args.prefetch_count.is_some() && source != ConsumeSourceType::Rabbitmq,
            "--source rabbitmq",
        ),
        (
            "--topic",
            args.topic.is_some() && source != ConsumeSourceType::Kafka,
            "--source kafka",
        ),
        (
            "--group-id",
            args.group_id.is_some() && source != ConsumeSourceType::Kafka,
            "--source kafka",
        ),
        (
            "--nats-stream",
            args.nats_stream.is_some() && source != ConsumeSourceType::Nats,
            "--source nats",
        ),
        (
            "--nats-subject",
            args.nats_subject.is_some() && source != ConsumeSourceType::Nats,
            "--source nats",
        ),
        (
            "--nats-consumer / --nats-create-stream",
            (args.nats_consumer.is_some() || args.nats_create_stream)
                && source != ConsumeSourceType::Nats,
            "--source nats",
        ),
    ];
    for (flag, orphan, needs) in orphans {
        if orphan {
            anyhow::bail!(
                "invalid {flag}: has no effect without {needs} (the resolved source does not consume it)"
            );
        }
    }
    Ok(())
}

/// Whether a multi-sink fan-out runs without a stable sink key. With no
/// `--id-field` naming a document field and `--idempotent` off, sinks like
/// elasticsearch auto-generate their record id, so a redelivery after a
/// later-sink failure appends a duplicate instead of overwriting.
fn fanout_lacks_stable_keys(
    kinds: &[ConsumeSinkKind],
    idempotent: bool,
    id_field: Option<&str>,
) -> bool {
    kinds.len() > 1 && !idempotent && id_field.is_none()
}

/// Map a CLI sink type to a config kind, pulling its options from the args.
fn cli_sink_to_kind(args: &ConsumeArgs, t: ConsumeSinkType) -> ConsumeSinkKind {
    match t {
        ConsumeSinkType::Stdout => ConsumeSinkKind::Stdout,
        ConsumeSinkType::Elasticsearch => ConsumeSinkKind::Elasticsearch {
            url: args
                .es_url
                .clone()
                .unwrap_or_else(|| "http://localhost:9200".to_string()),
            index: args.index.clone().unwrap_or_else(|| "pgx".to_string()),
            id_field: args.id_field.clone(),
        },
        ConsumeSinkType::Webhook => ConsumeSinkKind::Webhook {
            url: args.webhook_url.clone().unwrap_or_default(),
            headers: None,
        },
        ConsumeSinkType::Kv => ConsumeSinkKind::Kv {
            url: args
                .kv_url
                .clone()
                .unwrap_or_else(|| "redis://localhost:6379".to_string()),
            key_field: args.key_field.clone(),
            key_prefix: args.key_prefix.clone(),
            ttl: args.ttl,
        },
        ConsumeSinkType::PostgresVector => ConsumeSinkKind::PostgresVector {
            table: args.vector_table.clone(),
        },
        ConsumeSinkType::GraphqlMutate => ConsumeSinkKind::GraphqlMutate {
            mutation: args.mutation.clone(),
            target_url: args.mutate_target_url.clone(),
        },
    }
}

/// Build the delivery sinks for the resolved kind list (single sink, or a
/// fan-out), then wrap them in the embedding decorator when the stage is
/// active. `mutate_clients` holds one pre-connected client per distinct
/// graphql-mutate target URL.
#[allow(unused_variables)]
async fn build_sinks(
    args: &ConsumeArgs,
    cfg: Option<&ConsumeConfig>,
    pool: Arc<QueryConn>,
    embed: Option<&EffectiveEmbedConfig>,
    mutations: &HashMap<String, MutationConfig>,
    mutate_clients: &MutateClients,
) -> Result<Arc<dyn ConsumeSink>> {
    let kinds = resolve_sink_kinds(args, cfg);
    let mut sinks = Vec::with_capacity(kinds.len());
    for kind in &kinds {
        sinks.push(build_one_sink(args, kind, cfg, &pool, embed, mutations, mutate_clients).await?);
    }

    let base: Arc<dyn ConsumeSink> = if sinks.len() == 1 {
        sinks.pop().expect("one sink")
    } else {
        Arc::new(FanoutConsumeSink { sinks })
    };

    match embed {
        Some(e) => {
            #[cfg(feature = "embed")]
            {
                Ok(Arc::new(EmbeddingSink {
                    inner: base,
                    embedder: Arc::new(EmbedClient::new(&e.url, e.api, &e.model)?),
                    template: e.template.clone(),
                    output_field: e.output_field.clone(),
                    dim: e.dim,
                }))
            }
            #[cfg(not(feature = "embed"))]
            {
                anyhow::bail!("embedding stage requires the 'embed' feature")
            }
        }
        None => Ok(base),
    }
}

#[allow(unused_variables)]
async fn build_one_sink(
    args: &ConsumeArgs,
    kind: &ConsumeSinkKind,
    cfg: Option<&ConsumeConfig>,
    pool: &Arc<QueryConn>,
    embed: Option<&EffectiveEmbedConfig>,
    mutations: &HashMap<String, MutationConfig>,
    mutate_clients: &MutateClients,
) -> Result<Arc<dyn ConsumeSink>> {
    match kind {
        ConsumeSinkKind::Stdout => Ok(Arc::new(StdoutConsumeSink)),

        ConsumeSinkKind::Elasticsearch {
            url,
            index,
            id_field,
        } => {
            #[cfg(feature = "elasticsearch")]
            {
                let es = crate::downstream::delivery::elasticsearch::Elasticsearch::new(url)?;
                Ok(Arc::new(ElasticsearchConsumeSink {
                    index: index.clone(),
                    id_field: id_field.clone(),
                    es,
                }))
            }
            #[cfg(not(feature = "elasticsearch"))]
            {
                anyhow::bail!("Elasticsearch sink requires the 'elasticsearch' feature")
            }
        }

        ConsumeSinkKind::Webhook { url, headers } => {
            #[cfg(feature = "webhook")]
            {
                if url.is_empty() {
                    anyhow::bail!(
                        "Webhook URL is required — provide --webhook-url or set WEBHOOK_URL env"
                    );
                }
                let headers = parse_consume_webhook_headers(headers)?;
                let webhook = crate::downstream::delivery::webhook::Webhook::with_retries(0);
                Ok(Arc::new(WebhookConsumeSink {
                    url: url.clone(),
                    headers,
                    webhook,
                }))
            }
            #[cfg(not(feature = "webhook"))]
            {
                anyhow::bail!("Webhook sink requires the 'webhook' feature")
            }
        }

        ConsumeSinkKind::Kv {
            url,
            key_field,
            key_prefix,
            ttl,
        } => {
            #[cfg(feature = "kv")]
            {
                let sink = KvConsumeSink::connect(
                    url,
                    key_prefix.as_deref().unwrap_or("pgx:"),
                    key_field.clone(),
                    ttl.unwrap_or(0),
                )
                .await?;
                Ok(Arc::new(sink))
            }
            #[cfg(not(feature = "kv"))]
            {
                anyhow::bail!("KV sink requires the 'kv' feature")
            }
        }

        ConsumeSinkKind::PostgresVector { table } => {
            let table = table
                .clone()
                .or_else(|| args.vector_table.clone())
                .or_else(|| cfg.and_then(|c| c.vector_table.clone()))
                .unwrap_or_else(|| "chunk_embeddings".to_string());
            let embedding_field = embed
                .map(|e| e.output_field.clone())
                .unwrap_or_else(|| "embedding".to_string());
            Ok(Arc::new(PostgresVectorConsumeSink {
                pool: Arc::clone(pool),
                table,
                id_field: args.id_field.clone(),
                embedding_field,
            }))
        }

        ConsumeSinkKind::GraphqlMutate {
            mutation,
            target_url,
        } => {
            let (name, mcfg) = GraphqlMutateConsumeSink::resolve(
                mutation.as_deref().or(args.mutation.as_deref()),
                mutations,
            )?;
            let url = GraphqlMutateConsumeSink::target_url(mcfg, target_url.as_deref())?;
            let client = mutate_clients.get(url).ok_or_else(|| {
                anyhow!(
                    "mutation '{name}': no client connected for target {}",
                    crate::utils::db::redact_url(url)
                )
            })?;
            Ok(Arc::new(GraphqlMutateConsumeSink {
                target: Arc::clone(client),
                mutation: name.to_string(),
                params: mcfg.params.clone(),
                statements: mcfg.statement_list().to_vec(),
                deadline: MUTATE_DEADLINE,
            }))
        }
    }
}

/// Bounded default for RabbitMQ prefetch. Processing is sequential, so
/// this only pipelines delivery; the point is that an unset value must
/// not mean "unlimited" (AMQP `basic.qos` 0), which lets the broker push
/// an unbounded unacked backlog into this process when the sink is slow.
/// An explicit `--prefetch-count 0` still opts into no limit.
#[cfg(feature = "rabbitmq")]
pub(crate) const DEFAULT_PREFETCH_COUNT: u16 = 100;

#[cfg(feature = "rabbitmq")]
fn resolve_prefetch_count(configured: Option<u16>) -> u16 {
    configured.unwrap_or(DEFAULT_PREFETCH_COUNT)
}

#[allow(unused_variables)]
async fn build_consumer(args: &ConsumeArgs) -> Result<Arc<dyn Consumer>> {
    match args.source.unwrap_or(ConsumeSourceType::Rabbitmq) {
        #[cfg(feature = "rabbitmq")]
        ConsumeSourceType::Rabbitmq => {
            let amqp_url = args
                .amqp_url
                .as_deref()
                .unwrap_or("amqp://guest:guest@localhost:5672/%2F");
            let queue = args.queue.as_deref().unwrap_or("pgx-events");
            let exchange = args.exchange.as_deref();
            let routing_key = args.routing_key.as_deref();
            let c = crate::consumer::rabbitmq::rabbitmq::RabbitMqConsumer::connect(
                amqp_url,
                queue,
                exchange,
                routing_key,
                resolve_prefetch_count(args.prefetch_count),
            )
            .await?;
            Ok(Arc::new(c))
        }

        #[cfg(not(feature = "rabbitmq"))]
        ConsumeSourceType::Rabbitmq => {
            anyhow::bail!("RabbitMQ consumer requires the 'rabbitmq' feature")
        }

        #[cfg(feature = "kafka")]
        ConsumeSourceType::Kafka => {
            let brokers = args.brokers.as_deref().unwrap_or("localhost:9092");
            let topic = args.topic.as_deref().unwrap_or("pgx-events");
            let group_id = args.group_id.as_deref().unwrap_or("pgx-consume");
            let c = crate::consumer::kafka::kafka::KafkaConsumer::connect(brokers, topic, group_id)
                .await?;
            Ok(Arc::new(c))
        }

        #[cfg(not(feature = "kafka"))]
        ConsumeSourceType::Kafka => {
            anyhow::bail!("Kafka consumer requires the 'kafka' feature")
        }

        #[cfg(feature = "nats")]
        ConsumeSourceType::Nats => {
            let url = args.nats_url.as_deref().unwrap_or("nats://localhost:4222");
            let stream = args.nats_stream.as_deref().unwrap_or("pgx-events");
            let subject = args.nats_subject.as_deref();
            let durable = args.nats_consumer.as_deref().unwrap_or("pgx-consume");
            let c = crate::consumer::nats::nats::NatsConsumer::connect(
                url,
                stream,
                subject,
                durable,
                args.nats_create_stream,
            )
            .await?;
            Ok(Arc::new(c))
        }

        #[cfg(not(feature = "nats"))]
        ConsumeSourceType::Nats => {
            anyhow::bail!("NATS consumer requires the 'nats' feature")
        }
    }
}

// ── Composition ──────────────────────────────────────────────────────────────

/// Production wiring of the [`Compose`] seam: executes a named query against the
/// GraphQL query pool with the configured resolvers and recursion depth.
struct GraphqlCompose {
    pool: Arc<QueryConn>,
    resolvers: Arc<HashMap<String, ResolverConfig>>,
    max_depth: u32,
}

#[async_trait]
impl Compose for GraphqlCompose {
    async fn compose(
        &self,
        query: &NamedQuery,
        variables: &HashMap<String, Value>,
    ) -> Result<Value> {
        executor::execute(
            query,
            variables,
            &self.resolvers,
            self.pool.as_ref(),
            self.max_depth,
        )
        .await
    }
}

// ── Resolve schema dir ──────────────────────────────────────────────────────

fn resolve_schema_dir(override_dir: Option<&str>) -> Result<PathBuf> {
    let home = dirs::home_dir().context("Cannot determine home directory")?;
    if let Some(dir) = override_dir {
        let expanded = dir.replace('~', &home.to_string_lossy());
        return Ok(PathBuf::from(expanded));
    }
    Ok(home.join(".pgx").join("schema"))
}

// ── Effective consume config ─────────────────────────────────────────────────

/// Consume settings after merging CLI flags with connection-level config, then
/// built-in defaults. Produced once by explicit precedence rules (explicit CLI
/// wins over config, which wins over defaults); no code compares against clap
/// defaults, so a default can move without silently breaking the merge.
struct EffectiveConsumeConfig {
    query: Option<String>,
    schema_dir: Option<String>,
    max_depth: u32,
    query_mode: ConsumeQueryMode,
    on_error: ConsumeErrorMode,
    idempotent: bool,
    dedup_ttl: Option<u64>,
}

impl EffectiveConsumeConfig {
    fn merge(cli: &ConsumeArgs, cfg: Option<&ConsumeConfig>) -> Result<Self> {
        let max_depth = cli.max_depth.or(cfg.and_then(|c| c.max_depth)).unwrap_or(8);
        // Depth 0 rejects every nested field per message with a misleading
        // "possible circular reference" error; it is a typo, not a mode.
        if max_depth == 0 {
            anyhow::bail!(
                "invalid --max-depth / consume.max_depth: must be at least 1 (0 rejects every nested field)"
            );
        }
        // A typo'd config value must fail loudly, not silently fall back:
        // `on_error = "strictt"` used to become Lenient, the opposite of
        // the operator's intent.
        let query_mode = match cli.query_mode.clone() {
            Some(m) => m,
            None => match cfg.and_then(|c| c.query_mode.as_deref()) {
                Some(m) => m.parse::<ConsumeQueryMode>().map_err(|_| {
                    anyhow::anyhow!(
                        "invalid consume.query_mode {m:?} in config (expected \"simple\" or \"contract\")"
                    )
                })?,
                None => ConsumeQueryMode::Contract,
            },
        };
        let on_error = match cli.on_error.clone() {
            Some(m) => m,
            None => match cfg.and_then(|c| c.on_error.as_deref()) {
                Some(m) => m.parse::<ConsumeErrorMode>().map_err(|_| {
                    anyhow::anyhow!(
                        "invalid consume.on_error {m:?} in config (expected \"lenient\" or \"strict\")"
                    )
                })?,
                None => ConsumeErrorMode::Lenient,
            },
        };
        crate::utils::validate_id_field(cli.id_field.as_deref())?;
        crate::utils::validate_key_field(cli.key_field.as_deref())?;
        // Empty source names (an unset env var expanded into the flag, an
        // empty config value) are never a mode: `--queue ''` declares a
        // broker-named random queue and consumes that — healthy-looking,
        // receives nothing; the Kafka/NATS names fail only at the broker,
        // after sink connections. Source config is already merged into
        // `cli` here, so this covers both paths. `--routing-key ''` stays
        // legal: an empty binding key is valid AMQP.
        for (flag, value) in [
            ("--queue", cli.queue.as_deref()),
            ("--exchange", cli.exchange.as_deref()),
            ("--topic", cli.topic.as_deref()),
            ("--group-id", cli.group_id.as_deref()),
            ("--nats-stream", cli.nats_stream.as_deref()),
            ("--nats-subject", cli.nats_subject.as_deref()),
            ("--nats-consumer", cli.nats_consumer.as_deref()),
        ] {
            if value == Some("") {
                anyhow::bail!("invalid {flag}: must not be empty (omit it for the default)");
            }
        }
        let dedup_ttl = cli.dedup_ttl.or(cfg.and_then(|c| c.dedup_ttl));
        // A zero TTL makes every dedup entry expire instantly (idempotent
        // mode silently dedups nothing) and panics the sweeper's
        // tokio::time::interval, so reject it at startup.
        if dedup_ttl == Some(0) {
            anyhow::bail!(
                "invalid --dedup-ttl / consume.dedup_ttl: must be at least 1 second (0 disables deduplication)"
            );
        }
        let idempotent = cli.idempotent || cfg.is_some_and(|c| c.idempotent.unwrap_or(false));
        // A dedup window without idempotent mode configures a cache that
        // is never built: redeliveries are not deduplicated at all, while
        // the setting looks like protection. Fail instead of ignoring it.
        if dedup_ttl.is_some() && !idempotent {
            anyhow::bail!(
                "invalid --dedup-ttl / consume.dedup_ttl: has no effect without --idempotent / consume.idempotent = true (no deduplication happens)"
            );
        }
        Ok(Self {
            query: cli
                .query
                .clone()
                .or_else(|| cfg.and_then(|c| c.query.clone())),
            schema_dir: cli
                .schema_dir
                .clone()
                .or_else(|| cfg.and_then(|c| c.schema_dir.clone())),
            max_depth,
            query_mode,
            on_error,
            idempotent,
            dedup_ttl,
        })
    }
}

// ── Run ─────────────────────────────────────────────────────────────────────

pub async fn run(
    url: String,
    mut args: ConsumeArgs,
    conn: Option<&Connection>,
    use_tls: bool,
    resolvers: &HashMap<String, ResolverConfig>,
    mutations: &HashMap<String, MutationConfig>,
    dlq_cfg: Option<&DlqConfig>,
) -> Result<()> {
    // ── Merge connection-level defaults into an effective config ────────────
    let cfg = conn.and_then(|c| c.consume.as_ref());
    if let Some(cfg) = cfg {
        apply_source_config(&mut args, &cfg.source);
    }
    validate_source_option_orphans(&args)?;
    ReconnectConfig {
        max_attempts: args.max_reconnect_attempts,
        base_ms: args.reconnect_base_ms,
        max_ms: args.reconnect_max_ms,
    }
    .validate()?;
    let eff = EffectiveConsumeConfig::merge(&args, cfg)?;
    // Resolve DLQ/retry before connecting sinks/mutation targets so an
    // invalid retry policy fails before any side effect.
    let dlq = args.dlq.resolve(dlq_cfg)?;

    // ── Embedding stage: resolve once, before the session loop ──────────────
    let eff_embed = EffectiveEmbedConfig::resolve(&args, cfg)?;
    let sink_kinds = resolve_sink_kinds(&args, cfg);
    validate_sink_option_orphans(&args, &sink_kinds, cfg)?;
    // Config sink kinds carry their own id_field; an empty one is the
    // same silent-fallback trap as an empty --id-field.
    for kind in &sink_kinds {
        match kind {
            ConsumeSinkKind::Elasticsearch { id_field, .. } => {
                crate::utils::validate_id_field(id_field.as_deref())?;
            }
            ConsumeSinkKind::Kv { key_field, .. } => {
                crate::utils::validate_key_field(key_field.as_deref())?;
            }
            _ => {}
        }
    }
    if eff_embed.is_none()
        && sink_kinds
            .iter()
            .any(|k| matches!(k, ConsumeSinkKind::PostgresVector { .. }))
    {
        anyhow::bail!(
            "postgres-vector sink requires the embedding stage — provide --embed-url (or consume.embed.url)"
        );
    }

    // ── Validate graphql-mutate sinks and connect their target clients ───────
    // One dedicated connection per distinct target URL, shared across
    // mutations pointing at the same DB B.
    let mut mutate_clients: MutateClients = HashMap::new();
    for kind in sink_kinds
        .iter()
        .filter(|k| matches!(k, ConsumeSinkKind::GraphqlMutate { .. }))
    {
        let ConsumeSinkKind::GraphqlMutate {
            mutation,
            target_url,
        } = kind
        else {
            unreachable!("filtered above")
        };
        let (name, mcfg) = GraphqlMutateConsumeSink::resolve(
            mutation.as_deref().or(args.mutation.as_deref()),
            mutations,
        )?;
        let url = GraphqlMutateConsumeSink::target_url(mcfg, target_url.as_deref())?;
        info!(
            "Connecting mutation '{name}' to {}",
            crate::utils::db::redact_url(url)
        );
        let client = crate::utils::db::connect(url, use_tls)
            .await
            .with_context(|| format!("connecting mutation '{name}' to target database"))?;
        mutate_clients.insert(
            url.to_string(),
            Arc::new(tokio::sync::Mutex::new(MutateTarget {
                url: url.to_string(),
                use_tls,
                client,
                cache: HashMap::new(),
            })),
        );
    }

    // A fan-out with no stable sink key appends on redelivery instead of
    // overwriting (elasticsearch auto-generates its _id). Surface it up front.
    if fanout_lacks_stable_keys(&sink_kinds, eff.idempotent, args.id_field.as_deref()) {
        warn!(
            "fan-out across {} sinks with no stable sink key (no --idempotent, no --id-field): a redelivery after a later-sink failure can duplicate records. Add --idempotent or --id-field so redelivery upserts instead of appends.",
            sink_kinds.len()
        );
    }

    // Validate simple mode requires --query
    if matches!(eff.query_mode, ConsumeQueryMode::Simple) && eff.query.is_none() {
        anyhow::bail!("Simple query mode requires --query <name> or consume.query in config");
    }

    // ── Load schema and queries (once, outside reconnection loop) ────────────
    let schema_dir = resolve_schema_dir(eff.schema_dir.as_deref())?;
    let schema = SchemaRegistry::load_from_dir(&schema_dir)?;
    let queries = Arc::new(QueryLoader::load(&schema)?);
    info!(
        "Loaded {} type definitions, {} queries",
        schema.types.len(),
        queries.queries.len()
    );

    // ── Build GraphQL query pool (once) ──────────────────────────────────────
    let pool = Arc::new(QueryConn::connect(&url, use_tls).await?);
    info!("Connected GraphQL query pool to PostgreSQL");

    // ── Resolve default query name (contract mode fallback) ──────────────────
    let default_query = eff.query.clone().unwrap_or_else(|| "default".to_string());

    // ── Build sinks (once), wrapped in the embedding decorator if configured ─
    let sink: Arc<dyn ConsumeSink> = build_sinks(
        &args,
        cfg,
        pool.clone(),
        eff_embed.as_ref(),
        mutations,
        &mutate_clients,
    )
    .await?;
    info!("Using {} sink", sink.name());

    // ── Wire the composition seam to the GraphQL executor ────────────────────
    let compose: Arc<dyn Compose> = Arc::new(GraphqlCompose {
        pool: pool.clone(),
        resolvers: Arc::new(resolvers.clone()),
        max_depth: eff.max_depth,
    });

    // ── Build the session (owns the dedupe lifecycle) ────────────────────────
    let session = Arc::new(ConsumeSession::new(
        eff.query_mode.clone(),
        eff.on_error.clone(),
        eff.idempotent,
        eff.dedup_ttl,
        default_query,
        queries,
        sink,
        compose,
        dlq.store,
        dlq.retry,
    ));

    info!(
        "Starting consume loop (mode={:?}, error={:?})",
        eff.query_mode, eff.on_error
    );

    let reconnect = ReconnectConfig {
        max_attempts: args.max_reconnect_attempts,
        base_ms: args.reconnect_base_ms,
        max_ms: args.reconnect_max_ms,
    };

    let args = Arc::new(args);

    // ── Session-loop: reconnect with backoff until shutdown or a fatal error ─
    session_loop::run(
        move |shutdown| {
            let session = session.clone();
            let args = args.clone();
            async move {
                // ── Build consumer ───────────────────────────────────────────
                let consumer: Arc<dyn Consumer> = match build_consumer(args.as_ref()).await {
                    Ok(c) => c,
                    Err(e) => {
                        error!(error = %e, "Failed to connect consumer");
                        return SessionExit::Reconnect;
                    }
                };
                info!("Connected to {} consumer", consumer.name());

                let mut shutdown = shutdown;
                session.run(consumer.as_ref(), &mut shutdown).await
            }
        },
        shutdown_signal(),
        &reconnect,
    )
    .await
}

/// Config source fills gaps only: an explicit `--source kafka` must not
/// be silently replaced by a config rabbitmq source (the process would
/// consume a different broker than the operator named). When the CLI
/// source differs from the config kind, the config's per-source fields
/// belong to that other broker and are not merged either.
fn apply_source_config(args: &mut ConsumeArgs, source: &ConsumeSourceKind) {
    let cfg_type = match source {
        ConsumeSourceKind::Rabbitmq { .. } => ConsumeSourceType::Rabbitmq,
        ConsumeSourceKind::Kafka { .. } => ConsumeSourceType::Kafka,
        ConsumeSourceKind::Nats { .. } => ConsumeSourceType::Nats,
    };
    match args.source {
        None => {
            args.source = Some(cfg_type);
            merge_source_config(args, source);
        }
        Some(t) if t == cfg_type => merge_source_config(args, source),
        Some(_) => {}
    }
}

fn merge_source_config(args: &mut ConsumeArgs, source: &ConsumeSourceKind) {
    match source {
        ConsumeSourceKind::Rabbitmq {
            amqp_url,
            queue,
            exchange,
            routing_key,
            prefetch_count,
        } => {
            if args.amqp_url.is_none() && amqp_url.is_some() {
                args.amqp_url = amqp_url.clone();
            }
            if args.queue.is_none() && queue.is_some() {
                args.queue = queue.clone();
            }
            if args.exchange.is_none() && exchange.is_some() {
                args.exchange = exchange.clone();
            }
            if args.routing_key.is_none() && routing_key.is_some() {
                args.routing_key = routing_key.clone();
            }
            if args.prefetch_count.is_none() && prefetch_count.is_some() {
                args.prefetch_count = *prefetch_count;
            }
        }
        ConsumeSourceKind::Kafka {
            brokers,
            topic,
            group_id,
        } => {
            if args.brokers.is_none() && brokers.is_some() {
                args.brokers = brokers.clone();
            }
            if args.topic.is_none() && topic.is_some() {
                args.topic = topic.clone();
            }
            if args.group_id.is_none() && group_id.is_some() {
                args.group_id = group_id.clone();
            }
        }
        ConsumeSourceKind::Nats {
            url,
            stream,
            subject,
            consumer,
            create_stream,
        } => {
            if args.nats_url.is_none() && url.is_some() {
                args.nats_url = url.clone();
            }
            if args.nats_stream.is_none() && stream.is_some() {
                args.nats_stream = stream.clone();
            }
            if args.nats_subject.is_none() && subject.is_some() {
                args.nats_subject = subject.clone();
            }
            if args.nats_consumer.is_none() && consumer.is_some() {
                args.nats_consumer = consumer.clone();
            }
            if !args.nats_create_stream && create_stream.unwrap_or(false) {
                args.nats_create_stream = true;
            }
        }
    }
}

// ── Parse helpers ───────────────────────────────────────────────────────────

impl std::str::FromStr for ConsumeQueryMode {
    type Err = String;
    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "simple" => Ok(Self::Simple),
            "contract" => Ok(Self::Contract),
            other => Err(format!(
                "unknown query mode '{other}'; expected simple|contract"
            )),
        }
    }
}

impl std::str::FromStr for ConsumeErrorMode {
    type Err = String;
    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "lenient" => Ok(Self::Lenient),
            "strict" => Ok(Self::Strict),
            other => Err(format!(
                "unknown error mode '{other}'; expected lenient|strict"
            )),
        }
    }
}

#[cfg(test)]
#[cfg(feature = "elasticsearch")]
mod tests {
    #[cfg(feature = "rabbitmq")]
    #[test]
    fn prefetch_defaults_to_bounded_not_unlimited() {
        use super::{resolve_prefetch_count, DEFAULT_PREFETCH_COUNT};
        // Unset must not resolve to AMQP 0 (= no limit); explicit 0 is
        // the documented opt-in to unlimited.
        assert_eq!(resolve_prefetch_count(None), DEFAULT_PREFETCH_COUNT);
        assert_ne!(resolve_prefetch_count(None), 0);
        assert_eq!(resolve_prefetch_count(Some(0)), 0);
        assert_eq!(resolve_prefetch_count(Some(300)), 300);
    }

    use crate::downstream::delivery::elasticsearch::Elasticsearch;
    use serde_json::json;

    #[test]
    fn es_id_explicit_field_wins() {
        let doc = json!({"mat_no": "M001", "name": "steel"});
        assert_eq!(
            Elasticsearch::doc_id(Some("mat_no"), &doc, Some("msg-7")),
            Some("M001".into())
        );
    }

    #[test]
    fn es_id_falls_back_to_msg_id() {
        let doc = json!({"name": "steel"});
        assert_eq!(
            Elasticsearch::doc_id(None, &doc, Some("msg-7")),
            Some("msg-7".into())
        );
        assert_eq!(
            Elasticsearch::doc_id(Some("missing"), &doc, Some("msg-7")),
            Some("msg-7".into())
        );
    }

    #[test]
    fn es_id_none_without_idempotence() {
        let doc = json!({"name": "steel"});
        assert_eq!(Elasticsearch::doc_id(None, &doc, None), None);
    }

    #[test]
    fn es_id_stringifies_numeric_field() {
        // A numeric id field is a usable document id; ignoring it would
        // silently fall back to the message id / auto-generated id.
        let doc = json!({"mat_no": 42});
        assert_eq!(
            Elasticsearch::doc_id(Some("mat_no"), &doc, Some("msg-7")),
            Some("42".into())
        );
    }
}

#[cfg(test)]
mod error_policy_tests {
    use super::{ConsumeErrorMode, ErrorAction, ErrorStage};

    #[test]
    fn lenient_discards_per_message_failures() {
        for stage in [ErrorStage::Parse, ErrorStage::Lookup, ErrorStage::Compose] {
            assert_eq!(
                ConsumeErrorMode::Lenient.handle(stage),
                ErrorAction::Discard
            );
        }
    }

    #[test]
    fn lenient_requeues_transient_sink_failures() {
        assert_eq!(
            ConsumeErrorMode::Lenient.handle(ErrorStage::Sink),
            ErrorAction::Requeue
        );
    }

    #[test]
    fn strict_aborts_on_every_failure() {
        for stage in [
            ErrorStage::Parse,
            ErrorStage::Lookup,
            ErrorStage::Compose,
            ErrorStage::Sink,
        ] {
            assert_eq!(ConsumeErrorMode::Strict.handle(stage), ErrorAction::Abort);
        }
    }
}

#[cfg(test)]
mod effective_config_tests {
    use super::*;
    use crate::utils::config::{ConsumeConfig, ConsumeSinkKind, ConsumeSourceKind};

    pub(super) fn cli() -> ConsumeArgs {
        ConsumeArgs {
            source: None,
            sink: vec![],
            amqp_url: None,
            queue: None,
            exchange: None,
            routing_key: None,
            prefetch_count: None,
            brokers: None,
            topic: None,
            group_id: None,
            nats_url: None,
            nats_stream: None,
            nats_subject: None,
            nats_consumer: None,
            nats_create_stream: false,
            query_mode: None,
            query: None,
            max_depth: None,
            schema_dir: None,
            on_error: None,
            idempotent: false,
            dedup_ttl: None,
            max_reconnect_attempts: 0,
            reconnect_base_ms: 1000,
            reconnect_max_ms: 30000,
            es_url: None,
            index: None,
            id_field: None,
            webhook_url: None,
            kv_url: None,
            key_field: None,
            key_prefix: None,
            ttl: None,
            embed_url: None,
            embed_api: None,
            embed_model: None,
            embed_field: None,
            embed_template: None,
            embed_output_field: None,
            embed_dim: None,
            vector_table: None,
            mutation: None,
            mutate_target_url: None,
            dlq: crate::dlq::DlqArgs::default(),
        }
    }

    pub(super) fn cfg() -> ConsumeConfig {
        ConsumeConfig {
            source: ConsumeSourceKind::Rabbitmq {
                amqp_url: None,
                queue: None,
                exchange: None,
                routing_key: None,
                prefetch_count: None,
            },
            sink: ConsumeSinkKind::Stdout,
            query_mode: Some("contract".to_string()),
            query: Some("cfg-query".to_string()),
            max_depth: Some(16),
            schema_dir: Some("cfg-schema".to_string()),
            on_error: Some("lenient".to_string()),
            idempotent: Some(true),
            dedup_ttl: Some(60),
            embed: None,
            additional_sinks: vec![],
            vector_table: None,
        }
    }

    #[test]
    fn explicit_cli_wins_over_config() {
        let mut c = cli();
        c.query_mode = Some(ConsumeQueryMode::Simple);
        c.on_error = Some(ConsumeErrorMode::Strict);
        c.max_depth = Some(3);
        c.query = Some("cli-query".to_string());
        c.schema_dir = Some("cli-schema".to_string());
        c.idempotent = true;
        c.dedup_ttl = Some(5);

        let eff = EffectiveConsumeConfig::merge(&c, Some(&cfg())).unwrap();
        assert_eq!(eff.query_mode, ConsumeQueryMode::Simple);
        assert_eq!(eff.on_error, ConsumeErrorMode::Strict);
        assert_eq!(eff.max_depth, 3);
        assert_eq!(eff.query.as_deref(), Some("cli-query"));
        assert_eq!(eff.schema_dir.as_deref(), Some("cli-schema"));
        assert!(eff.idempotent);
        assert_eq!(eff.dedup_ttl, Some(5));
    }

    #[test]
    fn config_fills_when_cli_absent() {
        let eff = EffectiveConsumeConfig::merge(&cli(), Some(&cfg())).unwrap();
        assert_eq!(eff.query_mode, ConsumeQueryMode::Contract);
        assert_eq!(eff.on_error, ConsumeErrorMode::Lenient);
        assert_eq!(eff.max_depth, 16);
        assert_eq!(eff.query.as_deref(), Some("cfg-query"));
        assert_eq!(eff.schema_dir.as_deref(), Some("cfg-schema"));
        assert!(eff.idempotent);
        assert_eq!(eff.dedup_ttl, Some(60));
    }

    #[test]
    fn defaults_apply_when_nothing_provided() {
        let eff = EffectiveConsumeConfig::merge(&cli(), None).unwrap();
        assert_eq!(eff.query_mode, ConsumeQueryMode::Contract);
        assert_eq!(eff.on_error, ConsumeErrorMode::Lenient);
        assert_eq!(eff.max_depth, 8);
        assert_eq!(eff.query, None);
        assert_eq!(eff.schema_dir, None);
        assert!(!eff.idempotent);
        assert_eq!(eff.dedup_ttl, None);
    }

    #[test]
    fn explicit_cli_default_is_respected_over_config() {
        // The regression this merge fixes: an explicit `--max-depth 8` used to
        // be indistinguishable from the clap default, so config silently won.
        let mut c = cli();
        c.max_depth = Some(8);
        let eff = EffectiveConsumeConfig::merge(&c, Some(&cfg())).unwrap();
        assert_eq!(eff.max_depth, 8);
    }

    #[test]
    fn config_source_never_overrides_explicit_cli_source() {
        let cfg_source = ConsumeSourceKind::Rabbitmq {
            amqp_url: None,
            queue: Some("cfg-queue".to_string()),
            exchange: None,
            routing_key: None,
            prefetch_count: None,
        };
        // Explicit CLI source wins; the other broker's fields stay unmerged.
        let mut c = cli();
        c.source = Some(ConsumeSourceType::Kafka);
        apply_source_config(&mut c, &cfg_source);
        assert_eq!(c.source, Some(ConsumeSourceType::Kafka));
        assert_eq!(c.queue, None);
        // No CLI source: config picks the source and fills its fields.
        let mut c = cli();
        apply_source_config(&mut c, &cfg_source);
        assert_eq!(c.source, Some(ConsumeSourceType::Rabbitmq));
        assert_eq!(c.queue.as_deref(), Some("cfg-queue"));
        // Same source both sides: config fills gaps, CLI fields win.
        let mut c = cli();
        c.source = Some(ConsumeSourceType::Rabbitmq);
        c.queue = Some("cli-queue".to_string());
        apply_source_config(&mut c, &cfg_source);
        assert_eq!(c.queue.as_deref(), Some("cli-queue"));
    }

    #[test]
    fn invalid_config_mode_strings_fail_instead_of_falling_back() {
        let mut bad = cfg();
        bad.on_error = Some("strictt".to_string());
        let err = EffectiveConsumeConfig::merge(&cli(), Some(&bad))
            .err()
            .expect("typo on_error must error, not become Lenient");
        assert!(err.to_string().contains("on_error"), "{err}");

        let mut bad = cfg();
        bad.query_mode = Some("simpe".to_string());
        let err = EffectiveConsumeConfig::merge(&cli(), Some(&bad))
            .err()
            .expect("typo query_mode must error, not become Contract");
        assert!(err.to_string().contains("query_mode"), "{err}");
    }

    #[test]
    fn zero_dedup_ttl_fails_instead_of_disabling_dedup() {
        let mut c = cli();
        c.dedup_ttl = Some(0);
        let err = EffectiveConsumeConfig::merge(&c, None)
            .err()
            .expect("zero dedup_ttl must error");
        assert!(err.to_string().contains("dedup_ttl"), "{err}");

        let mut bad = cfg();
        bad.dedup_ttl = Some(0);
        assert!(EffectiveConsumeConfig::merge(&cli(), Some(&bad)).is_err());
    }

    #[test]
    fn dedup_ttl_without_idempotent_fails_instead_of_being_ignored() {
        // CLI window, no --idempotent: no dedupe cache is ever built.
        let mut c = cli();
        c.dedup_ttl = Some(60);
        let err = EffectiveConsumeConfig::merge(&c, None)
            .err()
            .expect("orphan dedup_ttl must error");
        assert!(err.to_string().contains("--idempotent"), "{err}");

        // Config window with idempotent explicitly off: same trap.
        let mut bad = cfg();
        bad.idempotent = Some(false);
        assert!(EffectiveConsumeConfig::merge(&cli(), Some(&bad)).is_err());

        // Config window, CLI --idempotent turns the cache on: fine.
        let mut c = cli();
        c.idempotent = true;
        let eff = EffectiveConsumeConfig::merge(&c, Some(&bad)).unwrap();
        assert!(eff.idempotent);
        assert_eq!(eff.dedup_ttl, Some(60));
    }

    #[test]
    fn sink_option_flags_without_their_sink_fail_instead_of_being_ignored() {
        // Default stdout sink: every sink-option flag is an orphan.
        let stdout = vec![ConsumeSinkKind::Stdout];
        let mut c = cli();
        c.index = Some("prod".to_string());
        let err = validate_sink_option_orphans(&c, &stdout, None).unwrap_err();
        assert!(err.to_string().contains("--index"), "{err}");

        let mut c = cli();
        c.ttl = Some(60);
        assert!(validate_sink_option_orphans(&c, &stdout, None).is_err());

        let mut c = cli();
        c.mutation = Some("sync_user".to_string());
        assert!(validate_sink_option_orphans(&c, &stdout, None).is_err());

        // Config vector_table with no postgres-vector sink: same trap.
        let mut bad = cfg();
        bad.vector_table = Some("embeddings".to_string());
        assert!(validate_sink_option_orphans(&cli(), &stdout, Some(&bad)).is_err());

        // Config ES sink carries its own index: CLI --index still orphan.
        let cfg_es = vec![ConsumeSinkKind::Elasticsearch {
            url: "http://localhost:9200".to_string(),
            index: "cfg-index".to_string(),
            id_field: None,
        }];
        let mut c = cli();
        c.index = Some("prod".to_string());
        assert!(validate_sink_option_orphans(&c, &cfg_es, None).is_err());

        // Consumed combinations pass: CLI ES + --index/--id-field,
        // config postgres-vector + --vector-table/--id-field,
        // config graphql-mutate + --mutation, CLI kv + --ttl.
        let mut c = cli();
        c.sink = vec![ConsumeSinkType::Elasticsearch];
        c.index = Some("prod".to_string());
        c.id_field = Some("id".to_string());
        let kinds = resolve_sink_kinds(&c, None);
        validate_sink_option_orphans(&c, &kinds, None).unwrap();

        let mut c = cli();
        c.vector_table = Some("embeddings".to_string());
        c.id_field = Some("id".to_string());
        let kinds = vec![ConsumeSinkKind::PostgresVector { table: None }];
        validate_sink_option_orphans(&c, &kinds, None).unwrap();

        let mut c = cli();
        c.mutation = Some("sync_user".to_string());
        let kinds = vec![ConsumeSinkKind::GraphqlMutate {
            mutation: None,
            target_url: None,
        }];
        validate_sink_option_orphans(&c, &kinds, None).unwrap();

        let mut c = cli();
        c.sink = vec![ConsumeSinkType::Kv];
        c.ttl = Some(60);
        let kinds = resolve_sink_kinds(&c, None);
        validate_sink_option_orphans(&c, &kinds, None).unwrap();
    }

    #[test]
    fn source_option_flags_for_another_source_fail_instead_of_being_ignored() {
        // Default rabbitmq source: kafka/nats options are orphans.
        let mut c = cli();
        c.topic = Some("prod".to_string());
        let err = validate_source_option_orphans(&c).unwrap_err();
        assert!(err.to_string().contains("--topic"), "{err}");

        let mut c = cli();
        c.nats_create_stream = true;
        assert!(validate_source_option_orphans(&c).is_err());

        // Explicit kafka: rabbitmq queue/prefetch are orphans.
        let mut c = cli();
        c.source = Some(ConsumeSourceType::Kafka);
        c.queue = Some("prod".to_string());
        let err = validate_source_option_orphans(&c).unwrap_err();
        assert!(err.to_string().contains("--queue"), "{err}");

        let mut c = cli();
        c.source = Some(ConsumeSourceType::Nats);
        c.prefetch_count = Some(10);
        assert!(validate_source_option_orphans(&c).is_err());

        // Matching combinations pass, including config-merged fields
        // for the resolved source and ambient env-backed URLs.
        let mut c = cli();
        c.queue = Some("prod".to_string());
        c.prefetch_count = Some(10);
        c.brokers = Some("localhost:9092".to_string());
        validate_source_option_orphans(&c).unwrap();

        let mut c = cli();
        c.source = Some(ConsumeSourceType::Kafka);
        c.topic = Some("prod".to_string());
        c.group_id = Some("g1".to_string());
        validate_source_option_orphans(&c).unwrap();

        let mut c = cli();
        c.source = Some(ConsumeSourceType::Nats);
        c.nats_stream = Some("prod".to_string());
        c.nats_create_stream = true;
        validate_source_option_orphans(&c).unwrap();
    }

    #[test]
    fn zero_max_depth_fails_at_startup() {
        let mut c = cli();
        c.max_depth = Some(0);
        let err = EffectiveConsumeConfig::merge(&c, None)
            .err()
            .expect("zero max_depth must error");
        assert!(err.to_string().contains("max_depth"), "{err}");

        let mut bad = cfg();
        bad.max_depth = Some(0);
        assert!(EffectiveConsumeConfig::merge(&cli(), Some(&bad)).is_err());
    }

    #[test]
    fn empty_source_names_fail_at_startup() {
        // `--queue ''` would declare a broker-named random queue and
        // consume that: healthy-looking, receives nothing.
        for flag in [
            "queue",
            "exchange",
            "topic",
            "group_id",
            "nats_stream",
            "nats_subject",
            "nats_consumer",
        ] {
            let mut c = cli();
            match flag {
                "queue" => c.queue = Some(String::new()),
                "exchange" => c.exchange = Some(String::new()),
                "topic" => c.topic = Some(String::new()),
                "group_id" => c.group_id = Some(String::new()),
                "nats_stream" => c.nats_stream = Some(String::new()),
                "nats_subject" => c.nats_subject = Some(String::new()),
                _ => c.nats_consumer = Some(String::new()),
            }
            let err = EffectiveConsumeConfig::merge(&c, None)
                .err()
                .unwrap_or_else(|| panic!("empty {flag} must error"));
            assert!(
                err.to_string().contains("must not be empty"),
                "{flag}: {err}"
            );
        }
        // An empty routing key is a valid AMQP binding key.
        let mut c = cli();
        c.routing_key = Some(String::new());
        assert!(EffectiveConsumeConfig::merge(&c, None).is_ok());
    }
}

#[cfg(test)]
mod sink_resolution_tests {
    use super::effective_config_tests::{cfg, cli};
    use super::*;

    #[test]
    fn defaults_to_stdout_without_cli_or_config() {
        assert_eq!(
            resolve_sink_kinds(&cli(), None),
            vec![ConsumeSinkKind::Stdout]
        );
    }

    #[test]
    fn cli_sinks_win_over_config() {
        let mut c = cli();
        c.sink = vec![ConsumeSinkType::Elasticsearch];
        assert_eq!(
            resolve_sink_kinds(&c, Some(&cfg())),
            vec![ConsumeSinkKind::Elasticsearch {
                url: "http://localhost:9200".to_string(),
                index: "pgx".to_string(),
                id_field: None,
            }]
        );
    }

    #[test]
    fn config_sink_plus_additional_sinks_when_no_cli() {
        let mut c = cfg();
        c.additional_sinks = vec![ConsumeSinkKind::PostgresVector { table: None }];
        assert_eq!(
            resolve_sink_kinds(&cli(), Some(&c)),
            vec![
                ConsumeSinkKind::Stdout,
                ConsumeSinkKind::PostgresVector { table: None }
            ]
        );
    }

    #[test]
    fn cli_postgres_vector_carries_vector_table() {
        let mut c = cli();
        c.sink = vec![ConsumeSinkType::PostgresVector];
        c.vector_table = Some("embeddings".to_string());
        assert_eq!(
            resolve_sink_kinds(&c, None),
            vec![ConsumeSinkKind::PostgresVector {
                table: Some("embeddings".to_string())
            }]
        );
    }

    #[test]
    fn cli_graphql_mutate_carries_mutation_and_target_url() {
        let mut c = cli();
        c.sink = vec![ConsumeSinkType::GraphqlMutate];
        c.mutation = Some("upsert_material".to_string());
        c.mutate_target_url = Some("postgres://dbb".to_string());
        assert_eq!(
            resolve_sink_kinds(&c, None),
            vec![ConsumeSinkKind::GraphqlMutate {
                mutation: Some("upsert_material".to_string()),
                target_url: Some("postgres://dbb".to_string()),
            }]
        );
    }

    #[cfg(feature = "webhook")]
    #[test]
    fn consume_webhook_config_headers_parse_and_reject_silent_drops() {
        let ok = parse_consume_webhook_headers(&Some(vec!["Authorization=Bearer x".to_string()]))
            .unwrap();
        assert_eq!(
            ok.get("Authorization").map(String::as_str),
            Some("Bearer x")
        );
        assert!(parse_consume_webhook_headers(&None).unwrap().is_empty());
        // Malformed entry: fails, and never echoes the entry (bare secret).
        let err = parse_consume_webhook_headers(&Some(vec!["bare-secret".to_string()]))
            .unwrap_err()
            .to_string();
        assert!(!err.contains("bare-secret"), "{err}");
        // Exact and case-variant duplicates both fail.
        for dup in [
            vec!["Authorization=a".to_string(), "Authorization=b".to_string()],
            vec!["Authorization=a".to_string(), "authorization=b".to_string()],
        ] {
            assert!(parse_consume_webhook_headers(&Some(dup)).is_err());
        }
    }

    fn fanout_kinds() -> Vec<ConsumeSinkKind> {
        vec![
            ConsumeSinkKind::Stdout,
            ConsumeSinkKind::Elasticsearch {
                url: "http://localhost:9200".to_string(),
                index: "pgx".to_string(),
                id_field: None,
            },
        ]
    }

    #[test]
    fn fanout_without_stable_key_warns() {
        assert!(fanout_lacks_stable_keys(&fanout_kinds(), false, None));
    }

    #[test]
    fn single_sink_never_warns() {
        let kinds = vec![ConsumeSinkKind::Stdout];
        assert!(!fanout_lacks_stable_keys(&kinds, false, None));
    }

    #[test]
    fn idempotent_or_id_field_suppress_fanout_warning() {
        assert!(!fanout_lacks_stable_keys(&fanout_kinds(), true, None));
        assert!(!fanout_lacks_stable_keys(
            &fanout_kinds(),
            false,
            Some("mat_no")
        ));
    }
}

#[cfg(test)]
mod embed_config_tests {
    use super::effective_config_tests::{cfg, cli};
    use super::*;
    use crate::embed::EmbedApi;
    use crate::utils::config::EmbedConfig;

    #[test]
    fn not_configured_is_none() {
        assert!(EffectiveEmbedConfig::resolve(&cli(), None)
            .unwrap()
            .is_none());
    }

    #[test]
    fn url_and_model_from_cli() {
        let mut c = cli();
        c.embed_url = Some("http://localhost:11434".to_string());
        c.embed_model = Some("bge-m3".to_string());
        let e = EffectiveEmbedConfig::resolve(&c, None)
            .unwrap()
            .expect("active");
        assert_eq!(e.url, "http://localhost:11434");
        assert_eq!(e.model, "bge-m3");
        assert_eq!(e.api, EmbedApi::Ollama);
        assert_eq!(e.template, "{{content}}");
        assert_eq!(e.output_field, "embedding");
        assert_eq!(e.dim, None);
    }

    #[test]
    fn config_fills_when_cli_absent() {
        let mut cfg = cfg();
        cfg.embed = Some(EmbedConfig {
            url: Some("http://ollama:11434".to_string()),
            api: Some("openai".to_string()),
            model: Some("text-embedding-3-small".to_string()),
            field: Some("title".to_string()),
            output_field: Some("vec".to_string()),
            dim: Some(1536),
            ..EmbedConfig::default()
        });
        let e = EffectiveEmbedConfig::resolve(&cli(), Some(&cfg))
            .unwrap()
            .expect("active");
        assert_eq!(e.url, "http://ollama:11434");
        assert_eq!(e.api, EmbedApi::Openai);
        assert_eq!(e.template, "{{title}}");
        assert_eq!(e.output_field, "vec");
        assert_eq!(e.dim, Some(1536));
    }

    #[test]
    fn cli_wins_over_config() {
        let mut c = cli();
        c.embed_url = Some("http://cli:11434".to_string());
        c.embed_model = Some("cli-model".to_string());
        c.embed_api = Some("openai".to_string());
        c.embed_dim = Some(512);
        let mut cfg = cfg();
        cfg.embed = Some(EmbedConfig {
            url: Some("http://cfg:11434".to_string()),
            api: Some("ollama".to_string()),
            model: Some("cfg-model".to_string()),
            dim: Some(1024),
            ..EmbedConfig::default()
        });
        let e = EffectiveEmbedConfig::resolve(&c, Some(&cfg))
            .unwrap()
            .expect("active");
        assert_eq!(e.url, "http://cli:11434");
        assert_eq!(e.model, "cli-model");
        assert_eq!(e.api, EmbedApi::Openai);
        assert_eq!(e.dim, Some(512));
    }

    #[test]
    fn unsatisfiable_embed_dim_fails_fast() {
        for dim in [0, MAX_EMBEDDING_DIM + 1] {
            let mut c = cli();
            c.embed_url = Some("http://localhost:11434".to_string());
            c.embed_model = Some("bge-m3".to_string());
            c.embed_dim = Some(dim);
            let err = EffectiveEmbedConfig::resolve(&c, None)
                .err()
                .expect("unsatisfiable dim must error");
            assert!(err.to_string().contains("embed-dim"), "{err}");
        }
        // Config-supplied dim is validated the same way.
        let mut cfg = cfg();
        cfg.embed = Some(EmbedConfig {
            url: Some("http://ollama:11434".to_string()),
            model: Some("bge-m3".to_string()),
            dim: Some(0),
            ..EmbedConfig::default()
        });
        assert!(EffectiveEmbedConfig::resolve(&cli(), Some(&cfg)).is_err());
    }

    #[test]
    fn url_without_model_fails_fast() {
        let mut c = cli();
        c.embed_url = Some("http://localhost:11434".to_string());
        assert!(EffectiveEmbedConfig::resolve(&c, None).is_err());
    }

    #[test]
    fn embed_section_without_url_fails_fast() {
        let mut cfg = cfg();
        cfg.embed = Some(EmbedConfig {
            model: Some("bge-m3".to_string()),
            ..EmbedConfig::default()
        });
        assert!(EffectiveEmbedConfig::resolve(&cli(), Some(&cfg)).is_err());
    }

    #[test]
    fn empty_embed_values_fail_fast_instead_of_embedding_nothing() {
        // Empty template/field would embed the same empty text for
        // every document; empty output field writes under "".
        for mutate in [
            (|c: &mut ConsumeArgs| c.embed_template = Some(String::new())) as fn(&mut ConsumeArgs),
            |c: &mut ConsumeArgs| c.embed_field = Some(String::new()),
            |c: &mut ConsumeArgs| c.embed_output_field = Some(" ".to_string()),
            |c: &mut ConsumeArgs| c.embed_model = Some(String::new()),
            |c: &mut ConsumeArgs| c.embed_url = Some(String::new()),
        ] {
            let mut c = cli();
            c.embed_url = Some("http://localhost:11434".to_string());
            c.embed_model = Some("bge-m3".to_string());
            mutate(&mut c);
            let err = EffectiveEmbedConfig::resolve(&c, None)
                .err()
                .expect("empty embed value must error");
            assert!(err.to_string().contains("must not be empty"), "{err}");
        }
    }

    #[test]
    fn invalid_api_fails_fast() {
        let mut c = cli();
        c.embed_url = Some("http://localhost:11434".to_string());
        c.embed_model = Some("bge-m3".to_string());
        c.embed_api = Some("azure".to_string());
        assert!(EffectiveEmbedConfig::resolve(&c, None).is_err());
    }
}

#[cfg(all(test, feature = "embed"))]
mod embedding_sink_tests {
    use super::*;
    use serde_json::json;
    use std::sync::Mutex;

    struct FakeEmbed {
        out: Vec<f32>,
        recorded: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl Embed for FakeEmbed {
        async fn embed(&self, text: &str) -> Result<Vec<f32>> {
            self.recorded.lock().unwrap().push(text.to_string());
            Ok(self.out.clone())
        }
    }

    struct RecordingSink {
        docs: Mutex<Vec<Value>>,
    }

    #[async_trait]
    impl ConsumeSink for RecordingSink {
        fn name(&self) -> &str {
            "recording"
        }

        async fn send(&self, doc: &Value, _msg_id: Option<&str>) -> Result<()> {
            self.docs.lock().unwrap().push(doc.clone());
            Ok(())
        }
    }

    #[tokio::test]
    async fn attaches_vector_under_output_field() {
        let embedder = Arc::new(FakeEmbed {
            out: vec![0.1, 0.2],
            recorded: Mutex::new(Vec::new()),
        });
        let inner = Arc::new(RecordingSink {
            docs: Mutex::new(Vec::new()),
        });
        let decorator = EmbeddingSink {
            inner: inner.clone(),
            embedder: embedder.clone(),
            template: "{{content}}".to_string(),
            output_field: "embedding".to_string(),
            dim: None,
        };

        let doc = json!({ "content": "premium cotton" });
        decorator.send(&doc, Some("m1")).await.unwrap();

        let received = &inner.docs.lock().unwrap()[0];
        // serde_json renders f32 through f64, so compare with the same
        // representation rather than decimal f64 literals.
        assert_eq!(received["embedding"], json!([0.1f32, 0.2f32]));
        assert_eq!(received["content"], "premium cotton");
        // The original document is not mutated by the decorator.
        assert!(doc.get("embedding").is_none());
    }

    #[tokio::test]
    async fn template_selects_the_embedded_text() {
        let embedder = Arc::new(FakeEmbed {
            out: vec![1.0],
            recorded: Mutex::new(Vec::new()),
        });
        let inner = Arc::new(RecordingSink {
            docs: Mutex::new(Vec::new()),
        });
        let decorator = EmbeddingSink {
            inner: inner.clone(),
            embedder: embedder.clone(),
            template: "{{content}}\n-- {{source}} --".to_string(),
            output_field: "embedding".to_string(),
            dim: None,
        };

        let doc = json!({ "content": "hello", "source": "catalog" });
        decorator.send(&doc, Some("m1")).await.unwrap();

        let recorded = embedder.recorded.lock().unwrap();
        assert_eq!(*recorded, vec!["hello\n-- catalog --"]);
    }

    #[tokio::test]
    async fn dimension_mismatch_fails_the_sink_stage() {
        let embedder = Arc::new(FakeEmbed {
            out: vec![0.1, 0.2],
            recorded: Mutex::new(Vec::new()),
        });
        let inner = Arc::new(RecordingSink {
            docs: Mutex::new(Vec::new()),
        });
        let decorator = EmbeddingSink {
            inner: inner.clone(),
            embedder,
            template: "{{content}}".to_string(),
            output_field: "embedding".to_string(),
            dim: Some(3),
        };

        let doc = json!({ "content": "hello" });
        assert!(decorator.send(&doc, Some("m1")).await.is_err());
        // The inner sink must not be reached on a dim mismatch.
        assert!(inner.docs.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn dimension_match_passes() {
        let embedder = Arc::new(FakeEmbed {
            out: vec![0.1, 0.2, 0.3],
            recorded: Mutex::new(Vec::new()),
        });
        let inner = Arc::new(RecordingSink {
            docs: Mutex::new(Vec::new()),
        });
        let decorator = EmbeddingSink {
            inner: inner.clone(),
            embedder,
            template: "{{content}}".to_string(),
            output_field: "embedding".to_string(),
            dim: Some(3),
        };

        decorator
            .send(&json!({ "content": "hello" }), Some("m1"))
            .await
            .unwrap();
        assert_eq!(inner.docs.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn empty_rendered_text_fails_fast() {
        let embedder = Arc::new(FakeEmbed {
            out: vec![0.1],
            recorded: Mutex::new(Vec::new()),
        });
        let inner = Arc::new(RecordingSink {
            docs: Mutex::new(Vec::new()),
        });
        let decorator = EmbeddingSink {
            inner: inner.clone(),
            embedder,
            template: "{{content}}".to_string(),
            output_field: "embedding".to_string(),
            dim: None,
        };

        let doc = json!({ "name": "no content field" });
        let err = decorator.send(&doc, Some("m1")).await.unwrap_err();
        assert!(err.to_string().contains("empty text"), "{err}");
        assert!(err.to_string().contains("{{content}}"), "{err}");
        assert!(inner.docs.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn whitespace_only_text_fails_fast() {
        let embedder = Arc::new(FakeEmbed {
            out: vec![0.1],
            recorded: Mutex::new(Vec::new()),
        });
        let inner = Arc::new(RecordingSink {
            docs: Mutex::new(Vec::new()),
        });
        let decorator = EmbeddingSink {
            inner: inner.clone(),
            embedder,
            template: "{{content}}".to_string(),
            output_field: "embedding".to_string(),
            dim: None,
        };

        let doc = json!({ "content": "  \n\t " });
        assert!(decorator.send(&doc, Some("m1")).await.is_err());
        assert!(inner.docs.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn fanout_delivers_to_every_sink() {
        let a = Arc::new(RecordingSink {
            docs: Mutex::new(Vec::new()),
        });
        let b = Arc::new(RecordingSink {
            docs: Mutex::new(Vec::new()),
        });
        let fanout = FanoutConsumeSink {
            sinks: vec![a.clone(), b.clone()],
        };
        fanout.send(&json!({ "x": 1 }), None).await.unwrap();
        assert_eq!(a.docs.lock().unwrap().len(), 1);
        assert_eq!(b.docs.lock().unwrap().len(), 1);
    }
}

#[cfg(test)]
mod postgres_vector_sink_tests {
    use super::PostgresVectorConsumeSink;
    use serde_json::json;

    #[test]
    fn doc_id_explicit_field_wins() {
        let doc = json!({ "id": "doc-1", "content": "x" });
        assert_eq!(
            PostgresVectorConsumeSink::doc_id(Some("id"), &doc, Some("m1")),
            Some("doc-1".to_string())
        );
    }

    #[test]
    fn doc_id_falls_back_to_msg_id() {
        let doc = json!({ "content": "x" });
        assert_eq!(
            PostgresVectorConsumeSink::doc_id(Some("id"), &doc, Some("m1")),
            Some("m1".to_string())
        );
        assert_eq!(
            PostgresVectorConsumeSink::doc_id(None, &doc, Some("m1")),
            Some("m1".to_string())
        );
    }

    #[test]
    fn doc_id_none_without_key() {
        let doc = json!({ "content": "x" });
        assert_eq!(PostgresVectorConsumeSink::doc_id(None, &doc, None), None);
    }

    #[test]
    fn vector_literal_rendering() {
        assert_eq!(
            PostgresVectorConsumeSink::vector_literal(&[0.1, 0.2, 1.0]),
            "[0.1,0.2,1]"
        );
    }

    #[test]
    fn upsert_sql_binds_vector_as_text_param() {
        // The vector must be bound as `$2::text::vector`; declaring the param
        // as `vector` makes tokio-postgres reject the String binding with a
        // client-side serialization error.
        let sql = PostgresVectorConsumeSink::upsert_sql("chunk_embeddings");
        assert!(sql.contains("VALUES ($1, $2::text::vector)"));
        assert!(sql.contains("ON CONFLICT (id) DO UPDATE"));
    }

    #[test]
    fn upsert_sql_quotes_unsafe_table_names() {
        let sql = PostgresVectorConsumeSink::upsert_sql("my-tables");
        assert!(
            sql.starts_with("INSERT INTO \"my-tables\" (id, embedding)"),
            "{sql}"
        );

        let plain = PostgresVectorConsumeSink::upsert_sql("embeddings");
        assert!(
            plain.starts_with("INSERT INTO embeddings (id, embedding)"),
            "{plain}"
        );
    }

    #[test]
    fn upsert_sql_neutralizes_identifier_injection() {
        // The whole malicious suffix lands inside a single quoted identifier,
        // so nothing can break out into a second statement.
        let sql =
            PostgresVectorConsumeSink::upsert_sql("chunk_embeddings\"; DROP TABLE documents;--");
        assert!(
            sql.contains("\"chunk_embeddings\"\"; DROP TABLE documents;--\""),
            "{sql}"
        );
    }
}

#[cfg(test)]
mod graphql_mutate_sink_tests {
    use super::{
        mutate_bounded, mutate_is_connection_error, GraphqlMutateConsumeSink, MutateTarget,
        SqlParam,
    };
    use crate::consumer::r#trait::ConsumeSink;
    use crate::utils::config::MutationConfig;
    use serde_json::{json, Value};
    use std::collections::HashMap;
    use std::sync::Arc;

    fn mutations() -> HashMap<String, MutationConfig> {
        let mut m = HashMap::new();
        m.insert(
            "upsert_material".to_string(),
            MutationConfig {
                target_url: None,
                sql: Some("INSERT INTO t VALUES ($1, $2)".to_string()),
                statements: None,
                params: vec!["mat_no".to_string(), "name".to_string()],
            },
        );
        m.insert(
            "pinned_target".to_string(),
            MutationConfig {
                target_url: Some("postgres://dbb".to_string()),
                sql: Some("SELECT 1".to_string()),
                statements: None,
                params: vec![],
            },
        );
        m.insert(
            "sync_full".to_string(),
            MutationConfig {
                target_url: None,
                sql: None,
                statements: Some(vec![
                    "INSERT INTO t VALUES ($1, $2)".to_string(),
                    "DELETE FROM s WHERE mat_no = $1".to_string(),
                ]),
                params: vec!["mat_no".to_string(), "name".to_string()],
            },
        );
        m
    }

    fn bind(doc: Value, fields: &[&str]) -> anyhow::Result<Vec<SqlParam>> {
        let owned: Vec<String> = fields.iter().map(|f| f.to_string()).collect();
        GraphqlMutateConsumeSink::bind_params(&doc, &owned, "upsert_material")
    }

    #[test]
    fn bind_params_preserves_positional_order() {
        let doc = json!({ "name": "steel", "mat_no": "M001" });
        let params = bind(doc, &["mat_no", "name"]).unwrap();
        assert!(matches!(&params[0], SqlParam::Text(s) if s == "M001"));
        assert!(matches!(&params[1], SqlParam::Text(s) if s == "steel"));
    }

    #[test]
    fn bind_params_missing_field_names_mutation_and_field() {
        let err = bind(json!({ "mat_no": "M001" }), &["mat_no", "description"])
            .unwrap_err()
            .to_string();
        assert!(
            err.contains(
                "mutation 'upsert_material' missing field 'description' in composed document"
            ),
            "{err}"
        );
    }

    #[test]
    fn bind_params_rejects_non_object_document() {
        assert!(bind(Value::Array(vec![]), &["a"]).is_err());
    }

    #[test]
    fn bind_params_maps_scalar_types() {
        let params = bind(
            json!({ "s": "x", "i": 7, "f": 0.5, "b": true, "n": null }),
            &["s", "i", "f", "b", "n"],
        )
        .unwrap();
        assert!(matches!(params[0], SqlParam::Text(ref s) if s == "x"));
        assert!(matches!(params[1], SqlParam::Int(7)));
        assert!(matches!(params[2], SqlParam::Real(f) if f == 0.5));
        assert!(matches!(params[3], SqlParam::Bool(true)));
        assert!(matches!(params[4], SqlParam::Null));
    }

    #[test]
    fn bind_params_serializes_nested_values_as_json_text() {
        let params = bind(
            json!({ "sizes": ["S", "M"], "meta": { "color": "red" } }),
            &["sizes", "meta"],
        )
        .unwrap();
        assert!(
            matches!(&params[0], SqlParam::Text(t) if t == r#"["S","M"]"#),
            "{:?}",
            params[0]
        );
        assert!(
            matches!(&params[1], SqlParam::Text(t) if t == r#"{"color":"red"}"#),
            "{:?}",
            params[1]
        );
    }

    #[test]
    fn resolve_requires_a_name() {
        let err = GraphqlMutateConsumeSink::resolve(None, &mutations())
            .unwrap_err()
            .to_string();
        assert!(err.contains("--mutation"), "{err}");
    }

    #[test]
    fn resolve_unknown_name_points_at_config_table() {
        let err = GraphqlMutateConsumeSink::resolve(Some("nope"), &mutations())
            .unwrap_err()
            .to_string();
        assert!(err.contains("[mutations.nope]"), "{err}");
    }

    #[test]
    fn resolve_returns_known_mutation() {
        let m = mutations();
        let (name, mcfg) = GraphqlMutateConsumeSink::resolve(Some("upsert_material"), &m).unwrap();
        assert_eq!(name, "upsert_material");
        assert_eq!(mcfg.params.len(), 2);
    }

    #[test]
    fn target_url_prefers_the_mutations_own() {
        let mcfg = &mutations()["pinned_target"];
        let url = GraphqlMutateConsumeSink::target_url(mcfg, Some("postgres://override")).unwrap();
        assert_eq!(url, "postgres://dbb");
    }

    #[test]
    fn target_url_falls_back_to_override() {
        let mcfg = &mutations()["upsert_material"];
        let url = GraphqlMutateConsumeSink::target_url(mcfg, Some("postgres://flag")).unwrap();
        assert_eq!(url, "postgres://flag");
    }

    #[test]
    fn target_url_without_any_fails_fast() {
        let mcfg = &mutations()["upsert_material"];
        assert!(GraphqlMutateConsumeSink::target_url(mcfg, None).is_err());
    }

    #[test]
    fn resolve_rejects_invalid_mutation_config() {
        let mut m = mutations();
        // sql XOR statements: both set is invalid.
        m.insert(
            "both".to_string(),
            MutationConfig {
                target_url: None,
                sql: Some("SELECT 1".to_string()),
                statements: Some(vec!["SELECT 2".to_string()]),
                params: vec![],
            },
        );
        let err = GraphqlMutateConsumeSink::resolve(Some("both"), &m)
            .unwrap_err()
            .to_string();
        // The outer context wraps validate()'s message; match either.
        assert!(
            err.contains("either 'sql' or 'statements'") || err.contains("config is invalid"),
            "{err}"
        );
    }

    #[test]
    fn max_param_finds_highest_reference() {
        assert_eq!(GraphqlMutateConsumeSink::max_param("SELECT 1"), 0);
        assert_eq!(
            GraphqlMutateConsumeSink::max_param("DELETE WHERE a = $1"),
            1
        );
        assert_eq!(
            GraphqlMutateConsumeSink::max_param("INSERT VALUES ($2, $10, $3)"),
            10
        );
    }

    #[test]
    fn max_param_ignores_string_literals() {
        // The '$9' inside the literal must not inflate the count; the '' escape
        // keeps the literal open through it.
        let sql = "INSERT VALUES ($1, 'cost $9', 'it''s $7') RETURNING $3";
        assert_eq!(GraphqlMutateConsumeSink::max_param(sql), 3);
    }

    #[test]
    fn max_param_zero_pads_are_real_references() {
        // '$01' parses as parameter 1, not as noise.
        assert_eq!(GraphqlMutateConsumeSink::max_param("VALUES ($01)"), 1);
    }

    #[tokio::test]
    async fn mutate_deadline_fires_and_classifies_as_connection_error() {
        // A blackholed target never answers; the deadline must fire and
        // classify as a connection error so send() reconnects instead
        // of wedging consume on this message forever.
        let err = mutate_bounded(
            std::time::Duration::from_millis(50),
            "mutation statement",
            async {
                tokio::time::sleep(std::time::Duration::from_secs(60)).await;
                Ok::<(), anyhow::Error>(())
            },
        )
        .await
        .unwrap_err();
        assert!(mutate_is_connection_error(&err), "{err:#}");
        assert!(format!("{err:#}").contains("blackholed"), "{err:#}");
        // A plain SQL-side failure must not trigger reconnect-and-retry.
        assert!(!mutate_is_connection_error(&anyhow::anyhow!(
            "duplicate key value violates unique constraint"
        )));
    }

    /// Real-target proof that a dead mutation connection (restart /
    /// terminated backend) no longer fails every later message for
    /// the life of the process: the next send reconnects, the
    /// prepared-statement cache from the dead client is invalidated,
    /// and the row lands. Run when PGX_TEST_TARGET_URL is set.
    #[tokio::test]
    async fn mutate_sink_reconnects_after_backend_termination() {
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
                "DROP TABLE IF EXISTS public.pgx_mutate_reconnect_test; \
                 CREATE TABLE public.pgx_mutate_reconnect_test \
                 (id bigint PRIMARY KEY, status text)",
            )
            .await
            .unwrap();

        let client = crate::utils::db::connect(&url, false).await.unwrap();
        let sink = GraphqlMutateConsumeSink {
            target: Arc::new(tokio::sync::Mutex::new(MutateTarget {
                url: url.clone(),
                use_tls: false,
                client,
                cache: HashMap::new(),
            })),
            mutation: "reconnect_test".to_string(),
            params: vec!["id".to_string(), "status".to_string()],
            statements: vec!["INSERT INTO public.pgx_mutate_reconnect_test (id, status) \
                 VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET status = EXCLUDED.status"
                .to_string()],
            deadline: super::MUTATE_DEADLINE,
        };
        sink.send(&json!({"id": 1, "status": "new"}), None)
            .await
            .unwrap();

        // Kill the sink's backend (target restart shape). The cached
        // prepared statement now belongs to a dead client; the next
        // send must reconnect, re-prepare, and land.
        let pid: i32 = sink
            .target
            .lock()
            .await
            .client
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .unwrap()
            .get(0);
        admin
            .query_one("SELECT pg_terminate_backend($1)", &[&pid])
            .await
            .unwrap();
        sink.send(&json!({"id": 2, "status": "new"}), None)
            .await
            .expect("send after backend termination must reconnect and land");

        let count: i64 = admin
            .query_one("SELECT count(*) FROM public.pgx_mutate_reconnect_test", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(count, 2, "both rows landed across the reconnect");
        admin
            .batch_execute("DROP TABLE public.pgx_mutate_reconnect_test")
            .await
            .unwrap();
    }
}
