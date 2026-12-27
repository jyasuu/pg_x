use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::PathBuf;

/// Top-level config file: ~/.pgx/config.toml
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Config {
    /// The name of the default connection profile
    pub default: Option<String>,

    /// Named connection profiles
    #[serde(default)]
    pub connections: HashMap<String, Connection>,

    /// Resolver mappings for GraphQL composition
    #[serde(default)]
    pub resolvers: HashMap<String, ResolverConfig>,

    /// Named SQL mutations applied to a second Postgres database by the
    /// `consume` `graphql-mutate` sink.
    #[serde(default)]
    pub mutations: HashMap<String, MutationConfig>,

    /// Dead-letter queue settings shared by `listen` / `consume` /
    /// `replicate` (CLI `--dlq-*` flags win over this section).
    #[serde(default)]
    pub dlq: Option<DlqConfig>,
}

/// `[dlq]` config section: dead-letter queue for sink deliveries that fail
/// after retries. Enabled by default; the file (default
/// `~/.pgx/dlq.jsonl`, mode 0600) is created on the first failed event.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DlqConfig {
    /// Set to `false` to disable dead-lettering entirely.
    pub enabled: Option<bool>,
    /// DLQ JSONL file path (`~/` is expanded).
    pub path: Option<String>,
    /// Retries after the first sink-delivery attempt (default 3).
    pub max_retries: Option<u32>,
    /// Base sink-retry delay in milliseconds (default 500).
    pub retry_base_ms: Option<u64>,
    /// Cap for the sink-retry delay in milliseconds (default 30000).
    pub retry_max_ms: Option<u64>,
}

/// Behavior when the notification channel is full.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChannelFullBehavior {
    /// Block the drainer until the downstream consumes a notification.
    Block,
    /// Drop the oldest notification in the channel (current default).
    #[default]
    DropOldest,
    /// Grow the channel capacity to a large bounded buffer (100,000).
    Grow,
}

impl std::fmt::Display for ChannelFullBehavior {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Block => write!(f, "block"),
            Self::DropOldest => write!(f, "drop_oldest"),
            Self::Grow => write!(f, "grow"),
        }
    }
}

impl std::str::FromStr for ChannelFullBehavior {
    type Err = String;
    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "block" => Ok(Self::Block),
            "drop_oldest" => Ok(Self::DropOldest),
            "grow" => Ok(Self::Grow),
            other => Err(format!(
                "unknown channel_full_behavior '{other}'; expected block|drop_oldest|grow"
            )),
        }
    }
}

/// Configuration for a single resolver — maps a GraphQL field to SQL.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResolverConfig {
    /// The SQL query string (or path to a .sql file)
    pub sql: String,
    /// Which variable/column to bind as $1
    pub param: Option<String>,
    /// Column name used for DataLoader batching (ANY($1))
    pub batch_by: Option<String>,
    /// Optional named connection override (e.g. read replica)
    pub connection: Option<String>,
}

/// Configuration for a single mutation — SQL applied to a second Postgres
/// database ("DB B") by the `consume` `graphql-mutate` sink. Fields of the
/// composed document are bound to the statement's positional parameters.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MutationConfig {
    /// Target database URL; falls back to `--mutate-target-url`.
    pub target_url: Option<String>,
    /// Single SQL statement (INSERT/UPDATE) with positional $1…$n parameters,
    /// executed in autocommit. Exactly one of `sql` / `statements`.
    #[serde(default)]
    pub sql: Option<String>,
    /// Ordered statement list executed in ONE transaction (all-or-nothing).
    /// Each statement sees the same $1…$n parameters. Exactly one of
    /// `sql` / `statements`.
    #[serde(default)]
    pub statements: Option<Vec<String>>,
    /// Document fields bound to the parameters, in order ($1, $2, …).
    #[serde(default)]
    pub params: Vec<String>,
}

impl MutationConfig {
    /// The statements to execute, regardless of which config form was used.
    pub fn statement_list(&self) -> &[String] {
        match &self.statements {
            Some(stmts) => stmts,
            None => match &self.sql {
                Some(sql) => std::slice::from_ref(sql),
                None => &[],
            },
        }
    }

    /// Exactly one of `sql` / `statements` must be set.
    pub fn validate(&self) -> Result<()> {
        match (&self.sql, &self.statements) {
            (Some(_), Some(_)) => {
                anyhow::bail!("mutation config must set either 'sql' or 'statements', not both")
            }
            (None, None) => {
                anyhow::bail!("mutation config needs 'sql' or 'statements'")
            }
            _ => Ok(()),
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Connection {
    pub url: String,
    pub description: Option<String>,

    /// Defaults for the `listen` sub-command when using this connection.
    #[serde(default)]
    pub listen: Option<ListenSinkConfig>,

    /// Defaults for the `replicate` sub-command when using this connection.
    #[serde(default)]
    pub replicate: Option<ReplicateSinkConfig>,

    /// Defaults for the `consume` sub-command when using this connection.
    #[serde(default)]
    pub consume: Option<ConsumeConfig>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ListenSinkConfig {
    /// NOTIFY channels to subscribe to.
    #[serde(default)]
    pub channels: Vec<String>,

    /// Maximum reconnect attempts (0 = infinite).
    pub max_reconnect_attempts: Option<u32>,

    /// Base reconnect delay in milliseconds.
    pub reconnect_base_ms: Option<u64>,

    /// Maximum reconnect delay cap in milliseconds.
    pub reconnect_max_ms: Option<u64>,

    /// Behavior when the internal notification channel is full.
    /// Options: "block", "drop_oldest" (default), "grow".
    pub channel_full_behavior: Option<ChannelFullBehavior>,

    /// Downstream sink kind and its options.
    pub sink: Option<DownstreamSinkKind>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ReplicateSinkConfig {
    /// Replication slot name.
    pub slot: Option<String>,

    /// Publication name(s).
    #[serde(default)]
    pub publications: Vec<String>,

    /// Table filter(s).
    #[serde(default)]
    pub tables: Vec<String>,

    /// Operation filter(s).
    #[serde(default)]
    pub ops: Vec<String>,

    /// Row-level WHERE filters.
    #[serde(default)]
    pub filters: Vec<String>,

    /// Column drop rules.
    #[serde(default)]
    pub drop_cols: Vec<String>,

    /// Column rename rules.
    #[serde(default)]
    pub rename: Vec<String>,

    /// Column anonymization rules (see --mask-cols).
    #[serde(default)]
    pub mask_cols: Vec<String>,

    /// Use a temporary slot.
    pub temporary: Option<bool>,

    /// Emit BEGIN/COMMIT events.
    pub emit_txn_boundaries: Option<bool>,

    /// Emit RELATION events.
    pub emit_schema: Option<bool>,

    /// Consistent initial snapshot copy before streaming (first sync only;
    /// the slot must not already exist). Default: false.
    #[serde(default)]
    pub snapshot: Option<bool>,

    /// Partial backfill specs (see --backfill):
    /// "[schema.]table[:WHERE-expression]" per entry.
    #[serde(default)]
    pub backfill: Vec<String>,

    /// Resumable backfill cursor file path (see --backfill-state).
    #[serde(default)]
    pub backfill_state: Option<String>,

    /// Slot health poll interval in seconds (0 disables). Default: 60.
    #[serde(default)]
    pub slot_health_interval_secs: Option<u64>,

    /// Alert when the slot retains more than this many bytes of WAL.
    /// No default ceiling.
    #[serde(default)]
    pub max_retained_wal_bytes: Option<u64>,

    /// Drop the slot when retained WAL exceeds the ceiling and the slot is
    /// inactive. Default: false (alert only).
    #[serde(default)]
    pub slot_auto_drop: Option<bool>,

    /// Prometheus metrics / health endpoint bind address for replicate
    /// (e.g. "127.0.0.1:9464"). Unset = no endpoint.
    #[serde(default)]
    pub metrics_addr: Option<String>,

    /// Maximum reconnect attempts (0 = infinite). Default: 10.
    pub max_reconnect_attempts: Option<u32>,

    /// Base reconnect delay in milliseconds. Default: 1000.
    pub reconnect_base_ms: Option<u64>,

    /// Maximum reconnect delay cap in milliseconds. Default: 60000.
    pub reconnect_max_ms: Option<u64>,

    /// Capacity (events) of the bounded channel between the WAL worker
    /// and the delivery loop; full = worker blocks (backpressure to
    /// PostgreSQL, never a drop). Default: 8192. Must be at least 1.
    #[serde(default)]
    pub buffer_events: Option<usize>,

    /// Primary downstream sink kind and its options.
    pub sink: Option<DownstreamSinkKind>,

    /// Additional downstream sinks for fan-out (repeatable).
    #[serde(default)]
    pub additional_sinks: Vec<DownstreamSinkKind>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DownstreamSinkKind {
    /// Print events as JSON to stdout.
    Stdout {
        /// Pretty-print JSON output.
        pretty: Option<bool>,
    },
    /// Forward events to a shell command.
    Shell {
        /// Shell command to execute.
        command: String,
        /// Extra environment variables.
        envs: Option<Vec<String>>,
        /// Forward mode (simple or contract).
        mode: Option<String>,
    },
    /// Forward events via HTTP webhook.
    Webhook {
        /// Webhook URL.
        url: String,
        /// HTTP headers (key=value).
        headers: Option<Vec<String>>,
        /// Forward mode (simple or contract).
        mode: Option<String>,
    },
    /// Forward events to RabbitMQ.
    Rabbitmq {
        /// AMQP URL.
        amqp_url: Option<String>,
        /// Exchange name.
        exchange: Option<String>,
        /// Routing key.
        routing_key: Option<String>,
        /// Forward mode (simple or contract).
        mode: Option<String>,
    },
    /// Forward events to Apache Kafka.
    Kafka {
        /// Kafka brokers.
        brokers: Option<String>,
        /// Topic name.
        topic: Option<String>,
        /// Forward mode (simple or contract).
        mode: Option<String>,
    },
    /// Forward events to NATS JetStream.
    Nats {
        /// NATS server URL.
        url: Option<String>,
        /// Publish subject.
        subject: Option<String>,
        /// JetStream stream the subject is captured by.
        stream: Option<String>,
        /// Create the stream if missing.
        create_stream: Option<bool>,
        /// Forward mode (simple or contract).
        mode: Option<String>,
    },
    /// Index documents into Elasticsearch.
    Elasticsearch {
        /// Elasticsearch URL (e.g. http://localhost:9200).
        url: String,
        /// Elasticsearch index name.
        index: String,
        /// Optional field to use as document _id.
        id_field: Option<String>,
        /// Schema directory override.
        schema_dir: Option<String>,
    },

    /// Apply WAL changes directly to another PostgreSQL database.
    Postgres {
        /// Target database URL.
        target_url: String,
        /// Optional schema/table remapping (src_schema.src_table=tgt_schema.tgt_table).
        schema_map: Option<Vec<String>>,
        /// Maximum statements per transaction batch.
        batch_size: Option<u32>,
        /// INSERT conflict behaviour: "do-nothing" (default, redelivery-safe)
        /// or "error" (plain INSERT, fail on unique conflict).
        on_conflict: Option<String>,
    },

    /// Write WAL events to Apache Parquet files.
    Parquet {
        /// Output directory for Parquet files.
        output_dir: Option<String>,
        /// Maximum rows per file before rotation.
        max_rows: Option<usize>,
        /// Flush interval in seconds.
        flush_interval: Option<u64>,
        /// Compression: snappy, zstd, or none.
        compression: Option<String>,
    },
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ConsumeConfig {
    /// Message source configuration.
    pub source: ConsumeSourceKind,
    /// Sink for the composed GraphQL document.
    pub sink: ConsumeSinkKind,
    /// Query mode: "contract" (from message event_type) or "simple" (fixed).
    pub query_mode: Option<String>,
    /// Query name (required in simple mode).
    pub query: Option<String>,
    /// Maximum resolver recursion depth.
    pub max_depth: Option<u32>,
    /// Schema directory override.
    pub schema_dir: Option<String>,
    /// Error mode: "lenient" or "strict".
    pub on_error: Option<String>,
    /// Dedupe redelivered messages and derive stable sink keys from the
    /// message id.
    #[serde(default)]
    pub idempotent: Option<bool>,
    /// How long (seconds) to remember seen message ids for dedupe.
    #[serde(default)]
    pub dedup_ttl: Option<u64>,
    /// Embedding-stage options; when present the sink is wrapped in the
    /// embedding decorator.
    #[serde(default)]
    pub embed: Option<EmbedConfig>,
    /// Additional sinks for fan-out alongside `sink`.
    #[serde(default)]
    pub additional_sinks: Vec<ConsumeSinkKind>,
    /// Default table name for `postgres-vector` sinks.
    #[serde(default)]
    pub vector_table: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ConsumeSourceKind {
    Rabbitmq {
        amqp_url: Option<String>,
        queue: Option<String>,
        exchange: Option<String>,
        routing_key: Option<String>,
        /// Per-consumer prefetch: max unacknowledged messages.
        /// Unset = bounded default (100); explicit 0 = no limit (opt-in).
        prefetch_count: Option<u16>,
    },
    Kafka {
        brokers: Option<String>,
        topic: Option<String>,
        group_id: Option<String>,
    },
    Nats {
        /// NATS server URL.
        url: Option<String>,
        /// JetStream stream name.
        stream: Option<String>,
        /// Subject filter within the stream (wildcards allowed).
        subject: Option<String>,
        /// Durable pull-consumer name; reuses the server-side cursor across
        /// restarts.
        consumer: Option<String>,
        /// Create the stream (and durable consumer) if missing.
        create_stream: Option<bool>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ConsumeSinkKind {
    /// Print the composed document as JSON to stdout.
    Stdout,
    /// Index the document into Elasticsearch.
    Elasticsearch {
        url: String,
        index: String,
        id_field: Option<String>,
    },
    /// POST the document as JSON to a webhook URL.
    Webhook {
        url: String,
        headers: Option<Vec<String>>,
    },
    /// Store the document in a key-value store (Redis / Memcached).
    Kv {
        /// KV store URL (redis://... or memcached://...).
        url: String,
        /// Field in the document to use as the cache key.
        key_field: Option<String>,
        /// Prefix to prepend to the cache key.
        key_prefix: Option<String>,
        /// TTL in seconds (0 = no expiry).
        ttl: Option<u64>,
    },
    /// Upsert the document's `embedding` field into a Postgres pgvector table.
    PostgresVector {
        /// Table name (default `chunk_embeddings`).
        table: Option<String>,
    },
    /// Execute a named mutation's SQL against a second Postgres database,
    /// binding composed-document fields to positional parameters.
    GraphqlMutate {
        /// Name of the `[mutations.<name>]` entry in ~/.pgx/config.toml
        /// (falls back to `--mutation`).
        mutation: Option<String>,
        /// Target database URL override (e.g. `--mutate-target-url`); used
        /// only when the mutation has no target_url of its own.
        target_url: Option<String>,
    },
}

/// Embedding-stage options for the `consume` command.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct EmbedConfig {
    /// Embedding API base URL (e.g. http://localhost:11434).
    pub url: Option<String>,
    /// Wire format: "ollama" or "openai" (default "ollama").
    pub api: Option<String>,
    /// Model name passed to the embedding API.
    pub model: Option<String>,
    /// Field whose value is embedded when no template is set (default "content").
    pub field: Option<String>,
    /// Template interpolating {{field}} / {{a.b}} from the document.
    pub template: Option<String>,
    /// Document field receiving the vector (default "embedding").
    pub output_field: Option<String>,
    /// Expected vector dimension; mismatches fail the sink stage.
    pub dim: Option<usize>,
}

/// Merge a CLI Option field from a config Option (CLI wins).
pub fn merge_opt<T: Clone>(field: &mut Option<T>, config: &Option<T>) {
    if field.is_none() {
        if let Some(val) = config {
            *field = Some(val.clone());
        }
    }
}

/// Merge a CLI bool field from a config Option<bool> (CLI wins).
/// Only sets the field to `true` if config says so and CLI hasn't set it.
pub fn merge_bool(field: &mut bool, config: Option<bool>) {
    if !*field {
        if let Some(true) = config {
            *field = true;
        }
    }
}

/// Merge a CLI Vec field from a config Vec (CLI wins).
pub fn merge_vec<T: Clone>(field: &mut Vec<T>, config: &[T]) {
    if field.is_empty() && !config.is_empty() {
        *field = config.to_vec();
    }
}

/// Key paths present in the raw TOML that the parsed [`Config`] does not
/// carry — i.e. keys serde silently dropped. Found by round-tripping:
/// serialize the parsed config back to TOML and diff table keys
/// recursively, so the check tracks the struct definitions automatically
/// instead of duplicating a hand-maintained key list that would drift.
/// Only key presence is compared, never values. An unknown subtree is
/// reported once at its root. Returns empty on any re-serialization
/// failure (no warning beats a false one).
fn unknown_keys(raw: &str, config: &Config) -> Vec<String> {
    let (Ok(raw_value), Ok(serialized)) = (raw.parse::<toml::Value>(), toml::to_string(config))
    else {
        return Vec::new();
    };
    let Ok(known_value) = serialized.parse::<toml::Value>() else {
        return Vec::new();
    };
    fn diff(raw: &toml::Value, known: &toml::Value, path: &str, out: &mut Vec<String>) {
        match (raw, known) {
            (toml::Value::Table(raw_table), toml::Value::Table(known_table)) => {
                for (key, value) in raw_table {
                    let child = if path.is_empty() {
                        key.clone()
                    } else {
                        format!("{path}.{key}")
                    };
                    match known_table.get(key) {
                        Some(known_value) => diff(value, known_value, &child, out),
                        None => out.push(child),
                    }
                }
            }
            (toml::Value::Array(raw_items), toml::Value::Array(known_items)) => {
                for (index, (value, known_value)) in raw_items.iter().zip(known_items).enumerate() {
                    diff(value, known_value, &format!("{path}[{index}]"), out);
                }
            }
            _ => {}
        }
    }
    let mut out = Vec::new();
    diff(&raw_value, &known_value, "", &mut out);
    out.sort();
    out
}

impl Config {
    pub fn path() -> Result<PathBuf> {
        let home = dirs::home_dir().context("Cannot determine home directory")?;
        Ok(home.join(".pgx").join("config.toml"))
    }

    pub fn load() -> Result<Self> {
        Self::load_from(&Self::path()?)
    }

    /// Load from an explicit path. A missing file is defaults; a file
    /// that exists but cannot be read or parsed is an error — callers
    /// must not turn that into "no profiles configured".
    pub fn load_from(path: &std::path::Path) -> Result<Self> {
        if !path.exists() {
            tracing::debug!(path = %path.display(), "No config file found, using defaults");
            return Ok(Config::default());
        }
        let raw = crate::utils::fs::read_text_capped(path, crate::utils::fs::OPERATOR_FILE_CAP)
            .with_context(|| format!("Cannot read config: {}", path.display()))?;
        let config: Config = toml::from_str(&raw).context("Invalid config TOML")?;
        // Unknown keys stay ignored (a config shared across versions must
        // not fail to load on the older binary), but silently ignoring
        // them makes a typo indistinguishable from a working setting:
        // warn once per process, naming each key path.
        static WARNED: std::sync::Once = std::sync::Once::new();
        WARNED.call_once(|| {
            for key in unknown_keys(&raw, &config) {
                tracing::warn!(
                    key = %key,
                    config = %path.display(),
                    "unknown config key ignored; check for a typo"
                );
            }
        });
        Ok(config)
    }

    /// Look up a named connection profile.
    pub fn get(&self, name: &str) -> Option<&Connection> {
        self.connections.get(name)
    }

    /// Save the config back to ~/.pgx/config.toml.
    /// Creates the parent directory if it doesn't exist.
    pub fn save(&self) -> Result<()> {
        let path = Self::path()?;
        self.save_to(&path)?;
        tracing::debug!(path = %path.display(), "Config saved");
        Ok(())
    }

    /// Write the config atomically with owner-only permissions.
    ///
    /// Profiles store connection URLs (with passwords) and sink
    /// credentials, so the file must not land world-readable under a
    /// permissive umask, and a crash mid-write must not truncate the
    /// only copy: write a sibling temp file at mode 0600, fsync, then
    /// rename over the target (same discipline as the DLQ rewrite).
    pub fn save_to(&self, path: &std::path::Path) -> Result<()> {
        use std::io::Write;
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() && !parent.exists() {
                std::fs::create_dir_all(parent).with_context(|| {
                    format!("Cannot create config directory: {}", parent.display())
                })?;
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    let _ =
                        std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
                }
            }
        }
        let raw = toml::to_string_pretty(self).context("Cannot serialize config")?;
        let tmp = path.with_extension(format!("toml.tmp.{}", std::process::id()));
        let write_tmp = || -> Result<()> {
            let mut opts = std::fs::OpenOptions::new();
            opts.create(true).write(true).truncate(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(0o600);
            }
            let mut file = opts
                .open(&tmp)
                .with_context(|| format!("Cannot create config temp file: {}", tmp.display()))?;
            // A leftover temp file from an earlier crash may carry a
            // wider mode; mode() only applies at creation.
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                file.set_permissions(std::fs::Permissions::from_mode(0o600))
                    .with_context(|| {
                        format!("Cannot restrict config temp file: {}", tmp.display())
                    })?;
            }
            file.write_all(raw.as_bytes())
                .with_context(|| format!("Cannot write config: {}", tmp.display()))?;
            file.sync_all()
                .with_context(|| format!("Cannot fsync config: {}", tmp.display()))?;
            Ok(())
        };
        if let Err(e) = write_tmp() {
            let _ = std::fs::remove_file(&tmp);
            return Err(e);
        }
        std::fs::rename(&tmp, path)
            .with_context(|| format!("Cannot replace config: {}", path.display()))?;
        // Fsyncing the temp file makes its contents durable, not the
        // rename: without a directory fsync, power loss can resurrect
        // the previous config (or lose the file) after save reported
        // success.
        crate::utils::fs::sync_parent_dir(path)
            .with_context(|| format!("Cannot fsync config directory: {}", path.display()))?;
        Ok(())
    }

    /// Look up a named connection URL.
    #[inline]
    pub fn connection(&self, name: &str) -> Option<String> {
        self.get(name).map(|c| c.url.clone())
    }

    /// Return the default connection name if configured.
    #[inline]
    pub fn default_name(&self) -> Option<&str> {
        self.default.as_deref()
    }

    /// Like [`resolve`] but uses an already-loaded config instead of loading
    /// from disk.  Used when the caller already has a `Config` handle.
    pub fn resolve_from(
        &self,
        url_flag: Option<String>,
        conn_flag: Option<String>,
    ) -> Result<(String, Option<String>)> {
        // An empty -U (or an empty DATABASE_URL, which feeds the same
        // flag) is an unset variable expansion, not a connection
        // string: it used to sail through to a confusing connect
        // error and block the profile/default fallback. An empty -c
        // likewise. And -U with -c silently dropped the profile
        // (including its sink defaults), so refuse the combination
        // instead of guessing which the operator meant.
        if url_flag.is_some() && conn_flag.is_some() {
            anyhow::bail!(
                "pass only one of -U/--url (or DATABASE_URL) and -c/--conn; \
                 giving both would silently ignore the named profile"
            );
        }
        if let Some(u) = url_flag {
            if u.trim().is_empty() {
                anyhow::bail!(
                    "-U/--url (or DATABASE_URL) is empty; unset it or give a connection URL"
                );
            }
            return Ok((u, None));
        }

        if let Some(name) = conn_flag {
            if name.trim().is_empty() {
                anyhow::bail!("-c/--conn is empty; name a profile from ~/.pgx/config.toml");
            }
            let url = self
                .connection(&name)
                .ok_or_else(|| anyhow::anyhow!("No connection named '{}' in config", name))?;
            if url.trim().is_empty() {
                anyhow::bail!("connection profile '{name}' has an empty url in config");
            }
            return Ok((url, Some(name)));
        }

        if let Some(name) = self.default_name() {
            // A dangling default (typo, or the profile was renamed in
            // the file by hand) must say so: falling through to the
            // generic "no URL" error sends the operator hunting for a
            // missing flag when the config itself is inconsistent.
            let url = self.connection(name).ok_or_else(|| {
                anyhow::anyhow!(
                    "Config default connection '{name}' does not exist in config; \
                     fix `default` or add that profile"
                )
            })?;
            if url.trim().is_empty() {
                anyhow::bail!("connection profile '{name}' has an empty url in config");
            }
            return Ok((url, Some(name.to_string())));
        }

        Err(anyhow::anyhow!(
            "No database URL supplied.\n\
             Use -U <url>, set DATABASE_URL, or add a default in ~/.pgx/config.toml"
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merge_opt_cli_wins() {
        let mut field: Option<String> = Some("cli".to_string());
        let config = Some("config".to_string());
        merge_opt(&mut field, &config);
        assert_eq!(field, Some("cli".to_string()));
    }

    #[test]
    fn merge_opt_config_fills() {
        let mut field: Option<String> = None;
        let config = Some("config".to_string());
        merge_opt(&mut field, &config);
        assert_eq!(field, Some("config".to_string()));
    }

    #[test]
    fn merge_opt_both_none() {
        let mut field: Option<String> = None;
        let config: Option<String> = None;
        merge_opt(&mut field, &config);
        assert_eq!(field, None);
    }

    #[test]
    fn merge_bool_false_with_config_true() {
        let mut field = false;
        merge_bool(&mut field, Some(true));
        assert!(field);
    }

    #[test]
    fn merge_bool_already_true() {
        let mut field = true;
        merge_bool(&mut field, Some(false));
        assert!(field);
    }

    #[test]
    fn merge_vec_empty_fills() {
        let mut field: Vec<String> = vec![];
        let config = vec!["a".to_string(), "b".to_string()];
        merge_vec(&mut field, &config);
        assert_eq!(field, vec!["a", "b"]);
    }

    #[test]
    fn merge_vec_cli_wins() {
        let mut field = vec!["cli".to_string()];
        let config = vec!["config".to_string()];
        merge_vec(&mut field, &config);
        assert_eq!(field, vec!["cli"]);
    }

    #[test]
    fn config_default_is_empty() {
        let cfg = Config::default();
        assert!(cfg.connections.is_empty());
        assert!(cfg.default.is_none());
    }

    #[test]
    fn load_from_missing_file_is_defaults_but_corrupt_file_errors() {
        let dir = std::env::temp_dir().join(format!("pgx-cfg-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let missing = dir.join("nope.toml");
        assert!(Config::load_from(&missing).unwrap().connections.is_empty());
        let corrupt = dir.join("config.toml");
        std::fs::write(&corrupt, "this is [not toml").unwrap();
        let err = Config::load_from(&corrupt).unwrap_err();
        assert!(
            format!("{err:#}").contains("Invalid config TOML"),
            "{err:#}"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn resolve_from_url_flag_wins() {
        let cfg = Config::default();
        let (url, name) = cfg
            .resolve_from(Some("postgres://cli".to_string()), None)
            .unwrap();
        assert_eq!(url, "postgres://cli");
        assert!(name.is_none());
    }

    #[test]
    fn resolve_from_dangling_default_names_the_profile() {
        let cfg = Config {
            default: Some("prod-typo".to_string()),
            ..Config::default()
        };
        let err = cfg.resolve_from(None, None).unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("prod-typo"), "{msg}");
        assert!(msg.contains("does not exist"), "{msg}");
        // An explicit URL still wins over the broken default.
        let (url, _) = cfg
            .resolve_from(Some("postgres://cli".to_string()), None)
            .unwrap();
        assert_eq!(url, "postgres://cli");
    }

    #[test]
    fn resolve_from_empty_or_conflicting_flags_fail_loudly() {
        let mut cfg = Config::default();
        cfg.connections.insert(
            "prod".to_string(),
            Connection {
                url: "postgres://db/app".to_string(),
                description: None,
                listen: None,
                replicate: None,
                consume: None,
            },
        );
        cfg.connections.insert(
            "blank".to_string(),
            Connection {
                url: "  ".to_string(),
                description: None,
                listen: None,
                replicate: None,
                consume: None,
            },
        );
        for (url, conn, needle) in [
            (Some(String::new()), None, "DATABASE_URL"),
            (Some("  ".to_string()), None, "empty"),
            (None, Some(String::new()), "-c/--conn is empty"),
            (
                Some("postgres://cli".to_string()),
                Some("prod".to_string()),
                "only one of",
            ),
            (None, Some("blank".to_string()), "empty url"),
        ] {
            let err = cfg.resolve_from(url, conn).unwrap_err();
            let msg = format!("{err:#}");
            assert!(msg.contains(needle), "{msg} should contain {needle}");
        }
        // Each flag alone still resolves.
        assert!(cfg
            .resolve_from(Some("postgres://cli".into()), None)
            .is_ok());
        assert!(cfg.resolve_from(None, Some("prod".into())).is_ok());
    }

    #[test]
    fn with_connection_serde_roundtrip() {
        let conn = Connection {
            url: "postgres://user:pass@localhost:5432/db".to_string(),
            description: Some("test".to_string()),
            listen: None,
            replicate: None,
            consume: None,
        };
        let toml_str = toml::to_string_pretty(&conn).expect("serialize");
        let back: Connection = toml::from_str(&toml_str).expect("deserialize");
        assert_eq!(conn.url, back.url);
        assert_eq!(conn.description, back.description);
    }

    #[test]
    fn downstream_sink_kind_stdout_roundtrip() {
        let kind = DownstreamSinkKind::Stdout { pretty: Some(true) };
        let toml_str = toml::to_string(&kind).expect("serialize");
        let back: DownstreamSinkKind = toml::from_str(&toml_str).expect("deserialize");
        assert!(matches!(
            back,
            DownstreamSinkKind::Stdout { pretty: Some(true) }
        ));
    }

    #[test]
    fn mutation_config_toml_roundtrip_and_defaults() {
        let toml_str = r#"
        target_url = "postgres://user:pass@dbB:5432/warehouse"
        sql = "INSERT INTO t (a, b) VALUES ($1, $2) ON CONFLICT (a) DO UPDATE SET b = EXCLUDED.b"
        params = ["mat_no", "name"]
        "#;
        let m: MutationConfig = toml::from_str(toml_str).expect("deserialize");
        assert_eq!(
            m.target_url.as_deref(),
            Some("postgres://user:pass@dbB:5432/warehouse")
        );
        assert_eq!(m.params, vec!["mat_no".to_string(), "name".to_string()]);
        m.validate().expect("valid");
        assert_eq!(m.statement_list().len(), 1);

        // params is optional; target_url falls back at runtime.
        let minimal: MutationConfig = toml::from_str("sql = \"SELECT 1\"").expect("deserialize");
        assert_eq!(minimal.target_url, None);
        assert!(minimal.params.is_empty());
    }

    #[test]
    fn mutation_config_transactional_statements() {
        let toml_str = r#"
        statements = [
          "DELETE FROM sizes_mirror WHERE mat_no = $1",
          "INSERT INTO sizes_mirror SELECT $1, e->>'size_code' FROM jsonb_array_elements($2::text::jsonb) e"
        ]
        params = ["mat_no", "sizes"]
        "#;
        let m: MutationConfig = toml::from_str(toml_str).expect("deserialize");
        m.validate().expect("valid");
        assert_eq!(m.statement_list().len(), 2);
    }

    #[test]
    fn mutation_config_sql_xor_statements() {
        let both: MutationConfig =
            toml::from_str("sql = \"SELECT 1\"\nstatements = [\"SELECT 2\"]").expect("deserialize");
        assert!(both.validate().is_err());

        let neither = MutationConfig {
            target_url: None,
            sql: None,
            statements: None,
            params: vec![],
        };
        assert!(neither.validate().is_err());
    }

    // ── ChannelFullBehavior tests ───────────────────────────────────────────

    #[test]
    fn channel_full_behavior_from_str() {
        assert_eq!(
            "block".parse::<ChannelFullBehavior>().unwrap(),
            ChannelFullBehavior::Block
        );
        assert_eq!(
            "drop_oldest".parse::<ChannelFullBehavior>().unwrap(),
            ChannelFullBehavior::DropOldest
        );
        assert_eq!(
            "grow".parse::<ChannelFullBehavior>().unwrap(),
            ChannelFullBehavior::Grow
        );
        assert!("invalid".parse::<ChannelFullBehavior>().is_err());
    }

    #[test]
    fn channel_full_behavior_display() {
        assert_eq!(ChannelFullBehavior::Block.to_string(), "block");
        assert_eq!(ChannelFullBehavior::DropOldest.to_string(), "drop_oldest");
        assert_eq!(ChannelFullBehavior::Grow.to_string(), "grow");
    }

    #[test]
    fn channel_full_behavior_serde_roundtrip() {
        for behavior in &[
            ChannelFullBehavior::Block,
            ChannelFullBehavior::DropOldest,
            ChannelFullBehavior::Grow,
        ] {
            let json_str = serde_json::to_string(behavior).expect("serialize");
            let back: ChannelFullBehavior = serde_json::from_str(&json_str).expect("deserialize");
            assert_eq!(*behavior, back);
        }
    }

    #[test]
    fn channel_full_behavior_default() {
        assert_eq!(
            ChannelFullBehavior::default(),
            ChannelFullBehavior::DropOldest
        );
    }

    #[test]
    fn dlq_config_toml_roundtrip() {
        let toml_str = r#"
        [dlq]
        enabled = false
        path = "~/custom/dlq.jsonl"
        max_retries = 5
        retry_base_ms = 100
        retry_max_ms = 5000
        "#;
        let config: Config = toml::from_str(toml_str).expect("deserialize");
        let dlq = config.dlq.expect("dlq section");
        assert_eq!(dlq.enabled, Some(false));
        assert_eq!(dlq.path.as_deref(), Some("~/custom/dlq.jsonl"));
        assert_eq!(dlq.max_retries, Some(5));
        // Absent section stays None (defaults apply at resolve time).
        let empty: Config = toml::from_str("").expect("deserialize");
        assert!(empty.dlq.is_none());
    }

    #[test]
    fn unknown_config_keys_are_reported_by_path() {
        let raw = r#"
        defualt = "prod"
        [connections.prod]
        url = "postgres://u:p@localhost/db"
        [connections.prod.replicate]
        buffer_event = 5
        [connections.prod.replicate.sink]
        type = "webhook"
        url = "http://localhost/hook"
        headerz = ["x=y"]
        [[connections.prod.replicate.additional_sinks]]
        type = "stdout"
        prety = true
        [dlq]
        enabled = true
        max_retrie = 9
        "#;
        let config: Config = toml::from_str(raw).expect("deserialize");
        assert_eq!(
            unknown_keys(raw, &config),
            vec![
                "connections.prod.replicate.additional_sinks[0].prety",
                "connections.prod.replicate.buffer_event",
                "connections.prod.replicate.sink.headerz",
                "defualt",
                "dlq.max_retrie",
            ]
        );
    }

    #[test]
    fn known_config_keys_report_nothing_unknown() {
        // Every section shape, including empty tables and absent Options,
        // must round-trip without false positives.
        let raw = r#"
        default = "prod"
        [connections.prod]
        url = "postgres://u:p@localhost/db"
        description = "main"
        [connections.prod.listen]
        channels = ["orders"]
        channel_full_behavior = "block"
        [connections.prod.listen.sink]
        type = "shell"
        command = "echo hi"
        [connections.prod.replicate]
        slot = "pgx_slot"
        publications = ["pub"]
        buffer_events = 1024
        [connections.prod.replicate.sink]
        type = "stdout"
        pretty = true
        [[connections.prod.replicate.additional_sinks]]
        type = "nats"
        subject = "cdc"
        [connections.prod.consume]
        query_mode = "simple"
        [connections.prod.consume.source]
        type = "kafka"
        topic = "in"
        [connections.prod.consume.sink]
        type = "stdout"
        [connections.prod.consume.embed]
        [resolvers.user]
        sql = "SELECT 1"
        [mutations.m]
        sql = "INSERT INTO t VALUES ($1)"
        params = ["id"]
        [dlq]
        "#;
        let config: Config = toml::from_str(raw).expect("deserialize");
        assert_eq!(unknown_keys(raw, &config), Vec::<String>::new());
    }

    #[test]
    fn shipped_example_config_parses_without_unknown_keys() {
        // config.toml.example is what users copy to ~/.pgx/config.toml.
        // If a key is renamed in the structs, the example must not keep
        // teaching the old name (it would load with an unknown-key
        // warning and silently do nothing).
        let raw = include_str!("../../config.toml.example");
        let config: Config = toml::from_str(raw).expect("example config must parse");
        assert_eq!(unknown_keys(raw, &config), Vec::<String>::new());
        assert_eq!(config.default.as_deref(), Some("local"));
        assert!(config.connections.contains_key("local"));
    }

    #[test]
    fn graphql_example_config_parses_without_unknown_keys() {
        // examples/graphql/pgx/config.toml is copied to ~/.pgx/ by the
        // example walkthrough; same anti-drift rule as the root example.
        let raw = include_str!("../../examples/graphql/pgx/config.toml");
        let config: Config = toml::from_str(raw).expect("graphql example config must parse");
        assert_eq!(unknown_keys(raw, &config), Vec::<String>::new());
        assert_eq!(config.default.as_deref(), Some("local"));
        assert_eq!(config.resolvers.len(), 5);
    }

    #[test]
    fn documented_toml_snippets_parse_without_unknown_keys() {
        // The shipped example files are covered above, but README/docs
        // also teach config via fenced ```toml snippets. A renamed key
        // there would load with only an unknown-key warning and
        // silently do nothing. Snippets are fragments (a connection
        // table without its `url`), so inject a placeholder url into
        // any connection that lacks one before parsing; every other
        // key must be one the structs actually carry.
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut sources = vec![root.join("README.md")];
        for entry in std::fs::read_dir(root.join("docs")).expect("docs/ must exist") {
            let path = entry.expect("docs entry").path();
            let name = path.file_name().unwrap_or_default().to_string_lossy();
            // Self-declared historical plans describe past shapes.
            if name.ends_with(".md")
                && name != "replication-roadmap.md"
                && name != "mcp-implementation.md"
            {
                sources.push(path);
            }
        }
        let mut checked = 0;
        for source in &sources {
            let text = std::fs::read_to_string(source)
                .unwrap_or_else(|e| panic!("{source:?} must be readable: {e}"));
            let mut rest = text.as_str();
            while let Some(open) = rest.find("```toml\n") {
                let body = &rest[open + "```toml\n".len()..];
                let Some(close) = body.find("\n```") else {
                    break;
                };
                let snippet = &body[..close];
                rest = &body[close..];
                let mut value: toml::Value = snippet.parse().unwrap_or_else(|e| {
                    panic!("{source:?} toml snippet must parse: {e}\n{snippet}")
                });
                if let Some(connections) = value
                    .get_mut("connections")
                    .and_then(toml::Value::as_table_mut)
                {
                    for connection in connections.iter_mut().map(|(_, v)| v) {
                        if let Some(table) = connection.as_table_mut() {
                            table.entry("url".to_string()).or_insert_with(|| {
                                toml::Value::String("postgres://localhost/db".to_string())
                            });
                        }
                    }
                }
                let raw = toml::to_string(&value).expect("snippet re-serializes");
                let config: Config = toml::from_str(&raw).unwrap_or_else(|e| {
                    panic!("{source:?} toml snippet must load as config: {e}\n{snippet}")
                });
                assert_eq!(
                    unknown_keys(&raw, &config),
                    Vec::<String>::new(),
                    "{source:?} toml snippet teaches keys the config structs dropped:\n{snippet}"
                );
                checked += 1;
            }
        }
        assert!(
            checked >= 7,
            "expected the documented toml snippets, found {checked}"
        );
    }

    // ── ListenSinkConfig with channel_full_behavior ─────────────────────────

    #[test]
    fn listen_sink_config_with_channel_behavior() {
        let toml_str = r#"
        channels = ["orders"]
        channel_full_behavior = "block"
        [sink]
        type = "shell"
        command = "echo test"
        "#;
        let config: ListenSinkConfig = toml::from_str(toml_str).expect("deserialize");
        assert_eq!(
            config.channel_full_behavior,
            Some(ChannelFullBehavior::Block)
        );
    }
    #[cfg(unix)]
    #[test]
    fn save_to_is_atomic_and_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("pgx-config-save-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let path = dir.join("config.toml");
        let mut cfg = Config::default();
        cfg.connections.insert(
            "prod".to_string(),
            Connection {
                url: "postgres://alice:s3cret@db/app".to_string(),
                description: None,
                listen: None,
                replicate: None,
                consume: None,
            },
        );
        cfg.save_to(&path).expect("save");
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "config holds passwords, must be owner-only");
        let raw = std::fs::read_to_string(&path).unwrap();
        assert!(raw.contains("s3cret"));
        // No temp file left behind, and a re-save replaces cleanly.
        cfg.save_to(&path).expect("re-save");
        let leftovers: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().contains(".tmp."))
            .collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
