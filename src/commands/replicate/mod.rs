//! `pgx replicate` — stream WAL changes via PostgreSQL logical replication.
//!
//! Uses the self-contained replication client (src/replication/client.rs) for
//! the WAL streaming protocol plane, and tokio-postgres for the control plane
//! (slot management, wal_level verification).
//!
//! ## PostgreSQL prerequisites
//!
//! ```sql
//! -- postgresql.conf must have:
//! --   wal_level = logical
//!
//! -- Create a publication (which tables to replicate):
//! CREATE PUBLICATION my_pub FOR TABLE orders, inventory;
//! -- Or for every table:
//! CREATE PUBLICATION my_pub FOR ALL TABLES;
//!
//! -- The user must have the REPLICATION role attribute:
//! ALTER USER myuser REPLICATION;
//! ```
//!
//! ## CLI examples
//!
//! ### Stream decoded WAL to stdout
//! ```bash
//! pgx replicate --publication my_pub stdout
//! ```
//!
//! ### Filter by table and operation
//! ```bash
//! pgx replicate --publication my_pub --table public.orders --op insert --op update stdout
//! ```
//!
//! ### Row-level WHERE filter
//! ```bash
//! pgx replicate --publication my_pub --table public.orders \
//!   --where "public.orders:status = 'active' AND amount > 100" stdout
//! ```
//!
//! ### Apply changes to another PostgreSQL
//! ```bash
//! pgx replicate --publication my_pub \
//!   postgres --target-url "postgres://user:pass@replica:5432/db" \
//!   --schema-map "public.orders=public.orders_archive" --batch-size 500
//! ```
//!
//! ### Write WAL events to Apache Parquet files
//! ```bash
//! pgx replicate --publication my_pub parquet --output-dir ./wal_archive
//! ```
//!
//! ### Apply to PG + archive to Parquet simultaneously
//! ```bash
//! pgx replicate --publication my_pub \
//!   postgres --target-url "postgres://user:pass@replica:5432/db" \
//!   --sink "parquet:output_dir=./wal_archive,compression=zstd"
//! ```
//!
//! ### Full pipeline — filter, rename, drop, fan-out
//! ```bash
//! pgx replicate --publication my_pub --table public.orders \
//!   --drop-cols "public.orders:ssn,credit_card" \
//!   --rename "public.orders:order_id=id,customer_name=name" \
//!   --where "public.orders:status = 'active'" \
//!   stdout --pretty \
//!   --sink "webhook:url=https://hooks.example.com/orders"
//! ```

mod applier;
#[cfg(test)]
mod bench;
mod filter;
#[cfg(feature = "iceberg")]
mod iceberg;
mod metrics;
#[cfg(feature = "parquet")]
mod parquet;
mod sinks;
mod slot_monitor;
mod snapshot;
mod table_prefix;
mod transforms;

#[cfg(any(
    feature = "rabbitmq",
    feature = "nats",
    feature = "kafka",
    feature = "webhook",
    feature = "elasticsearch"
))]
pub(crate) use replicate_session::PGX_EVENT_ID;
#[cfg(any(
    feature = "rabbitmq",
    feature = "nats",
    feature = "parquet",
    feature = "iceberg"
))]
pub(crate) use replicate_session::PGX_LSN;
pub(crate) use replicate_session::PGX_PAYLOAD;
#[cfg(any(feature = "rabbitmq", feature = "nats", feature = "kafka"))]
pub(crate) use replicate_session::PGX_TABLE;
#[cfg(any(feature = "rabbitmq", feature = "nats"))]
pub(crate) use replicate_session::{PGX_OP, PGX_SCHEMA};

mod replicate_session;

use anyhow::{bail, Context, Result};
use clap::{Args, Subcommand, ValueEnum};

use std::sync::Arc;
use tracing::{error, info, warn};

use crate::dlq::DlqArgs;
use crate::replication::{
    client::{ReplicationClient, ReplicationConfig, SnapshotSlot},
    lsn::Lsn,
    slot,
};
use crate::utils::config::{
    merge_bool, merge_opt, merge_vec, Connection, DlqConfig, DownstreamSinkKind,
};
use crate::utils::session_loop::{self, ReconnectConfig, SessionExit};
use crate::utils::signal::{parse_key_val, spawn_shutdown_watcher, until_shutdown};
use crate::utils::{db, tls};

pub(crate) use self::applier::parse_schema_map;
pub(crate) use self::applier::PostgresApplier;
#[cfg(test)]
pub(crate) use self::applier::{statement_for, KeyColumns, SchemaMap, TargetShape};
use self::filter::RowFilter;
#[cfg(feature = "iceberg")]
pub(crate) use self::iceberg::{IcebergArgs, IcebergSink};
#[cfg(feature = "parquet")]
pub(crate) use self::parquet::{ParquetArgs, ParquetSink};
use self::replicate_session::{
    validate_table_filters, Applier, ReplicateSession, ReplicateSessionConfig,
};
#[cfg(any(feature = "parquet", feature = "iceberg"))]
pub(crate) use self::sinks::WalSink;
use self::sinks::{
    build_fan_out_sink, parse_sink_string, validate_downstream_names, validate_replicate_sink_kind,
    validate_sink_kind,
};
use self::transforms::ColumnTransforms;

// ─────────────────────────────────────────────────────────────────────────────
// CLI argument structs
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Args)]
pub struct ReplicateArgs {
    /// Replication slot name (default: pgx_slot).
    #[arg(long)]
    pub slot: Option<String>,

    /// Publication name(s) to stream from (repeatable).
    /// Create with: CREATE PUBLICATION name FOR TABLE t1, t2;
    #[arg(long = "publication", required = true)]
    pub publications: Vec<String>,

    /// Only forward events for these tables (schema.table or bare table name).
    /// When omitted, all tables in the publication are forwarded.
    #[arg(long = "table")]
    pub tables: Vec<String>,

    /// Only forward these operation types. Omit to forward all.
    #[arg(long = "op", value_enum)]
    pub ops: Vec<OpFilter>,

    /// Resume streaming from this LSN (format: A/BBCCDDEE).
    /// Omit to continue from the slot's confirmed_flush_lsn.
    #[arg(long)]
    pub start_lsn: Option<String>,

    /// Drop and recreate the replication slot before starting.
    /// WARNING: this loses the acknowledged progress checkpoint.
    #[arg(long)]
    pub reset_slot: bool,

    /// Use a temporary slot (dropped automatically when the session ends).
    #[arg(long)]
    pub temporary: bool,

    /// Also forward BEGIN and COMMIT events to the downstream sink.
    #[arg(long)]
    pub emit_txn_boundaries: bool,

    /// Also forward RELATION (schema) events to the downstream sink.
    #[arg(long)]
    pub emit_schema: bool,

    /// Consistent initial sync: create the slot with EXPORT_SNAPSHOT, copy
    /// the publication's existing rows as insert events marked
    /// "snapshot": true, then stream WAL from the slot's consistent point
    /// (no gaps, no duplicates). First sync only: the slot must not already
    /// exist (combine with --reset-slot to redo an initial sync). Cannot be
    /// combined with --temporary or --start-lsn.
    #[arg(long)]
    pub snapshot: bool,

    /// Partial backfill (repeatable): before streaming resumes from the
    /// existing slot position, re-send the matching rows of one published
    /// table as insert events marked "snapshot": true, with the same
    /// stable event_id a snapshot copy would derive.
    /// Format: [schema.]table[:WHERE-expression]
    /// Examples: --backfill "public.orders:id > 1000"
    ///           --backfill "public.users"
    /// The WHERE expression is raw SQL (operator-supplied, like a
    /// publication row filter) and is ANDed with the publication's own
    /// row filter. The slot is not created, reset, or advanced by the
    /// backfill; rows changed around it can also arrive via WAL, so
    /// downstream must dedupe on event_id / primary key (idempotent
    /// sinks converge). Cannot be combined with --snapshot,
    /// --reset-slot, --temporary, or --start-lsn.
    #[arg(long = "backfill")]
    pub backfill: Vec<String>,

    /// Resumable backfill cursor file (requires --backfill): rows copy in
    /// primary-key order and the last delivered key per table is recorded
    /// in this JSON file at chunk boundaries, so an interrupted backfill
    /// resumes after the cursor instead of restarting. Tables must publish
    /// their primary key. The file is deleted when the backfill completes;
    /// delete it manually to restart from the beginning. Progress with an
    /// ETA is logged per chunk. Do not change --backfill/--where rules
    /// between resume runs.
    #[arg(long = "backfill-state", env = "PGX_BACKFILL_STATE")]
    pub backfill_state: Option<std::path::PathBuf>,

    /// Slot health poll interval in seconds (default 60, 0 disables).
    /// Logs confirmed_flush_lsn / restart_lsn / retained WAL / lag.
    #[arg(long)]
    pub slot_health_interval_secs: Option<u64>,

    /// Alert when the slot retains more than this many bytes of WAL
    /// (pg_current_wal_lsn - restart_lsn). No default ceiling.
    #[arg(long)]
    pub max_retained_wal_bytes: Option<u64>,

    /// Drop the slot when retained WAL exceeds --max-retained-wal-bytes and
    /// the slot is inactive (an active slot cannot be dropped). Default is
    /// alert-only. WARNING: dropping loses the CDC position; re-sync with
    /// --reset-slot --snapshot.
    #[arg(long)]
    pub slot_auto_drop: bool,

    /// Serve Prometheus metrics + health probes on this address
    /// (e.g. 127.0.0.1:9464): GET /metrics, /healthz (liveness),
    /// /readyz (200 only while streaming). Unset = no endpoint.
    /// Slot lag/retained-WAL gauges come from the slot health monitor.
    #[arg(long = "metrics-addr", env = "PGX_METRICS_ADDR")]
    pub metrics_addr: Option<std::net::SocketAddr>,

    /// Maximum consecutive reconnect attempts before giving up (0 = infinite, default 0).
    #[arg(long, env = "PGX_REPLICATE_MAX_RECONNECT_ATTEMPTS")]
    pub max_reconnect_attempts: Option<u32>,

    /// Base reconnect delay in milliseconds (doubles each attempt, default 1000).
    #[arg(long, env = "PGX_REPLICATE_RECONNECT_BASE_MS")]
    pub reconnect_base_ms: Option<u64>,

    /// Maximum reconnect delay cap in milliseconds (default 60000).
    #[arg(long, env = "PGX_REPLICATE_RECONNECT_MAX_MS")]
    pub reconnect_max_ms: Option<u64>,

    /// Capacity (events) of the bounded buffer between the WAL streaming
    /// worker and the delivery loop (default 8192, minimum 1). When the
    /// buffer is full the worker blocks, so a slow sink backpressures
    /// PostgreSQL (slot lag grows) instead of dropping events or growing
    /// memory. A fixed 64 MiB byte budget bounds queued payload as well,
    /// so large rows cannot fill all 8192 slots. Raise it to absorb
    /// bursts of small rows. See docs/backpressure.md.
    #[arg(long = "buffer-events", env = "PGX_BUFFER_EVENTS")]
    pub buffer_events: Option<usize>,

    /// Row-level WHERE filters (repeatable).
    /// Format: [schema.table:]expression
    /// Examples:
    ///   --where "public.orders:status = 'active'"
    ///   --where "amount > 100"
    ///   --where "deleted_at IS NULL"
    /// Supported operators: =, !=, <>, >, <, >=, <=, IS NULL, IS NOT NULL
    /// Combinators: AND, OR
    #[arg(long = "where")]
    pub filters: Vec<String>,

    /// Column drop rules (repeatable).
    /// Format: [schema.table:]col1,col2,...
    /// Example: --drop-cols "public.orders:internal_note,secret_flag"
    #[arg(long = "drop-cols")]
    pub drop_cols: Vec<String>,

    /// Column rename rules (repeatable).
    /// Format: [schema.table:]old_name=new_name,...
    /// Example: --rename "public.orders:order_id=id,customer_name=name"
    #[arg(long = "rename")]
    pub rename: Vec<String>,

    /// Column anonymization rules (repeatable).
    /// Format: [schema.table:]col[=hash|redact],... (bare col = hash)
    /// hash = deterministic SHA-256 hex (equal values stay equal);
    /// redact = fixed "***". NULL values are left as NULL.
    /// Example: --mask-cols "public.users:email,ssn=redact"
    #[arg(long = "mask-cols")]
    pub mask_cols: Vec<String>,

    /// Additional sinks for fan-out (repeatable).
    /// Format: type:key=val,key=val,...
    /// Types: stdout, shell, webhook, kafka, rabbitmq, nats, elasticsearch, parquet
    /// Example: --sink "webhook:url=https://hooks.example.com/events"
    ///          --sink "kafka:brokers=localhost:9092,topic=pgx-wal"
    #[arg(long = "sink")]
    pub additional_sinks: Vec<String>,

    #[command(flatten)]
    pub dlq: DlqArgs,

    #[command(subcommand)]
    pub downstream: ReplicateDownstreamCommand,
}

#[derive(Clone, ValueEnum, PartialEq, Eq, Debug)]
pub enum OpFilter {
    Insert,
    Update,
    Delete,
    Truncate,
}

impl std::str::FromStr for OpFilter {
    type Err = String;
    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "insert" => Ok(Self::Insert),
            "update" => Ok(Self::Update),
            "delete" => Ok(Self::Delete),
            "truncate" => Ok(Self::Truncate),
            other => Err(format!(
                "unknown op filter '{other}'; expected insert|update|delete|truncate"
            )),
        }
    }
}

/// Parse the config-file `ops` list strictly, like the CLI `--op`
/// value-enum. Silently dropping an unrecognized entry would widen
/// the filter the operator wrote — and if every entry was a typo
/// (e.g. `ops = ["deletes"]`), the empty result means "forward all
/// operations", the opposite of the intent.
fn parse_config_ops(ops: &[String]) -> Result<Vec<OpFilter>> {
    ops.iter()
        .map(|o| {
            o.parse::<OpFilter>()
                .map_err(|e| anyhow::anyhow!("Invalid op filter in config: {e}"))
        })
        .collect()
}

#[cfg(test)]
mod config_ops_tests {
    use super::*;

    #[test]
    fn config_ops_parse_strictly_instead_of_widening_the_filter() {
        let valid: Vec<String> = vec!["insert".into(), "DELETE".into()];
        assert_eq!(
            parse_config_ops(&valid).unwrap(),
            vec![OpFilter::Insert, OpFilter::Delete]
        );
        // A typo among valid entries must fail, not be dropped.
        let mixed: Vec<String> = vec!["insert".into(), "deletes".into()];
        let err = parse_config_ops(&mixed).unwrap_err().to_string();
        assert!(err.contains("deletes"), "{err}");
        // All-typo must fail too: an empty filter forwards everything.
        let all_bad: Vec<String> = vec!["deletes".into()];
        assert!(parse_config_ops(&all_bad).is_err());
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Downstream sub-commands
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Subcommand)]
pub enum ReplicateDownstreamCommand {
    /// Print WAL events as JSON to stdout (great for debugging / piping).
    Stdout(StdoutArgs),

    /// Forward events to a shell command via environment variables.
    Shell(ShellArgs),

    /// Forward events via HTTP webhook (POST).
    #[cfg(feature = "webhook")]
    Webhook(WebhookArgs),

    /// Forward events to RabbitMQ (AMQP).
    #[cfg(feature = "rabbitmq")]
    Rabbitmq(RabbitmqArgs),

    /// Forward events to Apache Kafka.
    #[cfg(feature = "kafka")]
    Kafka(KafkaArgs),

    /// Forward events to NATS JetStream.
    #[cfg(feature = "nats")]
    Nats(NatsArgs),

    /// Index WAL events into Elasticsearch (document _id = event_id).
    #[cfg(feature = "elasticsearch")]
    Elasticsearch(ElasticsearchArgs),

    /// Apply WAL changes directly to a PostgreSQL target database.
    Postgres(PostgresArgs),

    /// Write WAL events to Apache Parquet files.
    #[cfg(feature = "parquet")]
    Parquet(parquet::ParquetArgs),

    /// Write WAL events to Apache Iceberg tables (COW).
    #[cfg(feature = "iceberg")]
    Iceberg(iceberg::IcebergArgs),
}

#[derive(Args)]
pub struct StdoutArgs {
    /// Pretty-print JSON output (one event per line by default).
    #[arg(long)]
    pub pretty: bool,
}

#[derive(Args)]
pub struct ShellArgs {
    /// Shell command executed via `sh -c`.
    ///
    /// Available environment variables:
    ///   PGX_OP       — insert | update | delete | truncate | begin | commit | relation
    ///   PGX_SCHEMA   — schema name (DML events)
    ///   PGX_TABLE    — table name  (DML events)
    ///   PGX_LSN      — WAL end position (e.g. 0/1A2B3C)
    ///   PGX_XID      — transaction ID (BEGIN events)
    ///   PGX_NEW      — JSON of new row values (INSERT / UPDATE)
    ///   PGX_OLD      — JSON of old row values (UPDATE / DELETE)
    ///   PGX_PAYLOAD  — full event JSON
    ///   PGX_EVENT_ID — stable idempotency key (DML / TRUNCATE events)
    ///
    /// Required unless provided via config.
    #[arg(long)]
    pub command: Option<String>,

    /// Extra environment variables to inject (KEY=VALUE, repeatable).
    #[arg(long = "env", value_parser = parse_key_val)]
    pub envs: Vec<(String, String)>,
}

#[cfg(feature = "webhook")]
#[derive(Args)]
pub struct WebhookArgs {
    /// Webhook URL. Required unless provided via config or WEBHOOK_URL env.
    // id must differ from the global -U/--url (database URL): clap
    // propagates global args by id, so a shared "url" id lets the
    // webhook URL overwrite the database connection string.
    #[arg(long = "url", id = "webhook_url", env = "WEBHOOK_URL")]
    pub url: Option<String>,
    #[arg(long = "header", value_parser = parse_key_val)]
    pub headers: Vec<(String, String)>,
}

#[cfg(feature = "rabbitmq")]
#[derive(Args)]
pub struct RabbitmqArgs {
    /// AMQP URL (default: amqp://guest:guest@localhost:5672/%2F).
    #[arg(long, env = "AMQP_URL")]
    pub amqp_url: Option<String>,
    /// Exchange to publish to (default: pgx).
    #[arg(long)]
    pub exchange: Option<String>,
    /// Routing key (default: pgx.wal).
    #[arg(long)]
    pub routing_key: Option<String>,
}

#[cfg(feature = "kafka")]
#[derive(Args)]
pub struct KafkaArgs {
    /// Kafka brokers (default: localhost:9092).
    #[arg(long, env = "KAFKA_BROKERS")]
    pub brokers: Option<String>,
    /// Topic to produce to (default: pgx-wal).
    #[arg(long)]
    pub topic: Option<String>,
}

#[cfg(feature = "nats")]
#[derive(Args)]
pub struct NatsArgs {
    /// NATS URL (default: nats://localhost:4222).
    #[arg(long, env = "NATS_URL")]
    pub nats_url: Option<String>,
    /// Subject to publish to (default: pgx.wal).
    #[arg(long)]
    pub nats_subject: Option<String>,
    /// JetStream stream that captures the subject (used with
    /// --nats-create-stream; default: pgx-events).
    #[arg(long)]
    pub nats_stream: Option<String>,
    /// Create the stream if it does not exist.
    #[arg(long)]
    pub nats_create_stream: bool,
}

#[cfg(feature = "elasticsearch")]
#[derive(Args)]
pub struct ElasticsearchArgs {
    /// Elasticsearch URL (default: http://localhost:9200).
    #[arg(long, env = "ES_URL")]
    pub es_url: Option<String>,
    /// Index the WAL event documents land in (default: pgx-wal).
    #[arg(long)]
    pub index: Option<String>,
    /// Event field to use as the document _id (default: the stable
    /// event_id, so redelivery upserts instead of duplicating).
    #[arg(long = "id-field")]
    pub id_field: Option<String>,
}

/// What the PostgreSQL applier does when an INSERT hits a unique-index
/// conflict on the target.
///
/// Delivery is at-least-once: if pgx crashes (or the connection drops) after
/// the target transaction committed but before the source LSN was
/// acknowledged, the same source transaction is redelivered and its INSERTs
/// collide with the rows already applied. `do-nothing` (the default) makes
/// that redelivery a no-op via `ON CONFLICT DO NOTHING`, so the stream
/// converges instead of wedging on the primary key. `error` restores strict
/// plain-INSERT behaviour for targets that must surface every conflict —
/// at the cost of a redelivered transaction failing (and retrying) forever.
#[derive(Clone, Copy, ValueEnum, PartialEq, Eq, Debug, Default)]
pub enum OnConflict {
    #[default]
    DoNothing,
    Error,
}

impl OnConflict {
    /// Parse the config-file spelling (`do-nothing` / `error`).
    pub fn from_config_str(s: &str) -> Option<Self> {
        match s {
            "do-nothing" => Some(Self::DoNothing),
            "error" => Some(Self::Error),
            _ => None,
        }
    }
}

#[derive(Args)]
pub struct PostgresArgs {
    /// Target PostgreSQL connection URL.
    /// Required unless provided via config or PGX_REPLICATE_TARGET_URL env.
    #[arg(long, env = "PGX_REPLICATE_TARGET_URL")]
    pub target_url: Option<String>,

    /// Schema/table mapping (src_schema.src_table=tgt_schema.tgt_table, repeatable).
    #[arg(long = "schema-map")]
    pub schema_map: Vec<String>,

    /// Target buffer pre-allocation per source transaction (statements,
    /// default: 1000). Target transactions follow source WAL transaction
    /// boundaries, so this only bounds memory, never splits a transaction.
    #[arg(long)]
    pub batch_size: Option<u32>,

    /// INSERT conflict behaviour on the target (default: do-nothing).
    /// `do-nothing` appends ON CONFLICT DO NOTHING so at-least-once
    /// redelivery of an already-applied transaction is a no-op; `error`
    /// uses plain INSERTs and fails the target transaction on any unique
    /// conflict.
    #[arg(long = "on-conflict", value_enum)]
    pub on_conflict: Option<OnConflict>,
}

// Connection parts for the replication plane come from
// `db::replication_parts`, derived from the same parsed config as the
// management connection so the two planes cannot silently disagree
// about host or credentials.

// ─────────────────────────────────────────────────────────────────────────────
// Main entry point
// ─────────────────────────────────────────────────────────────────────────────

/// Merge config sink defaults into the CLI downstream subcommand.
/// Explicit CLI flags (and env vars) win; config only fills gaps.
/// Destination fields used to be overwritten unconditionally, so
/// `replicate rabbitmq --exchange prod` with `exchange = "dev"` in
/// config silently published to dev.
fn merge_config_sink(
    downstream: &mut ReplicateDownstreamCommand,
    sink_cfg: &DownstreamSinkKind,
) -> Result<()> {
    // Options replicate cannot honour (mode=contract, ES schema_dir)
    // must fail here, not be silently dropped by the merge below.
    validate_sink_kind(sink_cfg, false)?;
    match (downstream, sink_cfg) {
        (ReplicateDownstreamCommand::Stdout(a), DownstreamSinkKind::Stdout { pretty: Some(p) }) => {
            a.pretty |= *p;
        }
        (ReplicateDownstreamCommand::Stdout(_), DownstreamSinkKind::Stdout { pretty: None }) => {}
        (ReplicateDownstreamCommand::Shell(a), DownstreamSinkKind::Shell { command, envs, .. }) => {
            merge_opt(&mut a.command, &Some(command.clone()));
            // Config envs used to be silently dropped, so the
            // command ran without the variables it was
            // configured with.
            if a.envs.is_empty() {
                if let Some(env_list) = envs {
                    for e in env_list {
                        let (k, v) = e.split_once('=').ok_or_else(|| {
                                anyhow::anyhow!(
                                    "invalid shell env in config: expected NAME=value (entry not shown: it may be a secret)"
                                )
                            })?;
                        a.envs.push((k.to_string(), v.to_string()));
                    }
                }
            }
        }
        #[cfg(feature = "webhook")]
        (
            ReplicateDownstreamCommand::Webhook(a),
            DownstreamSinkKind::Webhook { url, headers, .. },
        ) => {
            merge_opt(&mut a.url, &Some(url.clone()));
            // Config headers (typically Authorization) used to
            // be silently dropped on this path.
            if a.headers.is_empty() {
                if let Some(hdrs) = headers {
                    for entry in hdrs {
                        let (k, v) = entry.split_once('=').ok_or_else(|| {
                                anyhow::anyhow!(
                                    "invalid webhook header in config: expected Name=value (entry not shown: it may be a secret)"
                                )
                            })?;
                        a.headers.push((k.to_string(), v.to_string()));
                    }
                }
            }
        }
        #[cfg(feature = "rabbitmq")]
        (
            ReplicateDownstreamCommand::Rabbitmq(a),
            DownstreamSinkKind::Rabbitmq {
                amqp_url,
                exchange,
                routing_key,
                ..
            },
        ) => {
            merge_opt(&mut a.amqp_url, amqp_url);
            merge_opt(&mut a.exchange, exchange);
            merge_opt(&mut a.routing_key, routing_key);
        }
        #[cfg(feature = "kafka")]
        (
            ReplicateDownstreamCommand::Kafka(a),
            DownstreamSinkKind::Kafka { brokers, topic, .. },
        ) => {
            merge_opt(&mut a.brokers, brokers);
            merge_opt(&mut a.topic, topic);
        }
        #[cfg(feature = "nats")]
        (
            ReplicateDownstreamCommand::Nats(a),
            DownstreamSinkKind::Nats {
                url,
                subject,
                stream,
                create_stream,
                ..
            },
        ) => {
            // No arm existed: a config NATS sink was silently
            // ignored and the CLI defaults were used instead.
            merge_opt(&mut a.nats_url, url);
            merge_opt(&mut a.nats_subject, subject);
            merge_opt(&mut a.nats_stream, stream);
            merge_bool(&mut a.nats_create_stream, *create_stream);
        }
        #[cfg(feature = "elasticsearch")]
        (
            ReplicateDownstreamCommand::Elasticsearch(a),
            DownstreamSinkKind::Elasticsearch {
                url,
                index,
                id_field,
                ..
            },
        ) => {
            merge_opt(&mut a.es_url, &Some(url.clone()));
            merge_opt(&mut a.index, &Some(index.clone()));
            merge_opt(&mut a.id_field, id_field);
        }
        #[cfg(feature = "parquet")]
        (
            ReplicateDownstreamCommand::Parquet(a),
            DownstreamSinkKind::Parquet {
                output_dir,
                max_rows,
                flush_interval,
                compression,
            },
        ) => {
            merge_opt(&mut a.output_dir, output_dir);
            merge_opt(&mut a.max_rows, max_rows);
            merge_opt(&mut a.flush_interval, flush_interval);
            merge_opt(&mut a.compression, compression);
        }
        (
            ReplicateDownstreamCommand::Postgres(a),
            DownstreamSinkKind::Postgres {
                target_url,
                schema_map,
                batch_size,
                on_conflict,
            },
        ) => {
            merge_opt(&mut a.target_url, &Some(target_url.clone()));
            if a.schema_map.is_empty() {
                if let Some(mappings) = schema_map {
                    a.schema_map = mappings.clone();
                }
            }
            merge_opt(&mut a.batch_size, batch_size);
            if let Some(oc) = on_conflict {
                // Parse (and reject typos) even when the CLI wins, so a
                // bad config value never sits silently unvalidated.
                let parsed = OnConflict::from_config_str(oc).with_context(|| {
                    format!("Invalid on_conflict '{oc}' in config (expected do-nothing|error)")
                })?;
                if a.on_conflict.is_none() {
                    a.on_conflict = Some(parsed);
                }
            }
        }
        _ => {}
    }
    Ok(())
}

pub async fn run(
    base_url: String,
    mut args: ReplicateArgs,
    conn: Option<&Connection>,
    use_tls: bool,
    dlq_cfg: Option<&DlqConfig>,
) -> Result<()> {
    // Merge connection-level defaults into CLI args (CLI wins).
    let mut config_additional_sinks: Vec<DownstreamSinkKind> = Vec::new();
    let mut config_filters: Vec<String> = Vec::new();
    let mut config_drop_cols: Vec<String> = Vec::new();
    let mut config_rename: Vec<String> = Vec::new();
    let mut config_mask_cols: Vec<String> = Vec::new();
    let mut config_backfill: Vec<String> = Vec::new();
    if let Some(cfg) = conn.and_then(|c| c.replicate.as_ref()) {
        merge_opt(&mut args.slot, &cfg.slot);
        merge_vec(&mut args.publications, &cfg.publications);
        merge_vec(&mut args.tables, &cfg.tables);
        if args.ops.is_empty() && !cfg.ops.is_empty() {
            args.ops = parse_config_ops(&cfg.ops)?;
        }
        merge_bool(&mut args.temporary, cfg.temporary);
        merge_bool(&mut args.emit_txn_boundaries, cfg.emit_txn_boundaries);
        merge_bool(&mut args.emit_schema, cfg.emit_schema);
        merge_bool(&mut args.snapshot, cfg.snapshot);
        merge_opt(
            &mut args.slot_health_interval_secs,
            &cfg.slot_health_interval_secs,
        );
        merge_opt(
            &mut args.max_retained_wal_bytes,
            &cfg.max_retained_wal_bytes,
        );
        merge_bool(&mut args.slot_auto_drop, cfg.slot_auto_drop);
        if args.metrics_addr.is_none() {
            if let Some(addr) = &cfg.metrics_addr {
                args.metrics_addr = Some(addr.parse().with_context(|| {
                    format!("Invalid metrics_addr '{addr}' in config (expected host:port)")
                })?);
            }
        }
        merge_opt(
            &mut args.max_reconnect_attempts,
            &cfg.max_reconnect_attempts,
        );
        merge_opt(&mut args.reconnect_base_ms, &cfg.reconnect_base_ms);
        merge_opt(&mut args.reconnect_max_ms, &cfg.reconnect_max_ms);
        merge_opt(&mut args.buffer_events, &cfg.buffer_events);

        // Merge downstream sink defaults from config into CLI subcommand args.
        if let Some(sink_cfg) = &cfg.sink {
            merge_config_sink(&mut args.downstream, sink_cfg)?;
        }

        config_additional_sinks = cfg.additional_sinks.clone();
        config_filters = cfg.filters.clone();
        config_drop_cols = cfg.drop_cols.clone();
        config_rename = cfg.rename.clone();
        config_mask_cols = cfg.mask_cols.clone();
        config_backfill = cfg.backfill.clone();
        if args.backfill_state.is_none() {
            if let Some(path) = &cfg.backfill_state {
                args.backfill_state = Some(std::path::PathBuf::from(path));
            }
        }
    }

    validate_table_filters(&args.tables)?;
    validate_downstream_names(&args.downstream)?;
    crate::utils::validate_destination_name("--slot", args.slot.as_deref())?;
    for publication in &args.publications {
        crate::utils::validate_destination_name("--publication", Some(publication))?;
    }
    #[cfg(feature = "elasticsearch")]
    if let ReplicateDownstreamCommand::Elasticsearch(a) = &args.downstream {
        crate::utils::validate_id_field(a.id_field.as_deref())?;
    }
    if args.buffer_events == Some(0) {
        bail!("--buffer-events must be at least 1 (got 0)");
    }

    let row_filter = RowFilter::from_sources(&config_filters, &args.filters)?;
    if !row_filter.is_empty() {
        info!("Row-level WHERE filters active");
    }

    let transforms = ColumnTransforms::from_sources(
        &config_drop_cols,
        &config_rename,
        &config_mask_cols,
        &args.drop_cols,
        &args.rename,
        &args.mask_cols,
    )?;
    transforms.validate_where_columns(&row_filter)?;
    if !transforms.is_empty() {
        info!("Column transforms active");
    }

    // Parse/validate fan-out sinks before connecting to PostgreSQL:
    // a bad --sink (unknown param, mode=contract, ...) is an operator
    // error that should fail at startup, not after slot setup.
    for s in &args.additional_sinks {
        validate_replicate_sink_kind(&parse_sink_string(s)?)?;
    }
    for kind in &config_additional_sinks {
        validate_replicate_sink_kind(kind)?;
    }

    let slot_name = args.slot.clone().unwrap_or_else(|| "pgx_slot".to_string());

    if args.snapshot && args.temporary {
        bail!(concat!(
            "--snapshot cannot be combined with --temporary: a temporary slot dies with the ",
            "connection that created it, so it cannot survive the snapshot copy. ",
            "Use a permanent slot"
        ));
    }
    if args.snapshot && args.start_lsn.is_some() {
        bail!(concat!(
            "--snapshot cannot be combined with --start-lsn: the snapshot defines the ",
            "start position (the slot's consistent point)"
        ));
    }
    // CLI --backfill wins over config, like the other repeatable rules.
    let backfill_specs = snapshot::parse_backfill_specs(if args.backfill.is_empty() {
        &config_backfill
    } else {
        &args.backfill
    })?;
    if !backfill_specs.is_empty() {
        if args.snapshot {
            bail!(concat!(
                "--backfill cannot be combined with --snapshot: the initial snapshot ",
                "already copies every published row; backfill is for re-sending a ",
                "subset of an existing stream"
            ));
        }
        if args.reset_slot {
            bail!(concat!(
                "--backfill cannot be combined with --reset-slot: resetting loses the ",
                "stream position the backfill is meant to leave untouched; redo the ",
                "initial sync with --reset-slot --snapshot instead"
            ));
        }
        if args.temporary {
            bail!(concat!(
                "--backfill cannot be combined with --temporary: a temporary slot has ",
                "no durable stream position to resume after the backfill"
            ));
        }
        if args.start_lsn.is_some() {
            bail!(concat!(
                "--backfill cannot be combined with --start-lsn: backfill resumes ",
                "from the slot's confirmed position"
            ));
        }
    }
    if args.backfill_state.is_some() && backfill_specs.is_empty() {
        bail!("--backfill-state requires --backfill");
    }
    if args.slot_auto_drop && args.max_retained_wal_bytes.is_none() {
        bail!("--slot-auto-drop requires --max-retained-wal-bytes");
    }
    if args.slot_auto_drop && args.temporary {
        bail!(concat!(
            "--slot-auto-drop cannot be used with --temporary: dropping the slot between ",
            "reconnects would silently skip changes"
        ));
    }
    let slot_health_interval_secs = args.slot_health_interval_secs.unwrap_or(60);
    slot_monitor::validate_slot_monitor(
        slot_health_interval_secs,
        args.max_retained_wal_bytes,
        args.slot_auto_drop,
    )?;
    let monitor_cfg = slot_monitor::SlotMonitorConfig {
        slot_name: slot_name.clone(),
        interval: std::time::Duration::from_secs(slot_health_interval_secs),
        max_retained_wal_bytes: args.max_retained_wal_bytes,
        auto_drop: args.slot_auto_drop,
    };
    let max_reconnect_attempts = args.max_reconnect_attempts.unwrap_or(0);
    let reconnect_base_ms = args.reconnect_base_ms.unwrap_or(1000);
    let reconnect_max_ms = args.reconnect_max_ms.unwrap_or(60000);
    ReconnectConfig {
        max_attempts: max_reconnect_attempts,
        base_ms: reconnect_base_ms,
        max_ms: reconnect_max_ms,
    }
    .validate()?;
    // Resolve DLQ/retry before connecting anywhere: snapshot rows get
    // the same retry/dead-letter treatment as streamed events, and an
    // invalid retry policy must fail before any side effect.
    let dlq = args.dlq.resolve(dlq_cfg)?;
    let dlq_store = dlq.store;
    let retry_policy = dlq.retry;
    let sink = build_fan_out_sink(&args, &config_additional_sinks).await?;

    // Ops endpoint (opt-in): bound before snapshot/streaming so liveness
    // works during the initial copy; readiness flips when a session runs.
    let metrics: Option<Arc<metrics::Metrics>> =
        args.metrics_addr.map(|_| Arc::new(metrics::Metrics::new()));
    let metrics_handle = match (args.metrics_addr, &metrics) {
        (Some(addr), Some(m)) => Some(metrics::spawn_server(addr, m.clone()).await?.1),
        _ => None,
    };

    // Shutdown handlers installed before the snapshot/backfill phases so a
    // SIGTERM during the initial copy is handled cooperatively (slot
    // dropped / backfill cursor kept) instead of killing the process
    // mid-copy; the same watcher feeds the streaming session loop.
    let shutdown_rx = spawn_shutdown_watcher();

    // ── Initialize PostgresApplier if Postgres sink is selected ─────────────
    let pg_applier: Option<PostgresApplier> = match &args.downstream {
        ReplicateDownstreamCommand::Postgres(pg_args) => {
            let mut applier = PostgresApplier::connect(pg_args).await?;
            applier.set_metrics(metrics.clone());
            info!(target = %pg_args.target_url.as_deref().map(crate::utils::db::redact_url).unwrap_or_else(|| "<config>".to_string()), "PostgreSQL applier ready");
            Some(applier)
        }
        _ => None,
    };

    // ── 1. Parse connection URL ───────────────────────────────────────────────
    let db::ReplicationParts {
        host,
        port,
        user,
        password,
        database,
    } = db::replication_parts(&base_url)?;

    // ── 2. One-time control-plane setup ──────────────────────────────────────
    info!("Connecting to PostgreSQL…");

    let mgmt_connector = tls::build_tls(use_tls)?;
    let (mgmt_client, mgmt_conn) = db::connect_bounded(&base_url, mgmt_connector)
        .await
        .context("Failed to connect to PostgreSQL")?;
    tokio::spawn(async move {
        if let Err(e) = mgmt_conn.await {
            error!(error = %e, "Management connection error");
        }
    });

    // Verify wal_level = logical
    let rows = mgmt_client
        .query("SHOW wal_level", &[])
        .await
        .context("Failed to query wal_level")?;
    let wal_level: &str = rows[0].get(0);
    if wal_level != "logical" {
        bail!(
            "wal_level is '{wal_level}' \u{2014} logical replication requires 'logical'.\n\
             Set `wal_level = logical` in postgresql.conf and restart the server."
        );
    }

    // ── 3. Build the base ReplicationConfig (cloned per attempt) ─────────────
    let pub_names = args.publications.join(", ");

    let mut initial_lsn = match &args.start_lsn {
        Some(s) => {
            Lsn::parse(s).map_err(|e| anyhow::anyhow!("Invalid start LSN '{}': {}", s, e))?
        }
        None => Lsn::ZERO,
    };

    let mut base_cfg = ReplicationConfig {
        host,
        port,
        user,
        password,
        database,
        slot: slot_name.clone(),
        publication: pub_names.clone(),
        start_lsn: initial_lsn,
        temporary: args.temporary,
        use_tls,
        buffer_events: args
            .buffer_events
            .unwrap_or(crate::replication::client::DEFAULT_BUFFER_EVENTS),
        ..Default::default()
    };

    let session_config = ReplicateSessionConfig {
        emit_txn_boundaries: args.emit_txn_boundaries,
        emit_schema: args.emit_schema,
        tables: args.tables.clone(),
        ops: args.ops.clone(),
    };
    let pg_applier: Arc<tokio::sync::Mutex<Option<Box<dyn Applier>>>> = Arc::new(
        tokio::sync::Mutex::new(pg_applier.map(|a| Box::new(a) as Box<dyn Applier>)),
    );

    if let (Some(m), Some(store)) = (&metrics, &dlq_store) {
        m.set_dlq_store(store.clone());
    }

    // Slot lifecycle (once, before the retry loop).
    if args.reset_slot {
        warn!(slot = %slot_name, "Dropping slot (--reset-slot)");
        slot::drop_slot(&mgmt_client, &slot_name).await?;
    }
    if args.snapshot {
        // First sync only: an existing slot already has a stream position,
        // so copying again would duplicate rows. Fail loudly instead of
        // silently skipping the snapshot.
        if slot::slot_health(&mgmt_client, &slot_name).await?.is_some() {
            bail!(
                "replication slot '{slot_name}' already exists, so --snapshot cannot run: \
                 the slot already has a stream position and re-copying would duplicate \
                 rows. Drop --snapshot to resume streaming, or add --reset-slot to drop \
                 the slot and redo the initial sync"
            );
        }
        snapshot::ensure_publications_exist(&mgmt_client, &args.publications).await?;

        info!(slot = %slot_name, "Creating slot with EXPORT_SNAPSHOT for initial sync…");
        let snap_slot = SnapshotSlot::create(&base_cfg)
            .await
            .context("Failed to create replication slot with EXPORT_SNAPSHOT")?;
        info!(
            slot = %slot_name,
            consistent_point = %snap_slot.consistent_point,
            "Slot created; copying snapshot (writes during the copy arrive via WAL)"
        );

        // The exporting connection (snap_slot) stays open until the copy
        // transaction commits; only then is the snapshot importable no
        // longer needed and streaming can start at the consistent point.
        let delivery = snapshot::SnapshotDelivery {
            config: &session_config,
            row_filter: &row_filter,
            transforms: &transforms,
            sink: &sink,
            applier: &pg_applier,
            dlq: &dlq_store,
            retry: retry_policy,
            metrics: &metrics,
        };
        let copy_result = until_shutdown(&shutdown_rx, async {
            let connector = tls::build_tls(use_tls)?;
            let (mut copy_client, copy_conn) = db::connect_bounded(&base_url, connector)
                .await
                .context("Failed to connect for snapshot copy")?;
            tokio::spawn(async move {
                if let Err(e) = copy_conn.await {
                    error!(error = %e, "Snapshot copy connection error");
                }
            });
            snapshot::copy_snapshot(
                &mut copy_client,
                Some(&snap_slot.snapshot_name),
                Some(snap_slot.consistent_point),
                &args.publications,
                None,
                None,
                &delivery,
            )
            .await
        })
        .await;
        match copy_result {
            None => {
                // Stop requested mid-copy: same recovery as a copy failure.
                // Dropping the slot lets a plain rerun redo the initial
                // sync; keeping it would stream from the consistent point
                // with only part of the snapshot delivered.
                warn!(slot = %slot_name, "Shutdown during snapshot copy; dropping the new slot so a rerun redoes the initial sync");
                if let Err(drop_err) = slot::drop_slot(&mgmt_client, &slot_name).await {
                    warn!(error = %drop_err, "Failed to drop slot after interrupted snapshot");
                }
                if let Err(e) = sink.flush().await {
                    warn!(error = %e, "Failed to flush sink on shutdown");
                }
                if let Some(handle) = &metrics_handle {
                    handle.abort();
                }
                return Ok(());
            }
            Some(Ok(rows)) => {
                info!(
                    rows,
                    "Snapshot copy complete; streaming from consistent point"
                );
            }
            Some(Err(e)) => {
                // The slot was created by this run and nothing has streamed
                // yet; drop it so a plain retry can redo the initial sync.
                warn!(slot = %slot_name, "Snapshot copy failed; dropping the new slot");
                if let Err(drop_err) = slot::drop_slot(&mgmt_client, &slot_name).await {
                    warn!(error = %drop_err, "Failed to drop slot after snapshot failure");
                }
                return Err(e.context(
                    "snapshot copy failed (slot dropped; rows already delivered will be                      re-sent on retry)",
                ));
            }
        }
        initial_lsn = snap_slot.consistent_point;
        base_cfg.start_lsn = initial_lsn;
        drop(snap_slot);
    } else if !args.temporary {
        slot::ensure_slot(&mgmt_client, &slot_name, false).await?;
    }
    info!(slot = %slot_name, "Slot ready");

    // Partial backfill: re-send the requested subsets, then stream from
    // the slot's confirmed position as usual. The slot is neither created
    // nor advanced here; on failure the run aborts before streaming, and
    // a retry re-sends the same rows under the same stable event_ids.
    if !backfill_specs.is_empty() {
        snapshot::ensure_publications_exist(&mgmt_client, &args.publications).await?;
        info!(
            tables = backfill_specs.len(),
            "Partial backfill: re-sending matching rows before streaming resumes"
        );
        let delivery = snapshot::SnapshotDelivery {
            config: &session_config,
            row_filter: &row_filter,
            transforms: &transforms,
            sink: &sink,
            applier: &pg_applier,
            dlq: &dlq_store,
            retry: retry_policy,
            metrics: &metrics,
        };
        let started = std::time::Instant::now();
        let connector = tls::build_tls(use_tls)?;
        let (mut copy_client, copy_conn) = db::connect_bounded(&base_url, connector)
            .await
            .context("Failed to connect for backfill copy")?;
        tokio::spawn(async move {
            if let Err(e) = copy_conn.await {
                error!(error = %e, "Backfill copy connection error");
            }
        });
        let copy_result = until_shutdown(
            &shutdown_rx,
            snapshot::copy_snapshot(
                &mut copy_client,
                None,
                None,
                &args.publications,
                Some(&backfill_specs),
                args.backfill_state.as_deref(),
                &delivery,
            ),
        )
        .await;
        let Some(copy_result) = copy_result else {
            // Stop requested mid-backfill: the slot was never touched and
            // the --backfill-state cursor (if any) still points at the
            // last fully delivered chunk, so a rerun resumes; without a
            // state file the rerun re-sends under the same event_ids.
            warn!("Shutdown during partial backfill; slot untouched, rerun to resume/re-send");
            if let Err(e) = sink.flush().await {
                warn!(error = %e, "Failed to flush sink on shutdown");
            }
            if let Some(handle) = &metrics_handle {
                handle.abort();
            }
            return Ok(());
        };
        let rows = copy_result.context(
            "backfill copy failed (slot untouched; rows already delivered will be \
             re-sent on retry under the same event_ids)",
        )?;
        let elapsed = started.elapsed();
        info!(
            rows,
            elapsed_secs = elapsed.as_secs_f64(),
            rows_per_sec = if elapsed.as_secs_f64() > 0.0 {
                rows as f64 / elapsed.as_secs_f64()
            } else {
                0.0
            },
            "Partial backfill complete; streaming from slot position"
        );
    }

    // Startup slot health check (lost = fatal, unreserved/over-ceiling =
    // warn) and the background monitor. Temporary slots do not exist yet at
    // this point; the monitor picks them up once streaming creates them.
    if !args.temporary {
        slot_monitor::check_slot_at_startup(&mgmt_client, &monitor_cfg).await?;
    }
    let monitor_handle = if slot_health_interval_secs > 0 {
        Some(slot_monitor::spawn(
            base_url.clone(),
            use_tls,
            monitor_cfg,
            metrics.clone(),
        ))
    } else {
        None
    };

    // ── 4. Reconnection loop ──────────────────────────────────────────────────

    let resume_lsn = Arc::new(tokio::sync::Mutex::new(initial_lsn));

    let reconnect = ReconnectConfig {
        max_attempts: max_reconnect_attempts,
        base_ms: reconnect_base_ms,
        max_ms: reconnect_max_ms,
    };

    let sink_for_session = sink.clone();

    let session_result = session_loop::run(
        move |shutdown| {
            let session_config = session_config.clone();
            let sink = sink_for_session.clone();
            let base_cfg = base_cfg.clone();
            let row_filter = row_filter.clone();
            let transforms = transforms.clone();
            let pub_names = pub_names.clone();
            let resume_lsn = resume_lsn.clone();
            let pg_applier = pg_applier.clone();
            let dlq_store = dlq_store.clone();
            let metrics = metrics.clone();

            async move {
                let mut shutdown = shutdown;

                let start_lsn = *resume_lsn.lock().await;
                let repl_cfg = ReplicationConfig {
                    start_lsn,
                    ..base_cfg
                };

                info!(lsn = %start_lsn, publications = %pub_names, "Starting replication…");
                info!(sink = sink.name(), "Forwarding events — Ctrl-C to stop");

                let mut repl_client = match ReplicationClient::connect(repl_cfg).await {
                    Ok(c) => c,
                    Err(e) => {
                        error!(error = %e, "Failed to open replication connection");
                        return SessionExit::Reconnect;
                    }
                };

                // ── 5. Run one session (decode → filter → transform → deliver) ──
                let mut session = ReplicateSession::new(
                    session_config,
                    row_filter,
                    transforms,
                    sink,
                    pg_applier,
                    resume_lsn,
                    dlq_store,
                    retry_policy,
                    metrics,
                );
                session.run(&mut repl_client, &mut shutdown).await
            }
        },
        {
            let mut rx = shutdown_rx.clone();
            async move {
                if !*rx.borrow() {
                    let _ = rx.changed().await;
                }
            }
        },
        &reconnect,
    )
    .await;

    if let Some(handle) = monitor_handle {
        handle.abort();
    }
    if let Some(handle) = metrics_handle {
        handle.abort();
    }
    session_result?;

    if let Err(e) = sink.flush().await {
        warn!(error = %e, "Failed to flush sink on shutdown");
    }

    info!("Replication stream closed");
    Ok(())
}

#[cfg(test)]
mod merge_config_sink_tests {
    use super::*;

    // Config sink values fill gaps only: an explicit CLI destination
    // must never be silently rerouted by config (CLI wins, as
    // documented). Covers a broker arm and the ES arm, whose config
    // url/index are non-optional strings.
    #[test]
    fn config_sink_fills_gaps_but_never_overrides_cli() {
        #[cfg(feature = "rabbitmq")]
        {
            let mut cmd = ReplicateDownstreamCommand::Rabbitmq(RabbitmqArgs {
                amqp_url: None,
                exchange: Some("prod".to_string()),
                routing_key: None,
            });
            let cfg = DownstreamSinkKind::Rabbitmq {
                amqp_url: Some("amqp://cfg".to_string()),
                exchange: Some("dev".to_string()),
                routing_key: Some("cfg.key".to_string()),
                mode: None,
            };
            merge_config_sink(&mut cmd, &cfg).unwrap();
            let ReplicateDownstreamCommand::Rabbitmq(a) = &cmd else {
                panic!("variant changed");
            };
            assert_eq!(a.exchange.as_deref(), Some("prod"));
            assert_eq!(a.amqp_url.as_deref(), Some("amqp://cfg"));
            assert_eq!(a.routing_key.as_deref(), Some("cfg.key"));
        }
        #[cfg(feature = "elasticsearch")]
        {
            let mut cmd = ReplicateDownstreamCommand::Elasticsearch(ElasticsearchArgs {
                es_url: Some("http://cli:9200".to_string()),
                index: None,
                id_field: None,
            });
            let cfg = DownstreamSinkKind::Elasticsearch {
                url: "http://cfg:9200".to_string(),
                index: "cfg-index".to_string(),
                id_field: None,
                schema_dir: None,
            };
            merge_config_sink(&mut cmd, &cfg).unwrap();
            let ReplicateDownstreamCommand::Elasticsearch(a) = &cmd else {
                panic!("variant changed");
            };
            assert_eq!(a.es_url.as_deref(), Some("http://cli:9200"));
            assert_eq!(a.index.as_deref(), Some("cfg-index"));
        }
        // Postgres arm: explicit --on-conflict error / --batch-size
        // must not be weakened by config; gaps still fill.
        let mut cmd = ReplicateDownstreamCommand::Postgres(PostgresArgs {
            target_url: None,
            schema_map: Vec::new(),
            batch_size: Some(7),
            on_conflict: Some(OnConflict::Error),
        });
        let cfg = DownstreamSinkKind::Postgres {
            target_url: "postgres://cfg".to_string(),
            schema_map: None,
            batch_size: Some(1000),
            on_conflict: Some("do-nothing".to_string()),
        };
        merge_config_sink(&mut cmd, &cfg).unwrap();
        let ReplicateDownstreamCommand::Postgres(a) = &cmd else {
            panic!("variant changed");
        };
        assert_eq!(a.batch_size, Some(7));
        assert_eq!(a.on_conflict, Some(OnConflict::Error));
        assert_eq!(a.target_url.as_deref(), Some("postgres://cfg"));
        // A typo'd config on_conflict fails even when CLI wins.
        let cfg = DownstreamSinkKind::Postgres {
            target_url: "postgres://cfg".to_string(),
            schema_map: None,
            batch_size: None,
            on_conflict: Some("ignore".to_string()),
        };
        assert!(merge_config_sink(&mut cmd, &cfg).is_err());
        // Parquet arm: explicit --output-dir/--max-rows must not be
        // rerouted/resized by config; gaps still fill.
        #[cfg(feature = "parquet")]
        {
            let mut cmd = ReplicateDownstreamCommand::Parquet(parquet::ParquetArgs {
                output_dir: Some("./prod_archive".to_string()),
                max_rows: Some(7),
                flush_interval: None,
                compression: None,
            });
            let cfg = DownstreamSinkKind::Parquet {
                output_dir: Some("./dev_archive".to_string()),
                max_rows: Some(100_000),
                flush_interval: Some(60),
                compression: Some("zstd".to_string()),
            };
            merge_config_sink(&mut cmd, &cfg).unwrap();
            let ReplicateDownstreamCommand::Parquet(a) = &cmd else {
                panic!("variant changed");
            };
            assert_eq!(a.output_dir.as_deref(), Some("./prod_archive"));
            assert_eq!(a.max_rows, Some(7));
            assert_eq!(a.flush_interval, Some(60));
            assert_eq!(a.compression.as_deref(), Some("zstd"));
        }
        // --pretty with config pretty=false stays pretty.
        let mut cmd = ReplicateDownstreamCommand::Stdout(StdoutArgs { pretty: true });
        merge_config_sink(
            &mut cmd,
            &DownstreamSinkKind::Stdout {
                pretty: Some(false),
            },
        )
        .unwrap();
        let ReplicateDownstreamCommand::Stdout(a) = &cmd else {
            panic!("variant changed");
        };
        assert!(a.pretty);
    }
}
