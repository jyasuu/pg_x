#[cfg(feature = "elasticsearch")]
use anyhow::Context;
use anyhow::Result;
use clap::{Args, Subcommand, ValueEnum};

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, error, info, warn};

use crate::dlq::{deliver_with_retry, DeliveryOutcome, DlqArgs, DlqRecord, DlqStore};
use crate::downstream::{contract::NotifyEvent, sink::Downstream};
#[cfg(feature = "nats")]
use crate::utils::config::merge_bool;
use crate::utils::config::DlqConfig;
use crate::utils::config::{
    merge_opt, merge_vec, ChannelFullBehavior, Connection, DownstreamSinkKind, ResolverConfig,
};
use crate::utils::session_loop::{self, ReconnectConfig, SessionExit};
use crate::utils::signal::{parse_key_val, shutdown_signal};
use crate::utils::{db, tls};

/// Dead-peer detection for the NOTIFY session. `poll_message` on a
/// blackholed connection (NAT/firewall drop, silent host) never
/// returns, so without a periodic ping the listener sits connected-
/// looking forever while notifications are silently missed and the
/// reconnect loop never runs. A `SELECT 1` every interval, bounded,
/// turns that into a reconnect within interval + timeout.
const PING_INTERVAL: Duration = Duration::from_secs(30);
const PING_TIMEOUT: Duration = Duration::from_secs(10);
/// Bound for the LISTEN statements themselves (connect is already
/// bounded; a peer that stalls after connect must not hang startup).
const LISTEN_TIMEOUT: Duration = Duration::from_secs(30);

async fn bounded_within<T, E: Into<anyhow::Error>>(
    timeout: Duration,
    what: &str,
    fut: impl Future<Output = std::result::Result<T, E>>,
) -> Result<T> {
    match tokio::time::timeout(timeout, fut).await {
        Ok(result) => result.map_err(Into::into),
        Err(_) => Err(anyhow::anyhow!(
            "{what} timed out after {}s (silent peer?); discard the connection",
            timeout.as_secs()
        )),
    }
}

#[derive(Args)]
pub struct ListenArgs {
    /// NOTIFY channel(s) to subscribe to (repeatable: -C orders -C inventory)
    #[arg(short = 'C', long = "channel", required = true)]
    pub channels: Vec<String>,

    /// Maximum consecutive reconnect attempts before giving up (0 = infinite, default).
    /// In containerized environments, set to a small number (e.g. 5) and rely
    /// on your restart policy, OR set to 0 to retry forever inside the process.
    #[arg(long, env = "PGX_MAX_RECONNECT_ATTEMPTS")]
    pub max_reconnect_attempts: Option<u32>,

    /// Base reconnect delay in milliseconds (doubles each attempt, default 1000).
    #[arg(long, env = "PGX_RECONNECT_BASE_MS")]
    pub reconnect_base_ms: Option<u64>,

    /// Maximum reconnect delay cap in milliseconds (default 60000).
    #[arg(long, env = "PGX_RECONNECT_MAX_MS")]
    pub reconnect_max_ms: Option<u64>,

    /// Behavior when the internal notification channel is full.
    /// Options: block (waits for space), drop_oldest (default; drops the incoming
    /// notification when full — historical name; counted, logged, and
    /// dead-lettered when the DLQ is enabled), grow (large bounded buffer).
    #[arg(long)]
    pub channel_full_behavior: Option<ChannelFullBehavior>,

    #[command(flatten)]
    pub dlq: DlqArgs,

    #[command(subcommand)]
    pub downstream: DownstreamCommand,
}

#[derive(Subcommand)]
pub enum DownstreamCommand {
    /// Forward events to RabbitMQ (AMQP)
    #[cfg(feature = "rabbitmq")]
    Rabbitmq(RabbitmqArgs),

    /// Forward events to Apache Kafka
    #[cfg(feature = "kafka")]
    Kafka(KafkaArgs),

    /// Forward events to NATS JetStream
    #[cfg(feature = "nats")]
    Nats(NatsArgs),

    /// Forward events via HTTP webhook (POST)
    #[cfg(feature = "webhook")]
    Webhook(WebhookArgs),

    /// Forward events to a shell command
    Shell(ShellArgs),

    /// Execute GraphQL query and index result into Elasticsearch
    #[cfg(feature = "elasticsearch")]
    Elasticsearch(ElasticsearchArgs),
}

#[cfg(feature = "rabbitmq")]
#[derive(Args)]
pub struct RabbitmqArgs {
    /// AMQP URL (default: amqp://guest:guest@localhost:5672/%2F).
    #[arg(long, env = "AMQP_URL")]
    pub amqp_url: Option<String>,
    /// Exchange name (default: pgx).
    #[arg(long)]
    pub exchange: Option<String>,
    /// Routing key (default: pgx.notify).
    #[arg(long)]
    pub routing_key: Option<String>,
    #[arg(long, value_enum)]
    pub mode: Option<ForwardMode>,
}

#[cfg(feature = "kafka")]
#[derive(Args)]
pub struct KafkaArgs {
    /// Kafka brokers (default: localhost:9092).
    #[arg(long, env = "KAFKA_BROKERS")]
    pub brokers: Option<String>,
    /// Topic name (default: pgx-notify).
    #[arg(long)]
    pub topic: Option<String>,
    #[arg(long, value_enum)]
    pub mode: Option<ForwardMode>,
}

#[cfg(feature = "nats")]
#[derive(Args)]
pub struct NatsArgs {
    /// NATS URL (default: nats://localhost:4222).
    #[arg(long, env = "NATS_URL")]
    pub nats_url: Option<String>,
    /// Publish subject (default: pgx.notify).
    #[arg(long)]
    pub nats_subject: Option<String>,
    /// JetStream stream that captures the subject (default: pgx-events;
    /// used with --nats-create-stream).
    #[arg(long)]
    pub nats_stream: Option<String>,
    /// Create the stream if it does not exist.
    #[arg(long)]
    pub nats_create_stream: bool,
    #[arg(long, value_enum)]
    pub mode: Option<ForwardMode>,
}

#[cfg(feature = "webhook")]
#[derive(Args)]
pub struct WebhookArgs {
    /// Webhook URL. Required unless provided via config or WEBHOOK_URL env.
    // Distinct id from the global -U/--url; see replicate WebhookArgs.
    #[arg(long = "url", id = "webhook_url", env = "WEBHOOK_URL")]
    pub url: Option<String>,
    #[arg(long = "header", value_parser = parse_key_val)]
    pub headers: Vec<(String, String)>,
    #[arg(long, value_enum)]
    pub mode: Option<ForwardMode>,
}

#[derive(Args)]
pub struct ShellArgs {
    /// Shell command to execute. Required unless provided via config.
    #[arg(long)]
    pub command: Option<String>,
    #[arg(long = "env", value_parser = parse_key_val)]
    pub envs: Vec<(String, String)>,
    #[arg(long, value_enum)]
    pub mode: Option<ForwardMode>,
}

#[cfg(feature = "elasticsearch")]
#[derive(Args)]
pub struct ElasticsearchArgs {
    /// Elasticsearch URL (default: http://localhost:9200).
    #[arg(long, env = "ES_URL")]
    pub es_url: Option<String>,
    /// Elasticsearch index name (default: pgx).
    #[arg(long)]
    pub index: Option<String>,
    /// Field to use as document _id.
    #[arg(long)]
    pub id_field: Option<String>,
    /// Schema directory (defaults to ~/.pgx/schema).
    #[arg(long)]
    pub schema_dir: Option<String>,
}

#[derive(Clone, Copy, ValueEnum)]
pub enum ForwardMode {
    Simple,
    Contract,
}

impl std::str::FromStr for ForwardMode {
    type Err = String;
    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "simple" => Ok(Self::Simple),
            "contract" => Ok(Self::Contract),
            other => Err(format!(
                "unknown forward mode '{other}'; expected simple|contract"
            )),
        }
    }
}

/// Apply a config-file sink `mode` string. An unknown value is an
/// operator error and must fail loudly: silently keeping the CLI
/// default would forward in a different mode than configured.
/// Merge config `NAME=value` entries (shell envs, webhook headers)
/// into CLI args when the CLI gave none. These used to be silently
/// dropped on the listen path, so the sink ran without the variables
/// / Authorization header it was configured with. An entry without
/// `=` is an operator error and fails loudly (the entry itself is
/// not echoed: it may be a bare secret).
fn merge_config_kv(
    target: &mut Vec<(String, String)>,
    entries: &Option<Vec<String>>,
    what: &str,
) -> Result<()> {
    if target.is_empty() {
        if let Some(list) = entries {
            for entry in list {
                let (k, v) = entry.split_once('=').ok_or_else(|| {
                    anyhow::anyhow!("invalid {what} in config: expected NAME=value")
                })?;
                target.push((k.to_string(), v.to_string()));
            }
        }
    }
    Ok(())
}

fn apply_config_mode(slot: &mut Option<ForwardMode>, mode: &Option<String>) -> Result<()> {
    if let Some(m) = mode {
        // Parse even when the CLI already set a mode: a typo'd config
        // value is an operator error worth failing on, but a valid
        // config value never overrides an explicit CLI --mode.
        let parsed = m
            .parse::<ForwardMode>()
            .map_err(|e| anyhow::anyhow!("invalid listen sink mode in config: {e}"))?;
        if slot.is_none() {
            *slot = Some(parsed);
        }
    }
    Ok(())
}

impl ForwardMode {
    fn or_default(mode: Option<ForwardMode>) -> ForwardMode {
        mode.unwrap_or(ForwardMode::Simple)
    }
}

/// Reject empty channel / destination names after the config merge,
/// before connecting. An empty `--channel ''` makes LISTEN fail on
/// every session, which the session loop treats as reconnectable —
/// the process retries forever, healthy-looking, forwarding nothing.
/// An empty `--exchange ''` is AMQP's default exchange (publishes
/// silently reroute to the routing-key queue); empty topic/subject/
/// stream/index fail only after connecting. An empty `--routing-key`
/// stays legal (valid AMQP binding key).
fn validate_listen_names(args: &ListenArgs) -> Result<()> {
    for ch in &args.channels {
        crate::utils::validate_destination_name("--channel", Some(ch))?;
    }
    match &args.downstream {
        #[cfg(feature = "rabbitmq")]
        DownstreamCommand::Rabbitmq(a) => {
            crate::utils::validate_destination_name("--exchange", a.exchange.as_deref())?;
        }
        #[cfg(feature = "kafka")]
        DownstreamCommand::Kafka(a) => {
            crate::utils::validate_destination_name("--topic", a.topic.as_deref())?;
        }
        #[cfg(feature = "nats")]
        DownstreamCommand::Nats(a) => {
            crate::utils::validate_destination_name("--nats-subject", a.nats_subject.as_deref())?;
            crate::utils::validate_destination_name("--nats-stream", a.nats_stream.as_deref())?;
            if a.nats_stream.is_some() && !a.nats_create_stream {
                anyhow::bail!(
                    "--nats-stream has no effect without --nats-create-stream: \
                     publishing goes to the subject, and the stream name is only \
                     used when provisioning it. Add --nats-create-stream or drop \
                     --nats-stream"
                );
            }
        }
        #[cfg(feature = "elasticsearch")]
        DownstreamCommand::Elasticsearch(a) => {
            crate::utils::validate_destination_name("--index", a.index.as_deref())?;
        }
        _ => {}
    }
    Ok(())
}

/// Escape a channel name so it can be safely used in LISTEN "..."
fn escape_channel(ch: &str) -> String {
    ch.replace('"', "\"\"")
}

/// Merge a config-file sink into the CLI subcommand args. Explicit CLI
/// values win; config fills only fields the CLI left unset. (This used
/// to assign config values unconditionally for rabbitmq/kafka/nats and
/// mode, so `--exchange prod` with a config exchange silently
/// published to the config exchange.) A config sink of a different
/// kind than the CLI subcommand is ignored: the subcommand is an
/// explicit choice.
fn merge_sink_config(
    downstream: &mut DownstreamCommand,
    sink_cfg: &DownstreamSinkKind,
) -> Result<()> {
    match (downstream, sink_cfg) {
        (
            DownstreamCommand::Shell(a),
            DownstreamSinkKind::Shell {
                command,
                envs,
                mode,
            },
        ) => {
            merge_opt(&mut a.command, &Some(command.clone()));
            merge_config_kv(&mut a.envs, envs, "shell env")?;
            apply_config_mode(&mut a.mode, mode)?;
        }
        #[cfg(feature = "webhook")]
        (DownstreamCommand::Webhook(a), DownstreamSinkKind::Webhook { url, headers, mode }) => {
            merge_opt(&mut a.url, &Some(url.clone()));
            merge_config_kv(&mut a.headers, headers, "webhook header")?;
            apply_config_mode(&mut a.mode, mode)?;
        }
        #[cfg(feature = "rabbitmq")]
        (
            DownstreamCommand::Rabbitmq(a),
            DownstreamSinkKind::Rabbitmq {
                amqp_url,
                exchange,
                routing_key,
                mode,
            },
        ) => {
            merge_opt(&mut a.amqp_url, amqp_url);
            merge_opt(&mut a.exchange, exchange);
            merge_opt(&mut a.routing_key, routing_key);
            apply_config_mode(&mut a.mode, mode)?;
        }
        #[cfg(feature = "kafka")]
        (
            DownstreamCommand::Kafka(a),
            DownstreamSinkKind::Kafka {
                brokers,
                topic,
                mode,
            },
        ) => {
            merge_opt(&mut a.brokers, brokers);
            merge_opt(&mut a.topic, topic);
            apply_config_mode(&mut a.mode, mode)?;
        }
        #[cfg(feature = "nats")]
        (
            DownstreamCommand::Nats(a),
            DownstreamSinkKind::Nats {
                url,
                subject,
                stream,
                create_stream,
                mode,
            },
        ) => {
            merge_opt(&mut a.nats_url, url);
            merge_opt(&mut a.nats_subject, subject);
            merge_opt(&mut a.nats_stream, stream);
            merge_bool(&mut a.nats_create_stream, *create_stream);
            apply_config_mode(&mut a.mode, mode)?;
        }
        #[cfg(feature = "elasticsearch")]
        (
            DownstreamCommand::Elasticsearch(a),
            DownstreamSinkKind::Elasticsearch {
                url,
                index,
                id_field,
                schema_dir,
            },
        ) => {
            merge_opt(&mut a.es_url, &Some(url.clone()));
            merge_opt(&mut a.index, &Some(index.clone()));
            merge_opt(&mut a.id_field, id_field);
            merge_opt(&mut a.schema_dir, schema_dir);
        }
        // Mismatch — CLI subcommand doesn't match config sink type; CLI wins.
        _ => {}
    }
    Ok(())
}

pub async fn run(
    url: String,
    mut args: ListenArgs,
    conn: Option<&Connection>,
    use_tls: bool,
    resolvers: &HashMap<String, ResolverConfig>,
    dlq_cfg: Option<&DlqConfig>,
) -> Result<()> {
    // Merge connection-level defaults into CLI args (CLI wins).
    if let Some(cfg) = conn.and_then(|c| c.listen.as_ref()) {
        merge_vec(&mut args.channels, &cfg.channels);
        merge_opt(
            &mut args.max_reconnect_attempts,
            &cfg.max_reconnect_attempts,
        );
        merge_opt(&mut args.reconnect_base_ms, &cfg.reconnect_base_ms);
        merge_opt(&mut args.reconnect_max_ms, &cfg.reconnect_max_ms);

        merge_opt(&mut args.channel_full_behavior, &cfg.channel_full_behavior);

        // Merge downstream sink defaults from config into CLI subcommand
        // args. CLI values win; config only fills gaps.
        if let Some(sink_cfg) = &cfg.sink {
            merge_sink_config(&mut args.downstream, sink_cfg)?;
        }
    }

    validate_listen_names(&args)?;

    // Resolve optional reconnect parameters to final defaults.
    let max_reconnect_attempts = args.max_reconnect_attempts.unwrap_or(0);
    let reconnect_base_ms = args.reconnect_base_ms.unwrap_or(1000);
    let reconnect_max_ms = args.reconnect_max_ms.unwrap_or(60000);
    ReconnectConfig {
        max_attempts: max_reconnect_attempts,
        base_ms: reconnect_base_ms,
        max_ms: reconnect_max_ms,
    }
    .validate()?;

    // DLQ (enabled by default): sink failures retry with backoff, then the
    // event is persisted for `pgx dlq replay` instead of being lost —
    // `listen` has no broker/WAL to redeliver from. Resolved before the
    // sink is built so an invalid retry policy fails before connecting.
    let dlq = args.dlq.resolve(dlq_cfg)?;

    let sink: Arc<dyn Downstream> =
        build_downstream(&args.downstream, &url, use_tls, resolvers).await?;
    let dlq_store = dlq.store;
    let retry_policy = dlq.retry;
    let sink_target = downstream_target(&args.downstream);
    let sink_mode = downstream_mode(&args.downstream);
    let dropped_total = Arc::new(AtomicU64::new(0));

    let reconnect = ReconnectConfig {
        max_attempts: max_reconnect_attempts,
        base_ms: reconnect_base_ms,
        max_ms: reconnect_max_ms,
    };

    let args = Arc::new(args);

    // ── Session-loop: connect, forward events, reconnect with backoff ────────
    session_loop::run(
        move |shutdown| {
            let args = args.clone();
            let sink = sink.clone();
            let dlq_store = dlq_store.clone();
            let sink_target = sink_target.clone();
            let sink_mode = sink_mode.clone();
            let dropped_total = dropped_total.clone();
            let url = url.clone();
            let use_tls = use_tls;
            async move {
                let mut shutdown = shutdown;

                // ── Connect ───────────────────────────────────────────────────
                info!("Connecting to PostgreSQL…");

                let connector = match tls::build_tls(use_tls) {
                    Ok(c) => c,
                    Err(e) => return SessionExit::Fatal(e),
                };
                let (client, connection) = match db::connect_bounded(&url, connector).await {
                    Ok(pair) => pair,
                    Err(e) => {
                        error!(error = %e, "Connection failed");
                        return SessionExit::Reconnect;
                    }
                };

                // ── Drainer task ──────────────────────────────────────────────
                // THE BUG FIX: do NOT clone tx before spawning. Move the only sender
                // into the Drainer. When the Drainer exits (connection dies), the sole
                // tx is dropped, rx.recv() returns None, and the event loop breaks.
                //
                // The original code did `let tx = tx.clone()` inside spawn while keeping
                // the original tx alive in this scope. That left a live sender dangling
                // so rx.recv() would hang forever after the Drainer exited.
                let behavior = args.channel_full_behavior.clone().unwrap_or_default();
                let channel_capacity = match behavior {
                    ChannelFullBehavior::Grow => 100_000,
                    _ => 1024,
                };
                let (tx, mut rx) =
                    tokio::sync::mpsc::channel::<tokio_postgres::Notification>(channel_capacity);

                let drain_handle = {
                    let dlq_store = dlq_store.clone();
                    let sink_name = sink.name().to_string();
                    let sink_target = sink_target.clone();
                    let sink_mode = sink_mode.clone();
                    let dropped_total = dropped_total.clone();
                    tokio::spawn(async move {
                        let mut connection = connection;
                        loop {
                            let message = std::future::poll_fn(|cx| {
                                connection.poll_message(cx)
                            })
                            .await;
                            match message {
                                None => return,
                                Some(Ok(tokio_postgres::AsyncMessage::Notification(n))) => {
                                    match behavior {
                                        // True backpressure: wait for space.
                                        // (The previous implementation consumed
                                        // the notification, returned Pending with
                                        // no waker registered for channel space,
                                        // and lost the event.)
                                        ChannelFullBehavior::Block => {
                                            if tx.send(n).await.is_err() {
                                                return;
                                            }
                                        }
                                        ChannelFullBehavior::DropOldest
                                        | ChannelFullBehavior::Grow => {
                                            if let Err(e) = tx.try_send(n) {
                                                let n = match e {
                                                    tokio::sync::mpsc::error::TrySendError::Full(n) => n,
                                                    tokio::sync::mpsc::error::TrySendError::Closed(n) => n,
                                                };
                                                handle_dropped_notification(
                                                    n,
                                                    &behavior,
                                                    &dropped_total,
                                                    dlq_store.as_ref(),
                                                    &sink_name,
                                                    sink_target.as_deref(),
                                                    sink_mode.as_deref(),
                                                )
                                                .await;
                                            }
                                        }
                                    }
                                }
                                Some(Ok(_)) => {}
                                Some(Err(e)) => {
                                    error!(error = %e, "PostgreSQL connection error");
                                    return;
                                    // Drainer drops here -> tx dropped -> rx.recv() = None
                                }
                            }
                        }
                    })
                };
                // tx is fully moved into spawn — no copy remains in this scope.

                // ── LISTEN ────────────────────────────────────────────────────
                let mut listen_ok = true;
                for ch in &args.channels {
                    let escaped = escape_channel(ch);
                    match bounded_within(
                        LISTEN_TIMEOUT,
                        "LISTEN",
                        client.execute(&format!("LISTEN \"{escaped}\""), &[]),
                    )
                    .await
                    {
                        Ok(_) => info!(channel = %ch, "Listening on channel"),
                        Err(e) => {
                            error!(channel = %ch, error = %e, "LISTEN failed");
                            listen_ok = false;
                            break;
                        }
                    }
                }
                if !listen_ok {
                    drain_handle.abort();
                    return SessionExit::Reconnect;
                }

                info!(
                    sink = sink.name(),
                    "Forwarding events — Ctrl-C / SIGTERM to stop"
                );

                // ── Event loop ────────────────────────────────────────────────
                let mut ping = tokio::time::interval_at(
                    tokio::time::Instant::now() + PING_INTERVAL,
                    PING_INTERVAL,
                );
                ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    tokio::select! {
                        biased;

                        _ = shutdown.wait() => {
                            info!("Signal received, shutting down cleanly");
                            drain_handle.abort();
                            return SessionExit::Shutdown;
                        }

                        _ = ping.tick() => {
                            if let Err(e) = bounded_within(
                                PING_TIMEOUT,
                                "listen ping",
                                client.simple_query("SELECT 1"),
                            )
                            .await
                            {
                                warn!(error = %e, "Ping failed — connection presumed dead, reconnecting");
                                break;
                            }
                        }

                        maybe_n = rx.recv() => {
                            match maybe_n {
                                None => {
                                    // tx was dropped (Drainer exited) — connection is dead.
                                    warn!("Drainer channel closed — connection lost");
                                    break;
                                }
                                Some(n) => {
                                    let event = NotifyEvent {
                                        channel: n.channel().to_string(),
                                        payload: n.payload().to_string(),
                                        pid: n.process_id(),
                                    };

                                    debug!(
                                        channel = %event.channel,
                                        pid = event.pid,
                                        payload = %event.payload,
                                        "NOTIFY received"
                                    );

                                    let outcome = deliver_with_retry(
                                        &retry_policy,
                                        sink.name(),
                                        || sink.send(&event),
                                    )
                                    .await;
                                    if let DeliveryOutcome::Failed { attempts, error } = outcome {
                                        dead_letter_notify(
                                            dlq_store.as_ref(),
                                            sink.name(),
                                            sink_target.as_deref(),
                                            sink_mode.as_deref(),
                                            &event,
                                            attempts,
                                            &format!("{error:#}"),
                                            "sink_delivery_failed",
                                        )
                                        .await;
                                    }
                                }
                            }
                        }
                    }
                }

                // Drainer task completed — check for panics. On the
                // ping-failure path it is still polling the dead
                // connection; abort it instead of leaking one task
                // (and connection) per reconnect.
                if !drain_handle.is_finished() {
                    drain_handle.abort();
                }
                if drain_handle.is_finished() {
                    if let Err(e) = drain_handle.await {
                        if e.is_panic() {
                            error!("Drainer task panicked: {e}");
                        }
                    }
                }

                // The session ran healthily and then the connection was lost —
                // reset the failure counter so a stale retry budget is not
                // exhausted by a fresh drop.
                SessionExit::ReconnectAfterHealthy
            }
        },
        shutdown_signal(),
        &reconnect,
    )
    .await
}

#[allow(unused_variables)]
async fn build_downstream(
    cmd: &DownstreamCommand,
    url: &str,
    use_tls: bool,
    resolvers: &HashMap<String, ResolverConfig>,
) -> Result<Arc<dyn Downstream>> {
    match cmd {
        #[cfg(feature = "rabbitmq")]
        DownstreamCommand::Rabbitmq(a) => {
            use crate::downstream::rabbitmq::rabbitmq::{
                ContractRabbitMqDownstream, SimpleRabbitMqDownstream,
            };
            let amqp_url = a
                .amqp_url
                .as_deref()
                .unwrap_or("amqp://guest:guest@localhost:5672/%2F");
            let exchange = a.exchange.as_deref().unwrap_or("pgx");
            let routing_key = a.routing_key.as_deref().unwrap_or("pgx.notify");
            match ForwardMode::or_default(a.mode) {
                ForwardMode::Simple => Ok(Arc::new(
                    SimpleRabbitMqDownstream::connect(amqp_url, exchange, routing_key).await?,
                )),
                ForwardMode::Contract => Ok(Arc::new(
                    ContractRabbitMqDownstream::connect(amqp_url, exchange, routing_key).await?,
                )),
            }
        }

        #[cfg(feature = "kafka")]
        DownstreamCommand::Kafka(a) => {
            use crate::downstream::kafka::kafka::{ContractKafkaDownstream, SimpleKafkaDownstream};
            let brokers = a.brokers.as_deref().unwrap_or("localhost:9092");
            let topic = a.topic.as_deref().unwrap_or("pgx-notify");
            match ForwardMode::or_default(a.mode) {
                ForwardMode::Simple => {
                    Ok(Arc::new(SimpleKafkaDownstream::connect(brokers, topic)?))
                }
                ForwardMode::Contract => {
                    Ok(Arc::new(ContractKafkaDownstream::connect(brokers, topic)?))
                }
            }
        }

        #[cfg(feature = "nats")]
        DownstreamCommand::Nats(a) => {
            use crate::downstream::nats::nats::{ContractNatsDownstream, SimpleNatsDownstream};
            let nats_url = a.nats_url.as_deref().unwrap_or("nats://localhost:4222");
            let nats_subject = a.nats_subject.as_deref().unwrap_or("pgx.notify");
            let nats_stream = a.nats_stream.as_deref().unwrap_or("pgx-events");
            match ForwardMode::or_default(a.mode) {
                ForwardMode::Simple => Ok(Arc::new(
                    SimpleNatsDownstream::connect(
                        nats_url,
                        nats_subject,
                        nats_stream,
                        a.nats_create_stream,
                    )
                    .await?,
                )),
                ForwardMode::Contract => Ok(Arc::new(
                    ContractNatsDownstream::connect(
                        nats_url,
                        nats_subject,
                        nats_stream,
                        a.nats_create_stream,
                    )
                    .await?,
                )),
            }
        }

        #[cfg(feature = "webhook")]
        DownstreamCommand::Webhook(a) => {
            use crate::downstream::webhook::webhook::{
                ContractWebhookDownstream, SimpleWebhookDownstream,
            };
            let url = a.url.as_deref().unwrap_or_default();
            if url.is_empty() {
                anyhow::bail!("Webhook URL is required — provide --url, set WEBHOOK_URL env, or add sink.url in config");
            }
            let headers: HashMap<String, String> = a.headers.iter().cloned().collect();
            crate::downstream::delivery::webhook::validate_headers(&headers)?;
            match ForwardMode::or_default(a.mode) {
                ForwardMode::Simple => Ok(Arc::new(SimpleWebhookDownstream::new(url, headers))),
                ForwardMode::Contract => Ok(Arc::new(ContractWebhookDownstream::new(url, headers))),
            }
        }

        DownstreamCommand::Shell(a) => {
            use crate::downstream::shell::shell::ShellDownstream;
            let command = a.command.as_deref().unwrap_or_default();
            crate::downstream::delivery::shell::validate_shell_command(command)
                .map_err(|_| anyhow::anyhow!(
                    "Shell command is required — provide a non-empty --command or add sink.command in config"
                ))?;
            let base_env = crate::downstream::delivery::shell::validate_shell_envs(
                &a.envs,
                &[
                    "PGX_CHANNEL",
                    "PGX_PID",
                    "PGX_PAYLOAD",
                    "PGX_EVENT_TYPE",
                    "PGX_SCHEMA_VERSION",
                ],
            )?;
            let contract_mode = matches!(a.mode, Some(ForwardMode::Contract));
            Ok(Arc::new(ShellDownstream::new(
                command,
                base_env,
                contract_mode,
            )))
        }

        #[cfg(feature = "elasticsearch")]
        DownstreamCommand::Elasticsearch(a) => {
            use crate::downstream::elasticsearch::ElasticsearchDownstream;
            use crate::graphql::{pool::QueryConn, query::QueryLoader, schema::SchemaRegistry};
            use std::path::PathBuf;
            use std::sync::Arc;

            crate::utils::validate_id_field(a.id_field.as_deref())?;
            let pool = Arc::new(QueryConn::connect(url, use_tls).await?);
            let es_url = a.es_url.as_deref().unwrap_or("http://localhost:9200");
            let index = a.index.as_deref().unwrap_or("pgx");
            let schema_dir = a.schema_dir.as_ref().map(PathBuf::from);

            let schema = match &schema_dir {
                Some(p) => SchemaRegistry::load_from_dir(p)?,
                None => {
                    let home = dirs::home_dir().context("Cannot determine home directory")?;
                    let p = home.join(".pgx").join("schema");
                    SchemaRegistry::load_from_dir(&p)?
                }
            };
            let queries = Arc::new(QueryLoader::load(&schema)?);

            let ds = ElasticsearchDownstream::new(
                es_url,
                index,
                a.id_field.clone(),
                8,
                pool,
                queries,
                Arc::new(resolvers.clone()),
            )?;
            Ok(Arc::new(ds))
        }
    }
}

/// Non-secret sink target descriptor for DLQ records. Shell commands and
/// connection URLs (which embed passwords) are never recorded.
fn downstream_target(cmd: &DownstreamCommand) -> Option<String> {
    match cmd {
        #[cfg(feature = "rabbitmq")]
        DownstreamCommand::Rabbitmq(a) => Some(format!(
            "{}/{}",
            a.exchange.as_deref().unwrap_or("pgx"),
            a.routing_key.as_deref().unwrap_or("pgx.notify")
        )),
        #[cfg(feature = "kafka")]
        DownstreamCommand::Kafka(a) => Some(a.topic.clone().unwrap_or_else(|| "pgx-notify".into())),
        #[cfg(feature = "nats")]
        DownstreamCommand::Nats(a) => Some(
            a.nats_subject
                .clone()
                .unwrap_or_else(|| "pgx.notify".into()),
        ),
        #[cfg(feature = "webhook")]
        DownstreamCommand::Webhook(a) => a.url.clone(),
        DownstreamCommand::Shell(_) => None,
        #[cfg(feature = "elasticsearch")]
        DownstreamCommand::Elasticsearch(a) => {
            Some(a.index.clone().unwrap_or_else(|| "pgx".to_string()))
        }
    }
}

fn downstream_mode(cmd: &DownstreamCommand) -> Option<String> {
    let mode = match cmd {
        #[cfg(feature = "rabbitmq")]
        DownstreamCommand::Rabbitmq(a) => Some(ForwardMode::or_default(a.mode)),
        #[cfg(feature = "kafka")]
        DownstreamCommand::Kafka(a) => Some(ForwardMode::or_default(a.mode)),
        #[cfg(feature = "nats")]
        DownstreamCommand::Nats(a) => Some(ForwardMode::or_default(a.mode)),
        #[cfg(feature = "webhook")]
        DownstreamCommand::Webhook(a) => Some(ForwardMode::or_default(a.mode)),
        DownstreamCommand::Shell(a) => Some(ForwardMode::or_default(a.mode)),
        #[cfg(feature = "elasticsearch")]
        DownstreamCommand::Elasticsearch(_) => None,
    };
    mode.map(|m| match m {
        ForwardMode::Simple => "simple".to_string(),
        ForwardMode::Contract => "contract".to_string(),
    })
}

fn notify_record(
    sink_name: &str,
    sink_target: Option<&str>,
    sink_mode: Option<&str>,
    event: &NotifyEvent,
    attempts: u32,
    error: &str,
    reason: &str,
) -> DlqRecord {
    let mut record = DlqRecord::new(
        "listen",
        sink_name,
        serde_json::json!({
            "channel": event.channel,
            "payload": event.payload,
            "pid": event.pid,
        }),
        attempts,
        error,
    )
    .with_target(sink_target.map(|t| t.to_string()))
    .with_metadata("channel", event.channel.clone())
    .with_metadata("reason", reason);
    if let Some(mode) = sink_mode {
        record = record.with_metadata("mode", mode);
    }
    record
}

/// Persist a failed NOTIFY event to the DLQ, or log loudly that it is lost
/// (DLQ disabled or the DLQ write itself failed). Never silent.
#[allow(clippy::too_many_arguments)]
async fn dead_letter_notify(
    dlq_store: Option<&Arc<DlqStore>>,
    sink_name: &str,
    sink_target: Option<&str>,
    sink_mode: Option<&str>,
    event: &NotifyEvent,
    attempts: u32,
    error: &str,
    reason: &str,
) {
    match dlq_store {
        Some(store) => {
            let record = notify_record(
                sink_name,
                sink_target,
                sink_mode,
                event,
                attempts,
                error,
                reason,
            );
            let id = record.id.clone();
            match store.append_async(record).await {
                Ok(()) => error!(
                    sink = sink_name,
                    channel = %event.channel,
                    attempts,
                    dlq_id = %id,
                    dlq_path = %store.path().display(),
                    error = %error,
                    "Downstream delivery failed; event dead-lettered (replay with `pgx dlq replay`)"
                ),
                Err(e) => error!(
                    sink = sink_name,
                    channel = %event.channel,
                    attempts,
                    error = %error,
                    dlq_error = %e,
                    "Downstream delivery failed AND DLQ write failed; event is lost"
                ),
            }
        }
        None => error!(
            sink = sink_name,
            channel = %event.channel,
            attempts,
            error = %error,
            "Downstream delivery failed and DLQ is disabled; event is lost"
        ),
    }
}

/// A notification dropped because the internal channel was full: count it,
/// warn (first drop and every 100th, to avoid log flooding under overload),
/// and dead-letter it when the DLQ is enabled.
async fn handle_dropped_notification(
    n: tokio_postgres::Notification,
    behavior: &ChannelFullBehavior,
    dropped_total: &AtomicU64,
    dlq_store: Option<&Arc<DlqStore>>,
    sink_name: &str,
    sink_target: Option<&str>,
    sink_mode: Option<&str>,
) {
    let total = dropped_total.fetch_add(1, Ordering::SeqCst) + 1;
    if total == 1 || total.is_multiple_of(100) {
        warn!(
            dropped_total = total,
            behavior = %behavior,
            channel = %n.channel(),
            "Internal notification channel full; dropping notification (consider --channel-full-behavior block)"
        );
    }
    let event = NotifyEvent {
        channel: n.channel().to_string(),
        payload: n.payload().to_string(),
        pid: n.process_id(),
    };
    dead_letter_notify(
        dlq_store,
        sink_name,
        sink_target,
        sink_mode,
        &event,
        0,
        &format!("dropped: internal channel full ({behavior})"),
        "channel_full",
    )
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn ping_bound_times_out_on_silent_peer() {
        // A blackholed connection never answers SELECT 1; the bound
        // must fire so the session reconnects instead of missing
        // notifications forever.
        let err = bounded_within(
            Duration::from_secs(10),
            "listen ping",
            std::future::pending::<std::result::Result<(), anyhow::Error>>(),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("timed out"), "{err}");
    }

    #[tokio::test]
    async fn ping_bound_passes_through_success_and_error() {
        let ok: Result<u32> = bounded_within(Duration::from_secs(10), "listen ping", async {
            Ok::<u32, anyhow::Error>(7)
        })
        .await;
        assert_eq!(ok.unwrap(), 7);
        let err = bounded_within(Duration::from_secs(10), "listen ping", async {
            Err::<u32, _>(anyhow::anyhow!("connection closed"))
        })
        .await
        .unwrap_err();
        assert!(err.to_string().contains("connection closed"), "{err}");
    }

    #[test]
    fn config_kv_merge_fills_empty_cli_and_rejects_malformed() {
        // Config shell envs / webhook headers used to be dropped.
        let mut target: Vec<(String, String)> = Vec::new();
        merge_config_kv(
            &mut target,
            &Some(vec!["Authorization=Bearer x".into(), "A=b=c".into()]),
            "webhook header",
        )
        .unwrap();
        assert_eq!(
            target,
            vec![
                ("Authorization".to_string(), "Bearer x".to_string()),
                ("A".to_string(), "b=c".to_string())
            ]
        );
        // CLI wins: non-empty target is left alone.
        merge_config_kv(&mut target, &Some(vec!["C=d".into()]), "shell env").unwrap();
        assert_eq!(target.len(), 2);
        // No `=`: loud error, entry (possibly a bare secret) not echoed.
        let mut empty: Vec<(String, String)> = Vec::new();
        let err = merge_config_kv(&mut empty, &Some(vec!["bare-secret".into()]), "shell env")
            .unwrap_err();
        assert!(err.to_string().contains("NAME=value"), "{err}");
        assert!(!err.to_string().contains("bare-secret"), "{err}");
    }

    #[test]
    fn config_mode_typo_fails_instead_of_silent_default() {
        let mut mode = None;
        let err = apply_config_mode(&mut mode, &Some("contractt".to_string())).unwrap_err();
        assert!(err.to_string().contains("contractt"), "{err}");
        apply_config_mode(&mut mode, &Some("contract".to_string())).unwrap();
        assert!(matches!(mode, Some(ForwardMode::Contract)));
        apply_config_mode(&mut mode, &None).unwrap();
        assert!(matches!(mode, Some(ForwardMode::Contract)));
        // An explicit CLI --mode is never overridden by config, but a
        // typo'd config value still fails loudly.
        let mut cli = Some(ForwardMode::Simple);
        apply_config_mode(&mut cli, &Some("contract".to_string())).unwrap();
        assert!(matches!(cli, Some(ForwardMode::Simple)));
        assert!(apply_config_mode(&mut cli, &Some("contractt".to_string())).is_err());
    }

    // With no sink features compiled, Shell is the only variant and
    // the let-else below is irrefutable.
    #[allow(irrefutable_let_patterns)]
    #[test]
    fn config_sink_fills_gaps_but_never_overrides_cli() {
        // Shell is always compiled: explicit CLI command/mode survive a
        // config sink; unset fields are filled from config.
        let mut cmd = DownstreamCommand::Shell(ShellArgs {
            command: Some("cli-cmd".into()),
            envs: Vec::new(),
            mode: Some(ForwardMode::Simple),
        });
        merge_sink_config(
            &mut cmd,
            &DownstreamSinkKind::Shell {
                command: "config-cmd".into(),
                envs: Some(vec!["A=b".into()]),
                mode: Some("contract".into()),
            },
        )
        .unwrap();
        let DownstreamCommand::Shell(a) = &cmd else {
            panic!("expected shell downstream");
        };
        assert_eq!(a.command.as_deref(), Some("cli-cmd"));
        assert!(matches!(a.mode, Some(ForwardMode::Simple)));
        assert_eq!(a.envs, vec![("A".to_string(), "b".to_string())]);
        #[cfg(feature = "rabbitmq")]
        {
            // The original bug: --exchange prod with a config exchange
            // silently published to the config exchange.
            let mut cmd = DownstreamCommand::Rabbitmq(RabbitmqArgs {
                amqp_url: None,
                exchange: Some("prod".into()),
                routing_key: None,
                mode: None,
            });
            merge_sink_config(
                &mut cmd,
                &DownstreamSinkKind::Rabbitmq {
                    amqp_url: Some("amqp://config".into()),
                    exchange: Some("dev".into()),
                    routing_key: Some("rk".into()),
                    mode: Some("contract".into()),
                },
            )
            .unwrap();
            let DownstreamCommand::Rabbitmq(a) = &cmd else {
                panic!("expected rabbitmq downstream");
            };
            assert_eq!(a.exchange.as_deref(), Some("prod"));
            assert_eq!(a.amqp_url.as_deref(), Some("amqp://config"));
            assert_eq!(a.routing_key.as_deref(), Some("rk"));
            assert!(matches!(a.mode, Some(ForwardMode::Contract)));
        }
    }
    #[test]
    fn empty_channel_and_destination_names_fail_at_startup() {
        fn args(channels: Vec<String>, downstream: DownstreamCommand) -> ListenArgs {
            ListenArgs {
                channels,
                max_reconnect_attempts: None,
                reconnect_base_ms: None,
                reconnect_max_ms: None,
                channel_full_behavior: None,
                dlq: DlqArgs::default(),
                downstream,
            }
        }
        let shell = || {
            DownstreamCommand::Shell(ShellArgs {
                command: Some("cat".into()),
                envs: Vec::new(),
                mode: Some(ForwardMode::Simple),
            })
        };
        // Empty channel: LISTEN "" fails every session and the loop
        // reconnects forever, forwarding nothing.
        let err = validate_listen_names(&args(vec!["".into()], shell()))
            .unwrap_err()
            .to_string();
        assert!(err.contains("--channel"), "{err}");
        assert!(validate_listen_names(&args(vec!["orders".into()], shell())).is_ok());
        #[cfg(feature = "rabbitmq")]
        {
            let a = args(
                vec!["orders".into()],
                DownstreamCommand::Rabbitmq(RabbitmqArgs {
                    amqp_url: Some("amqp://localhost".into()),
                    exchange: Some("".into()),
                    routing_key: Some("".into()), // legal AMQP binding key
                    mode: Some(ForwardMode::Simple),
                }),
            );
            let err = validate_listen_names(&a).unwrap_err().to_string();
            assert!(err.contains("--exchange"), "{err}");
        }
        #[cfg(feature = "kafka")]
        {
            let a = args(
                vec!["orders".into()],
                DownstreamCommand::Kafka(KafkaArgs {
                    brokers: Some("localhost:9092".into()),
                    topic: Some("".into()),
                    mode: Some(ForwardMode::Simple),
                }),
            );
            assert!(validate_listen_names(&a).is_err());
        }
        #[cfg(feature = "nats")]
        {
            let a = args(
                vec!["orders".into()],
                DownstreamCommand::Nats(NatsArgs {
                    nats_url: Some("nats://localhost:4222".into()),
                    nats_subject: Some("pgx.notify".into()),
                    nats_stream: Some("pgx-events".into()),
                    nats_create_stream: false,
                    mode: Some(ForwardMode::Simple),
                }),
            );
            // Stream name without --nats-create-stream provisions
            // nothing; publishing goes to the subject alone.
            let err = validate_listen_names(&a).unwrap_err().to_string();
            assert!(err.contains("--nats-create-stream"), "{err}");
            let a = args(
                vec!["orders".into()],
                DownstreamCommand::Nats(NatsArgs {
                    nats_url: Some("nats://localhost:4222".into()),
                    nats_subject: Some("pgx.notify".into()),
                    nats_stream: Some("pgx-events".into()),
                    nats_create_stream: true,
                    mode: Some(ForwardMode::Simple),
                }),
            );
            assert!(validate_listen_names(&a).is_ok());
        }
        #[cfg(feature = "elasticsearch")]
        {
            let a = args(
                vec!["orders".into()],
                DownstreamCommand::Elasticsearch(ElasticsearchArgs {
                    es_url: None,
                    index: Some("".into()),
                    id_field: None,
                    schema_dir: None,
                }),
            );
            assert!(validate_listen_names(&a).is_err());
        }
    }
}
