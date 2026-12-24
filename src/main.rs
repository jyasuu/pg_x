mod commands;
mod consumer;
mod dlq;
mod downstream;
mod embed;
mod graphql;
mod replication;
mod utils;

use anyhow::Result;
use clap::{Parser, Subcommand};
#[cfg(feature = "mcp")]
use commands::mcp;
use commands::{
    consume, dlq as dlq_cmd, doctor, export, info, listen, profiles, psql, query, replicate,
};
use utils::config::Config;

/// pgx — PostgreSQL power CLI (beyond psql & pg_*)
#[derive(Parser)]
#[command(
    name = "pgx",
    version,
    about = "A feature-rich PostgreSQL CLI tool",
    long_about = None,
    arg_required_else_help = true,
)]
struct Cli {
    /// PostgreSQL connection URL
    /// e.g. postgres://user:pass@localhost:5432/mydb
    // Not global: a global --url collides with the webhook sinks'
    // own --url (same clap id/long), which silently overwrote this
    // connection string. -U belongs before the subcommand, as in
    // every documented example.
    #[arg(short = 'U', long = "url", env = "DATABASE_URL")]
    url: Option<String>,

    /// Named connection from ~/.pgx/config.toml
    #[arg(short = 'c', long = "conn", global = true)]
    connection: Option<String>,

    /// Emit logs as newline-delimited JSON (useful for log aggregators).
    /// Can also be set with PGX_LOG_JSON=1.
    #[arg(
        long = "log-json",
        env = "PGX_LOG_JSON",
        global = true,
        default_value_t = false
    )]
    log_json: bool,

    /// Enable TLS for the PostgreSQL connection.
    /// Requires building with --features tls.
    #[arg(long = "tls", global = true, default_value_t = false)]
    tls: bool,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Export SQL query results to Excel (.xlsx), CSV, JSON, Iceberg, or Elasticsearch
    Export(export::ExportArgs),

    /// Run a SQL query and display results in the terminal
    Query(query::QueryArgs),

    /// Show database / server information
    Info(info::InfoArgs),

    /// Subscribe to PostgreSQL NOTIFY channels and forward events to a downstream sink (at-most-once)
    Listen(listen::ListenArgs),

    /// Stream WAL changes via PostgreSQL logical replication (INSERT/UPDATE/DELETE)
    Replicate(replicate::ReplicateArgs),

    /// Open an interactive psql session (or run a command via psql)
    Psql(psql::PsqlArgs),

    /// Diagnose your pgx installation and environment
    Doctor(doctor::DoctorArgs),

    /// Manage pgx connection profiles
    Profiles(profiles::ProfilesArgs),

    /// GraphQL composition engine: validate and run named queries
    Graphql(commands::graphql::GraphqlArgs),

    /// Consume messages from a broker, compose GraphQL, and sink downstream
    Consume(Box<commands::consume::ConsumeArgs>),

    /// Inspect, replay, or purge the dead-letter queue (failed sink deliveries)
    Dlq(dlq_cmd::DlqArgs),

    /// Start an MCP (Model Context Protocol) server
    #[cfg(feature = "mcp")]
    Mcp(mcp::McpArgs),
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    // ── Initialise structured logging ─────────────────────────────────────────
    // Log level is controlled by RUST_LOG (defaults to "info").
    // JSON format is activated with --log-json or PGX_LOG_JSON=1.
    let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));

    if cli.log_json {
        tracing_subscriber::fmt()
            .json()
            .with_env_filter(env_filter)
            .with_current_span(false)
            .with_span_list(false)
            .with_writer(std::io::stderr)
            .init();
    } else {
        tracing_subscriber::fmt()
            .with_env_filter(env_filter)
            .with_target(false)
            .with_writer(std::io::stderr)
            .init();
    }

    // Resolve connection URL: flag > named connection > config default.
    // The (optional) connection name is used to look up sink defaults.
    // Doctor handles its own URL internally (no URL required for diagnosis).
    let cfg = Config::load()?;

    // ── Commands that don't need a URL ──────────────────────────────────────
    if matches!(cli.command, Commands::Dlq(_)) {
        let Commands::Dlq(d) = cli.command else {
            unreachable!()
        };
        return dlq_cmd::run(d, cfg.dlq.as_ref()).await;
    }
    match &cli.command {
        Commands::Doctor(d) => {
            return doctor::run(d, cli.url.clone(), cli.connection.clone()).await
        }
        Commands::Profiles(p) => return profiles::run(p),
        #[cfg(feature = "mcp")]
        Commands::Mcp(m) => {
            let (url, _conn_name) = cfg.resolve_from(cli.url, cli.connection)?;
            return mcp::run(url, m.clone(), cli.tls).await;
        }
        _ => {}
    }

    // ── Resolve connection URL and dispatch ──────────────────────────────────
    let (url, conn_name) = cfg.resolve_from(cli.url, cli.connection)?;
    let conn = conn_name.as_ref().and_then(|name| cfg.get(name));

    match cli.command {
        Commands::Export(args) => export::run(url, args, cli.tls).await,
        Commands::Query(args) => query::run(url, args, cli.tls).await,
        Commands::Info(args) => info::run(url, args, cli.tls).await,
        Commands::Listen(args) => {
            listen::run(url, args, conn, cli.tls, &cfg.resolvers, cfg.dlq.as_ref()).await
        }
        Commands::Replicate(args) => {
            replicate::run(url, args, conn, cli.tls, cfg.dlq.as_ref()).await
        }
        Commands::Psql(args) => psql::run(url, args),
        Commands::Consume(args) => {
            consume::run(
                url,
                *args,
                conn,
                cli.tls,
                &cfg.resolvers,
                &cfg.mutations,
                cfg.dlq.as_ref(),
            )
            .await
        }
        Commands::Graphql(args) => {
            commands::graphql::run(url, args, conn_name.as_deref(), cli.tls).await
        }
        _ => unreachable!(),
    }
}

#[cfg(all(test, feature = "webhook"))]
mod tests {
    use super::*;
    use clap::Parser;

    /// Regression: the webhook sink's `--url` shared clap arg id "url"
    /// with the global `-U/--url` database URL, so the webhook URL
    /// overwrote the connection string and replicate/listen webhook
    /// could never connect ("invalid connection string"). Found by
    /// running scripts/fault_sink_outage.sh against real PostgreSQL.
    #[test]
    fn webhook_url_does_not_overwrite_database_url() {
        let cli = Cli::try_parse_from([
            "pgx",
            "-U",
            "postgres://u:p@dbhost:5432/mydb",
            "replicate",
            "--slot",
            "s",
            "--publication",
            "p",
            "webhook",
            "--url",
            "http://127.0.0.1:9999/hook",
        ])
        .expect("parse replicate webhook");
        assert_eq!(
            cli.url.as_deref(),
            Some("postgres://u:p@dbhost:5432/mydb"),
            "database URL must survive the webhook --url"
        );
        let Commands::Replicate(args) = cli.command else {
            panic!("expected replicate command");
        };
        let replicate::ReplicateDownstreamCommand::Webhook(hook) = args.downstream else {
            panic!("expected webhook downstream");
        };
        assert_eq!(hook.url.as_deref(), Some("http://127.0.0.1:9999/hook"));
    }
}
