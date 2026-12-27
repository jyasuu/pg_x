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
    // Not global: a global -c collides with `psql -c` (SQL command),
    // which panics clap's debug assertions and is ambiguous in
    // release. -c belongs before the subcommand, as documented.
    #[arg(short = 'c', long = "conn")]
    connection: Option<String>,

    /// Emit logs as newline-delimited JSON (useful for log aggregators).
    /// Can also be set with PGX_LOG_JSON=1.
    #[arg(
        long = "log-json",
        env = "PGX_LOG_JSON",
        global = true,
        num_args = 0..=1,
        require_equals = true,
        default_value_t = false,
        default_missing_value = "true",
        value_parser = parse_bool_flag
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
    Replicate(Box<replicate::ReplicateArgs>),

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

/// Panic payloads are the one operator-facing surface the redactor did
/// not cover: the default hook prints the payload verbatim, and a panic
/// inside a client library (or an `expect` on its error) can embed a
/// credential URL just like the error chains `main` already redacts.
/// Install a hook that keeps the default shape (thread, location,
/// message, backtrace when requested) but passes the message through
/// the same redactor. Formatting is wrapped in `catch_unwind`: a hook
/// that panics would abort the process and lose the original message.
fn install_redacting_panic_hook() {
    std::panic::set_hook(Box::new(|info| {
        let thread = std::thread::current();
        let name = thread.name().unwrap_or("<unnamed>").to_string();
        let location = info
            .location()
            .map(|l| format!("{}:{}:{}", l.file(), l.line(), l.column()));
        let payload: Option<String> = info
            .payload()
            .downcast_ref::<&str>()
            .map(|s| (*s).to_string())
            .or_else(|| info.payload().downcast_ref::<String>().cloned());
        let rendered = std::panic::catch_unwind(|| {
            format_panic_message(&name, location.as_deref(), payload.as_deref())
        });
        match rendered {
            Ok(msg) => crate::eprintln_quiet!("{msg}"),
            Err(_) => crate::eprintln_quiet!("thread '{name}' panicked (message redaction failed)"),
        }
        let backtrace_on = ["RUST_BACKTRACE", "RUST_LIB_BACKTRACE"]
            .iter()
            .any(|k| std::env::var(k).is_ok_and(|v| v != "0"));
        if backtrace_on {
            crate::eprintln_quiet!("stack backtrace:\n{}", std::backtrace::Backtrace::capture());
        } else {
            crate::eprintln_quiet!(
                "note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace"
            );
        }
    }));
}

/// Central log redaction: every tracing event passes through this
/// writer before reaching stderr, so a call site that logs a library
/// error verbatim (`%e`, whose Display can embed a credential URL —
/// reqwest keeps the query string, AMQP/NATS the userinfo) cannot leak
/// a secret even if it forgets the per-call-site `redact_url`. The fmt
/// layer may split one event across several `write` calls, so bytes
/// are buffered until a newline and each complete line is redacted as
/// a whole; a secret split across writes is still caught. The buffer
/// is capped: a pathological newline-free stream is flushed (redacted)
/// in chunks rather than growing without bound.
struct RedactingMakeWriter;

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for RedactingMakeWriter {
    type Writer = RedactingWriter<std::io::Stderr>;

    fn make_writer(&'a self) -> Self::Writer {
        RedactingWriter {
            inner: std::io::stderr(),
            buf: Vec::new(),
        }
    }
}

struct RedactingWriter<W: std::io::Write> {
    inner: W,
    buf: Vec<u8>,
}

const REDACTING_WRITER_CAP: usize = 1 << 20;

impl<W: std::io::Write> RedactingWriter<W> {
    fn emit(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        let text = String::from_utf8_lossy(bytes);
        self.inner
            .write_all(dlq::redact_secrets_full(&text).as_bytes())
    }

    fn drain_complete_lines(&mut self) -> std::io::Result<()> {
        while let Some(pos) = self.buf.iter().position(|&b| b == b'\n') {
            let line: Vec<u8> = self.buf.drain(..=pos).collect();
            self.emit(&line)?;
        }
        if self.buf.len() >= REDACTING_WRITER_CAP {
            let chunk = std::mem::take(&mut self.buf);
            self.emit(&chunk)?;
        }
        Ok(())
    }
}

impl<W: std::io::Write> std::io::Write for RedactingWriter<W> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.buf.extend_from_slice(bytes);
        self.drain_complete_lines()?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        if !self.buf.is_empty() {
            let rest = std::mem::take(&mut self.buf);
            self.emit(&rest)?;
        }
        self.inner.flush()
    }
}

impl<W: std::io::Write> Drop for RedactingWriter<W> {
    fn drop(&mut self) {
        // The fmt layer drops the writer after each event; emit any
        // newline-free remainder instead of losing it.
        let _ = std::io::Write::flush(self);
    }
}

fn format_panic_message(thread: &str, location: Option<&str>, payload: Option<&str>) -> String {
    let at = location.map(|l| format!(" at {l}")).unwrap_or_default();
    let message = payload.unwrap_or("Box<dyn Any>");
    format!(
        "thread '{thread}' panicked{at}:\n{}",
        dlq::redact_secrets_full(message)
    )
}

#[tokio::main]
async fn main() {
    install_redacting_panic_hook();
    if let Err(e) = run().await {
        // The runtime's default `Error: {:?}` print would dump the full
        // anyhow chain unredacted; library errors embed credential URLs
        // (reqwest keeps the query string, AMQP/NATS errors the userinfo),
        // so the exit message goes through the same redactor as DLQ
        // last_error, without its length cap.
        crate::eprintln_quiet!("Error: {}", dlq::redact_secrets_full(&format!("{e:?}")));
        std::process::exit(1);
    }
    // One-shot operator output is block-buffered on pipes/files; an
    // ENOSPC hiding in the final buffer must fail the command rather
    // than exit 0 with truncated output (or panic in std's exit
    // flush). Streaming paths flush per event already, so this is a
    // no-op for them.
    utils::flush_stdout_or_exit();
}

/// Streaming commands keep Rust's default SIGPIPE-ignored disposition:
/// a stdout sink whose pipe closes must surface as a write error into
/// retry/DLQ (slot unacked, redelivery on restart), and broker client
/// libraries must see EPIPE as an error they can reconnect from, not
/// as process death. One-shot operator commands instead reset SIGPIPE
/// to the Unix default so `pgx query ... | head` ends quietly like
/// every other CLI instead of panicking inside `println!`
/// ("failed printing to stdout: Broken pipe", exit 101).
fn keeps_sigpipe_ignored(command: &Commands) -> bool {
    match command {
        Commands::Replicate(_) | Commands::Listen(_) | Commands::Consume(_) => true,
        #[cfg(feature = "mcp")]
        Commands::Mcp(_) => true,
        _ => false,
    }
}

#[cfg(unix)]
fn set_sigpipe_ignored(ignored: bool) {
    // SAFETY: signal() with a constant disposition; called at startup
    // before any worker threads spawn.
    unsafe {
        libc::signal(
            libc::SIGPIPE,
            if ignored {
                libc::SIG_IGN
            } else {
                libc::SIG_DFL
            },
        );
    }
}

#[cfg(not(unix))]
fn set_sigpipe_ignored(_ignored: bool) {}

/// `Cli::parse()` prints help/version/usage errors itself and exits,
/// discarding the write result: `pgx --help >/dev/full` exited 0 with
/// nothing delivered. Parse manually so a failed help/version write
/// fails the command like any other one-shot stdout failure, while
/// usage errors keep clap's exit code 2. SIGPIPE starts at the Unix
/// default so `--help | head` ends quietly; streaming commands get
/// the ignored disposition back before they run.
fn parse_cli() -> Cli {
    set_sigpipe_ignored(false);
    match Cli::try_parse() {
        Ok(cli) => {
            if keeps_sigpipe_ignored(&cli.command) {
                set_sigpipe_ignored(true);
            }
            cli
        }
        Err(err) => {
            let code = err.exit_code();
            // Clap echoes the rejected value (`invalid value '…' for
            // '--env …'`): for the KEY=VALUE args that value is
            // routinely a secret, and a bare entry may be the secret
            // itself. Render those errors with the value redacted;
            // everything else keeps clap's own printing (color, stream).
            let printed = match redacted_parse_error(&err) {
                Some(message) => {
                    use std::io::Write;
                    write!(std::io::stderr().lock(), "{message}")
                }
                None => err.print(),
            };
            std::process::exit(parse_error_exit_code(printed, code))
        }
    }
}

/// Bool flag values as operators actually write them in env vars and
/// systemd units. Clap's built-in bool parser accepts only
/// `true`/`false`, so the documented `PGX_LOG_JSON=1` (help text,
/// docs/systemd.md, docs/pgx.service) failed parsing with exit 2.
fn parse_bool_flag(value: &str) -> Result<bool, String> {
    match value.to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        _ => Err(format!(
            "invalid boolean '{value}' (expected true/false, 1/0, yes/no, or on/off)"
        )),
    }
}

/// Render a clap parse error with the rejected value redacted when it
/// belongs to a secret-bearing KEY=VALUE arg (`--env`, `--header`,
/// `--var`); `None` for every other error, which clap prints itself.
fn redacted_parse_error(err: &clap::Error) -> Option<String> {
    use clap::error::{ContextKind, ContextValue};
    let arg = match err.get(ContextKind::InvalidArg) {
        Some(ContextValue::String(arg)) => arg.as_str(),
        _ => return None,
    };
    if !(arg.starts_with("--env") || arg.starts_with("--header") || arg.starts_with("--var")) {
        return None;
    }
    let value = match err.get(ContextKind::InvalidValue) {
        Some(ContextValue::String(value)) => value.as_str(),
        _ => return None,
    };
    Some(
        err.render()
            .to_string()
            .replace(&format!("'{value}'"), "'<redacted>'"),
    )
}

fn parse_error_exit_code(print_result: std::io::Result<()>, clap_exit_code: i32) -> i32 {
    match print_result {
        Ok(()) => clap_exit_code,
        Err(e) => {
            crate::eprintln_quiet!("Error: failed to write command output: {e}");
            1
        }
    }
}

/// Resolve the log filter from `RUST_LOG`. Unset or empty means the
/// documented default (`info`); a value that fails to parse must not
/// silently become `info` — an operator who set `RUST_LOG=debg` (or a
/// directive this build rejects) would otherwise debug with the wrong
/// verbosity and no clue why. Warn on stderr and fall back, rather
/// than failing startup: `RUST_LOG` is often set globally for other
/// tools, and losing the CDC stream over a log typo is worse than
/// running at `info` with the warning visible.
fn env_filter_from(value: Option<&str>) -> (tracing_subscriber::EnvFilter, Option<String>) {
    let Some(value) = value.map(str::trim).filter(|v| !v.is_empty()) else {
        return (tracing_subscriber::EnvFilter::new("info"), None);
    };
    match tracing_subscriber::EnvFilter::try_new(value) {
        Ok(filter) => (filter, None),
        Err(e) => (
            tracing_subscriber::EnvFilter::new("info"),
            Some(format!(
                "warning: ignoring invalid RUST_LOG ({e}); falling back to \"info\""
            )),
        ),
    }
}

fn validate_no_global_connection_flags(
    command: &str,
    url: Option<&str>,
    connection: Option<&str>,
    tls: bool,
    database_url_env: Option<&str>,
) -> Result<()> {
    if tls {
        anyhow::bail!(
            "--tls has no effect on `pgx {command}` (it does not open the              database connection); remove it instead of assuming the              operation is TLS-protected"
        );
    }
    if let Some(name) = connection {
        anyhow::bail!(
            "-c/--conn {name} has no effect on `pgx {command}` (it does              not open the database connection); remove it instead of              assuming the operation is scoped to that profile"
        );
    }
    if let Some(url) = url {
        if Some(url) != database_url_env {
            anyhow::bail!(
                "-U/--url has no effect on `pgx {command}` (it does not                  open the database connection); remove it instead of                  assuming the operation targets that database"
            );
        }
    }
    Ok(())
}

async fn run() -> Result<()> {
    let cli = parse_cli();

    // ── Initialise structured logging ─────────────────────────────────────────
    // Log level is controlled by RUST_LOG (defaults to "info").
    // JSON format is activated with --log-json or PGX_LOG_JSON=1.
    let (env_filter, filter_warning) = env_filter_from(std::env::var("RUST_LOG").ok().as_deref());
    if let Some(warning) = filter_warning {
        crate::eprintln_quiet!("{}", dlq::redact_secrets_full(&warning));
    }

    if cli.log_json {
        tracing_subscriber::fmt()
            .json()
            .with_env_filter(env_filter)
            .with_current_span(false)
            .with_span_list(false)
            .with_writer(RedactingMakeWriter)
            .init();
    } else {
        tracing_subscriber::fmt()
            .with_env_filter(env_filter)
            .with_target(false)
            .with_writer(RedactingMakeWriter)
            .init();
    }

    // Resolve connection URL: flag > named connection > config default.
    // The (optional) connection name is used to look up sink defaults.
    // Doctor handles its own URL internally (no URL required for diagnosis).
    // Doctor first, before loading config: diagnosing a corrupt
    // config is its job, so a load error here must not kill it before
    // it can report INVALID. It loads (and reports) config itself.
    if let Commands::Doctor(d) = &cli.command {
        return doctor::run(d, cli.url.clone(), cli.connection.clone(), cli.tls).await;
    }

    // dlq/profiles never open the database connection the global
    // -U/-c/--tls flags describe; accepting them silently would let
    // `pgx -c prod dlq replay ...` look scoped to prod while it
    // operates on the local DLQ file. DATABASE_URL is ambient (set
    // for other commands in the same shell), so a -U value that
    // merely echoes it is exempt, matching the env-backed sink URL
    // exemptions elsewhere.
    match &cli.command {
        Commands::Dlq(_) => validate_no_global_connection_flags(
            "dlq",
            cli.url.as_deref(),
            cli.connection.as_deref(),
            cli.tls,
            std::env::var("DATABASE_URL").ok().as_deref(),
        )?,
        Commands::Profiles(_) => validate_no_global_connection_flags(
            "profiles",
            cli.url.as_deref(),
            cli.connection.as_deref(),
            cli.tls,
            std::env::var("DATABASE_URL").ok().as_deref(),
        )?,
        _ => {}
    }

    let cfg = Config::load()?;

    // ── Commands that don't need a URL ──────────────────────────────────────
    if matches!(cli.command, Commands::Dlq(_)) {
        let Commands::Dlq(d) = cli.command else {
            unreachable!()
        };
        return dlq_cmd::run(d, cfg.dlq.as_ref()).await;
    }
    match &cli.command {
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
            replicate::run(url, *args, conn, cli.tls, cfg.dlq.as_ref()).await
        }
        Commands::Psql(args) => psql::run(url, args, cli.tls),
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

#[cfg(test)]
mod panic_hook_tests {
    use super::format_panic_message;

    #[test]
    fn panic_message_redacts_credentials() {
        let msg = format_panic_message(
            "main",
            Some("src/x.rs:1:1"),
            Some("connect amqp://user:hunter2@broker/vhost failed token=abc123"),
        );
        assert!(!msg.contains("hunter2"), "{msg}");
        assert!(!msg.contains("abc123"), "{msg}");
        assert!(
            msg.contains("thread 'main' panicked at src/x.rs:1:1"),
            "{msg}"
        );
        // Non-string payloads keep the default hook's placeholder.
        assert!(format_panic_message("t", None, None).contains("Box<dyn Any>"));
    }

    #[test]
    fn global_connection_flags_fail_on_commands_that_ignore_them() {
        // dlq/profiles never open the database connection, so an
        // explicit -U/-c/--tls must fail instead of looking scoped.
        for command in ["dlq", "profiles"] {
            assert!(
                super::validate_no_global_connection_flags(
                    command,
                    Some("postgres://h/db"),
                    None,
                    false,
                    None
                )
                .is_err(),
                "{command} -U"
            );
            assert!(
                super::validate_no_global_connection_flags(
                    command,
                    None,
                    Some("prod"),
                    false,
                    None
                )
                .is_err(),
                "{command} -c"
            );
            assert!(
                super::validate_no_global_connection_flags(command, None, None, true, None)
                    .is_err(),
                "{command} --tls"
            );
            // Nothing given, and ambient DATABASE_URL echoed back
            // by clap's env binding, both stay legal.
            assert!(
                super::validate_no_global_connection_flags(command, None, None, false, None)
                    .is_ok()
            );
            assert!(super::validate_no_global_connection_flags(
                command,
                Some("postgres://h/db"),
                None,
                false,
                Some("postgres://h/db")
            )
            .is_ok());
        }
    }

    #[test]
    fn redacting_writer_masks_secrets_split_across_writes() {
        use std::io::Write as _;
        use std::sync::{Arc, Mutex};

        #[derive(Clone, Default)]
        struct Shared(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Shared {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let sink = Shared::default();
        {
            let mut w = super::RedactingWriter {
                inner: sink.clone(),
                buf: Vec::new(),
            };
            // One event split mid-secret across writes, then a second
            // line in the same write, then a newline-free remainder
            // flushed on drop.
            w.write_all(b"WARN connect postgres://u:hunt").unwrap();
            w.write_all(b"er2@db/mydb failed\nINFO token=<redacted> ok\n")
                .unwrap();
            w.write_all(b"tail password=hunter2").unwrap();
        }
        let out = String::from_utf8(sink.0.lock().unwrap().clone()).unwrap();
        assert!(!out.contains("hunter2"), "{out}");
        assert!(!out.contains("abc123"), "{out}");
        assert!(out.contains("WARN connect"), "{out}");
        assert!(out.contains("tail"), "{out}");
    }
}

#[cfg(all(test, unix))]
mod sigpipe_tests {
    use super::*;

    #[test]
    fn reset_sigpipe_restores_default_disposition() {
        // The Rust runtime starts with SIGPIPE ignored; the reset must
        // flip it to SIG_DFL. Restore SIG_IGN afterwards so the test
        // harness keeps its expected disposition.
        set_sigpipe_ignored(false);
        // SAFETY: signal() with constant dispositions, restored below.
        let previous = unsafe { libc::signal(libc::SIGPIPE, libc::SIG_IGN) };
        assert_eq!(previous, libc::SIG_DFL);
    }

    #[test]
    fn streaming_commands_keep_sigpipe_ignored() {
        let cli = Cli::try_parse_from(["pgx", "doctor"]).unwrap();
        assert!(!keeps_sigpipe_ignored(&cli.command));
        let cli = Cli::try_parse_from([
            "pgx",
            "replicate",
            "--slot",
            "s",
            "--publication",
            "p",
            "stdout",
        ])
        .unwrap();
        assert!(keeps_sigpipe_ignored(&cli.command));
    }

    #[test]
    fn parse_error_redacts_secret_bearing_values() {
        // Clap echoes the rejected value; for --env/--header/--var a
        // bare entry may be the secret itself and must not reach
        // stderr/logs. Other invalid values keep clap's message.
        for argv in [
            vec![
                "pgx",
                "replicate",
                "shell",
                "--command",
                "true",
                "--env",
                "bare-secret",
            ],
            // --header only exists with the webhook feature.
            #[cfg(feature = "webhook")]
            vec![
                "pgx",
                "replicate",
                "webhook",
                "--url",
                "http://h.example",
                "--header",
                "bare-secret",
            ],
            vec!["pgx", "graphql", "run", "q", "--var", "bare-secret"],
        ] {
            let err = Cli::try_parse_from(argv).err().expect("parse must fail");
            let rendered = redacted_parse_error(&err).expect("redacted rendering");
            assert!(!rendered.contains("bare-secret"), "{rendered}");
            assert!(rendered.contains("'<redacted>'"), "{rendered}");
        }
        let err = Cli::try_parse_from(["pgx", "replicate", "--buffer-events", "abc", "stdout"])
            .err()
            .expect("parse must fail");
        assert!(redacted_parse_error(&err).is_none());
    }

    #[test]
    fn parse_output_write_failure_fails_the_command() {
        // Help/version keep clap's 0 and usage errors its 2 only when
        // the text actually reached the operator; a failed write
        // (ENOSPC) must not report success.
        assert_eq!(parse_error_exit_code(Ok(()), 0), 0);
        assert_eq!(parse_error_exit_code(Ok(()), 2), 2);
        let failed = Err(std::io::Error::from_raw_os_error(libc::ENOSPC));
        assert_eq!(parse_error_exit_code(failed, 0), 1);
    }

    #[test]
    fn log_json_accepts_documented_env_values() {
        // PGX_LOG_JSON=1 is what the help text and systemd docs tell
        // operators to set; clap's bool parser rejected it (exit 2).
        for (value, expected) in [
            ("1", true),
            ("0", false),
            ("true", true),
            ("false", false),
            ("yes", true),
            ("no", false),
            ("on", true),
            ("off", false),
            ("TRUE", true),
        ] {
            assert_eq!(parse_bool_flag(value), Ok(expected), "{value}");
        }
        assert!(parse_bool_flag("banana").is_err());
        // The flag itself stays value-less and does not swallow the
        // subcommand; an explicit value requires `=`.
        let cli = Cli::try_parse_from(["pgx", "--log-json", "doctor"]).unwrap();
        assert!(cli.log_json);
        let cli = Cli::try_parse_from(["pgx", "--log-json=false", "doctor"]).unwrap();
        assert!(!cli.log_json);
        let cli = Cli::try_parse_from(["pgx", "doctor"]).unwrap();
        assert!(!cli.log_json);
    }

    #[test]
    fn invalid_rust_log_warns_instead_of_silent_info_fallback() {
        // Unset/empty is the documented default: no warning.
        for value in [None, Some(""), Some("  ")] {
            let (_, warning) = env_filter_from(value);
            assert!(warning.is_none(), "{value:?}");
        }
        // A valid directive is honoured without a warning.
        let (_, warning) = env_filter_from(Some("debug"));
        assert!(warning.is_none());
        // A typo must be loud: previously try_from_default_env's error
        // was swallowed and the process ran at info with no clue.
        let (_, warning) = env_filter_from(Some("debg=trace,!!!"));
        let warning = warning.expect("invalid RUST_LOG must warn");
        assert!(warning.contains("RUST_LOG"), "{warning}");
        assert!(warning.contains("info"), "{warning}");
    }

    #[test]
    fn cli_definition_has_no_flag_collisions() {
        // Global flags (--log-json/--tls, dlq --path) propagate into
        // every subcommand; a subcommand defining the same id/long/
        // short panics clap's debug assertions at runtime in debug
        // builds and is ambiguous in release (the global -c vs
        // `psql -c` collision shipped exactly that way). Run clap's
        // own whole-tree validation in the test suite so a new
        // collision fails CI instead of an operator's --help.
        use clap::CommandFactory;
        Cli::command().debug_assert();
    }

    #[test]
    fn every_clap_env_var_is_documented() {
        // docs/environment.md is the auditable list of every env var
        // pgx reads; a flag gaining an `env = "..."` binding without
        // a row there would silently widen the operator surface
        // (shared names like AMQP_URL feed several commands). Walk
        // the whole clap tree so new subcommands are covered too.
        use clap::CommandFactory;
        fn collect(cmd: &clap::Command, out: &mut std::collections::BTreeSet<String>) {
            for arg in cmd.get_arguments() {
                if let Some(env) = arg.get_env() {
                    out.insert(env.to_string_lossy().into_owned());
                }
            }
            for sub in cmd.get_subcommands() {
                collect(sub, out);
            }
        }
        let mut envs = std::collections::BTreeSet::new();
        collect(&Cli::command(), &mut envs);
        assert!(!envs.is_empty(), "clap tree exposed no env bindings");
        let doc = include_str!("../docs/environment.md");
        let missing: Vec<&String> = envs
            .iter()
            .filter(|env| !doc.contains(&format!("`{env}`")))
            .collect();
        assert!(
            missing.is_empty(),
            "env vars bound in clap but missing from docs/environment.md: {missing:?}"
        );
    }

    #[test]
    fn psql_dash_c_is_the_sql_command_not_the_connection() {
        // A global -c connection collided with psql's own -c: clap
        // debug assertions panicked on `pgx psql --help`.
        let cli =
            Cli::try_parse_from(["pgx", "-c", "myprofile", "psql", "-c", "select 1"]).unwrap();
        assert_eq!(cli.connection.as_deref(), Some("myprofile"));
        let Commands::Psql(args) = cli.command else {
            panic!("expected psql command");
        };
        assert_eq!(args.command.as_deref(), Some("select 1"));
    }
}
