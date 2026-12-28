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
    fn readme_feature_table_matches_cargo_toml() {
        // The README "Cargo features" table is how operators pick a
        // build (`--no-default-features --features ...`); a feature
        // missing from it (elasticsearch/embed/pretty shipped that
        // way) or a stale default mark misstates what a default
        // build contains — the footprint story operators rely on.
        // Compare the table against Cargo.toml's [features] both
        // ways: every feature has a row, every row is a feature,
        // and the ✅/❌ mark matches membership in `default`.
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let cargo =
            std::fs::read_to_string(root.join("Cargo.toml")).expect("Cargo.toml must be readable");
        let mut features = std::collections::BTreeSet::new();
        let mut defaults = std::collections::BTreeSet::new();
        let mut in_features = false;
        for line in cargo.lines() {
            let line = line.trim();
            if line.starts_with('[') {
                in_features = line == "[features]";
                continue;
            }
            if !in_features {
                continue;
            }
            let Some((name, _)) = line.split_once('=') else {
                continue;
            };
            let name = name.trim();
            if name == "default" {
                for quoted in line.split('"').skip(1).step_by(2) {
                    defaults.insert(quoted.to_string());
                }
            } else if !name.is_empty() {
                features.insert(name.to_string());
            }
        }
        assert!(
            features.len() > 5 && !defaults.is_empty(),
            "Cargo.toml [features] parse yielded {features:?} / {defaults:?}"
        );
        let readme =
            std::fs::read_to_string(root.join("README.md")).expect("README.md must be readable");
        let section = readme
            .split("## Cargo features")
            .nth(1)
            .expect("README must keep its Cargo features section");
        let mut rows = std::collections::BTreeMap::new();
        for line in section.lines() {
            if line.starts_with("## ") {
                break;
            }
            let cells: Vec<&str> = line.split('|').map(str::trim).collect();
            if cells.len() >= 4 {
                if let Some(name) = cells[1]
                    .strip_prefix('`')
                    .and_then(|rest| rest.strip_suffix('`'))
                {
                    rows.insert(name.to_string(), cells[2] == "✅");
                }
            }
        }
        let documented: std::collections::BTreeSet<&String> = rows.keys().collect();
        let declared: std::collections::BTreeSet<&String> = features.iter().collect();
        assert_eq!(
            documented, declared,
            "README Cargo features table vs Cargo.toml [features]"
        );
        for (name, marked_default) in &rows {
            assert_eq!(
                *marked_default,
                defaults.contains(name),
                "feature {name}: README default mark disagrees with Cargo.toml"
            );
        }
    }

    #[test]
    fn documented_shell_snippets_parse_as_bash() {
        // Operators copy fenced bash/sh snippets from README/docs
        // verbatim; an unbalanced quote or broken continuation in
        // one fails at paste time, not in CI. Feed every snippet
        // to `bash -n` (parse only, nothing executes), after
        // substituting the docs' `<placeholder>` convention with a
        // plain word — `<command>` is not valid shell until the
        // operator fills it in. The two self-declared historical
        // plans are exempt, as in the flag scan. Skips where bash
        // is absent (Windows); Linux CI is the guard.
        use std::io::Write;
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut sources = vec![root.join("README.md")];
        for entry in std::fs::read_dir(root.join("docs")).expect("docs/ must exist") {
            let path = entry.expect("docs entry").path();
            let name = path.file_name().unwrap_or_default().to_string_lossy();
            if name.ends_with(".md")
                && name != "replication-roadmap.md"
                && name != "mcp-implementation.md"
            {
                sources.push(path);
            }
        }
        fn substitute_placeholders(snippet: &str) -> String {
            let mut out = String::with_capacity(snippet.len());
            let mut rest = snippet;
            while let Some(open) = rest.find('<') {
                let tail = &rest[open + 1..];
                let placeholder = tail.find('>').and_then(|close| {
                    let inner = &tail[..close];
                    (!inner.is_empty()
                        && !inner
                            .chars()
                            .any(|c| c.is_whitespace() || "<>\"'".contains(c))
                        && !out.ends_with('<'))
                    .then_some(close)
                });
                match placeholder {
                    Some(close) => {
                        out.push_str(&rest[..open]);
                        out.push_str("placeholder");
                        rest = &tail[close + 1..];
                    }
                    None => {
                        out.push_str(&rest[..open + 1]);
                        rest = tail;
                    }
                }
            }
            out.push_str(rest);
            out
        }
        let mut checked = 0usize;
        for source in &sources {
            let text = std::fs::read_to_string(source)
                .unwrap_or_else(|e| panic!("{source:?} must be readable: {e}"));
            let lines: Vec<&str> = text.lines().collect();
            let mut i = 0;
            while i < lines.len() {
                let trimmed = lines[i].trim_start();
                let indent = lines[i].len() - trimmed.len();
                let is_shell = ["```bash", "```sh", "```shell", "```console"]
                    .iter()
                    .any(|fence| trimmed.trim_end() == *fence);
                if !is_shell {
                    i += 1;
                    continue;
                }
                let start = i + 2; // 1-based line of first body line
                let mut body = String::new();
                i += 1;
                while i < lines.len() && lines[i].trim() != "```" {
                    body.push_str(lines[i].get(indent..).unwrap_or(lines[i]));
                    body.push('\n');
                    i += 1;
                }
                i += 1;
                let mut child = match std::process::Command::new("bash")
                    .arg("-n")
                    .stdin(std::process::Stdio::piped())
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::piped())
                    .spawn()
                {
                    Ok(child) => child,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => return,
                    Err(e) => panic!("spawning bash -n: {e}"),
                };
                child
                    .stdin
                    .take()
                    .expect("piped stdin")
                    .write_all(substitute_placeholders(&body).as_bytes())
                    .expect("feeding snippet to bash -n");
                let output = child.wait_with_output().expect("bash -n must finish");
                assert!(
                    output.status.success(),
                    "{source:?}:{start} shell snippet does not parse: {}\n{body}",
                    String::from_utf8_lossy(&output.stderr)
                );
                checked += 1;
            }
        }
        assert!(
            checked > 30,
            "only {checked} shell snippets found; fence parser broken?"
        );
    }

    #[test]
    fn documented_sql_snippets_are_well_formed_statements() {
        // Operators paste fenced sql snippets from README/docs into
        // psql verbatim. There is no SQL parser dependency to lean
        // on (and none is worth adding for docs), so this pins the
        // shape that paste-time failures actually take: every
        // statement is `;`-terminated, starts with a real SQL verb,
        // has balanced parentheses and single quotes, and carries
        // no ellipsis placeholder. A postgresql.conf line hiding in
        // a sql fence (unterminated, no verb) fails here, which is
        // how the prerequisites block got split into ini + sql.
        // The two self-declared historical plans are exempt, as in
        // the other documentation scans.
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut sources = vec![root.join("README.md")];
        for entry in std::fs::read_dir(root.join("docs")).expect("docs/ must exist") {
            let path = entry.expect("docs entry").path();
            let name = path.file_name().unwrap_or_default().to_string_lossy();
            if name.ends_with(".md")
                && name != "replication-roadmap.md"
                && name != "mcp-implementation.md"
            {
                sources.push(path);
            }
        }
        const VERBS: &[&str] = &[
            "ALTER", "CREATE", "DELETE", "DROP", "GRANT", "INSERT", "REVOKE", "SELECT", "TRUNCATE",
            "UPDATE",
        ];
        let mut blocks = 0usize;
        let mut statements = 0usize;
        for source in &sources {
            let text = std::fs::read_to_string(source)
                .unwrap_or_else(|e| panic!("{source:?} must be readable: {e}"));
            let lines: Vec<&str> = text.lines().collect();
            let mut i = 0;
            while i < lines.len() {
                if lines[i].trim() != "```sql" {
                    i += 1;
                    continue;
                }
                let start = i + 2; // 1-based line of first body line
                let mut body = String::new();
                i += 1;
                while i < lines.len() && lines[i].trim() != "```" {
                    body.push_str(lines[i]);
                    body.push('\n');
                    i += 1;
                }
                i += 1;
                blocks += 1;
                // Drop whole-line `--` comments, then split on `;`
                // outside single quotes ('' is an escaped quote).
                let uncommented: String = body
                    .lines()
                    .filter(|line| !line.trim_start().starts_with("--"))
                    .collect::<Vec<_>>()
                    .join("\n");
                assert!(
                    !uncommented.contains('\u{2026}'),
                    "{source:?}:{start} sql snippet contains an ellipsis placeholder:\n{body}"
                );
                let mut chunks: Vec<String> = Vec::new();
                let mut current = String::new();
                let mut chars = uncommented.chars().peekable();
                let mut in_quote = false;
                while let Some(ch) = chars.next() {
                    match ch {
                        '\'' => {
                            current.push(ch);
                            if in_quote && chars.peek() == Some(&'\'') {
                                current.push(chars.next().expect("peeked quote"));
                            } else {
                                in_quote = !in_quote;
                            }
                        }
                        ';' if !in_quote => {
                            chunks.push(std::mem::take(&mut current));
                        }
                        _ => current.push(ch),
                    }
                }
                assert!(
                    !in_quote,
                    "{source:?}:{start} sql snippet has an unbalanced single quote:\n{body}"
                );
                assert!(
                    current.trim().is_empty(),
                    "{source:?}:{start} sql snippet has an unterminated statement \
                     (missing `;`, or a non-SQL line in a sql fence): {}\n{body}",
                    current.trim()
                );
                for chunk in &chunks {
                    let stmt = chunk.trim();
                    assert!(
                        !stmt.is_empty(),
                        "{source:?}:{start} sql snippet has an empty statement:\n{body}"
                    );
                    let verb = stmt
                        .split_whitespace()
                        .next()
                        .unwrap_or_default()
                        .to_ascii_uppercase();
                    assert!(
                        VERBS.contains(&verb.as_str()),
                        "{source:?}:{start} sql statement starts with {verb:?}, \
                         not a known SQL verb:\n{stmt}"
                    );
                    let mut depth = 0i32;
                    let mut quoted = false;
                    let mut stmt_chars = stmt.chars().peekable();
                    while let Some(ch) = stmt_chars.next() {
                        match ch {
                            '\'' => {
                                if quoted && stmt_chars.peek() == Some(&'\'') {
                                    stmt_chars.next();
                                } else {
                                    quoted = !quoted;
                                }
                            }
                            '(' if !quoted => depth += 1,
                            ')' if !quoted => depth -= 1,
                            _ => {}
                        }
                        assert!(
                            depth >= 0,
                            "{source:?}:{start} sql statement closes a paren it \
                             never opened:\n{stmt}"
                        );
                    }
                    assert_eq!(
                        depth, 0,
                        "{source:?}:{start} sql statement has unbalanced parentheses:\n{stmt}"
                    );
                    statements += 1;
                }
            }
        }
        assert!(
            blocks >= 4 && statements >= 8,
            "only {blocks} sql blocks / {statements} statements found; fence parser broken?"
        );
    }

    #[test]
    fn documented_internal_links_resolve() {
        // README/docs cross-link heavily (guarantee table -> failure
        // modes, README -> footprint/managed-postgres/...). A renamed
        // file or retitled heading silently breaks those links for
        // operators; nothing checked them. Every relative markdown
        // link must resolve to an existing file, and a `#fragment`
        // must match a heading anchor (GitHub slug rules, duplicate
        // headings suffixed -1, -2, ...) in the target. External
        // URLs are out of scope (no network in tests). The two
        // self-declared historical plans are exempt, as in the flag
        // scan.
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut sources = vec![root.join("README.md")];
        for entry in std::fs::read_dir(root.join("docs")).expect("docs/ must exist") {
            let path = entry.expect("docs entry").path();
            let name = path.file_name().unwrap_or_default().to_string_lossy();
            if name.ends_with(".md")
                && name != "replication-roadmap.md"
                && name != "mcp-implementation.md"
            {
                sources.push(path);
            }
        }
        fn anchors(text: &str) -> std::collections::BTreeSet<String> {
            let mut seen: std::collections::BTreeMap<String, usize> =
                std::collections::BTreeMap::new();
            let mut out = std::collections::BTreeSet::new();
            for line in text.lines() {
                let hashes = line.chars().take_while(|c| *c == '#').count();
                if hashes == 0 || hashes > 6 || !line[hashes..].starts_with(' ') {
                    continue;
                }
                let slug: String = line[hashes..]
                    .trim()
                    .trim_matches('`')
                    .to_lowercase()
                    .chars()
                    .filter(|c| c.is_alphanumeric() || matches!(c, '-' | '_' | ' '))
                    .collect::<String>()
                    .replace(' ', "-");
                let count = seen.entry(slug.clone()).or_insert(0);
                out.insert(if *count == 0 {
                    slug
                } else {
                    format!("{slug}-{count}")
                });
                *count += 1;
            }
            out
        }
        let mut checked = 0usize;
        for source in &sources {
            let text = std::fs::read_to_string(source)
                .unwrap_or_else(|e| panic!("{source:?} must be readable: {e}"));
            for (lineno, line) in text.lines().enumerate() {
                let mut rest = line;
                while let Some(open) = rest.find("](") {
                    let tail = &rest[open + 2..];
                    let Some(close) = tail.find(')') else { break };
                    let target = tail[..close].trim();
                    rest = &tail[close + 1..];
                    if target.contains("://")
                        || target.starts_with("mailto:")
                        || target.contains(char::is_whitespace)
                    {
                        continue;
                    }
                    checked += 1;
                    let (path_part, fragment) = match target.split_once('#') {
                        Some((p, f)) => (p, Some(f)),
                        None => (target, None),
                    };
                    let resolved = if path_part.is_empty() {
                        source.clone()
                    } else {
                        source.parent().unwrap().join(path_part)
                    };
                    assert!(
                        resolved.exists(),
                        "{source:?}:{} link {target:?} resolves to missing {resolved:?}",
                        lineno + 1
                    );
                    if let Some(fragment) = fragment {
                        if resolved.extension().is_some_and(|e| e == "md") {
                            let target_text = std::fs::read_to_string(&resolved)
                                .unwrap_or_else(|e| panic!("{resolved:?} unreadable: {e}"));
                            assert!(
                                anchors(&target_text).contains(fragment),
                                "{source:?}:{} link {target:?}: no heading anchor \
                                 #{fragment} in {resolved:?}",
                                lineno + 1
                            );
                        }
                    }
                }
            }
        }
        assert!(
            checked >= 40,
            "only {checked} internal links found; link parser broken?"
        );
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
    fn every_documented_env_var_is_read_by_the_code() {
        // The test above guards clap -> docs; nothing guarded the
        // reverse. Removing the last reader of an env var (a clap
        // binding, a std::env::var lookup, a shell-sink variable
        // pgx sets for its child) would leave docs/environment.md
        // telling operators to set a variable nothing reads — the
        // failure is silent, the setting just does nothing. Every
        // backticked ALL_CAPS name in the doc must appear as a
        // quoted string literal somewhere under src/ (feature-gated
        // readers count: the source scan is feature-independent,
        // so this runs in every build). Quoted, not bare, so a
        // leftover comment naming the variable does not keep a
        // dead row alive.
        let doc = include_str!("../docs/environment.md");
        let mut documented = std::collections::BTreeSet::new();
        for token in doc.split('`') {
            if token.len() >= 3
                && token
                    .chars()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
                && token.chars().next().is_some_and(|c| c.is_ascii_uppercase())
            {
                documented.insert(token.to_string());
            }
        }
        assert!(
            documented.len() > 40,
            "environment.md yielded only {} names; parser broken?",
            documented.len()
        );
        fn scan(dir: &std::path::Path, out: &mut String) {
            for entry in std::fs::read_dir(dir).expect("src/ must exist") {
                let path = entry.expect("src entry").path();
                if path.is_dir() {
                    scan(&path, out);
                } else if path.extension().is_some_and(|ext| ext == "rs") {
                    out.push_str(
                        &std::fs::read_to_string(&path).expect("source file must be UTF-8"),
                    );
                }
            }
        }
        let mut sources = String::new();
        scan(
            &std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
            &mut sources,
        );
        let dead: Vec<&String> = documented
            .iter()
            .filter(|name| !sources.contains(&format!("\"{name}\"")))
            .collect();
        assert!(
            dead.is_empty(),
            "env vars documented in docs/environment.md but read nowhere in src/: {dead:?}"
        );
    }

    #[test]
    fn every_env_var_read_or_set_in_code_is_documented() {
        // The clap test above only sees env bindings on flags. Vars
        // read directly (TLS material, Kafka properties, RUST_LOG)
        // and vars pgx sets for shell children bypass clap, so a new
        // one could widen the operator surface with no row in
        // docs/environment.md — PGX_TLS_P12 and its password shipped
        // exactly that way, documented in README but absent from the
        // auditable list. Scan src/ for the read/set call shapes and
        // require every literal name to be documented. Source scan
        // is feature-independent, so gated readers count.
        fn scan(dir: &std::path::Path, out: &mut String) {
            for entry in std::fs::read_dir(dir).expect("src/ must exist") {
                let path = entry.expect("src entry").path();
                if path.is_dir() {
                    scan(&path, out);
                } else if path.extension().is_some_and(|ext| ext == "rs") {
                    out.push_str(
                        &std::fs::read_to_string(&path).expect("source file must be UTF-8"),
                    );
                }
            }
        }
        let mut sources = String::new();
        scan(
            &std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
            &mut sources,
        );
        fn quoted_names(text: &str, out: &mut std::collections::BTreeSet<String>) {
            for token in text.split('"') {
                if token.len() >= 3
                    && token
                        .chars()
                        .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
                    && token.chars().next().is_some_and(|c| c.is_ascii_uppercase())
                {
                    out.insert(token.to_string());
                }
            }
        }
        let mut names = std::collections::BTreeSet::new();
        for marker in ["env::var(\"", "env::var_os(\"", "env.insert(\""] {
            for tail in sources.split(marker).skip(1) {
                if let Some(name) = tail.split('"').next() {
                    quoted_names(&format!("\"{name}\""), &mut names);
                }
            }
        }
        for tail in sources.split("env_first(&[").skip(1) {
            if let Some(list) = tail.split("])").next() {
                quoted_names(list, &mut names);
            }
        }
        assert!(
            names.len() > 15,
            "source scan yielded only {} env names; parser broken?",
            names.len()
        );
        let doc = include_str!("../docs/environment.md");
        let missing: Vec<&String> = names
            .iter()
            .filter(|name| !doc.contains(&format!("`{name}`")))
            .collect();
        assert!(
            missing.is_empty(),
            "env vars read/set in src/ but missing from docs/environment.md: {missing:?}"
        );
    }

    #[test]
    fn documented_flags_exist_in_clap_tree() {
        // The env-var test above guards clap -> docs; nothing guarded
        // the reverse for flags. A renamed or removed --flag leaves
        // README/docs telling operators to run a command clap
        // rejects with "unexpected argument" — the failure only
        // surfaces when someone follows the docs. Every --flag named
        // in README.md or docs/*.md must exist somewhere in the
        // clap tree, except flags belonging to other tools the docs
        // legitimately show (cargo, docker compose, useradd,
        // systemctl), allowlisted by name below. The two
        // self-declared historical plans are exempt: they describe
        // flags as designed then, not as shipped now. CHANGELOG is
        // exempt for the same reason (it records removed flags).
        // Only meaningful with every feature on: sink flags
        // (kafka/parquet/iceberg/mcp/...) are cfg-gated out of
        // smaller builds while the docs describe the full surface.
        #[cfg(not(all(
            feature = "rabbitmq",
            feature = "webhook",
            feature = "elasticsearch",
            feature = "nats",
            feature = "kafka",
            feature = "parquet",
            feature = "iceberg",
            feature = "mcp",
            feature = "excel",
            feature = "tls",
            feature = "embed",
            feature = "kv",
            feature = "pretty"
        )))]
        return;
        #[cfg(all(
            feature = "rabbitmq",
            feature = "webhook",
            feature = "elasticsearch",
            feature = "nats",
            feature = "kafka",
            feature = "parquet",
            feature = "iceberg",
            feature = "mcp",
            feature = "excel",
            feature = "tls",
            feature = "embed",
            feature = "kv",
            feature = "pretty"
        ))]
        {
            use clap::CommandFactory;
            fn collect(cmd: &clap::Command, out: &mut std::collections::BTreeSet<String>) {
                for arg in cmd.get_arguments() {
                    if let Some(long) = arg.get_long() {
                        out.insert(long.to_string());
                    }
                    for alias in arg.get_aliases().into_iter().flatten() {
                        out.insert(alias.to_string());
                    }
                }
                for sub in cmd.get_subcommands() {
                    collect(sub, out);
                }
            }
            let mut known = std::collections::BTreeSet::new();
            collect(&Cli::command(), &mut known);
            // clap's built-ins are not in get_arguments().
            known.insert("help".to_string());
            known.insert("version".to_string());
            // Flags of other tools shown in the docs: cargo build/test,
            // docker compose, useradd, systemctl (docs/systemd.md).
            let external: std::collections::BTreeSet<&str> = [
                "all-features",
                "no-default-features",
                "release",
                "features",
                "ignored",
                "nocapture",
                "list",
                "profile",
                "target",
                "system",
                "home-dir",
                "shell",
                "now",
            ]
            .into_iter()
            .collect();
            let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
            let mut sources = vec![root.join("README.md")];
            for entry in std::fs::read_dir(root.join("docs")).expect("docs/ must exist") {
                let path = entry.expect("docs entry").path();
                let name = path.file_name().unwrap_or_default().to_string_lossy();
                if name.ends_with(".md")
                    && name != "replication-roadmap.md"
                    && name != "mcp-implementation.md"
                {
                    sources.push(path);
                }
            }
            let mut unknown = Vec::new();
            for source in &sources {
                let text = std::fs::read_to_string(source)
                    .unwrap_or_else(|e| panic!("{source:?} must be readable: {e}"));
                // Strip markdown link targets: anchors such as
                // #dead-letter-queue-dlq--replay contain "--" but
                // are not flags.
                let mut stripped = String::with_capacity(text.len());
                let mut rest = text.as_str();
                while let Some(open) = rest.find("](") {
                    stripped.push_str(&rest[..open]);
                    match rest[open..].find(')') {
                        Some(close) => rest = &rest[open + close + 1..],
                        None => {
                            rest = "";
                            break;
                        }
                    }
                }
                stripped.push_str(rest);
                for token in stripped.split(|c: char| !(c.is_ascii_alphanumeric() || c == '-')) {
                    let Some(flag) = token.strip_prefix("--") else {
                        continue;
                    };
                    // A flag starts with a letter; "--" separators
                    // and numeric ranges are not flags. Trailing
                    // hyphens come from prose like "--embed-*" globs.
                    let flag = flag.trim_end_matches('-');
                    if flag.is_empty() || !flag.starts_with(|c: char| c.is_ascii_alphabetic()) {
                        continue;
                    }
                    // "--embed-*" in prose is a glob over a flag
                    // family, not a flag itself.
                    if stripped.contains(&format!("--{flag}-*")) {
                        continue;
                    }
                    if !known.contains(flag) && !external.contains(flag) {
                        unknown.push(format!("{}: --{flag}", source.display()));
                    }
                }
            }
            unknown.sort();
            unknown.dedup();
            assert!(
                unknown.is_empty(),
                "flags documented but not in the clap tree: {unknown:?}"
            );
        }
    }

    #[test]
    fn documented_flag_defaults_match_clap_help() {
        // documented_flags_exist_in_clap_tree guards flag names, but
        // not the default values the docs state for them: changing a
        // default in code (or its help text) leaves README/docs
        // promising operators the old value, and capacity planning
        // done against the documented number is silently wrong.
        // Every `--flag ... (default X)` / `default **X**` /
        // `default \`X\`` claim in README.md or docs/*.md must have X
        // in that flag's clap help text or default values somewhere
        // in the tree (the same flag name may exist on several
        // subcommands with different defaults, e.g. --limit). The
        // table form counts too: a row under a `| Flag | ... |
        // Default |` header whose last cell is exactly \`X\`.
        // Only meaningful with every feature on, like the flag test:
        // sink flags are cfg-gated out of smaller builds.
        #[cfg(not(all(
            feature = "rabbitmq",
            feature = "webhook",
            feature = "elasticsearch",
            feature = "nats",
            feature = "kafka",
            feature = "parquet",
            feature = "iceberg",
            feature = "mcp",
            feature = "excel",
            feature = "tls",
            feature = "embed",
            feature = "kv",
            feature = "pretty"
        )))]
        return;
        #[cfg(all(
            feature = "rabbitmq",
            feature = "webhook",
            feature = "elasticsearch",
            feature = "nats",
            feature = "kafka",
            feature = "parquet",
            feature = "iceberg",
            feature = "mcp",
            feature = "excel",
            feature = "tls",
            feature = "embed",
            feature = "kv",
            feature = "pretty"
        ))]
        {
            use clap::CommandFactory;
            fn collect(
                cmd: &clap::Command,
                out: &mut std::collections::BTreeMap<String, Vec<String>>,
            ) {
                for arg in cmd.get_arguments() {
                    let Some(long) = arg.get_long() else { continue };
                    let mut surface = String::new();
                    if let Some(help) = arg.get_help() {
                        surface.push_str(&help.to_string());
                    }
                    if let Some(help) = arg.get_long_help() {
                        surface.push(' ');
                        surface.push_str(&help.to_string());
                    }
                    for value in arg.get_default_values() {
                        surface.push(' ');
                        surface.push_str(&value.to_string_lossy());
                    }
                    out.entry(long.to_string()).or_default().push(surface);
                }
                for sub in cmd.get_subcommands() {
                    collect(sub, out);
                }
            }
            let mut surfaces = std::collections::BTreeMap::new();
            collect(&Cli::command(), &mut surfaces);
            let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
            let mut sources = vec![root.join("README.md")];
            for entry in std::fs::read_dir(root.join("docs")).expect("docs/ must exist") {
                let path = entry.expect("docs entry").path();
                let name = path.file_name().unwrap_or_default().to_string_lossy();
                if name.ends_with(".md")
                    && name != "replication-roadmap.md"
                    && name != "mcp-implementation.md"
                {
                    sources.push(path);
                }
            }
            let mut claims = 0usize;
            let mut drift = Vec::new();
            for source in &sources {
                let text = std::fs::read_to_string(source)
                    .unwrap_or_else(|e| panic!("{source:?} must be readable: {e}"));
                let bytes = text.as_bytes();
                let mut i = 0;
                while i + 2 < bytes.len() {
                    if &bytes[i..i + 2] != b"--" {
                        i += 1;
                        continue;
                    }
                    let start = i + 2;
                    let mut end = start;
                    while end < bytes.len()
                        && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'-')
                    {
                        end += 1;
                    }
                    let flag = &text[start..end];
                    i = end.max(i + 2);
                    if flag.is_empty()
                        || !flag.starts_with(|c: char| c.is_ascii_alphabetic())
                        || !surfaces.contains_key(flag)
                    {
                        continue;
                    }
                    // The default claim must follow the flag closely
                    // and before any other flag is named, so the
                    // value binds to this flag and not a later one.
                    let mut window_end = (end + 160).min(text.len());
                    while !text.is_char_boundary(window_end) {
                        window_end -= 1;
                    }
                    let window = &text[end..window_end];
                    let mut found = None;
                    for pat in ["(default", "default **", "default `"] {
                        if let Some(pos) = window.find(pat) {
                            if window[..pos].contains("--") {
                                continue;
                            }
                            let rest = &window[pos + pat.len()..];
                            let rest = rest.trim_start_matches([':', ' ', '\n']);
                            let backticked = rest.starts_with('`');
                            let rest = rest.trim_start_matches('`');
                            let token: String = rest
                                .chars()
                                .take_while(|c| {
                                    c.is_ascii_alphanumeric()
                                        || matches!(c, '_' | '.' | '/' | '~' | '-')
                                })
                                .collect();
                            // Prose like "(default: alert only)" is
                            // not a value claim; a real default is
                            // backticked or contains a digit.
                            if !token.is_empty()
                                && (backticked || token.chars().any(|c| c.is_ascii_digit()))
                            {
                                found = Some(token);
                                break;
                            }
                        }
                    }
                    let Some(token) = found else { continue };
                    claims += 1;
                    let token = token.trim_end_matches('.');
                    if !surfaces[flag].iter().any(|s| s.contains(token)) {
                        drift.push(format!(
                            "{}: --{flag} documented default {token} not in clap help/defaults",
                            source.display()
                        ));
                    }
                }
                // Table form: rows under a header whose last cell
                // is "Default", first cell naming the flag, last
                // cell exactly one backticked token. Prose cells
                // ("off", "unset", "—") are not value claims.
                let mut in_default_table = false;
                for line in text.lines() {
                    let line = line.trim();
                    if !line.starts_with('|') {
                        in_default_table = false;
                        continue;
                    }
                    let cells: Vec<&str> = line
                        .trim_matches('|')
                        .split('|')
                        .map(|c| c.trim())
                        .collect();
                    if cells.len() < 3 {
                        continue;
                    }
                    if cells[cells.len() - 1].eq_ignore_ascii_case("default") {
                        in_default_table = true;
                        continue;
                    }
                    if !in_default_table
                        || cells
                            .iter()
                            .all(|c| c.chars().all(|ch| ch == '-' || ch == ':'))
                    {
                        continue;
                    }
                    let Some(flag_at) = cells[0].find("--") else {
                        continue;
                    };
                    let flag: String = cells[0][flag_at + 2..]
                        .chars()
                        .take_while(|c| c.is_ascii_alphanumeric() || *c == '-')
                        .collect();
                    let last = cells[cells.len() - 1];
                    let Some(token) = last
                        .strip_prefix('`')
                        .and_then(|s| s.strip_suffix('`'))
                        .filter(|t| !t.is_empty() && !t.contains(['`', ' ']))
                    else {
                        continue;
                    };
                    if !surfaces.contains_key(&flag) {
                        continue;
                    }
                    claims += 1;
                    if !surfaces[&flag].iter().any(|s| s.contains(token)) {
                        drift.push(format!(
                            "{}: --{flag} table default {token} not in clap help/defaults",
                            source.display()
                        ));
                    }
                }
            }
            assert!(
                claims >= 10,
                "only {claims} documented default claims found; extraction has rotted"
            );
            assert!(drift.is_empty(), "documented defaults drifted: {drift:?}");
        }
    }

    #[test]
    fn documented_pgx_invocations_use_real_subcommands() {
        // documented_flags_exist_in_clap_tree guards flag names, but
        // not the subcommand path: renaming `dlq replay` or a sink
        // subcommand would leave README/docs showing invocations
        // clap rejects with "unrecognized subcommand", and a flag
        // documented on the wrong subcommand (it exists somewhere
        // in the tree, so the flag test passes) is rejected just
        // the same. Walk every `pgx ...` invocation in fenced
        // blocks and inline code spans along the clap tree: each
        // bare word while the current node still has subcommands
        // must name one of them, and each flag after descending
        // must be defined on the current node or be a global arg
        // of an ancestor (a parent's non-global flag after the
        // subcommand is exactly what clap rejects). Known flags
        // are skipped, consuming their value when they take one;
        // a literal value for an enum flag must be one clap
        // accepts, so renaming a variant cannot strand examples.
        // An unknown flag before any subcommand means the token is
        // not a pgx invocation at all (e.g. useradd's --home-dir
        // /var/lib/pgx) and the invocation is abandoned.
        // Historical plans and CHANGELOG are exempt, as in the
        // flag test; full feature set only, since sink/mcp
        // subcommands are cfg-gated.
        #[cfg(not(all(
            feature = "rabbitmq",
            feature = "webhook",
            feature = "elasticsearch",
            feature = "nats",
            feature = "kafka",
            feature = "parquet",
            feature = "iceberg",
            feature = "mcp",
            feature = "excel",
            feature = "tls",
            feature = "embed",
            feature = "kv",
            feature = "pretty"
        )))]
        return;
        #[cfg(all(
            feature = "rabbitmq",
            feature = "webhook",
            feature = "elasticsearch",
            feature = "nats",
            feature = "kafka",
            feature = "parquet",
            feature = "iceberg",
            feature = "mcp",
            feature = "excel",
            feature = "tls",
            feature = "embed",
            feature = "kv",
            feature = "pretty"
        ))]
        {
            use clap::CommandFactory;
            let root_cmd = Cli::command();
            let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
            let mut sources = vec![root.join("README.md")];
            for entry in std::fs::read_dir(root.join("docs")).expect("docs/ must exist") {
                let path = entry.expect("docs entry").path();
                let name = path.file_name().unwrap_or_default().to_string_lossy();
                if name.ends_with(".md")
                    && name != "replication-roadmap.md"
                    && name != "mcp-implementation.md"
                {
                    sources.push(path);
                }
            }
            // Code segments only: prose ("pgx does not...") is not
            // an invocation. Fenced blocks join backslash
            // continuations; inline spans are single-backtick runs.
            fn segments(text: &str) -> Vec<String> {
                let mut out = Vec::new();
                let mut in_fence = false;
                let mut pending = String::new();
                for line in text.lines() {
                    if line.trim_start().starts_with("```") {
                        in_fence = !in_fence;
                        continue;
                    }
                    if in_fence {
                        let line = line.trim_end();
                        match line.strip_suffix('\\') {
                            Some(head) => {
                                pending.push_str(head);
                                pending.push(' ');
                            }
                            None => {
                                pending.push_str(line);
                                out.push(std::mem::take(&mut pending));
                            }
                        }
                    } else {
                        let mut rest = line;
                        while let Some(open) = rest.find('`') {
                            rest = &rest[open + 1..];
                            match rest.find('`') {
                                Some(close) => {
                                    out.push(rest[..close].to_string());
                                    rest = &rest[close + 1..];
                                }
                                None => break,
                            }
                        }
                    }
                }
                out
            }
            fn flag_takes_value(
                stack: &[&clap::Command],
                token: &str,
            ) -> Option<(bool, Vec<String>)> {
                // None: flag not accepted at this point of the
                // invocation. Some((takes_value, possible_values)).
                // The current node
                // accepts all its args; ancestors only their
                // globals, matching clap.
                let matches_token = |a: &clap::Arg| {
                    if let Some(long) = token.strip_prefix("--") {
                        let long = long.split('=').next().unwrap_or(long);
                        a.get_long() == Some(long)
                            || a.get_aliases()
                                .into_iter()
                                .flatten()
                                .any(|alias| alias == long)
                    } else {
                        token
                            .chars()
                            .nth(1)
                            .is_some_and(|short| a.get_short() == Some(short))
                    }
                };
                let (current, ancestors) = stack.split_last()?;
                let arg = current
                    .get_arguments()
                    .find(|a| matches_token(a))
                    .or_else(|| {
                        ancestors
                            .iter()
                            .flat_map(|cmd| cmd.get_arguments())
                            .find(|a| a.is_global_set() && matches_token(a))
                    })?;
                Some((
                    !matches!(
                        arg.get_action(),
                        clap::ArgAction::SetTrue
                            | clap::ArgAction::SetFalse
                            | clap::ArgAction::Count
                            | clap::ArgAction::Help
                            | clap::ArgAction::Version
                    ),
                    arg.get_possible_values()
                        .iter()
                        .flat_map(|v| {
                            v.get_name_and_aliases()
                                .map(|a| a.to_string())
                                .collect::<Vec<_>>()
                        })
                        .collect(),
                ))
            }
            let mut unknown = Vec::new();
            let mut checked = 0usize;
            for source in &sources {
                let text = std::fs::read_to_string(source)
                    .unwrap_or_else(|e| panic!("{source:?} must be readable: {e}"));
                for segment in segments(&text) {
                    let tokens: Vec<&str> = segment
                        .split_whitespace()
                        .map(|t| t.trim_matches(|c| matches!(c, '"' | '\'' | ';' | ',')))
                        .collect();
                    for start in 0..tokens.len() {
                        if tokens[start] != "pgx" && !tokens[start].ends_with("/pgx") {
                            continue;
                        }
                        // `sudo -u pgx env ...`: pgx the user, not
                        // the binary.
                        if start > 0 && tokens[start - 1] == "-u" {
                            continue;
                        }
                        let mut stack = vec![&root_cmd];
                        let mut i = start + 1;
                        let mut descended = false;
                        while i < tokens.len() {
                            let token = tokens[i];
                            let cmd = *stack.last().unwrap();
                            if matches!(
                                token,
                                "|" | ">" | "..." | "#" | "&&" | "||" | ";" | "&" | "--"
                            ) {
                                break;
                            }
                            if token.starts_with('-') && token.len() > 1 {
                                // clap built-ins, accepted anywhere.
                                if matches!(token, "--help" | "-h" | "--version" | "-V") {
                                    i += 1;
                                    continue;
                                }
                                match flag_takes_value(&stack, token) {
                                    // Unknown flag before any
                                    // subcommand: not a pgx
                                    // invocation. After descending
                                    // clap would reject it here
                                    // even if another subcommand
                                    // defines it.
                                    None if !descended => break,
                                    None => {
                                        unknown.push(format!(
                                            "{}: pgx ... {token} is not a flag of {}",
                                            source.display(),
                                            cmd.get_name()
                                        ));
                                        break;
                                    }
                                    Some((true, possible)) => {
                                        // A documented literal value
                                        // for an enum flag must be one
                                        // clap accepts: renaming a
                                        // variant would otherwise leave
                                        // examples clap rejects.
                                        // Placeholders (<...>, $VAR,
                                        // URLs) are not literals.
                                        let value = match token.split_once('=') {
                                            Some((_, v)) => Some(v),
                                            None => tokens.get(i + 1).copied(),
                                        };
                                        if let Some(value) = value {
                                            let literal = !value.is_empty()
                                                && value.chars().all(|c| {
                                                    c.is_ascii_lowercase()
                                                        || c.is_ascii_digit()
                                                        || c == '-'
                                                        || c == '_'
                                                        || c == ','
                                                });
                                            if literal && !possible.is_empty() {
                                                for part in value.split(',') {
                                                    if !possible.iter().any(|p| p == part) {
                                                        unknown.push(format!(
                                                            "{}: pgx ... {token} {part} is not an accepted value (one of {possible:?})",
                                                            source.display()
                                                        ));
                                                    }
                                                }
                                            }
                                        }
                                        if !token.contains('=') {
                                            i += 1;
                                        }
                                    }
                                    Some(_) => {}
                                }
                                i += 1;
                                continue;
                            }
                            if cmd.get_subcommands().next().is_none() {
                                break;
                            }
                            if !token
                                .chars()
                                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
                                || !token.starts_with(|c: char| c.is_ascii_lowercase())
                            {
                                break;
                            }
                            match cmd.get_subcommands().find(|sub| {
                                sub.get_name() == token
                                    || sub.get_all_aliases().any(|alias| alias == token)
                            }) {
                                Some(sub) => {
                                    stack.push(sub);
                                    descended = true;
                                    checked += 1;
                                }
                                None => {
                                    unknown.push(format!(
                                        "{}: pgx ... {token} is not a subcommand of {}",
                                        source.display(),
                                        cmd.get_name()
                                    ));
                                    break;
                                }
                            }
                            i += 1;
                        }
                    }
                }
            }
            assert!(checked > 20, "only {checked} documented subcommands found");
            unknown.sort();
            unknown.dedup();
            assert!(
                unknown.is_empty(),
                "documented pgx invocations clap would reject: {unknown:?}"
            );
        }
    }

    #[test]
    fn every_docs_page_is_linked_from_readme() {
        // An unlinked docs/ file is invisible to operators and
        // drifts stale unnoticed (the MCP plan and replicate roadmap
        // sat orphaned, presenting implemented plans as current).
        // Every file — pages and shipped ops artifacts alike
        // (grafana-dashboard.json, prometheus-alerts.yml, pgx.service)
        // — must be reachable from README, even if only as a labelled
        // historical document. Subdirectories (docs/agents/) are
        // agent-facing, not operator docs, and are exempt.
        let readme = include_str!("../README.md");
        let docs = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("docs");
        let mut orphans = Vec::new();
        for entry in std::fs::read_dir(&docs).expect("docs/ must exist") {
            let entry = entry.expect("docs entry");
            if !entry.file_type().expect("docs entry type").is_file() {
                continue;
            }
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if !readme.contains(&format!("docs/{name}")) {
                orphans.push(name.into_owned());
            }
        }
        assert!(
            orphans.is_empty(),
            "docs files not linked from README.md: {orphans:?}"
        );
    }

    #[test]
    fn relative_markdown_links_resolve() {
        // every_docs_page_is_linked_from_readme checks docs files are
        // named in the README, but nothing checked the reverse
        // direction or links between docs pages: renaming a docs
        // page (or LICENSE/SECURITY.md/CHANGELOG.md) would leave
        // dead relative links that only surface when an operator
        // clicks them. Every relative ](target) link in the root
        // markdown and docs/*.md must resolve to a real path, and
        // a #anchor (in-page or cross-file) must match the GitHub
        // slug of a heading in the target file — renaming a
        // heading otherwise silently breaks every link to it
        // while the file check still passes. External links are
        // skipped.
        fn heading_slugs(text: &str) -> std::collections::BTreeSet<String> {
            let mut slugs = std::collections::BTreeSet::new();
            let mut seen: std::collections::BTreeMap<String, usize> =
                std::collections::BTreeMap::new();
            let mut in_fence = false;
            for line in text.lines() {
                let line = line.trim_start();
                if line.starts_with("```") || line.starts_with("~~~") {
                    in_fence = !in_fence;
                    continue;
                }
                if in_fence || !line.starts_with('#') {
                    continue;
                }
                let heading = line.trim_start_matches('#');
                if !heading.starts_with(char::is_whitespace) {
                    continue;
                }
                // GitHub slug: strip inline markup, lowercase, drop
                // punctuation except - and _, spaces become -.
                let mut slug = String::new();
                let mut chars = heading
                    .trim()
                    .trim_end_matches('#')
                    .trim()
                    .chars()
                    .peekable();
                while let Some(c) = chars.next() {
                    match c {
                        '`' | '*' | '~' => {}
                        '[' => {}
                        ']' => {
                            // ](url) part of a link: skip to ')'.
                            if chars.peek() == Some(&'(') {
                                for c in chars.by_ref() {
                                    if c == ')' {
                                        break;
                                    }
                                }
                            }
                        }
                        ' ' | '\t' => slug.push('-'),
                        '-' | '_' => slug.push(c),
                        c if c.is_alphanumeric() => slug.extend(c.to_lowercase()),
                        _ => {}
                    }
                }
                let count = seen.entry(slug.clone()).or_default();
                if *count > 0 {
                    slugs.insert(format!("{slug}-{count}"));
                } else {
                    slugs.insert(slug);
                }
                *count += 1;
            }
            slugs
        }
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut sources = vec![
            root.join("README.md"),
            root.join("CHANGELOG.md"),
            root.join("SECURITY.md"),
        ];
        for entry in std::fs::read_dir(root.join("docs")).expect("docs/ must exist") {
            let path = entry.expect("docs entry").path();
            if path.extension().is_some_and(|ext| ext == "md") {
                sources.push(path);
            }
        }
        let mut broken = Vec::new();
        let mut slug_cache: std::collections::BTreeMap<
            std::path::PathBuf,
            std::collections::BTreeSet<String>,
        > = std::collections::BTreeMap::new();
        for source in &sources {
            let text = std::fs::read_to_string(source)
                .unwrap_or_else(|e| panic!("{source:?} must be readable: {e}"));
            for (idx, _) in text.match_indices("](") {
                let rest = &text[idx + 2..];
                let Some(end) = rest.find(')') else { continue };
                let target = rest[..end].trim().trim_matches(['<', '>']);
                // Drop an optional "title" part.
                let target = target.split_whitespace().next().unwrap_or_default();
                if target.starts_with("http://")
                    || target.starts_with("https://")
                    || target.starts_with("mailto:")
                {
                    continue;
                }
                let (path_part, anchor) = match target.split_once('#') {
                    Some((path, anchor)) => (path, Some(anchor)),
                    None => (target, None),
                };
                if path_part.is_empty() && anchor.is_none() {
                    continue;
                }
                let resolved = if path_part.is_empty() {
                    source.clone()
                } else {
                    source.parent().expect("source dir").join(path_part)
                };
                if !resolved.exists() {
                    broken.push(format!("{}: {target}", source.display()));
                    continue;
                }
                if let Some(anchor) = anchor.filter(|a| !a.is_empty()) {
                    if resolved.extension().is_some_and(|ext| ext == "md") {
                        let slugs = slug_cache.entry(resolved.clone()).or_insert_with(|| {
                            let text = std::fs::read_to_string(&resolved)
                                .unwrap_or_else(|e| panic!("{resolved:?} must be readable: {e}"));
                            heading_slugs(&text)
                        });
                        if !slugs.contains(anchor) {
                            broken.push(format!("{}: {target}", source.display()));
                        }
                    }
                }
            }
        }
        assert!(
            broken.is_empty(),
            "relative markdown links that do not resolve: {broken:?}"
        );
    }

    #[test]
    fn shipped_ops_artifacts_are_well_formed() {
        // README tells operators to import docs/grafana-dashboard.json,
        // load docs/prometheus-alerts.yml as rule_files, and install
        // docs/pgx.service — but nothing parsed any of them, so a
        // malformed edit would only surface in the operator's
        // Grafana/Prometheus/systemd. No YAML dependency is added for
        // this (lightweight budget); the alerts file gets structural
        // checks, the dashboard a real JSON parse.
        let dashboard: serde_json::Value =
            serde_json::from_str(include_str!("../docs/grafana-dashboard.json"))
                .expect("grafana-dashboard.json must be valid JSON");
        assert!(dashboard["title"].is_string(), "dashboard needs a title");
        assert!(
            dashboard["panels"]
                .as_array()
                .is_some_and(|panels| !panels.is_empty()),
            "dashboard needs at least one panel"
        );

        let alerts = include_str!("../docs/prometheus-alerts.yml");
        assert!(alerts.contains("\ngroups:"), "alerts need a groups key");
        let mut rule_count = 0;
        for line in alerts.lines() {
            let line = line.trim();
            if let Some(name) = line.strip_prefix("- alert:") {
                assert!(!name.trim().is_empty(), "alert rule needs a name");
                rule_count += 1;
            }
        }
        assert!(rule_count > 0, "alerts file defines no rules");
        // Every rule needs an expr; count them against the rules so a
        // rule that lost its expr in an edit fails here, not in
        // Prometheus's rule loader.
        let expr_count = alerts
            .lines()
            .filter(|line| line.trim_start().starts_with("expr:"))
            .count();
        assert_eq!(expr_count, rule_count, "each alert rule needs one expr");

        let unit = include_str!("../docs/pgx.service");
        for section in ["[Unit]", "[Service]", "[Install]"] {
            assert!(unit.contains(section), "pgx.service missing {section}");
        }
        assert!(
            unit.lines()
                .any(|line| line.starts_with("ExecStart=") && line.contains("pgx")),
            "pgx.service needs an ExecStart running pgx"
        );
        // The ExecStart argv must parse against the real CLI: renaming
        // --publication or the webhook sink would otherwise only fail
        // when systemd first starts the unit on an operator's host.
        let exec = unit
            .lines()
            .find_map(|line| line.strip_prefix("ExecStart="))
            .expect("pgx.service ExecStart");
        let mut argv: Vec<&str> = exec.split_whitespace().collect();
        assert!(!argv.is_empty(), "ExecStart must not be empty");
        argv[0] = "pgx";
        // The unit targets the default build (webhook sink); a
        // no-default build legitimately lacks that subcommand, so
        // only parse where the sink exists.
        #[cfg(feature = "webhook")]
        Cli::try_parse_from(&argv)
            .unwrap_or_else(|e| panic!("pgx.service ExecStart must parse: {exec} ({e})"));
        // Environment= assignments in the unit (and the pgx.env example
        // in systemd.md) set variables the operator then trusts; a
        // PGX_* name the code no longer reads would fail silently.
        // They must stay in the auditable docs/environment.md list
        // (HOME is systemd's own, exempt).
        let env_doc = include_str!("../docs/environment.md");
        let systemd_doc = include_str!("../docs/systemd.md");
        let mut checked = 0;
        for line in unit.lines() {
            if let Some(assign) = line.strip_prefix("Environment=") {
                let name = assign.split('=').next().unwrap_or("");
                if name.starts_with("PGX_") {
                    assert!(
                        env_doc.contains(&format!("`{name}`")),
                        "pgx.service sets {name}, not documented in docs/environment.md"
                    );
                    checked += 1;
                }
            }
        }
        let mut in_ini = false;
        for line in systemd_doc.lines() {
            if line.starts_with("```ini") {
                in_ini = true;
                continue;
            }
            if in_ini && line.starts_with("```") {
                in_ini = false;
                continue;
            }
            if in_ini {
                if let Some((name, _)) = line.split_once('=') {
                    let name = name.trim();
                    if !name.is_empty() && name.chars().all(|c| c.is_ascii_uppercase() || c == '_')
                    {
                        assert!(
                            env_doc.contains(&format!("`{name}`")),
                            "systemd.md pgx.env example sets {name}, not documented in docs/environment.md"
                        );
                        checked += 1;
                    }
                }
            }
        }
        assert!(
            checked >= 4,
            "expected unit+env-example names, got {checked}"
        );

        // Dashboard panels and alert exprs query pgx_* metric names;
        // renaming a metric in metrics.rs would leave panels blank
        // and alerts never firing, silently. Every pgx_* token in
        // the two shipped artifacts must be a metric the code emits.
        // README/docs prose names metrics too (the exported-series
        // list, copy-paste PromQL, failure-mode evidence) — an
        // operator alerting on a renamed series from the README
        // fails just as silently. Prose also uses pgx_* for slots
        // and demo tables, so only metric-shaped tokens count there:
        // a counter/gauge suffix, or one of the two suffix-less
        // gauges.
        let metrics_src = include_str!("commands/replicate/metrics.rs");
        let dashboard_src = include_str!("../docs/grafana-dashboard.json");
        let mut metric_refs = std::collections::BTreeSet::new();
        for text in [dashboard_src, alerts] {
            for token in text.split(|c: char| !(c.is_ascii_lowercase() || c == '_')) {
                if token.starts_with("pgx_") && token.len() > 4 {
                    metric_refs.insert(token.to_string());
                }
            }
        }
        assert!(
            metric_refs.len() >= 10,
            "expected dashboard+alerts metric refs, got {}",
            metric_refs.len()
        );
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut prose = vec![root.join("README.md")];
        for entry in std::fs::read_dir(root.join("docs")).expect("docs/ must exist") {
            let path = entry.expect("docs entry").path();
            if path.extension().is_some_and(|ext| ext == "md") {
                prose.push(path);
            }
        }
        let mut prose_refs = 0usize;
        for source in &prose {
            let text = std::fs::read_to_string(source)
                .unwrap_or_else(|e| panic!("{source:?} must be readable: {e}"));
            for token in text.split(|c: char| !(c.is_ascii_lowercase() || c == '_')) {
                let metric_shaped = token.starts_with("pgx_")
                    && (matches!(token, "pgx_ready" | "pgx_slot_active")
                        || ["_total", "_bytes", "_seconds", "_depth", "_lines"]
                            .iter()
                            .any(|suffix| token.ends_with(suffix)));
                if metric_shaped {
                    prose_refs += 1;
                    metric_refs.insert(token.to_string());
                }
            }
        }
        assert!(
            prose_refs >= 15,
            "expected README/docs metric refs, got {prose_refs}"
        );
        for name in &metric_refs {
            assert!(
                metrics_src.contains(name.as_str()),
                "dashboard/alerts/docs reference {name}, not emitted by metrics.rs"
            );
        }
        // scripts/metrics_lag_pg.sh re-checks alerts against its own
        // hardcoded exported-series set in CI; that set must cover
        // every series the alerts reference or CI fails on a metric
        // that is in fact exported (pgx_applier_divergences_total,
        // 2026-12-27).
        let lag_script = include_str!("../scripts/metrics_lag_pg.sh");
        for token in alerts.split(|c: char| !(c.is_ascii_lowercase() || c == '_')) {
            if token.starts_with("pgx_") && token.len() > 4 {
                assert!(
                    lag_script.contains(&format!("\"{token}\"")),
                    "alerts reference {token}, missing from metrics_lag_pg.sh exported set"
                );
            }
        }
    }

    #[test]
    fn compose_nats_healthcheck_probes_an_enabled_port() {
        // The compose `nats` healthcheck wget'ed
        // http://localhost:8222/healthz, but the service command was
        // only ["-js"] — nats-server opens its HTTP monitoring port
        // only when -m is given, so the probe could never succeed
        // and the service reported unhealthy forever (verified
        // against nats-server 2.15.4: connection refused without
        // -m, {"status":"ok"} with it). If the healthcheck probes
        // 8222, the command must enable monitoring on 8222.
        let compose = include_str!("../docker-compose.yml");
        if compose.contains("localhost:8222/healthz") {
            assert!(
                compose.contains("\"-m\", \"8222\"") || compose.contains("-m 8222"),
                "nats healthcheck probes :8222/healthz but the service \
                 command does not pass -m 8222 to enable monitoring"
            );
        }
    }

    #[test]
    fn scripts_referenced_by_docs_compose_and_ci_exist() {
        // The compose `index-refresh` service mounted
        // scripts/index-refresh.sh and the README told operators to
        // run it, but that path was never committed (only an older,
        // divergent copy sat unreferenced at the repo root) — the
        // documented service could not start. Every scripts/*.sh
        // path named in README.md, docker-compose.yml, docs/*.md,
        // or a CI workflow must exist in the repo: a renamed or
        // deleted fault-injection script still referenced from
        // ci.yml or docs/testing.md would otherwise only surface
        // as a red CI run (or a dead evidence link) after upload.
        // No root-level .sh may shadow a scripts/ one either.
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut sources = vec![root.join("README.md"), root.join("docker-compose.yml")];
        for dir in ["docs", ".github/workflows"] {
            for entry in std::fs::read_dir(root.join(dir))
                .unwrap_or_else(|e| panic!("{dir}/ must exist: {e}"))
            {
                let path = entry.expect("dir entry").path();
                let name = path.file_name().unwrap_or_default().to_string_lossy();
                if name.ends_with(".md") || name.ends_with(".yml") {
                    sources.push(path);
                }
            }
        }
        let mut missing = Vec::new();
        for source in &sources {
            let text = std::fs::read_to_string(source)
                .unwrap_or_else(|e| panic!("{source:?} must be readable: {e}"));
            for token in text
                .split(|c: char| !(c.is_ascii_alphanumeric() || matches!(c, '/' | '.' | '_' | '-')))
            {
                if token.starts_with("scripts/")
                    && token.ends_with(".sh")
                    && !root.join(token).exists()
                {
                    missing.push(format!("{}: {token}", source.display()));
                }
            }
        }
        assert!(
            missing.is_empty(),
            "referenced scripts missing from repo: {missing:?}"
        );
        let mut shadowed = Vec::new();
        for entry in std::fs::read_dir(root).expect("repo root must exist") {
            let name = entry.expect("root entry").file_name();
            let name = name.to_string_lossy();
            if name.ends_with(".sh") && root.join("scripts").join(&*name).exists() {
                shadowed.push(name.into_owned());
            }
        }
        assert!(
            shadowed.is_empty(),
            "root-level scripts shadowing scripts/ copies: {shadowed:?}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn every_shipped_script_is_executable_with_a_shebang() {
        // 33 of 35 scripts/*.sh were committed executable;
        // test_consume.sh and test_consume_idempotent.sh were 100644,
        // so `./scripts/test_consume.sh` failed with permission
        // denied even though CI (which runs `bash scripts/...`)
        // never noticed. Operators copy the `./scripts/...` form
        // from the README, so every shipped script must carry its
        // executable bit and a shebang.
        use std::os::unix::fs::PermissionsExt;
        let scripts = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("scripts");
        let mut bad = Vec::new();
        for entry in std::fs::read_dir(&scripts).expect("scripts/ must exist") {
            let entry = entry.expect("scripts entry");
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if !name.ends_with(".sh") {
                continue;
            }
            let mode = entry
                .metadata()
                .expect("script metadata")
                .permissions()
                .mode();
            let head = std::fs::read_to_string(entry.path())
                .unwrap_or_default()
                .lines()
                .next()
                .unwrap_or_default()
                .to_owned();
            if mode & 0o111 == 0 || !head.starts_with("#!") {
                bad.push(format!("{name} (mode {mode:o}, shebang {head:?})"));
            }
        }
        assert!(
            bad.is_empty(),
            "scripts not executable or missing shebang: {bad:?}"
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
