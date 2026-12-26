use crate::utils::pretty::Colorize;
use anyhow::Result;
use clap::Args;
use std::time::Duration;

/// A diagnostic must never hang on the thing it is diagnosing: a wedged
/// `psql`/`ldconfig` earlier in PATH (or a blackholed database that
/// accepts the connection then never answers) previously blocked
/// `pgx doctor` forever, and subprocess output was buffered whole.
const PROBE_TIMEOUT: Duration = Duration::from_secs(5);
const PROBE_OUTPUT_CAP: usize = 64 * 1024;
const QUERY_TIMEOUT: Duration = Duration::from_secs(10);

use crate::utils::config::Config;
use crate::utils::db;
use crate::utils::probe::run_probe;

/// Diagnose your pgx installation and environment
#[derive(Args, Debug)]
pub struct DoctorArgs;

pub async fn run(
    _args: &DoctorArgs,
    cli_url: Option<String>,
    cli_conn: Option<String>,
) -> Result<()> {
    let mut all_ok = true;

    crate::println_or_exit!("{}", "── pgx doctor ──".cyan().bold());
    crate::println_or_exit!();

    // 1. pgx version
    crate::print_or_exit!("  {} pgx binary ... ", "✔".green());
    crate::println_or_exit!("{}", env!("CARGO_PKG_VERSION"));

    // 2. psql
    check_psql(&mut all_ok);

    // 3. Config file
    check_config(&mut all_ok);

    // 4. Database connectivity
    check_connection(cli_url, cli_conn, &mut all_ok).await;

    // 5. System libraries
    check_system_deps(&mut all_ok);

    crate::println_or_exit!();
    if all_ok {
        crate::println_or_exit!("{} Everything looks good!", "✔".green().bold());
    } else {
        crate::println_or_exit!("{} Some checks failed (see above).", "✖".red().bold());
    }

    Ok(())
}

fn check_psql(all_ok: &mut bool) {
    crate::print_or_exit!("  {} psql ... ", "✔".green());
    match run_probe("psql", &["--version"], PROBE_TIMEOUT, PROBE_OUTPUT_CAP) {
        Some((_, out)) => {
            let ver = String::from_utf8_lossy(&out).trim().to_string();
            crate::println_or_exit!("{ver}");
        }
        None => {
            crate::println_or_exit!("{}", "not found".red());
            crate::eprintln_quiet!(
                "       Install: brew install libpq / apt install postgresql-client"
            );
            *all_ok = false;
        }
    }
}

fn check_config(all_ok: &mut bool) {
    let path = match Config::path() {
        Ok(p) => p,
        Err(e) => {
            crate::println_or_exit!(
                "  {} config path: {}",
                "✖".red(),
                crate::dlq::redact_secrets_full(&format!("{e:#}"))
            );
            *all_ok = false;
            return;
        }
    };

    if !path.exists() {
        crate::println_or_exit!(
            "  {} config file: {} (not found — using defaults)",
            "ℹ".cyan(),
            path.display().to_string().dimmed()
        );
        return;
    }

    crate::print_or_exit!(
        "  {} config file: {} ... ",
        "✔".green(),
        path.display().to_string().dimmed()
    );

    match Config::load() {
        Ok(cfg) => {
            crate::println_or_exit!("OK");
            let conn_count = cfg.connections.len();
            let default = cfg.default.as_deref().unwrap_or("(none)");
            crate::println_or_exit!("       {} connection(s), default: {default}", conn_count);
            for (name, conn) in &cfg.connections {
                let desc = conn.description.as_deref().unwrap_or("");
                crate::println_or_exit!(
                    "         {name:<20} {}  {desc}",
                    db::redact_url(&conn.url)
                );
            }
        }
        Err(e) => {
            crate::println_or_exit!("{}", "INVALID".red());
            crate::eprintln_quiet!(
                "       {}",
                crate::dlq::redact_secrets_full(&format!("{e:#}"))
            );
            *all_ok = false;
        }
    }
}

async fn check_connection(cli_url: Option<String>, cli_conn: Option<String>, all_ok: &mut bool) {
    // Resolve a URL to test: CLI flag > config default
    let url = {
        let cfg = Config::load().unwrap_or_default();
        match cfg.resolve_from(cli_url, cli_conn) {
            Ok((u, _)) => u,
            Err(_) => {
                crate::println_or_exit!(
                    "  {} database: no URL provided and no config default set",
                    "ℹ".cyan()
                );
                return;
            }
        }
    };

    let display_url = db::redact_url(&url);
    crate::print_or_exit!("  {} connect to {} ... ", "✔".green(), display_url.dimmed());

    match db::connect(&url, false).await {
        Ok(client) => {
            crate::println_or_exit!("OK");
            // Check version
            if let Ok(Ok(row)) =
                tokio::time::timeout(QUERY_TIMEOUT, client.query_one("SELECT version()", &[])).await
            {
                let v: String = row.get(0);
                crate::println_or_exit!("       {v}");
            }
            // Check wal_level
            if let Ok(Ok(row)) =
                tokio::time::timeout(QUERY_TIMEOUT, client.query_one("SHOW wal_level", &[])).await
            {
                let w: String = row.get(0);
                if w == "logical" {
                    crate::println_or_exit!("       wal_level = logical  {}", "✔".green());
                } else {
                    crate::println_or_exit!(
                        "       wal_level = {w}  {} (replication needs 'logical')",
                        "⚠".yellow()
                    );
                }
            }
        }
        Err(e) => {
            crate::println_or_exit!("{}", "FAILED".red());
            crate::eprintln_quiet!(
                "       {}",
                crate::dlq::redact_secrets_full(&format!("{e:#}"))
            );
            *all_ok = false;
        }
    }
}

fn check_system_deps(_all_ok: &mut bool) {
    // Kafka: check for librdkafka
    #[cfg(feature = "kafka")]
    {
        crate::print_or_exit!("  {} librdkafka ... ", "✔".green());
        // Try to detect via pkg-config or ldconfig
        // ldconfig -p can print megabytes on a big system; the cap
        // keeps the retained prefix bounded (librdkafka past the cap
        // would be missed, which only downgrades this advisory check
        // to the pkg-config probe below).
        let found = run_probe("ldconfig", &["-p"], PROBE_TIMEOUT, PROBE_OUTPUT_CAP * 16)
            .map(|(_, o)| String::from_utf8_lossy(&o).contains("librdkafka"))
            .unwrap_or(false)
            || run_probe(
                "pkg-config",
                &["--exists", "librdkafka"],
                PROBE_TIMEOUT,
                PROBE_OUTPUT_CAP,
            )
            .map(|(success, _)| success)
            .unwrap_or(false);

        if found {
            crate::println_or_exit!("found");
        } else {
            crate::println_or_exit!("{}", "not detected".yellow());
            crate::println_or_exit!("       Install: sudo apt install librdkafka-dev");
        }
    }
}
