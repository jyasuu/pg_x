use crate::utils::pretty::Colorize;
use crate::utils::probe::run_probe;
use anyhow::{Context, Result};
use clap::Args;
use std::process::Command;
use std::time::Duration;

/// Open an interactive PostgreSQL session via psql
#[derive(Args, Debug)]
pub struct PsqlArgs {
    /// SQL command to execute non-interactively (like psql -c)
    #[arg(short = 'c', long)]
    pub command: Option<String>,

    /// Execute a SQL file (like psql -f)
    #[arg(short = 'f', long)]
    pub file: Option<String>,
}

/// Argument vector for the psql child. Non-interactive runs (`-c`/`-f`)
/// get `ON_ERROR_STOP=1`: psql's default for `-f` is to print the
/// error, keep executing the rest of the script, and exit 0, so
/// `pgx psql -f migration.sql` reported success to scripts and
/// supervisors even when statements failed (verified against
/// PostgreSQL 16 psql: error mid-file, later statements still ran,
/// exit 0; with ON_ERROR_STOP it stops and exits 3). The interactive
/// session is untouched — there the operator sees each error and
/// decides whether to continue.
fn psql_args(url: &str, args: &PsqlArgs) -> Vec<String> {
    let mut argv = vec![url.to_string()];
    if args.command.is_some() || args.file.is_some() {
        argv.push("-v".to_string());
        argv.push("ON_ERROR_STOP=1".to_string());
    }
    if let Some(ref c) = args.command {
        argv.push("-c".to_string());
        argv.push(c.clone());
    }
    if let Some(ref f) = args.file {
        argv.push("-f".to_string());
        argv.push(f.clone());
    }
    argv
}

pub fn run(url: String, args: PsqlArgs, use_tls: bool) -> Result<()> {
    validate_args(&args)?;
    // --tls was silently dropped here: psql received the URL as-is,
    // so libpq's default sslmode=prefer could fall back to plain
    // text while the operator believed TLS was required. Translate
    // the flag into the connection string psql actually honours,
    // and forward pgx's private-CA / client-identity env to the
    // libpq equivalents when the operator has not set those.
    let url = if use_tls {
        require_tls_connstring(&url)?
    } else {
        url
    };
    let psql = which_psql()?;

    let mut cmd = Command::new(&psql);
    cmd.args(psql_args(&url, &args));
    if use_tls {
        for (pgx_var, libpq_var) in [
            ("PGX_TLS_CA", "PGSSLROOTCERT"),
            ("PGX_TLS_CERT", "PGSSLCERT"),
            ("PGX_TLS_KEY", "PGSSLKEY"),
        ] {
            if std::env::var_os(libpq_var).is_none() {
                if let Some(value) = std::env::var_os(pgx_var) {
                    cmd.env(libpq_var, value);
                }
            }
        }
    }

    let status = cmd
        .status()
        .with_context(|| format!("Failed to execute psql: {}", psql))?;

    if !status.success() {
        anyhow::bail!("psql exited with status: {}", status);
    }

    Ok(())
}

/// Rewrite a connection string so libpq requires TLS. An explicit
/// `sslmode=disable` contradicts `--tls` and fails loudly naming
/// both; `allow`/`prefer` (which may fall back to plain text) are
/// upgraded to `require`; `require`/`verify-ca`/`verify-full` are
/// already at least as strong and pass through. Handles both the
/// URI form (`?sslmode=...`) and the keyword form (`sslmode=...`).
fn require_tls_connstring(url: &str) -> Result<String> {
    let lower = url.to_ascii_lowercase();
    if let Some(pos) = lower.find("sslmode=") {
        let value_start = pos + "sslmode=".len();
        let value_end = lower[value_start..]
            .find(|c: char| c == '&' || c.is_whitespace())
            .map(|i| value_start + i)
            .unwrap_or(url.len());
        let value = &lower[value_start..value_end];
        return match value {
            "disable" => anyhow::bail!(
                "--tls conflicts with sslmode=disable in the connection                  string; remove one instead of guessing which wins"
            ),
            "allow" | "prefer" => Ok(format!(
                "{}require{}",
                &url[..value_start],
                &url[value_end..]
            )),
            "require" | "verify-ca" | "verify-full" => Ok(url.to_string()),
            other => anyhow::bail!(
                "unrecognized sslmode={other} in the connection string;                  cannot tell whether --tls is honoured"
            ),
        };
    }
    if url.contains("://") {
        let sep = if url.contains('?') { '&' } else { '?' };
        Ok(format!("{url}{sep}sslmode=require"))
    } else {
        Ok(format!("{} sslmode=require", url.trim_end()))
    }
}

/// `psql -c ''` exits 0 having run nothing, so an unset env var
/// expanded into `-c` reported success to scripts — the same fake
/// success `query -q ''` had. `-f ''` fails in psql, but only after
/// the lookup; name the flag up front instead.
fn validate_args(args: &PsqlArgs) -> Result<()> {
    if let Some(command) = &args.command {
        crate::utils::validate_sql_not_empty(command)
            .map_err(|e| anyhow::anyhow!("invalid -c/--command: {e}"))?;
    }
    if args.file.as_deref() == Some("") {
        anyhow::bail!("invalid -f/--file: must not be empty");
    }
    Ok(())
}

fn which_psql() -> Result<String> {
    // Check common locations
    let candidates = [
        "psql",
        "/usr/bin/psql",
        "/usr/local/bin/psql",
        "/opt/homebrew/bin/psql",
    ];
    if let Some(found) = which_psql_from(&candidates, Duration::from_secs(5)) {
        return Ok(found);
    }
    anyhow::bail!(
        "{} psql not found. Install it via your package manager:\n  \
         brew:  brew install libpq && brew link --force libpq\n  \
         apt:   sudo apt install postgresql-client\n  \
         yum:   sudo yum install postgresql",
        "✖".red(),
    );
}

/// Pick the first candidate whose `--version` probe succeeds. The probe
/// is bounded (deadline + capped retained output): previously
/// `Command::output()` buffered all output and waited forever, so a
/// wedged or spewing `psql` earlier in PATH hung `pgx psql` before the
/// interactive session (which itself keeps inherited stdio and no
/// deadline — that session is the operator's own) could start. A
/// candidate that spawns but exits non-zero on `--version` is skipped
/// rather than selected.
fn which_psql_from(candidates: &[&str], timeout: Duration) -> Option<String> {
    candidates.iter().find_map(|candidate| {
        match run_probe(candidate, &["--version"], timeout, 4096) {
            Some((true, _)) => Some(candidate.to_string()),
            _ => None,
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn non_interactive_psql_stops_on_error_interactive_untouched() {
        let file = PsqlArgs {
            command: None,
            file: Some("migration.sql".to_string()),
        };
        assert_eq!(
            psql_args("postgres://h/db", &file),
            [
                "postgres://h/db",
                "-v",
                "ON_ERROR_STOP=1",
                "-f",
                "migration.sql"
            ]
        );
        let command = PsqlArgs {
            command: Some("select 1".to_string()),
            file: None,
        };
        assert_eq!(
            psql_args("postgres://h/db", &command),
            ["postgres://h/db", "-v", "ON_ERROR_STOP=1", "-c", "select 1"]
        );
        let interactive = PsqlArgs {
            command: None,
            file: None,
        };
        assert_eq!(
            psql_args("postgres://h/db", &interactive),
            ["postgres://h/db"]
        );
    }

    #[test]
    fn empty_command_and_file_fail_instead_of_reporting_success() {
        for args in [
            PsqlArgs {
                command: Some(String::new()),
                file: None,
            },
            PsqlArgs {
                command: Some("  -- only a comment".into()),
                file: None,
            },
            PsqlArgs {
                command: None,
                file: Some(String::new()),
            },
        ] {
            let err = validate_args(&args).unwrap_err().to_string();
            assert!(err.contains("must not be empty"), "{err}");
        }
        assert!(validate_args(&PsqlArgs {
            command: Some("select 1".into()),
            file: None,
        })
        .is_ok());
        assert!(validate_args(&PsqlArgs {
            command: None,
            file: None
        })
        .is_ok());
    }

    #[test]
    fn psql_lookup_skips_wedged_and_failing_candidates() {
        // A wedged candidate is killed at the probe deadline and the
        // next candidate is tried, instead of hanging the lookup.
        let dir = std::env::temp_dir().join(format!("pgx-psql-probe-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let wedged = dir.join("psql-wedged");
        std::fs::write(&wedged, "#!/bin/sh\nsleep 30\n").unwrap();
        std::fs::set_permissions(&wedged, std::fs::Permissions::from_mode(0o755)).unwrap();
        let wedged = wedged.to_str().unwrap().to_string();

        let start = std::time::Instant::now();
        let found = which_psql_from(
            &["/nonexistent/psql", &wedged, "false", "true"],
            Duration::from_millis(300),
        );
        assert_eq!(found.as_deref(), Some("true"));
        assert!(start.elapsed() < Duration::from_secs(5));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn tls_flag_rewrites_connstring_to_require_tls() {
        // Absent sslmode: appended in both connstring forms.
        assert_eq!(
            require_tls_connstring("postgres://h/db").unwrap(),
            "postgres://h/db?sslmode=require"
        );
        assert_eq!(
            require_tls_connstring("postgres://h/db?application_name=x").unwrap(),
            "postgres://h/db?application_name=x&sslmode=require"
        );
        assert_eq!(
            require_tls_connstring("host=h dbname=db").unwrap(),
            "host=h dbname=db sslmode=require"
        );
        // allow/prefer may fall back to plain text: upgraded.
        assert_eq!(
            require_tls_connstring("postgres://h/db?sslmode=prefer").unwrap(),
            "postgres://h/db?sslmode=require"
        );
        assert_eq!(
            require_tls_connstring("host=h sslmode=allow dbname=db").unwrap(),
            "host=h sslmode=require dbname=db"
        );
        // Already strong: untouched.
        for strong in ["require", "verify-ca", "verify-full"] {
            let url = format!("postgres://h/db?sslmode={strong}");
            assert_eq!(require_tls_connstring(&url).unwrap(), url);
        }
        // Contradiction / nonsense: fail naming the conflict.
        assert!(require_tls_connstring("postgres://h/db?sslmode=disable").is_err());
        assert!(require_tls_connstring("postgres://h/db?sslmode=bogus").is_err());
    }
}
