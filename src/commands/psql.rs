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

pub fn run(url: String, args: PsqlArgs) -> Result<()> {
    let psql = which_psql()?;

    let mut cmd = Command::new(&psql);
    cmd.arg(url);

    if let Some(ref c) = args.command {
        cmd.arg("-c").arg(c);
    }
    if let Some(ref f) = args.file {
        cmd.arg("-f").arg(f);
    }

    let status = cmd
        .status()
        .with_context(|| format!("Failed to execute psql: {}", psql))?;

    if !status.success() {
        anyhow::bail!("psql exited with status: {}", status);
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
}
