use anyhow::{Context, Result};
use std::collections::HashMap;
use std::time::Duration;

/// Per-attempt budget for one shell command, matching the webhook/ES
/// per-attempt timeout. Without a bound, a command that hangs (waiting
/// on a dead service, a lock, stdin) wedges the whole stream with the
/// replication slot held: no later event is delivered, no retry or DLQ
/// path runs, and slot lag grows until an operator kills pgx. On expiry
/// the child is killed and the attempt errors, so the caller's normal
/// retry/DLQ handling applies. Only the direct `sh -c` child is killed;
/// grandchildren it spawned may outlive the attempt (they hold no slot,
/// and the command must already be idempotent on redelivery).
pub const SHELL_TIMEOUT: Duration = Duration::from_secs(30);

/// Shell transport handle shared by the sink seams.
///
/// Hides process spawning behind one `run` method; the caller builds the full
/// child environment (payload, channel, contract overrides).
pub struct Shell {
    command: String,
    timeout: Duration,
}

impl Shell {
    pub fn new(command: impl Into<String>) -> Self {
        Self::with_timeout(command, SHELL_TIMEOUT)
    }

    pub fn with_timeout(command: impl Into<String>, timeout: Duration) -> Self {
        Self {
            command: command.into(),
            timeout,
        }
    }

    /// Run the command via `sh -c`, with `env` as the child environment.
    /// Errors when the command cannot be spawned, exits non-zero, or
    /// exceeds the per-attempt timeout (the child is killed first).
    pub async fn run(&self, env: &HashMap<String, String>) -> Result<()> {
        validate_shell_command(&self.command)?;
        let mut child = tokio::process::Command::new("sh")
            .arg("-c")
            .arg(&self.command)
            .envs(env)
            .kill_on_drop(true)
            .spawn()
            .context("Failed to spawn shell command")?;

        let status = match tokio::time::timeout(self.timeout, child.wait()).await {
            Ok(status) => status.context("Failed to wait for shell command")?,
            Err(_elapsed) => {
                let _ = child.kill().await;
                anyhow::bail!(
                    "Shell command timed out after {:?} and was killed",
                    self.timeout
                );
            }
        };

        if !status.success() {
            anyhow::bail!(
                "Shell command exited with status: {}",
                status.code().unwrap_or(-1)
            );
        }

        Ok(())
    }
}

/// Reject an empty or whitespace-only shell command at startup.
///
/// `sh -c ''` exits 0, so an empty command (typically an unset env var
/// expanded into `--command "$HOOK"` or a blank config value) used to
/// "deliver" every event successfully while doing nothing: the slot
/// acked, DLQ records were removed as replayed, and the loss was
/// silent. Entry points validate before connecting; `run` re-checks
/// so no construction path can ack through a no-op.
pub fn validate_shell_command(command: &str) -> Result<()> {
    if command.trim().is_empty() {
        anyhow::bail!(
            "shell command is empty: provide a non-empty --command \
             (an empty command would silently drop every event)"
        );
    }
    Ok(())
}

/// Validate operator-supplied shell env pairs and build the base env map.
///
/// Three silent-misapply shapes are rejected at startup instead:
/// a duplicate key (the later value used to win quietly), a name the
/// shell cannot reference (`FOO-BAR`, `1FOO`, embedded spaces — the
/// variable was set in the child but unreachable as `$NAME`), and a
/// reserved contract key (`reserved`: the `PGX_*` names pgx itself
/// injects per event, which would silently overwrite the operator's
/// value — or, for keys only set on some events, leak the operator's
/// stale value into events that should not carry it). Values are never
/// echoed in errors; they may be secrets.
pub fn validate_shell_envs(
    pairs: &[(String, String)],
    reserved: &[&str],
) -> Result<HashMap<String, String>> {
    let mut env = HashMap::with_capacity(pairs.len());
    for (k, v) in pairs {
        let valid = !k.is_empty()
            && k.chars()
                .next()
                .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
            && k.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
        if !valid {
            anyhow::bail!(
                "invalid shell env name '{k}': expected [A-Za-z_][A-Za-z0-9_]*                  (a name the shell cannot reference as ${k} would be silently useless)"
            );
        }
        if reserved.contains(&k.as_str()) {
            anyhow::bail!(
                "shell env '{k}' is reserved: pgx injects it per event and would                  silently overwrite your value; pick another name"
            );
        }
        if env.insert(k.clone(), v.clone()).is_some() {
            anyhow::bail!(
                "duplicate shell env '{k}': give each name once                  (the later value used to win silently)"
            );
        }
    }
    Ok(env)
}

#[cfg(test)]
mod tests {
    use super::{validate_shell_command, validate_shell_envs, Shell};
    use std::collections::HashMap;
    use std::time::Duration;

    #[tokio::test]
    async fn runs_command_with_env() {
        let shell = Shell::new("test \"$PGX_PAYLOAD\" = hello");
        let mut env = HashMap::new();
        env.insert("PGX_PAYLOAD".to_string(), "hello".to_string());
        shell.run(&env).await.unwrap();
    }

    #[tokio::test]
    async fn non_zero_exit_is_an_error() {
        let shell = Shell::new("exit 3");
        let err = shell.run(&HashMap::new()).await.unwrap_err();
        assert!(err.to_string().contains("status: 3"), "error: {err}");
    }

    /// A hanging command must error (retry/DLQ) instead of wedging the
    /// stream forever with the slot held.
    #[tokio::test]
    async fn hanging_command_times_out_and_is_killed() {
        let shell = Shell::with_timeout("sleep 30", Duration::from_millis(200));
        let result = tokio::time::timeout(Duration::from_secs(5), shell.run(&HashMap::new()))
            .await
            .expect("run must return, not hang on a stuck command");
        let err = result.unwrap_err();
        assert!(err.to_string().contains("timed out"), "error: {err}");
    }
    /// `sh -c ''` exits 0: an empty command must error, never report a
    /// delivery that did not happen.
    #[tokio::test]
    async fn empty_command_errors_instead_of_silent_success() {
        for command in ["", " ", " \t\n"] {
            assert!(validate_shell_command(command).is_err(), "{command:?}");
            let shell = Shell::new(command);
            let err = shell.run(&HashMap::new()).await.unwrap_err();
            assert!(err.to_string().contains("empty"), "error: {err}");
        }
        assert!(validate_shell_command("true").is_ok());
    }

    #[test]
    fn validate_shell_envs_rejects_silent_misapplies() {
        let ok = vec![("FOO".into(), "1".into()), ("_BAR2".into(), "x".into())];
        assert_eq!(validate_shell_envs(&ok, &["PGX_PAYLOAD"]).unwrap().len(), 2);
        for (pairs, needle) in [
            (
                vec![("FOO".into(), "1".into()), ("FOO".into(), "2".into())],
                "duplicate",
            ),
            (
                vec![("FOO-BAR".into(), "1".into())],
                "invalid shell env name",
            ),
            (vec![("1FOO".into(), "1".into())], "invalid shell env name"),
            (
                vec![("FOO BAR".into(), "1".into())],
                "invalid shell env name",
            ),
            (vec![("PGX_PAYLOAD".into(), "s3cret".into())], "reserved"),
        ] {
            let err = validate_shell_envs(&pairs, &["PGX_PAYLOAD"]).unwrap_err();
            assert!(err.to_string().contains(needle), "{err}");
            assert!(!err.to_string().contains("s3cret"), "value leaked: {err}");
        }
    }
}
