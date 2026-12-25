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

#[cfg(test)]
mod tests {
    use super::Shell;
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
}
