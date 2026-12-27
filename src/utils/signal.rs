/// Wait for SIGINT (Ctrl-C) or SIGTERM (kill / container stop).
/// Falls back to pending if signal handlers cannot be installed — the process
/// will still run but won't respond to shutdown signals.
pub async fn shutdown_signal() {
    let ctrl_c = async {
        match tokio::signal::ctrl_c().await {
            Ok(()) => {}
            Err(e) => {
                tracing::warn!(error = %e, "Failed to install Ctrl-C handler — no graceful shutdown on SIGINT");
                std::future::pending::<()>().await;
            }
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(e) => {
                tracing::warn!(error = %e, "Failed to install SIGTERM handler — no graceful shutdown on SIGTERM");
                std::future::pending::<()>().await;
            }
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

/// Parse a KEY=VALUE string into a tuple. The input is never echoed
/// in errors: `--env`/`--header` values are routinely secrets, and a
/// bare entry without `=` may be the secret itself.
pub fn parse_key_val(s: &str) -> Result<(String, String), String> {
    let (k, v) = s
        .split_once('=')
        .ok_or_else(|| "Expected KEY=VALUE (entry not shown: it may be a secret)".to_string())?;
    if k.is_empty() {
        return Err(
            "Expected KEY=VALUE with a non-empty KEY (entry not shown: it may be a secret)"
                .to_string(),
        );
    }
    Ok((k.to_string(), v.to_string()))
}

/// Install the SIGINT/SIGTERM handlers once and broadcast the first signal
/// on a watch channel. Long-running commands spawn this before any
/// pre-streaming phase (snapshot copy, backfill) so a stop request during
/// that phase is observed cooperatively instead of killing the process
/// mid-copy, and so no signal can land in the gap between phases.
pub fn spawn_shutdown_watcher() -> tokio::sync::watch::Receiver<bool> {
    let (tx, rx) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        shutdown_signal().await;
        let _ = tx.send(true);
    });
    rx
}

/// Run `fut` to completion, or return `None` as soon as shutdown is
/// signalled on `rx` (dropping `fut`). Callers must treat `None` as
/// "interrupted at an arbitrary await point": work already confirmed by
/// the sink stays confirmed, and anything in flight is redelivered under
/// the same stable event_id on the next run.
pub async fn until_shutdown<F>(rx: &tokio::sync::watch::Receiver<bool>, fut: F) -> Option<F::Output>
where
    F: std::future::Future,
{
    let mut rx = rx.clone();
    tokio::select! {
        biased;
        _ = async {
            if *rx.borrow() {
                return;
            }
            let _ = rx.changed().await;
        } => None,
        out = fut => Some(out),
    }
}

#[cfg(test)]
mod tests {
    use super::{parse_key_val, spawn_shutdown_watcher, until_shutdown};

    #[tokio::test]
    async fn until_shutdown_returns_output_when_future_wins() {
        let (_tx, rx) = tokio::sync::watch::channel(false);
        assert_eq!(until_shutdown(&rx, async { 42 }).await, Some(42));
    }

    #[tokio::test]
    async fn until_shutdown_returns_none_when_already_signalled() {
        let (_tx, rx) = tokio::sync::watch::channel(true);
        assert_eq!(
            until_shutdown(&rx, std::future::pending::<u32>()).await,
            None
        );
    }

    #[tokio::test]
    async fn until_shutdown_interrupts_a_pending_future() {
        let (tx, rx) = tokio::sync::watch::channel(false);
        let interrupter = tokio::spawn(async move {
            tokio::task::yield_now().await;
            let _ = tx.send(true);
        });
        assert_eq!(
            until_shutdown(&rx, std::future::pending::<u32>()).await,
            None
        );
        interrupter.await.unwrap();
    }

    #[test]
    fn parse_key_val_never_echoes_the_entry() {
        // A bare --header/--env entry may be the secret itself; clap
        // prints this error verbatim, so it must not contain it.
        for bad in ["bare-secret", "=bare-secret"] {
            let err = parse_key_val(bad).unwrap_err();
            assert!(!err.contains("bare-secret"), "{err}");
        }
        assert_eq!(
            parse_key_val("Authorization=Bearer x").unwrap(),
            ("Authorization".to_string(), "Bearer x".to_string())
        );
    }

    #[tokio::test]
    async fn watcher_starts_unset() {
        let rx = spawn_shutdown_watcher();
        assert!(!*rx.borrow());
    }
}
