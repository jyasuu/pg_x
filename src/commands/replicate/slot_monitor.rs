//! Background replication-slot health monitor.
//!
//! Polls `pg_replication_slots` on its own control-plane connection so it
//! never blocks the WAL stream, logs lag/retained-WAL metrics, alerts when
//! retained WAL exceeds the configured ceiling, and — only when explicitly
//! enabled and the slot is inactive — drops the slot as a disk-protection
//! last resort. See docs/replication-snapshot-health-schema.md §2.

use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, error, info, warn};

use crate::replication::slot::{self, evaluate_health, HealthAction, SlotHealth};
use crate::utils::{db, tls};

use super::metrics::Metrics;

/// Reject monitor settings that can never do what they say: a zero
/// retained-WAL ceiling is exceeded by any retained byte, so with
/// auto-drop it would drop an inactive slot at the first poll; and a
/// zero poll interval disables the monitor, so a ceiling/auto-drop
/// configured alongside it would silently never be enforced.
pub(crate) fn validate_slot_monitor(
    interval_secs: u64,
    max_retained_wal_bytes: Option<u64>,
    auto_drop: bool,
) -> anyhow::Result<()> {
    if max_retained_wal_bytes == Some(0) {
        anyhow::bail!(
            "--max-retained-wal-bytes must be at least 1 (got 0): a zero ceiling              is exceeded by any retained WAL"
        );
    }
    if interval_secs == 0 && (max_retained_wal_bytes.is_some() || auto_drop) {
        anyhow::bail!(
            "--slot-health-interval-secs 0 disables the slot health monitor, so              --max-retained-wal-bytes/--slot-auto-drop would never be enforced;              set a positive interval or drop the ceiling"
        );
    }
    Ok(())
}

#[derive(Debug, Clone)]
pub(crate) struct SlotMonitorConfig {
    pub slot_name: String,
    pub interval: Duration,
    pub max_retained_wal_bytes: Option<u64>,
    pub auto_drop: bool,
}

/// Log one health observation and act on the verdict. Returns `true` when
/// the slot was dropped (monitoring should stop: there is nothing left to
/// watch, and the stream will fail and surface the loss).
async fn report(
    client: &tokio_postgres::Client,
    cfg: &SlotMonitorConfig,
    health: &SlotHealth,
    metrics: &Option<Arc<Metrics>>,
) -> bool {
    if let Some(m) = metrics {
        m.observe_slot(health.active, health.lag_bytes, health.retained_wal_bytes);
    }
    info!(
        slot = %health.name,
        active = health.active,
        wal_status = health.wal_status.as_deref().unwrap_or("unknown"),
        confirmed_flush_lsn = %health
            .confirmed_flush_lsn
            .map(|l| l.to_string())
            .unwrap_or_else(|| "-".into()),
        restart_lsn = %health
            .restart_lsn
            .map(|l| l.to_string())
            .unwrap_or_else(|| "-".into()),
        retained_wal_bytes = health.retained_wal_bytes.unwrap_or(-1),
        lag_bytes = health.lag_bytes.unwrap_or(-1),
        "Slot health"
    );

    match evaluate_health(health, cfg.max_retained_wal_bytes, cfg.auto_drop) {
        HealthAction::Ok => false,
        HealthAction::Lost => {
            error!(
                slot = %health.name,
                "Replication slot WAL is lost (wal_status=lost): changes have been \
                 skipped. Drop the slot and re-sync (e.g. --reset-slot --snapshot)"
            );
            false
        }
        HealthAction::Unreserved => {
            warn!(
                slot = %health.name,
                retained_wal_bytes = health.retained_wal_bytes.unwrap_or(-1),
                "Replication slot is unreserved (wal_status=unreserved): its WAL may \
                 be removed at any time; check max_slot_wal_keep_size and consumer lag"
            );
            false
        }
        HealthAction::WarnRetained { retained, limit } => {
            warn!(
                slot = %health.name,
                retained_wal_bytes = retained,
                max_retained_wal_bytes = limit,
                "Replication slot retained WAL exceeds configured ceiling"
            );
            false
        }
        HealthAction::CannotDropActive { retained, limit } => {
            warn!(
                slot = %health.name,
                retained_wal_bytes = retained,
                max_retained_wal_bytes = limit,
                "Replication slot retained WAL exceeds ceiling and auto-drop is on, \
                 but the slot is active and cannot be dropped; fix the consumer or \
                 stop it so the slot can be dropped"
            );
            false
        }
        HealthAction::DropSlot { retained, limit } => {
            error!(
                slot = %health.name,
                retained_wal_bytes = retained,
                max_retained_wal_bytes = limit,
                "Dropping inactive replication slot: retained WAL exceeds ceiling \
                 and auto-drop is enabled. The CDC position is lost; re-sync with \
                 --reset-slot --snapshot"
            );
            match slot::drop_slot(client, &health.name).await {
                Ok(()) => true,
                Err(e) => {
                    error!(slot = %health.name, error = %e, "Failed to auto-drop slot");
                    false
                }
            }
        }
    }
}

/// Startup check, run once before streaming: a lost slot is fatal (streaming
/// from it would silently skip changes), unreserved / over-ceiling warn.
pub(crate) async fn check_slot_at_startup(
    client: &tokio_postgres::Client,
    cfg: &SlotMonitorConfig,
) -> anyhow::Result<()> {
    let Some(health) = slot::slot_health(client, &cfg.slot_name).await? else {
        // Temporary slots are created by the streaming connection itself, so
        // absence here is expected in that mode.
        debug!(slot = %cfg.slot_name, "Slot not present at startup check");
        return Ok(());
    };
    match evaluate_health(&health, cfg.max_retained_wal_bytes, false) {
        HealthAction::Lost => anyhow::bail!(
            "replication slot '{}' has wal_status=lost: its WAL has been removed and \
             changes were skipped. Drop it and re-sync (e.g. --reset-slot --snapshot)",
            cfg.slot_name
        ),
        HealthAction::Unreserved => warn!(
            slot = %cfg.slot_name,
            "Replication slot is unreserved (wal_status=unreserved): its WAL may be \
             removed at any time"
        ),
        HealthAction::WarnRetained { retained, limit }
        | HealthAction::DropSlot { retained, limit }
        | HealthAction::CannotDropActive { retained, limit } => warn!(
            slot = %cfg.slot_name,
            retained_wal_bytes = retained,
            max_retained_wal_bytes = limit,
            "Replication slot retained WAL already exceeds configured ceiling at startup"
        ),
        HealthAction::Ok => {}
    }
    info!(
        slot = %health.name,
        active = health.active,
        wal_status = health.wal_status.as_deref().unwrap_or("unknown"),
        retained_wal_bytes = health.retained_wal_bytes.unwrap_or(-1),
        lag_bytes = health.lag_bytes.unwrap_or(-1),
        "Slot health at startup"
    );
    Ok(())
}

/// Spawn the polling monitor. The returned handle should be aborted when
/// replication ends. Poll failures are logged and retried next interval
/// (reconnecting the control connection if needed); they never affect the
/// stream.
pub(crate) fn spawn(
    base_url: String,
    use_tls: bool,
    cfg: SlotMonitorConfig,
    metrics: Option<Arc<Metrics>>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut client: Option<tokio_postgres::Client> = None;
        let mut ticker = tokio::time::interval(cfg.interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;

            if client.is_none() {
                match connect(&base_url, use_tls).await {
                    Ok(c) => client = Some(c),
                    Err(e) => {
                        warn!(error = %e, "Slot health monitor could not connect; retrying next interval");
                        continue;
                    }
                }
            }
            let c = client.as_ref().expect("client just ensured");
            match slot::slot_health(c, &cfg.slot_name).await {
                Ok(Some(health)) => {
                    if report(c, &cfg, &health, &metrics).await {
                        info!(slot = %cfg.slot_name, "Slot dropped by health monitor; stopping monitor");
                        return;
                    }
                }
                Ok(None) => {
                    debug!(slot = %cfg.slot_name, "Slot not present (temporary slot not yet created, or dropped)");
                }
                Err(e) => {
                    warn!(error = %e, "Slot health poll failed; reconnecting next interval");
                    client = None;
                }
            }
        }
    })
}

async fn connect(base_url: &str, use_tls: bool) -> anyhow::Result<tokio_postgres::Client> {
    let connector = tls::build_tls(use_tls)?;
    let (client, conn) = db::connect_bounded(base_url, connector).await?;
    tokio::spawn(async move {
        if let Err(e) = conn.await {
            debug!(error = %e, "Slot health monitor connection closed");
        }
    });
    Ok(client)
}

#[cfg(test)]
mod tests {
    use super::validate_slot_monitor;

    #[test]
    fn zero_ceiling_and_disabled_monitor_with_ceiling_fail_at_startup() {
        let err = validate_slot_monitor(60, Some(0), false).unwrap_err();
        assert!(
            err.to_string().contains("--max-retained-wal-bytes"),
            "{err}"
        );
        let err = validate_slot_monitor(0, Some(1024), true).unwrap_err();
        assert!(
            err.to_string().contains("--slot-health-interval-secs"),
            "{err}"
        );
        // Plain disabled monitor and a normal ceiling stay valid.
        validate_slot_monitor(0, None, false).unwrap();
        validate_slot_monitor(60, Some(1024), true).unwrap();
        validate_slot_monitor(60, None, false).unwrap();
    }
}
