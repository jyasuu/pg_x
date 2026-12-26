//! Helpers for managing PostgreSQL logical replication slots.

use std::future::Future;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use tokio_postgres::Client;

/// Deadline for one control-plane query against `pg_replication_slots`.
/// These run on background paths (the slot health monitor polls every
/// interval and auto-drops over-ceiling slots) and at startup; a peer that
/// accepts the connection then goes silent (blackhole) must not wedge the
/// monitor forever with frozen gauges, nor hang startup. On timeout the
/// caller must discard the client: the cancelled query may leave the
/// connection desynced (the monitor reconnects on any poll error).
const CONTROL_QUERY_TIMEOUT: Duration = Duration::from_secs(30);

async fn bounded<T, E: Into<anyhow::Error>>(
    what: &str,
    fut: impl Future<Output = std::result::Result<T, E>>,
) -> Result<T> {
    bounded_within(CONTROL_QUERY_TIMEOUT, what, fut).await
}

async fn bounded_within<T, E: Into<anyhow::Error>>(
    timeout: Duration,
    what: &str,
    fut: impl Future<Output = std::result::Result<T, E>>,
) -> Result<T> {
    match tokio::time::timeout(timeout, fut).await {
        Ok(result) => result.map_err(Into::into),
        Err(_) => Err(anyhow::anyhow!(
            "{what} timed out after {}s (silent peer?); discard the connection",
            timeout.as_secs()
        )),
    }
}

/// Information about an existing replication slot.
#[derive(Debug)]
pub struct SlotInfo {
    pub name: String,
    pub plugin: String,
    pub database: Option<String>,
    pub active: bool,
    pub confirmed_flush_lsn: Option<String>,
    pub restart_lsn: Option<String>,
}

/// Validate a replication slot name.
///
/// PostgreSQL slot names must be valid identifiers: start with a letter or
/// underscore, followed by letters, digits, or underscores.
fn validate_slot_name(name: &str) -> Result<()> {
    let first = name.chars().next().unwrap_or('\0');
    if !first.is_ascii_alphabetic() && first != '_' {
        bail!("Invalid slot name '{name}': must start with a letter or underscore");
    }
    if !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        bail!("Invalid slot name '{name}': only letters, digits, and underscores are allowed");
    }
    Ok(())
}

/// Ensure a logical replication slot with the given name exists.
///
/// If the slot already exists this is a no-op (returns the existing slot info).
/// If it does not exist it is created with the `pgoutput` plugin.
///
/// `temporary` — create a temporary slot that is dropped when the session ends.
pub async fn ensure_slot(client: &Client, slot_name: &str, temporary: bool) -> Result<()> {
    validate_slot_name(slot_name)?;

    // Check if the slot already exists.
    let rows = bounded(
        "slot existence query",
        client.query(
            "SELECT slot_name, active FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot_name],
        ),
    )
    .await
    .context("Failed to query pg_replication_slots")?;

    if let Some(row) = rows.first() {
        let active: bool = row.get("active");
        if active {
            bail!(
                "Replication slot '{}' already exists and is currently active (in use by another process). \
                 Stop the other consumer or choose a different slot name.",
                slot_name
            );
        }
        // Slot exists and is not active — we can reuse it.
        return Ok(());
    }

    // Use the SQL function (works from any connection).
    let sql = if temporary {
        "SELECT pg_create_logical_replication_slot($1, 'pgoutput', true)"
    } else {
        "SELECT pg_create_logical_replication_slot($1, 'pgoutput', false)"
    };

    bounded("create replication slot", client.query(sql, &[&slot_name]))
        .await
        .with_context(|| format!("Failed to create replication slot '{slot_name}'"))?;

    Ok(())
}

/// Drop a replication slot by name. Does nothing if the slot doesn't exist.
pub async fn drop_slot(client: &Client, slot_name: &str) -> Result<()> {
    validate_slot_name(slot_name)?;

    let rows = bounded(
        "slot existence query",
        client.query(
            "SELECT 1 FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot_name],
        ),
    )
    .await
    .context("Failed to query pg_replication_slots")?;

    if rows.is_empty() {
        return Ok(());
    }

    bounded(
        "drop replication slot",
        client.query("SELECT pg_drop_replication_slot($1)", &[&slot_name]),
    )
    .await
    .with_context(|| format!("Failed to drop replication slot '{slot_name}'"))?;

    Ok(())
}

/// List all logical replication slots on the server.
pub async fn list_slots(client: &Client) -> Result<Vec<SlotInfo>> {
    let rows = bounded(
        "list replication slots",
        client.query(
            "SELECT slot_name, plugin, database, active, \
                    confirmed_flush_lsn::text, restart_lsn::text \
             FROM pg_replication_slots \
             WHERE slot_type = 'logical' \
             ORDER BY slot_name",
            &[],
        ),
    )
    .await
    .context("Failed to list replication slots")?;

    Ok(rows
        .into_iter()
        .map(|row| SlotInfo {
            name: row.get("slot_name"),
            plugin: row.get("plugin"),
            database: row.get("database"),
            active: row.get("active"),
            confirmed_flush_lsn: row.get("confirmed_flush_lsn"),
            restart_lsn: row.get("restart_lsn"),
        })
        .collect())
}

/// Health snapshot of one replication slot, from `pg_replication_slots`.
///
/// `retained_wal_bytes` is `pg_current_wal_lsn() - restart_lsn`: the WAL the
/// slot pins on the primary's disk. `lag_bytes` is
/// `pg_current_wal_lsn() - confirmed_flush_lsn`: how far the consumer's
/// acknowledged position trails the WAL head. Both are `None` when the
/// corresponding LSN is not yet set (fresh slot). `wal_status` requires
/// PostgreSQL 13+.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotHealth {
    pub name: String,
    pub active: bool,
    pub wal_status: Option<String>,
    pub confirmed_flush_lsn: Option<crate::replication::lsn::Lsn>,
    pub restart_lsn: Option<crate::replication::lsn::Lsn>,
    pub retained_wal_bytes: Option<i64>,
    pub lag_bytes: Option<i64>,
}

/// Fetch the health of one slot; `Ok(None)` when the slot does not exist.
pub async fn slot_health(client: &Client, slot_name: &str) -> Result<Option<SlotHealth>> {
    validate_slot_name(slot_name)?;
    // to_jsonb keeps wal_status working on PG < 13 (yields NULL there);
    // pg_lsn - pg_lsn yields numeric, hence the ::bigint casts.
    let rows = bounded(
        "slot health query",
        client.query(
            "WITH cur AS (SELECT CASE WHEN pg_is_in_recovery() \
                                      THEN pg_last_wal_replay_lsn() \
                                      ELSE pg_current_wal_lsn() END AS lsn) \
             SELECT slot_name, active, \
                    to_jsonb(pg_replication_slots.*)->>'wal_status' AS wal_status, \
                    confirmed_flush_lsn::text AS confirmed_flush_lsn, \
                    restart_lsn::text AS restart_lsn, \
                    CASE WHEN restart_lsn IS NULL THEN NULL \
                         ELSE ((SELECT lsn FROM cur) - restart_lsn)::bigint \
                    END AS retained_wal_bytes, \
                    CASE WHEN confirmed_flush_lsn IS NULL THEN NULL \
                         ELSE ((SELECT lsn FROM cur) - confirmed_flush_lsn)::bigint \
                    END AS lag_bytes \
             FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot_name],
        ),
    )
    .await
    .context("Failed to query slot health from pg_replication_slots")?;
    let Some(row) = rows.first() else {
        return Ok(None);
    };
    let parse_lsn = |col: &str| -> Result<Option<crate::replication::lsn::Lsn>> {
        match row.get::<_, Option<String>>(col) {
            Some(s) => Ok(Some(crate::replication::lsn::Lsn::parse(&s)?)),
            None => Ok(None),
        }
    };
    Ok(Some(SlotHealth {
        name: row.get("slot_name"),
        active: row.get("active"),
        wal_status: row.get("wal_status"),
        confirmed_flush_lsn: parse_lsn("confirmed_flush_lsn")?,
        restart_lsn: parse_lsn("restart_lsn")?,
        retained_wal_bytes: row.get("retained_wal_bytes"),
        lag_bytes: row.get("lag_bytes"),
    }))
}

/// What the health monitor should do about one observation. Pure decision
/// logic, separated from I/O so it is unit-testable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthAction {
    /// Nothing to report beyond the periodic metrics line.
    Ok,
    /// `wal_status = lost`: the slot's WAL is gone; changes were skipped.
    Lost,
    /// `wal_status = unreserved`: WAL may be removed at any time.
    Unreserved,
    /// Retained WAL over the configured ceiling; alert only.
    WarnRetained { retained: i64, limit: u64 },
    /// Over the ceiling, auto-drop enabled, and the slot is inactive, so it
    /// can actually be dropped.
    DropSlot { retained: i64, limit: u64 },
    /// Over the ceiling and auto-drop enabled, but the slot is active and
    /// PostgreSQL cannot drop an active slot; alert instead.
    CannotDropActive { retained: i64, limit: u64 },
}

pub fn evaluate_health(
    health: &SlotHealth,
    max_retained_wal_bytes: Option<u64>,
    auto_drop: bool,
) -> HealthAction {
    match health.wal_status.as_deref() {
        Some("lost") => return HealthAction::Lost,
        Some("unreserved") => return HealthAction::Unreserved,
        _ => {}
    }
    if let (Some(limit), Some(retained)) = (max_retained_wal_bytes, health.retained_wal_bytes) {
        if retained > limit as i64 {
            return if auto_drop && !health.active {
                HealthAction::DropSlot { retained, limit }
            } else if auto_drop {
                HealthAction::CannotDropActive { retained, limit }
            } else {
                HealthAction::WarnRetained { retained, limit }
            };
        }
    }
    HealthAction::Ok
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn bounded_control_query_times_out_on_silent_peer() {
        // A query future that never resolves (blackholed peer after a
        // successful connect) must surface as an error at the deadline,
        // not wedge the slot health monitor with frozen gauges.
        let err = bounded_within(
            Duration::from_millis(50),
            "slot health query",
            std::future::pending::<std::result::Result<(), anyhow::Error>>(),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("timed out"), "{err}");
        // Fast results pass through untouched.
        let ok: Result<u32> = bounded_within(Duration::from_secs(5), "slot health query", async {
            Ok::<_, anyhow::Error>(7)
        })
        .await;
        assert_eq!(ok.unwrap(), 7);
    }

    #[test]
    fn validate_slot_name_ok() {
        assert!(validate_slot_name("my_slot").is_ok());
        assert!(validate_slot_name("_pgx_slot_1").is_ok());
        assert!(validate_slot_name("a").is_ok());
    }

    #[test]
    fn validate_slot_name_invalid() {
        assert!(validate_slot_name("").is_err());
        assert!(validate_slot_name("123abc").is_err());
        assert!(validate_slot_name("has-hyphen").is_err());
        assert!(validate_slot_name("has.dot").is_err());
        assert!(validate_slot_name("").is_err());
    }

    #[test]
    fn validate_slot_name_unicode() {
        assert!(validate_slot_name("über_slot").is_err());
    }

    fn health(active: bool, wal_status: Option<&str>, retained: Option<i64>) -> SlotHealth {
        SlotHealth {
            name: "s".into(),
            active,
            wal_status: wal_status.map(str::to_string),
            confirmed_flush_lsn: None,
            restart_lsn: None,
            retained_wal_bytes: retained,
            lag_bytes: None,
        }
    }

    #[test]
    fn evaluate_health_ok_and_warn() {
        assert_eq!(
            evaluate_health(&health(true, Some("reserved"), Some(10)), Some(100), false),
            HealthAction::Ok
        );
        assert_eq!(
            evaluate_health(&health(true, Some("reserved"), Some(101)), Some(100), false),
            HealthAction::WarnRetained {
                retained: 101,
                limit: 100
            }
        );
        // No ceiling configured: never warns, however large.
        assert_eq!(
            evaluate_health(&health(true, Some("reserved"), Some(i64::MAX)), None, true),
            HealthAction::Ok
        );
        // Unknown retained (fresh slot): no warn.
        assert_eq!(
            evaluate_health(&health(true, Some("reserved"), None), Some(0), false),
            HealthAction::Ok
        );
    }

    #[test]
    fn evaluate_health_auto_drop_only_when_inactive() {
        assert_eq!(
            evaluate_health(&health(false, Some("reserved"), Some(101)), Some(100), true),
            HealthAction::DropSlot {
                retained: 101,
                limit: 100
            }
        );
        assert_eq!(
            evaluate_health(&health(true, Some("reserved"), Some(101)), Some(100), true),
            HealthAction::CannotDropActive {
                retained: 101,
                limit: 100
            }
        );
    }

    #[test]
    fn evaluate_health_lost_and_unreserved_win_over_retained() {
        assert_eq!(
            evaluate_health(&health(false, Some("lost"), Some(101)), Some(100), true),
            HealthAction::Lost
        );
        assert_eq!(
            evaluate_health(
                &health(true, Some("unreserved"), Some(101)),
                Some(100),
                true
            ),
            HealthAction::Unreserved
        );
    }
}
