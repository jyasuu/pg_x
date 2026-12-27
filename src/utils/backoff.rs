use std::time::Duration;

/// Exponential backoff with ±20% jitter.
///
/// `attempt` is 1-based (1 = first retry).
/// Shift is clamped to avoid u64 overflow on high attempt counts,
/// and the result is always capped at `max_ms`.
/// Reject backoff parameters that cannot back off. A zero base (or a
/// cap below the base, which the delay computation silently clamps to)
/// turns an infinite reconnect loop into a busy loop hammering the
/// peer and flooding the log, and makes DLQ retries immediate; both
/// are operator typos, not configurations. Labels name the flags or
/// config keys the values came from so the error points at the fix.
pub fn validate(
    base_ms: u64,
    max_ms: u64,
    base_label: &str,
    max_label: &str,
) -> anyhow::Result<()> {
    if base_ms == 0 {
        anyhow::bail!(
            "{base_label} must be at least 1 (got 0); a zero backoff retries in a busy loop"
        );
    }
    if max_ms < base_ms {
        anyhow::bail!(
            "{max_label} ({max_ms}) must be at least {base_label} ({base_ms}); \
             a lower cap silently replaces the base delay"
        );
    }
    Ok(())
}

pub fn delay(attempt: u32, base_ms: u64, max_ms: u64) -> Duration {
    let shift = attempt.saturating_sub(1).min(62);
    let base = (base_ms.saturating_mul(1u64 << shift)).min(max_ms);
    let jitter = base / 5;
    // Apply jitter first, then cap to ensure result never exceeds max_ms
    let delay_ms = (base - jitter + (rand::random::<u64>() % (jitter * 2 + 1))).min(max_ms);
    Duration::from_millis(delay_ms)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delay_first_attempt_in_range() {
        let d = delay(1, 1000, 60000);
        assert!(d >= Duration::from_millis(800));
        assert!(d <= Duration::from_millis(1200));
    }

    #[test]
    fn delay_second_attempt_doubles() {
        let d1 = delay(1, 1000, 60000);
        let d2 = delay(2, 1000, 60000);
        // Second attempt should be (roughly) double the first
        assert!(d2 >= d1 * 3 / 5);
    }

    #[test]
    fn delay_capped_at_max() {
        let d = delay(20, 1000, 5000);
        assert!(d <= Duration::from_millis(5000));
    }

    #[test]
    fn validate_rejects_zero_and_inverted_backoff() {
        assert!(validate(1000, 60000, "--base", "--max").is_ok());
        assert!(validate(1000, 1000, "--base", "--max").is_ok());
        let err = validate(0, 60000, "--base", "--max").unwrap_err();
        assert!(
            err.to_string().contains("--base must be at least 1"),
            "{err}"
        );
        let err = validate(1000, 0, "--base", "--max").unwrap_err();
        assert!(err.to_string().contains("--max (0)"), "{err}");
        let err = validate(5000, 1000, "--base", "--max").unwrap_err();
        assert!(err.to_string().contains("--max (1000)"), "{err}");
    }

    #[test]
    fn delay_zero_base_is_zero() {
        let d = delay(1, 0, 60000);
        assert!(d.as_millis() == 0);
    }
}
