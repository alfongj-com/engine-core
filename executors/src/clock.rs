//! Persisted wall-clock values. Use an Instant for local timeouts.
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub(crate) fn since_epoch() -> Duration {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
}

/// Unix milliseconds for EVM state and latency metrics.
pub fn current_timestamp_ms() -> u64 {
    millis(since_epoch())
}

pub(crate) fn millis(elapsed: Duration) -> u64 {
    elapsed.as_millis().try_into().unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wall_time_truncates_fractions_without_wrap() {
        assert_eq!(millis(Duration::new(0, 999_999)), 0);
        assert_eq!(millis(Duration::new(1, 1_000_000)), 1_001);
        assert_eq!(millis(Duration::from_millis(u64::MAX)), u64::MAX);
        assert_eq!(millis(Duration::MAX), u64::MAX);
    }
}
