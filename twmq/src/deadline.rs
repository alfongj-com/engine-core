//! Redis scores stay in Unix seconds so existing delayed jobs and readers
//! remain compatible. Compare whole milliseconds, rounding a short NACK up
//! and the pop clock down. No rounding is applied to lease TTLs here.
use std::time::Duration;

pub(super) fn score(millis: u128) -> String {
    format!("{}.{:03}", millis / 1_000, millis % 1_000)
}

pub(super) fn nack_millis(now: Duration, delay: Duration) -> u128 {
    // Retain the persisted whole-second schedule for zero or longer delays.
    if delay.is_zero() || delay.as_secs() > 0 {
        return (u128::from(now.as_secs()) + u128::from(delay.as_secs())) * 1_000;
    }
    // Two subsecond parts fit in u32, including the carry across a second.
    let fraction = now.subsec_nanos() + delay.subsec_nanos();
    u128::from(now.as_secs()) * 1_000 + u128::from(fraction.div_ceil(1_000_000))
}
