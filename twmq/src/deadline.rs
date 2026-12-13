//! Delayed jobs use decimal Unix seconds, including legacy integer scores.
//! Round a new deadline up to a millisecond and the reader's clock down.
//! Metadata timestamps and Redis lease TTLs remain in whole seconds.
use std::time::Duration;

pub(super) fn score(millis: u128) -> String {
    format!("{}.{:03}", millis / 1_000, millis % 1_000)
}

/// Do the addition before rounding. Even two maximum Durations fit in
/// this representation, including the carry from the subsecond parts.
pub(super) fn delay_millis(now: Duration, delay: Duration) -> u128 {
    let fraction = now.subsec_nanos() + delay.subsec_nanos();
    (u128::from(now.as_secs()) + u128::from(delay.as_secs())) * 1_000
        + u128::from(fraction.div_ceil(1_000_000))
}

/// Below 2^43 seconds adjacent IEEE-754 binary64 values differ by at most
/// 2^-10 seconds, strictly less than a millisecond. Do not silently merge
/// distinct deadline quanta or wrap an unrepresentable request.
pub(super) fn representable(millis: u128) -> bool {
    millis < (1u128 << 43) * 1_000
}
