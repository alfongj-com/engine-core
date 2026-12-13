//! Pure dispatch and scheduling decisions checked by Kani.
use std::time::Duration;

const MAX_GROUP: usize = 32;

/// An RPC may acknowledge another valid transaction or report no answer.
/// Neither permits announcing submission. Preserve the original RPC error.
pub(super) fn check_ack<E>(
    expected: [u8; 32],
    reply: Result<[u8; 32], E>,
    mismatch: impl FnOnce() -> E,
) -> Result<(), E> {
    if reply? != expected {
        return Err(mismatch());
    }
    Ok(())
}

/// Cap new reservations conservatively if the delegation lookup failed.
/// Neither a chain override nor the delegated cap can widen the operator limit.
pub(super) fn window(configured: u64, chain: u64, delegated: Option<bool>) -> u64 {
    match delegated {
        Some(false) if chain == 1628 => configured.min(20),
        Some(false) => configured,
        Some(true) | None => configured.min(1),
    }
}

pub(super) fn layout(concurrency: usize) -> Option<(usize, usize)> {
    if !(1..=128).contains(&concurrency) {
        return None;
    }
    let groups = concurrency.div_ceil(MAX_GROUP);
    Some((groups, concurrency / groups))
}

pub(super) struct Cycle {
    pub unsigned: bool,
    pub submitted: bool,
    pub recovering: bool,
    pub progressed: bool,
}

impl Cycle {
    pub(super) fn remaining(&self) -> bool {
        self.unsigned || self.submitted || self.recovering
    }

    /// During an ordinary receipt wait newly admitted work may trigger
    /// an earlier poll. No change to the nonce window or broadcast checks.
    pub(super) fn interruptible(&self, delay: Duration) -> bool {
        let only_receipts = self.submitted && !self.unsigned && !self.recovering;
        only_receipts && delay == Duration::from_secs(1)
    }

    /// Every continuation releases its lease and rejoins at the tail.
    /// A filled window needs a new chain observation before more work
    /// can start. Poll independently of whole-second block boundaries.
    pub(super) fn delay(&self, delegation: Option<bool>, full: bool) -> Option<Duration> {
        match delegation {
            Some(true) => Some(Duration::from_secs(2)),
            Some(false) if full && self.unsigned && self.submitted && !self.recovering => {
                Some(Duration::from_millis(300))
            }
            Some(false) if self.unsigned && self.progressed => None,
            _ => Some(Duration::from_secs(1)),
        }
    }
}
