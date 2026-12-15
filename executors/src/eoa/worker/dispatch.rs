//! Pure dispatch and scheduling decisions checked by Kani.
use std::time::Duration;

const MAX_RECOVERY_GROUP: usize = 32;
const MAX_FRESH_GROUP: usize = 64;

/// Wait one minute after the original submission, then back off to
/// sixteen minutes. Exact-wire recovery has its own shorter cadence.
pub(super) fn replacement_delay_ms(attempts: usize) -> u64 {
    60_000 << attempts.saturating_sub(1).min(4)
}

pub(super) const MAX_RECEIPTS_PER_POLL: usize = 1024;

// A fully reconciled busy page earns one early check. Every read still
// passes the same candidate, finality and terminal evidence checks.
pub(super) fn poll_due(now: u64, last: u64, fast: bool) -> bool {
    now.saturating_sub(last) >= if fast { 1_000 } else { 5_000 }
}

fn busy_page(requested: usize) -> bool {
    (512..=MAX_RECEIPTS_PER_POLL).contains(&requested)
}

// Permit more terminal decisions at the one journal writer only on
// large pages. RPC concurrency and authorization limits are separate.
pub(super) fn terminal_window(requested: usize) -> usize {
    const BUSY_PAGE_LIMIT: usize = 96;
    const DEFAULT_LIMIT: usize = 32;
    if busy_page(requested) {
        BUSY_PAGE_LIMIT
    } else {
        DEFAULT_LIMIT
    }
}

pub(super) struct ReceiptPage {
    pub requested: usize,
    pub settled: usize,
    pub succeeded: usize,
    pub reverted: usize,
    pub requeued: usize,
    pub cross_nonce: bool,
    pub conflicting_hashes: bool,
    pub unresolved: bool,
}

impl ReceiptPage {
    pub(super) fn fast_poll(&self) -> bool {
        busy_page(self.requested)
            && self.requested == self.settled
            && self.succeeded.checked_add(self.reverted) == Some(self.requested)
            && self.requeued == 0
            && !self.cross_nonce
            && !self.conflicting_hashes
            && !self.unresolved
    }
}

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

/// Preparation is independent of the send window. Legacy NOOP holes are
/// handled in nonce order outside this concurrent preparation path.
pub(super) fn preparation_limit(preparation: usize, broadcast: usize) -> Option<usize> {
    if !(1..=128).contains(&preparation) || !(1..=128).contains(&broadcast) {
        return None;
    }
    Some(preparation)
}

pub(super) fn layout(concurrency: usize, fresh: bool) -> Option<(usize, usize)> {
    if !(1..=128).contains(&concurrency) {
        return None;
    }
    let maximum = if fresh {
        MAX_FRESH_GROUP
    } else {
        MAX_RECOVERY_GROUP
    };
    let groups = concurrency.div_ceil(maximum);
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
