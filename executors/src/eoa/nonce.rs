//! Nonces are Redis sorted-set scores. Offline reconstruction also compares
//! the exclusive cursor in Lua. Keep both in the same exact integer domain.
pub(crate) const MAX_CURSOR: u64 = (1 << 53) - 1;

/// Reserve a nonempty half-open interval. The next cursor must remain exact.
pub(crate) fn end(first: u64, count: u64) -> Option<u64> {
    let next = first.checked_add(count)?;
    (count != 0 && next <= MAX_CURSOR).then_some(next)
}

/// Given distinct prepared nonces, their minimum, maximum and count
/// determine whether they cover the whole interval in any input order.
pub(crate) fn reservation_end(first: u64, last: u64, count: u64) -> Option<u64> {
    end(first, count).filter(|&next| next - 1 == last)
}

/// Respect the per-wallet window, the retained-attempt ceiling and the
/// remaining representable interval, including the final partial batch.
pub(crate) fn budget(
    cursor: u64,
    consumed: u64,
    window: u64,
    submitted: u64,
    borrowed: u64,
    attempt_limit: u64,
) -> Option<u64> {
    let in_flight = cursor.checked_sub(consumed)?;
    let slots = window.saturating_sub(in_flight);
    let retained = submitted.saturating_add(borrowed);
    let headroom = attempt_limit.saturating_sub(retained);
    Some(slots.min(headroom).min(MAX_CURSOR.checked_sub(cursor)?))
}

/// Reclaim only a trailing suffix above both the highest active reservation
/// and the consumed prefix. A delegated caller can never lower this floor.
pub(crate) fn cleanup(consumed: u64, highest: Option<u64>) -> Option<u64> {
    let reserved = match highest {
        Some(nonce) => end(nonce, 1)?,
        None => 0,
    };
    (consumed <= MAX_CURSOR).then_some(consumed.max(reserved))
}

/// Only holes between the consumed prefix and the highest reservation can
/// still need filling. Trailing space is reclaimed by the fresh cursor.
pub(crate) fn recyclable(consumed: u64, next: u64, nonce: u64) -> bool {
    consumed <= nonce && nonce < next.saturating_sub(1)
}

/// Only a rolled-back or recycled reservation may skip the post-cleanup
/// network check. The allocator's high-water mark can outlive a reorg.
pub(crate) struct Type4Barrier {
    pub nonce: u64,
    pub reserved: bool,
    pub cursor: u64,
    pub recycled: bool,
}

impl Type4Barrier {
    pub(crate) fn needs_latest(&self) -> bool {
        !self.reserved && self.cursor > self.nonce && !self.recycled
    }

    pub(crate) fn blocks(&self, latest: Option<u64>) -> bool {
        self.reserved || (self.needs_latest() && latest.is_none_or(|count| count <= self.nonce))
    }
}
