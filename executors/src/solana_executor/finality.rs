//! Keep absent, provisional and contradictory observations out of the
//! terminal path. Kani instantiates these checks with symbolic error codes.
//! The SDK parses the wire and supplies the concrete error types.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Status {
    Inconsistent,
    Pending,
    ReadReceipt,
}

pub(super) fn status<E: PartialEq>(
    slot: u64,
    context: u64,
    rooted: bool,
    finalized: bool,
    error: &Option<E>,
    result: &Result<(), E>,
) -> Status {
    if context < slot || error.as_ref() != result.as_ref().err() {
        Status::Inconsistent
    } else if rooted && finalized {
        Status::ReadReceipt
    } else {
        Status::Pending
    }
}

/// Both RPC methods carry two representations of the outcome. A matching
/// signature and slot cannot resolve a contradiction between those fields.
pub(super) fn receipt_matches<E: PartialEq>(
    status_slot: u64,
    receipt_slot: u64,
    signature_matches: bool,
    status_error: &Option<E>,
    meta: Option<(&Option<E>, &Result<(), E>)>,
) -> bool {
    signature_matches
        && status_slot == receipt_slot
        && meta.is_some_and(|(error, result)| {
            status_error == error && error.as_ref() == result.as_ref().err()
        })
}

/// Collection time before flushing a partial group of history lookups.
/// Stored once per cache and shared by the cached clients. This never
/// changes the evidence needed to recognize a finalized transaction.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StatusBatchWindow(std::time::Duration);

impl StatusBatchWindow {
    pub fn from_millis(ms: u64) -> Option<Self> {
        (1..=25)
            .contains(&ms)
            .then(|| Self(std::time::Duration::from_millis(ms)))
    }

    pub fn duration(self) -> std::time::Duration {
        self.0
    }
}

impl Default for StatusBatchWindow {
    fn default() -> Self {
        Self(std::time::Duration::from_millis(5))
    }
}

/// A scheduling hint for a visible, confirmed operation. It can delay an
/// early poll, never grant a broadcast or establish execution or finality.
pub(super) fn confirmed_delay(
    base: std::time::Duration,
    confirmations: Option<usize>,
) -> std::time::Duration {
    let Some(count) = confirmations else {
        return base;
    };
    // An empirical estimate for confirmed observations. Preserve half
    // seconds and cap the wait if progress stalls or a fork disappears.
    // These tuning constants have no role in deciding finality.
    let hint = (34usize.saturating_sub(count) * 500).min(16_000);
    base.max(std::time::Duration::from_millis(hint as u64))
}
