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

/// A scheduling hint for a visible, confirmed operation. It can delay an
/// early poll, never grant a broadcast or establish execution or finality.
pub(super) fn confirmed_delay(
    base: std::time::Duration,
    confirmations: Option<usize>,
) -> std::time::Duration {
    let Some(count) = confirmations else {
        return base;
    };
    // Estimate remaining time with 32 confirmations and 400 ms per
    // confirmation, rounded down to seconds. These are tuning constants.
    // Cap the hint in case the provider is stale or finalizes much earlier.
    let hint = ((32usize.saturating_sub(count) * 2) / 5).min(10);
    base.max(std::time::Duration::from_secs(hint as u64))
}
