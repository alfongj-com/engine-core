//! Dependency-free fee arithmetic shared by transaction construction and Kani.

/// `min(cap, u128::MAX, floor(value * multiplier / 100))`, where the
/// multiplication in this specification is over mathematical natural numbers.
pub(super) fn capped_increase(value: u128, multiplier: u32, cap: Option<u128>) -> u128 {
    let (quotient, remainder) = division_parts(value);
    capped_increase_parts(quotient, remainder, multiplier, cap)
}

pub(super) fn division_parts(value: u128) -> (u128, u128) {
    (value / 100, value % 100)
}

/// Quotient/remainder form used by `capped_increase`. The caller supplies
/// `quotient = value / 100` and `remainder = value % 100`.
pub(super) fn capped_increase_parts(
    quotient: u128,
    remainder: u128,
    multiplier: u32,
    cap: Option<u128>,
) -> u128 {
    // Divide first without losing the remainder: multiplying u128 fee data
    // directly can wrap in release builds or panic in debug builds.
    let multiplier = u128::from(multiplier);
    let bumped = quotient
        .saturating_mul(multiplier)
        .saturating_add(remainder * multiplier / 100);
    bumped.min(cap.unwrap_or(u128::MAX))
}

/// Increase both dynamic fees, preserving independent caller caps and the
/// EIP-1559 requirement that the priority fee does not exceed the total fee.
pub(super) fn capped_dynamic_fees(
    fee: u128,
    priority: u128,
    multiplier: u32,
    fee_cap: Option<u128>,
    priority_cap: Option<u128>,
) -> (u128, u128) {
    let fee = capped_increase(fee, multiplier, fee_cap);
    let priority = capped_increase(priority, multiplier, priority_cap).min(fee);
    (fee, priority)
}

/// Fill only missing fields. A partial ceiling must survive a quote on
/// the wrong side of that ceiling. With neither field supplied, reject an
/// inverted quote so the caller can retry the provider.
pub(super) fn complete_quote(
    total: Option<u128>,
    priority: Option<u128>,
    quoted_total: u128,
    quoted_tip: u128,
) -> Option<(u128, u128)> {
    match (total, priority) {
        (Some(fee), None) => Some((fee, quoted_tip.min(fee))),
        (None, Some(tip)) => Some((quoted_total.max(tip), tip)),
        (None, None) => (quoted_tip <= quoted_total).then_some((quoted_total, quoted_tip)),
        (Some(fee), Some(tip)) => (tip <= fee).then_some((fee, tip)),
    }
}

/// Caps on the actual signed transaction, independent of the fee estimator.
/// An absent price/pair permits the provider's normal pricing fallback.
#[derive(Clone, Copy)]
pub(super) enum Limits {
    Auto,
    Legacy(u128),
    Dynamic {
        total: Option<u128>,
        priority: Option<u128>,
    },
}

impl Limits {
    pub(super) fn caps(self) -> (Option<u128>, Option<u128>) {
        match self {
            Self::Auto => (None, None),
            Self::Legacy(price) => (Some(price), None),
            Self::Dynamic { total, priority } => (total, priority),
        }
    }

    /// A supplied gas limit is part of the request. Fee replacements may
    /// change prices within the ceilings, but cannot change that gas limit.
    pub(super) fn allows(
        self,
        requested_gas: Option<u64>,
        gas: u64,
        fee: u128,
        tip: Option<u128>,
    ) -> bool {
        if requested_gas.is_some_and(|expected| expected != gas) || tip.is_some_and(|p| p > fee) {
            return false;
        }
        match (self, tip) {
            (Self::Auto, _) => true,
            (Self::Legacy(price), None) => fee <= price,
            (Self::Dynamic { total, priority }, Some(p)) => {
                total.is_none_or(|cap| fee <= cap) && priority.is_none_or(|cap| p <= cap)
            }
            _ => false,
        }
    }
}
