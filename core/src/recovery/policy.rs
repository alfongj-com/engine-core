//! Dependency-free authorization rules. The journal derives the phase inside
//! its SQL transaction. Callers must additionally check exact intent, replay
//! ownership, wire/receipt membership, leases and continuity. Kani imports
//! this file directly, including the bounds used in production.

use super::AdmissionState;

impl AdmissionState {
    /// Only live work requires a locally installed key. Both kinds of
    /// closed record still go through the original-intent comparison.
    pub fn requires_pool_member(self) -> bool {
        match self {
            Self::Admitted => true,
            Self::Terminal | Self::Quarantined => false,
        }
    }

    pub(super) fn phase(self, bound: bool) -> Phase {
        match (self, bound) {
            (Self::Admitted, false) => Phase::Ready,
            (Self::Admitted, true) => Phase::Bound,
            (Self::Terminal, false) => Phase::Rejected,
            (Self::Terminal, true) => Phase::Settled,
            (Self::Quarantined, false) => Phase::Cancelled,
            (Self::Quarantined, true) => Phase::Quarantined,
        }
    }
}

/// Minimal facts from a live admission and its independent history. A
/// historical EVM replacement may add a wire but never a second replay key.
pub(super) struct ActiveHistory {
    pub solana: bool,
    pub bound: bool,
    pub attempts: u64,
    pub other_key: bool,
    pub terminal: bool,
}

impl ActiveHistory {
    pub(super) fn consistent(&self) -> bool {
        if self.other_key || self.terminal {
            return false;
        }
        match AdmissionState::Admitted.phase(self.bound) {
            Phase::Ready => self.attempts == 0,
            Phase::Bound => self.attempts == 1 || (!self.solana && self.attempts > 1),
            _ => false,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Phase {
    Missing,
    Ready,
    Bound,
    Rejected,
    Settled,
    Cancelled,
    Quarantined,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Action {
    Reserve,
    Prepare,
    /// Known means an exact wire, under the same binding, is already recorded.
    Authorize {
        known: bool,
        replaceable: bool,
    },
    /// Independent attempt history also fences damaged or legacy metadata.
    Reject {
        attempted: bool,
    },
    Cancel {
        attempted: bool,
    },
    /// A final observation must independently match a recorded wire.
    Settle {
        agrees: bool,
    },
    /// Recovery mode and its budget are checked separately.
    RecoverySend,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Decision {
    Deny,
    Reuse,
    Write(Phase),
    Halt,
}

impl Phase {
    pub(super) fn decide(self, action: Action) -> Decision {
        use Action::*;
        use Decision::*;
        use Phase::*;
        match (self, action) {
            (Missing, Reserve) => Write(Ready),
            (Ready | Bound | Rejected | Settled, Reserve) => Reuse,
            (Ready | Bound, Prepare) => Reuse,
            (Ready, Authorize { known: false, .. }) => Write(Bound),
            (Bound, Authorize { known: true, .. }) => Reuse,
            (
                Bound,
                Authorize {
                    replaceable: true, ..
                },
            ) => Write(Bound),
            (Ready, Reject { attempted: false }) => Write(Rejected),
            (Rejected, Reject { attempted: false }) => Reuse,
            (Ready, Cancel { attempted: false }) => Write(Cancelled),
            (Cancelled, Cancel { attempted: false }) => Reuse,
            (Bound, Settle { .. }) => Write(Settled),
            (Settled, Settle { agrees: true }) => Reuse,
            (Settled, Settle { agrees: false }) => Halt,
            (Bound, RecoverySend) => Reuse,
            _ => Deny,
        }
    }
}

pub(super) const MAX_CALL_ROWS: usize = 64;
pub(super) const MAX_ROWS: usize = 128;
pub(super) const MAX_BYTES: usize = 4 * 1024 * 1024;

/// Allow one oversized item to make progress, subject to the journal's
/// independent record limit. Every non-singleton group obeys both bounds.
pub(super) fn fits(rows: usize, bytes: usize, next_rows: usize, next_bytes: usize) -> bool {
    (1..=MAX_CALL_ROWS).contains(&next_rows)
        && rows <= MAX_ROWS - next_rows
        && if rows == 0 {
            bytes == 0
        } else {
            bytes.saturating_add(next_bytes) <= MAX_BYTES
        }
}

pub const MAX_SOLANA_RECOVERY_BROADCASTS: u32 = 20;
const RECOVERY_BROADCAST_INTERVAL_MS: u64 = 2_000;

#[derive(Debug, PartialEq, Eq)]
pub enum SolanaRecoveryBroadcast {
    Granted { broadcasts: u32, at_ms: u64 },
    Wait { retry_after_ms: u64 },
    Exhausted,
}

/// None is an invalid counter or timestamp. A grant only takes effect after
/// a successful compare-and-swap, durable commit and checkpoint publication.
pub(super) fn recovery_credit(
    broadcasts: u32,
    previous: u64,
    now: u64,
) -> Option<SolanaRecoveryBroadcast> {
    use SolanaRecoveryBroadcast::*;
    if broadcasts > MAX_SOLANA_RECOVERY_BROADCASTS
        || (broadcasts == 0) != (previous == 0)
        || previous > i64::MAX as u64
        || now == 0
        || now > i64::MAX as u64
    {
        return None;
    }
    if broadcasts == MAX_SOLANA_RECOVERY_BROADCASTS {
        return Some(Exhausted);
    }
    let elapsed = now.saturating_sub(previous);
    if previous != 0 && elapsed < RECOVERY_BROADCAST_INTERVAL_MS {
        return Some(Wait {
            retry_after_ms: RECOVERY_BROADCAST_INTERVAL_MS - elapsed,
        });
    }
    Some(Granted {
        broadcasts: broadcasts + 1,
        at_ms: now,
    })
}

/// Keep the full request, most recent EVM attempt and terminal witness
/// inside the remaining page budget, without summing untrusted lengths.
pub(super) fn charge_status(left: u32, [request, attempt, witness]: [u32; 3]) -> Option<u32> {
    left.checked_sub(request)?
        .checked_sub(attempt)?
        .checked_sub(witness)
}
