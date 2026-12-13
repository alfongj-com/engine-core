//! Dependency-free selection policy, imported directly by the Kani harness.

pub const MAX_MEMBERS: usize = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Assignment {
    /// First admission only. Hash the domain, pool, chain and ID together.
    Fresh(u64),
    /// Look up the recorded identity in today's member list. Absence is an
    /// error even when the list contains other usable signers.
    Pinned(Option<usize>),
}

/// A fresh index addresses only the sorted eligible keys. A pin addresses
/// the full installed roster, including keys draining previously signed or
/// admitted work. The two index spaces must never be interchanged.
pub fn select(members: usize, eligible: usize, assignment: Assignment) -> Option<usize> {
    if members == 0 || members > MAX_MEMBERS || eligible > members {
        return None;
    }
    match assignment {
        Assignment::Fresh(_) if eligible == 0 => None,
        Assignment::Fresh(hash) => Some(((u128::from(hash) * eligible as u128) >> 64) as usize),
        Assignment::Pinned(Some(index)) if index < members => Some(index),
        Assignment::Pinned(_) => None,
    }
}

/// Offline operator action on an explicitly named public address.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MemberChange {
    Drain,
    Resume,
    Retire,
}

/// The only legal changes to the state of an installed key. Retirement
/// creates a new file. Activation needs a separate live-journal check.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum MemberState {
    Eligible,
    Draining,
    Retired,
}

pub(super) fn transition(state: MemberState, change: MemberChange) -> Option<MemberState> {
    use MemberChange::*;
    use MemberState::*;
    match (state, change) {
        (Eligible, Drain) => Some(Draining),
        (Draining, Resume) => Some(Eligible),
        (Draining, Retire) => Some(Retired),
        _ => None,
    }
}
