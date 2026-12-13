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

/// Scale the entire 64-bit hash space into equal-sized buckets (up to one
/// hash value of rounding). A pin is an identity lookup, never an old index.
pub fn select(members: usize, assignment: Assignment) -> Option<usize> {
    if members == 0 || members > MAX_MEMBERS {
        return None;
    }
    match assignment {
        Assignment::Fresh(hash) => Some(((u128::from(hash) * members as u128) >> 64) as usize),
        Assignment::Pinned(Some(index)) if index < members => Some(index),
        Assignment::Pinned(_) => None,
    }
}
