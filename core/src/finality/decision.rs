//! Pure decisions shared by the RPC assessor, the journal and Kani. An
//! upstream canonicality check and the journal's per-chain halt still apply.

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Coverage {
    Overflow,
    Pending,
    Qualified(u64),
}

/// The observed head is the finalized tag with depth zero, or latest for
/// explicit depth. Never retain the unqualified suffix as a checkpoint.
pub(crate) fn coverage(receipt: u64, head: u64, depth: u64) -> Coverage {
    match receipt.checked_add(depth) {
        None => Coverage::Overflow,
        Some(required) if required > head => Coverage::Pending,
        Some(_) => Coverage::Qualified(head - depth),
    }
}

pub(crate) struct Prior {
    pub height: u64,
    pub same_hash: bool,
    pub same_policy: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Checkpoint {
    Retry,
    Reuse,
    Advance,
    Halt,
}

impl Checkpoint {
    /// This turn may change the chain halt fence. Do not stage any send or
    /// settlement decision in the same transaction.
    pub(crate) fn exclusive(self) -> bool {
        matches!(self, Self::Halt)
    }

    /// A stale plan cannot overwrite the winner or declare a conflict.
    pub(crate) fn compare(self, observation_current: bool) -> Self {
        if !observation_current {
            return Self::Retry;
        }
        self
    }
}

/// Classify the candidate relative to the exact evidence the worker checked.
/// It is a plan until `compare` rechecks that evidence under the journal lock.
pub(crate) fn checkpoint(previous: Option<Prior>, height: u64) -> Checkpoint {
    let Some(prior) = previous else {
        return Checkpoint::Advance;
    };
    if !prior.same_policy || (height == prior.height && !prior.same_hash) {
        return Checkpoint::Halt;
    }
    match height.cmp(&prior.height) {
        std::cmp::Ordering::Less => Checkpoint::Retry,
        std::cmp::Ordering::Equal => Checkpoint::Reuse,
        std::cmp::Ordering::Greater => Checkpoint::Advance,
    }
}
