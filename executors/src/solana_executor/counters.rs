//! A normal update may spend a history check or a broadcast. Only
//! explicit resume may replenish checks. No update replenishes sends.

pub(super) const MAX_BROADCASTS_PER_ATTEMPT: u32 = 20;
const MIN_SEND_INTERVAL_MS: u64 = 2_000;

#[derive(Clone, Copy, Debug)]
pub(super) struct Counters {
    pub checks: u32,
    pub sends: u32,
    pub at_ms: u64,
}

impl Counters {
    pub(super) fn can_send(self, now: u64) -> bool {
        self.sends < MAX_BROADCASTS_PER_ATTEMPT
            && (self.sends == 0) == (self.at_ms == 0)
            && now != 0
            && (self.at_ms == 0 || now.saturating_sub(self.at_ms) >= MIN_SEND_INTERVAL_MS)
    }

    pub(super) fn permits(self, next: Self, restored: bool, resume: bool) -> bool {
        if self.sends == next.sends {
            return self.at_ms == next.at_ms
                && if resume {
                    next.checks == 0
                } else {
                    self.checks == next.checks || next.checks == self.checks.saturating_add(1)
                };
        }
        // A journal grant can commit before the Redis reply arrives.
        // Restored projections may catch up to several spent grants at once.
        !resume
            && self.checks == next.checks
            && self.can_send(next.at_ms)
            && next.sends > self.sends
            && next.sends <= MAX_BROADCASTS_PER_ATTEMPT
            && (restored || next.sends == self.sends + 1)
    }
}
