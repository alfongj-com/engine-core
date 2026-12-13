//! Pure dispatch and scheduling decisions checked by Kani.
use std::time::Duration;

const MAX_GROUP: usize = 32;

pub(super) fn layout(concurrency: usize) -> Option<(usize, usize)> {
    if !(1..=128).contains(&concurrency) {
        return None;
    }
    let groups = concurrency.div_ceil(MAX_GROUP);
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
