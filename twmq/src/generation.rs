//! Opt-in leases for jobs dispatched by one exclusively locked journal.
//! A generation must be durably allocated, never reused, and increase on
//! every change of owner within a (deployment, epoch). Shared queues leave
//! this unset and rely solely on normal lease expiry.

use std::{num::NonZeroU64, sync::Arc};

#[derive(Clone)]
pub struct LeaseGeneration {
    pub(crate) stamp: String,
    // Keep the exclusive guard even if the journal or the originating
    // runtime is dropped while a worker still owns a queue reference.
    _guard: Arc<dyn Send + Sync>,
}

impl LeaseGeneration {
    /// The caller must hold the sole deployment lock until the last clone
    /// drops. The serial must be acknowledged by durable storage before use.
    /// These tags identify scheduling leases. They do not authorize sends.
    pub fn new(
        guard: Arc<dyn Send + Sync>,
        deployment: u128,
        epoch: NonZeroU64,
        serial: NonZeroU64,
    ) -> Self {
        // Lua numbers lose integer precision above 2^53. Compare fixed-width
        // lower-case strings so consecutive checkpoints stay distinct.
        Self {
            stamp: format!("twmq:v1:{deployment:032x}:{epoch:016x}:{serial:016x}"),
            _guard: guard,
        }
    }
}

#[cfg(test)]
#[path = "generation_tests.rs"]
mod tests;
