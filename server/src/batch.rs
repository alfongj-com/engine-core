//! Bound per-request work before RPC, signing or durable admission.
use engine_core::error::EngineError;

pub(crate) const MAX_ITEMS: usize = 100;

pub(crate) fn validate_size(items: usize) -> Result<(), EngineError> {
    if items > MAX_ITEMS {
        return Err(EngineError::ValidationError {
            message: format!("A batch supports at most {MAX_ITEMS} items; split larger requests"),
        });
    }
    Ok(())
}
