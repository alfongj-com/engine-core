use engine_core::error::{EngineError, RpcErrorKind};

/// Determines if an error should be retried based on its type and content.
pub(crate) fn is_build_error_retryable(e: &EngineError) -> bool {
    match e {
        // Timeouts and throttling are temporary even within the 4xx range.
        EngineError::RpcError { kind, .. } => !is_client_error(kind),

        // Paymaster and Bundler errors - more restrictive retry policy
        EngineError::PaymasterError { kind, .. } | EngineError::BundlerError { kind, .. } => {
            is_retryable_rpc_error(kind)
        }

        // All other errors are not retryable by default
        _ => false,
    }
}

/// Check if an RPC error represents a client error (4xx) that shouldn't be retried.
fn is_client_error(kind: &RpcErrorKind) -> bool {
    match kind {
        RpcErrorKind::TransportHttpError { status, .. } => permanent_http_error(*status),
        RpcErrorKind::UnsupportedFeature { .. } => true,
        _ => false,
    }
}

fn permanent_http_error(status: u16) -> bool {
    (400..500).contains(&status) && !matches!(status, 408 | 429)
}

/// Determine if an RPC error from paymaster/bundler should be retried.
pub(crate) fn is_retryable_rpc_error(kind: &RpcErrorKind) -> bool {
    match kind {
        RpcErrorKind::TransportHttpError { status, .. } if permanent_http_error(*status) => false,

        // Don't retry 500 errors that contain revert data (contract reverts)
        RpcErrorKind::TransportHttpError { status: 500, body } => !contains_revert_data(body),

        // Don't retry specific JSON-RPC error codes
        RpcErrorKind::ErrorResp(resp) if is_non_retryable_rpc_code(resp.code) => false,

        // Retry other errors (network issues, temporary server errors, etc.)
        _ => true,
    }
}

/// Check if the error body contains revert data indicating a contract revert.
fn contains_revert_data(body: &str) -> bool {
    // Common revert selectors that indicate contract execution failures
    const REVERT_SELECTORS: &[&str] = &[
        "0x08c379a0", // Error(string)
        "0x4e487b71", // Panic(uint256)
    ];

    // Check if body contains any revert selectors
    REVERT_SELECTORS.iter().any(|selector| body.contains(selector))
        // Also check for common revert-related keywords
        || body.contains("reverted during simulation")
        || body.contains("execution reverted")
        || body.contains("UserOperation reverted")
}

/// Check if an RPC error code should not be retried.
fn is_non_retryable_rpc_code(code: i64) -> bool {
    matches!(
        code,
        -32000 // Invalid input / execution error
        | -32001 // Chain does not exist / invalid chain
    )
}
