use std::time::Duration;

use alloy::{
    consensus::Transaction,
    primitives::U256,
    transports::{RpcError, TransportErrorKind},
};
use engine_core::{
    chain::Chain,
    error::{EngineError, RpcErrorKind, SerialisableAwsSdkError, SerialisableAwsSignerError},
};
use serde::{Deserialize, Serialize};
use thirdweb_core::iaw::IAWError;
use twmq::{
    UserCancellable,
    error::TwmqError,
    job::{JobError, RequeuePosition},
};

use crate::eoa::{
    store::{BorrowedTransaction, SubmissionResult, SubmissionResultType, TransactionStoreError},
    worker::EoaExecutorWorkerResult,
};

#[derive(Serialize, Deserialize, Debug, Clone, thiserror::Error)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE", tag = "errorCode")]
pub enum EoaExecutorWorkerError {
    #[error("Chain service error for chainId {chain_id}: {message}")]
    ChainServiceError { chain_id: u64, message: String },

    #[error("Store error: {message}")]
    StoreError {
        message: String,
        inner_error: TransactionStoreError,
    },

    #[error("Transaction not found: {transaction_id}")]
    TransactionNotFound { transaction_id: String },

    #[error("Transaction simulation failed: {message}")]
    TransactionSimulationFailed {
        message: String,
        inner_error: EngineError,
    },

    #[error("Transaction build failed: {message}")]
    TransactionBuildFailed { message: String },

    #[error("RPC error encountered during generic operation: {message}")]
    RpcError {
        message: String,
        inner_error: EngineError,
    },

    #[error("Error encountered when broadcasting transaction: {message}")]
    TransactionSendError {
        message: String,
        inner_error: EngineError,
    },

    #[error("Signature parsing failed: {message}")]
    SignatureParsingFailed { message: String },

    #[error("Transaction signing failed: {message}")]
    SigningError {
        message: String,
        inner_error: EngineError,
    },

    #[error("Work still remaining: {result:?}")]
    WorkRemaining { result: EoaExecutorWorkerResult },

    #[error("EOA out of funds: {balance} < {balance_threshold} wei")]
    EoaOutOfFunds {
        balance: U256,
        balance_threshold: U256,
    },

    #[error("Internal error: {message}")]
    InternalError { message: String },

    #[error("Recovery publication pending: {message}")]
    RecoveryPending { message: String },

    #[error("Recovery required: {message}")]
    RecoveryRequired { message: String },

    #[error("User cancelled")]
    UserCancelled,
}

impl EoaExecutorWorkerError {
    pub fn handle(self) -> JobError<EoaExecutorWorkerError> {
        match &self {
            EoaExecutorWorkerError::RecoveryPending { .. } => JobError::Nack {
                error: self,
                delay: Some(Duration::from_secs(2)),
                position: RequeuePosition::Last,
            },
            EoaExecutorWorkerError::EoaOutOfFunds { .. } => JobError::Nack {
                error: self,
                delay: Some(Duration::from_secs(60)),
                position: RequeuePosition::Last,
            },
            EoaExecutorWorkerError::StoreError {
                inner_error: TransactionStoreError::LockLost { .. },
                ..
            } => JobError::Fail(self),
            EoaExecutorWorkerError::RpcError { .. } => {
                if is_retryable_preparation_error(&self) {
                    JobError::Nack {
                        error: self,
                        delay: Some(Duration::from_secs(10)),
                        position: RequeuePosition::Last,
                    }
                } else {
                    JobError::Fail(self)
                }
            }
            _ => JobError::Nack {
                error: self,
                delay: Some(Duration::from_secs(10)),
                position: RequeuePosition::Last,
            },
        }
    }
}

impl From<TwmqError> for EoaExecutorWorkerError {
    fn from(error: TwmqError) -> Self {
        EoaExecutorWorkerError::InternalError {
            message: format!("Queue error: {error}"),
        }
    }
}

impl From<TransactionStoreError> for EoaExecutorWorkerError {
    fn from(error: TransactionStoreError) -> Self {
        EoaExecutorWorkerError::StoreError {
            message: error.to_string(),
            inner_error: error,
        }
    }
}

impl UserCancellable for EoaExecutorWorkerError {
    fn user_cancelled() -> Self {
        EoaExecutorWorkerError::UserCancelled
    }
}

// Once dispatch starts, neither provider error text nor a transport failure can
// revoke the durable nonce reservation. Reconcile or retry the same signed bytes.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum SendContext {
    Rebroadcast,
    InitialBroadcast,
}

pub fn should_update_balance_threshold(error: &EngineError) -> bool {
    match error {
        EngineError::RpcError { kind, .. }
        | EngineError::PaymasterError { kind, .. }
        | EngineError::BundlerError { kind, .. } => match kind {
            RpcErrorKind::ErrorResp(resp) => {
                let message = resp.message.to_lowercase();
                message.contains("insufficient funds")
                    || message.contains("insufficient balance")
                    || message.contains("out of gas")
                    || message.contains("insufficient eth")
                    || message.contains("balance too low")
                    || message.contains("not enough funds")
                    || message.contains("insufficient native token")
                    || message.contains("transaction execution error: user cant pay the bills") // chain 106
            }
            _ => false,
        },
        _ => false,
    }
}

pub fn is_retryable_rpc_error(kind: &RpcErrorKind) -> bool {
    match kind {
        // Throttling and request timeouts do not reject an unsigned intent.
        RpcErrorKind::TransportHttpError {
            status: 408 | 429, ..
        } => true,
        RpcErrorKind::TransportHttpError { status, .. } if *status >= 400 && *status < 500 => false,
        RpcErrorKind::UnsupportedFeature { .. } => false,
        RpcErrorKind::ErrorResp(resp) => {
            let message = resp.message.to_lowercase();
            // if the error message contains "invalid chain", it's not retryable
            !(message.contains("invalid chain") || message.contains("invalid opcode"))
        }
        _ => true,
    }
}

fn is_retryable_kms_sdk_error(error: &SerialisableAwsSdkError) -> bool {
    match error {
        SerialisableAwsSdkError::ConstructionFailure { .. } => false,
        SerialisableAwsSdkError::ServiceError {
            code: Some(code),
            http_status: Some(status),
            ..
        } if (400..500).contains(status) && !matches!(*status, 408 | 429) => {
            // Only a known rejection with matching response metadata can end an
            // unsigned intent. Unknown/legacy errors, throttling and outages
            // remain retryable; the preparation budget bounds those retries.
            !matches!(
                code.as_str(),
                "AccessDenied"
                    | "AccessDeniedException"
                    | "NotAuthorized"
                    | "UnrecognizedClientException"
                    | "ExpiredTokenException"
                    | "IncompleteSignature"
                    | "NotFoundException"
                    | "DisabledException"
                    | "InvalidArnException"
                    | "InvalidGrantTokenException"
                    | "InvalidKeyUsageException"
                    | "KMSInvalidStateException"
                    | "UnsupportedOperationException"
                    | "DryRunOperationException"
                    | "ValidationError"
                    | "ValidationException"
                    | "MalformedHttpRequestException"
                    | "RequestEntityTooLargeException"
            )
        }
        _ => true,
    }
}

pub fn is_retryable_preparation_error(error: &EoaExecutorWorkerError) -> bool {
    match error {
        EoaExecutorWorkerError::RpcError { inner_error, .. } => {
            // extract the RpcErrorKind from the inner error
            if let EngineError::RpcError { kind, .. } = inner_error {
                is_retryable_rpc_error(kind)
            } else {
                false
            }
        }
        EoaExecutorWorkerError::ChainServiceError { .. } => true, // Network related
        EoaExecutorWorkerError::StoreError { inner_error, .. } => {
            matches!(inner_error, TransactionStoreError::RedisError { .. })
        }
        EoaExecutorWorkerError::TransactionSimulationFailed { .. } => false, // Deterministic
        EoaExecutorWorkerError::TransactionBuildFailed { .. } => false,      // Deterministic
        EoaExecutorWorkerError::SigningError { inner_error, .. } => match inner_error {
            // if iaw error, it's retryable only if it's a network error
            EngineError::IawError { error, .. } => matches!(error, IAWError::NetworkError { .. }),
            EngineError::AwsKmsSignerError { error } => match error {
                SerialisableAwsSignerError::Sign { aws_sdk_error }
                | SerialisableAwsSignerError::GetPublicKey { aws_sdk_error } => {
                    is_retryable_kms_sdk_error(aws_sdk_error)
                }
                SerialisableAwsSignerError::Unknown { .. } => true,
                _ => false, // Invalid keys, DER/SPKI, recovery and local crypto.
            },
            _ => false,
        },
        EoaExecutorWorkerError::TransactionNotFound { .. } => false, // Deterministic
        EoaExecutorWorkerError::InternalError { .. } => false,       // Deterministic
        EoaExecutorWorkerError::RecoveryPending { .. }
        | EoaExecutorWorkerError::RecoveryRequired { .. } => true, // Never classify uncertainty as chain failure.
        EoaExecutorWorkerError::UserCancelled => false, // Deterministic
        EoaExecutorWorkerError::TransactionSendError { .. } => false, // Different context
        EoaExecutorWorkerError::SignatureParsingFailed { .. } => false, // Deterministic
        EoaExecutorWorkerError::WorkRemaining { .. } => false, // Different context
        EoaExecutorWorkerError::EoaOutOfFunds { .. } => false, // Deterministic
    }
}

impl SubmissionResult {
    /// Convert a hash-checked send result to a SubmissionResult for batch processing
    /// This handles the specific RpcError<TransportErrorKind> type from alloy
    pub fn from_send_result<SR>(
        borrowed_transaction: &BorrowedTransaction,
        send_result: Result<SR, RpcError<TransportErrorKind>>,
        send_context: SendContext,
        _chain: &impl Chain,
    ) -> Self {
        let result = match send_result {
            Ok(_) => SubmissionResultType::Success,
            Err(error) => {
                tracing::warn!(
                    context = ?send_context,
                    transaction_id = %borrowed_transaction.transaction_id,
                    nonce = borrowed_transaction.signed_transaction.tx().nonce(),
                    error = %engine_core::error::rpc_error_diagnostic(&error),
                    "Broadcast outcome is unknown; retaining signed attempt for recovery"
                );
                SubmissionResultType::Uncertain
            }
        };
        SubmissionResult {
            result,
            transaction: borrowed_transaction.into(),
        }
    }
}

pub fn is_unsupported_eip1559_error(error: &RpcError<TransportErrorKind>) -> bool {
    if let RpcError::UnsupportedFeature(_) = error {
        return true;
    }

    if let RpcError::ErrorResp(resp) = error {
        let message = resp.message.to_lowercase();
        return message.contains("method not found");
    }

    false
}

#[cfg(test)]
mod kms_preparation_tests {
    use super::*;

    fn retryable(error: SerialisableAwsSignerError) -> bool {
        is_retryable_preparation_error(&EoaExecutorWorkerError::SigningError {
            message: "KMS preparation fixture".into(),
            inner_error: EngineError::AwsKmsSignerError { error },
        })
    }

    #[test]
    fn kms_service_uncertainty_keeps_unsigned_work_retryable() {
        for aws_sdk_error in [
            SerialisableAwsSdkError::TimeoutError {
                message: "timeout".into(),
            },
            SerialisableAwsSdkError::DispatchFailure {
                message: "disconnected".into(),
            },
            SerialisableAwsSdkError::ResponseError {
                message: "incomplete response".into(),
            },
            SerialisableAwsSdkError::ServiceError {
                message: "throttled or unavailable".into(),
                code: None,
                http_status: None,
            },
            SerialisableAwsSdkError::Other {
                message: "unknown SDK failure".into(),
            },
        ] {
            assert!(retryable(SerialisableAwsSignerError::Sign {
                aws_sdk_error: aws_sdk_error.clone()
            }));
            assert!(retryable(SerialisableAwsSignerError::GetPublicKey {
                aws_sdk_error
            }));
        }
        assert!(retryable(SerialisableAwsSignerError::Unknown {
            message: "untyped signer failure".into()
        }));
    }

    #[test]
    fn kms_known_rejections_need_both_service_code_and_4xx_status() {
        for (code, status, expected) in [
            (Some("AccessDeniedException"), Some(403), false),
            (Some("NotFoundException"), Some(400), false),
            (Some("DisabledException"), Some(400), false),
            (Some("KMSInvalidStateException"), Some(400), false),
            (Some("InvalidKeyUsageException"), Some(400), false),
            (Some("ValidationException"), Some(400), false),
            (Some("UnrecognizedClientException"), Some(403), false),
            (Some("AccessDeniedException"), Some(503), true),
            (Some("AccessDeniedException"), Some(408), true),
            (Some("AccessDeniedException"), Some(429), true),
            (Some("AccessDeniedException"), Some(200), true),
            (Some("AccessDeniedException"), None, true),
            (None, Some(403), true),
            (None, None, true),
            (Some("FutureKmsError"), Some(400), true),
            (Some("ThrottlingException"), Some(400), true),
            (Some("DependencyTimeoutException"), Some(500), true),
            (Some("KeyUnavailableException"), Some(500), true),
            (Some("KMSInternalException"), Some(503), true),
            // A transient code must never become permanent just because a
            // proxy or future service version changes its HTTP status.
            (Some("KeyUnavailableException"), Some(400), true),
        ] {
            let aws_sdk_error = SerialisableAwsSdkError::ServiceError {
                message: "AccessDeniedException NotFoundException 403 unavailable".into(),
                code: code.map(str::to_owned),
                http_status: status,
            };
            for error in [
                SerialisableAwsSignerError::Sign {
                    aws_sdk_error: aws_sdk_error.clone(),
                },
                SerialisableAwsSignerError::GetPublicKey { aws_sdk_error },
            ] {
                assert_eq!(
                    retryable(error),
                    expected,
                    "code={code:?}, status={status:?}"
                );
            }
        }
    }

    #[test]
    fn legacy_service_error_text_cannot_turn_uncertainty_into_failure() {
        let error: SerialisableAwsSignerError = serde_json::from_value(serde_json::json!({
            "type": "SIGN",
            "aws_sdk_error": {
                "type": "SERVICE_ERROR",
                "message": "AccessDeniedException: status 403"
            }
        }))
        .unwrap();
        assert!(retryable(error));
    }

    #[test]
    fn retained_kms_worker_failure_preserves_both_error_types_and_retry_policy() {
        for (code, status, expected_retry) in [
            (Some("AccessDeniedException"), Some(403), false),
            (Some("KMSInternalException"), Some(503), true),
            (None, None, true),
        ] {
            let error = EoaExecutorWorkerError::SigningError {
                message: "KMS failure".into(),
                inner_error: EngineError::AwsKmsSignerError {
                    error: SerialisableAwsSignerError::Sign {
                        aws_sdk_error: SerialisableAwsSdkError::ServiceError {
                            message: "service rejected this request".into(),
                            code: code.map(str::to_owned),
                            http_status: status,
                        },
                    },
                },
            };
            let retained = serde_json::to_value(&error).unwrap();
            assert_eq!(retained["inner_error"]["type"], "AWS_KMS_SIGNER_ERROR");
            assert_eq!(retained["inner_error"]["error"]["type"], "SIGN");
            let restored: EoaExecutorWorkerError =
                serde_json::from_value(retained.clone()).unwrap();
            assert_eq!(serde_json::to_value(&restored).unwrap(), retained);
            assert_eq!(is_retryable_preparation_error(&restored), expected_retry);
        }
    }

    #[test]
    fn kms_request_and_cryptographic_rejections_stay_permanent() {
        for error in [
            SerialisableAwsSignerError::Sign {
                aws_sdk_error: SerialisableAwsSdkError::ConstructionFailure {
                    message: "invalid request".into(),
                },
            },
            SerialisableAwsSignerError::GetPublicKey {
                aws_sdk_error: SerialisableAwsSdkError::ConstructionFailure {
                    message: "invalid request".into(),
                },
            },
            SerialisableAwsSignerError::K256 {
                message: "invalid DER scalars".into(),
            },
            SerialisableAwsSignerError::Spki {
                message: "invalid public key".into(),
            },
            SerialisableAwsSignerError::Hex {
                message: "invalid bytes".into(),
            },
            SerialisableAwsSignerError::SignatureNotFound,
            SerialisableAwsSignerError::PublicKeyNotFound,
            SerialisableAwsSignerError::SignatureRecoveryFailed,
        ] {
            assert!(!retryable(error));
        }
        assert!(!is_retryable_preparation_error(
            &EoaExecutorWorkerError::SigningError {
                message: "wrong requested address".into(),
                inner_error: EngineError::ValidationError {
                    message: "Signing key does not match the requested signer address".into()
                },
            }
        ));
    }
}
