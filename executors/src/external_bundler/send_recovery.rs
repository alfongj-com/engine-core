//! ERC-4337 send decisions share one durable admission. The check at claim
//! time never authorizes a permanent failure or a later broadcast by itself.
use super::*;
use alloy::primitives::B256;
use engine_core::recovery::{Broadcast, RecoveryError, RecoveryJournal};
use serde_json::Value;

type Error = ExternalBundlerSendError;

pub(super) fn checked_hash(
    operation: &VersionedUserOp,
    sender: Address,
    nonce: U256,
    chain: u64,
    entrypoint: Address,
) -> Result<B256, &'static str> {
    if operation.sender_and_nonce() != (sender, nonce) {
        return Err("Built operation does not match the reserved sender and nonce");
    }
    operation
        .hash_with_custom_entrypoint(chain, entrypoint)
        .map_err(|_| "Cannot compute the expected UserOperation hash")
}

pub(super) struct CheckedSend<'a> {
    journal: Arc<RecoveryJournal>,
    id: &'a str,
    payload: Value,
    bound: bool,
}

impl<'a> CheckedSend<'a> {
    pub(super) async fn claim(
        journal: Arc<RecoveryJournal>,
        data: &'a ExternalBundlerSendJobData,
    ) -> JobResult<Self, Error> {
        let payload =
            serde_json::to_value(data).map_err(|_| unresolved("Cannot encode recovery payload"))?;
        let id = data.transaction_id.as_str();
        let bound = validate_send_admission(&journal, id, &payload).await?;
        Ok(Self {
            bound,
            journal,
            id,
            payload,
        })
    }

    pub(super) async fn recover(
        &self,
        chain: &impl Chain,
        job: &ExternalBundlerSendJobData,
        nonce: U256,
        turn: u32,
        delay: Duration,
    ) -> JobResult<Option<ExternalBundlerSendResult>, Error> {
        if !self.bound {
            return Ok(None);
        }
        let query = super::super::history::ReceiptSearch {
            id: self.id,
            entrypoint: job.execution_options.entrypoint_details.entrypoint_address,
            sender: job.execution_options.smart_account_address,
            nonce,
            turn,
            queried: None,
        };
        let result = query.find(&self.journal, chain).await.map_err(|error| {
            crate::recovery::nack(error, delay, |_| Error::InternalError {
                message: "Cannot reconcile an earlier UserOperation receipt".into(),
            })
        })?;
        Ok(
            result.map(|(operation, receipt)| ExternalBundlerSendResult {
                account_address: receipt.sender,
                nonce,
                user_op_hash: receipt.user_op_hash,
                user_operation_sent: operation,
                // A historical wire is not a grant to release any current lock.
                deployment_lock_acquired: false,
                deployment_lock_id: None,
            }),
        )
    }

    pub(super) async fn preflight(&self, key: &str) -> JobResult<(), Error> {
        self.journal
            .validate_replay_binding("erc4337", self.id, key)
            .await
            .map_err(send_admission_nack)
    }

    pub(super) async fn authorize(&self, key: &str, attempt: Value) -> Result<(), RecoveryError> {
        let operation = Broadcast::new("erc4337", self.id, key, &self.payload, attempt)?;
        self.journal.before_broadcast_batch(vec![operation]).await
    }

    /// A competing worker may have persisted a signed operation since our
    /// initial check. Only the journal can establish that the failure won.
    pub(super) async fn reject(self, error: Error) -> JobError<Error> {
        let Some(proof) = preparation_proof(error) else {
            return unresolved("No permanent unsigned decision for this error");
        };
        match self
            .journal
            .record_userop_preparation_failure(self.id, &self.payload, proof)
            .await
        {
            Ok(Some(stored)) => project(stored),
            Ok(None) => {
                unresolved("Another durable decision won. Reconcile the admitted operation")
            }
            Err(error) => send_admission_nack(error),
        }
    }
}

pub(super) async fn validate_send_admission(
    journal: &Arc<RecoveryJournal>,
    id: &str,
    payload: &Value,
) -> JobResult<bool, Error> {
    let error = match journal
        .validated_payload_record("erc4337", id, payload)
        .await
    {
        Ok(record) => return Ok(record.replay_key.is_some()),
        Err(error) => error,
    };
    // A Redis projection can be interrupted after either unsigned decision.
    // Require an exact match, including the server-generated nonce.
    match journal.cancelled_unbroadcast_payload(id, payload).await {
        Ok(true) => return Err(Error::UserCancelled.fail()),
        Ok(false) => {}
        Err(error) => return Err(send_admission_nack(error)),
    }
    match journal.userop_preparation_failure(id, payload).await {
        Ok(Some(stored)) => Err(project(stored)),
        Ok(None) => Err(send_admission_nack(error)),
        Err(error) => Err(send_admission_nack(error)),
    }
}

fn unresolved(reason: &'static str) -> JobError<Error> {
    Error::InternalError {
        message: reason.into(),
    }
    .nack(Some(Duration::from_secs(60)), RequeuePosition::Last)
}

/// Retain the typed decision without copying RPC bodies, endpoint credentials
/// or a deployment token into terminal evidence. Only the current handler may
/// release its transient lock. Post-send errors cannot construct this proof.
fn preparation_proof(mut error: Error) -> Option<Value> {
    match &mut error {
        Error::InvalidAccountSalt { .. } | Error::PolicyRestriction { .. } => {}
        Error::InvalidRpcCredentials { message } => {
            *message = "Invalid RPC credentials".into();
        }
        Error::ChainServiceError { message, .. } => {
            *message = "Cannot determine deployment status".into();
        }
        Error::AccountDeterminationFailed {
            message,
            inner_error,
            ..
        } => {
            *inner_error = None;
            *message = "Cannot determine smart account".into();
        }
        Error::UserOpBuildFailed {
            message,
            inner_error,
            deployment_lock_id,
            ..
        } => {
            *inner_error = None;
            *deployment_lock_id = None;
            *message = "Cannot build the admitted operation".into();
        }
        Error::BundlerSendFailed { .. }
        | Error::DeploymentLocked { .. }
        | Error::InternalError { .. }
        | Error::UserCancelled => return None,
    }
    serde_json::to_value(error).ok()
}

fn project(stored: Value) -> JobError<Error> {
    if let Ok(reason) = serde_json::from_value::<Error>(stored.clone())
        && preparation_proof(reason.clone()).as_ref() == Some(&stored)
    {
        return reason.fail();
    }
    unresolved("Invalid retained preparation evidence")
}
