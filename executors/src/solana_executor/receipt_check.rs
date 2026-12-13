//! A single operator-requested observation of a pooled Solana transaction.
//! No queue lease, signing, recovery-mode transition or send capability is
//! required to verify a receipt. Normal queue cleanup remains lease-fenced.
use super::*;
use engine_core::recovery::RetainedSolanaAttempt;

impl SolanaExecutorJobHandler {
    /// Runs the same status, receipt and journal checks as background
    /// reconciliation, even after the ordinary read allowance is exhausted.
    /// The caller reads the actual result from a fresh public snapshot.
    pub async fn check_pool_receipt(
        &self,
        pool: &str,
        id: &str,
        signature: &str,
    ) -> Result<(), EngineError> {
        let unavailable = || {
            EngineError::RecoveryRequired {
            message: "Could not verify this Solana receipt. Check transaction status, RPC and journal continuity".into(),
        }
        };
        let journal = engine_core::recovery::global().ok_or_else(unavailable)?;
        let admission = journal
            .admission("solana", id)
            .await
            .map_err(|_| unavailable())?
            .ok_or_else(unavailable)?;
        let data: SolanaExecutorJobData =
            serde_json::from_value(admission.payload.clone()).map_err(|_| unavailable())?;
        let options = &data.transaction.execution_options;
        let binding = format!("solana:{}:{signature}", options.chain_id.as_str());
        if data.transaction_id != id
            || admission.replay_key.as_deref() != Some(binding.as_str())
            || !matches!(&data.signing_credential, SigningCredential::SolanaPool {pool: name, public_key}
                if name == pool && *public_key == options.signer_address)
        {
            return Err(unavailable());
        }
        let retained = journal
            .solana_attempt_for_observation(id, &admission.payload)
            .await
            .map_err(|_| unavailable())?
            .ok_or_else(unavailable)?;
        // The background worker can settle between the public read and
        // the journal check. Never fetch a fresh outcome for a settled ID.
        match retained.state {
            AdmissionState::Terminal => return Ok(()),
            AdmissionState::Admitted => {}
            AdmissionState::Quarantined => return Err(unavailable()),
        }
        let attempt = Self::checked_retained_attempt(&data, &binding, &retained)
            .map_err(|_| unavailable())?;
        let rpc = self
            .rpc_cache
            .get_verified(options.chain_id)
            .await
            .map_err(|_| unavailable())?;
        match self.reconcile_status(&rpc, &data, &attempt).await {
            // Absence or a provisional status leaves the original attempt
            // unresolved. A matching finalized receipt (including a revert)
            // has already gone through the normal durable terminal decision.
            Ok(None | Some(Ok(_))) => Ok(()),
            Ok(Some(Err(
                JobError::Nack {
                    error: SolanaExecutorError::NotYetConfirmed { .. },
                    ..
                }
                | JobError::Fail(SolanaExecutorError::TransactionFailed { .. }),
            ))) => Ok(()),
            _ => Err(unavailable()),
        }
    }

    pub(super) fn checked_retained_attempt(
        job_data: &SolanaExecutorJobData,
        binding: &str,
        retained: &RetainedSolanaAttempt,
    ) -> JobResult<SolanaTransactionAttempt, SolanaExecutorError> {
        let invalid = || {
            SolanaExecutorError::InternalError {
            message: "Retained Solana attempt is inconsistent or unsupported. Reconcile before execution".into(),
        }.nack(Some(RECOVERY_PARK_DELAY), RequeuePosition::Last)
        };
        let attempt: SolanaTransactionAttempt = serde_json::from_value(
            retained
                .payload
                .get("attempt")
                .cloned()
                .ok_or_else(invalid)?,
        )
        .map_err(|_| invalid())?;
        if retained.replay_key != binding
            || binding
                != format!(
                    "solana:{}:{}",
                    job_data.transaction.execution_options.chain_id.as_str(),
                    attempt.signature
                )
            || Self::durable_attempt_payload(job_data, &attempt) != retained.payload
            || retained.recovery_broadcasts > MAX_BROADCASTS_PER_ATTEMPT
        {
            return Err(invalid());
        }
        Self::validated_attempt_wire(job_data, &attempt)?;
        Ok(attempt)
    }
}
