use super::claim::{self, Action};
use super::counters::MAX_BROADCASTS_PER_ATTEMPT;
use super::landing::{self, QuoteError};
use base64::Engine;
use engine_core::{
    credentials::SigningCredential,
    error::{EngineError, SolanaRpcErrorToEngineError},
    execution_options::{
        WebhookOptions,
        solana::{SolanaPriorityFee, SolanaTransactionOptions},
    },
    recovery::{AdmissionState, RecoveryJournal},
    signer::SolanaSigner,
};
use engine_solana_core::{
    SolanaInstructionData,
    transaction::{
        InstructionDataEncoding, SolanaTransaction, SolanaTransactionInput,
        decode_transaction_wire, encode_transaction_wire,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use solana_commitment_config::{CommitmentConfig, CommitmentLevel};
use solana_pubkey::Pubkey;
use solana_rpc_client::nonblocking::rpc_client::RpcClient;
use solana_rpc_client_api::{
    config::{RpcSendTransactionConfig, RpcTransactionConfig},
    request::RpcRequest,
};
use solana_transaction_status_client_types::{
    EncodedTransactionWithStatusMeta, UiTransactionEncoding,
};
use std::{sync::Arc, time::Duration};
use tracing::{error, info, warn};
use twmq::{
    DurableExecution, FailHookData, NackHookData, Queue, SuccessHookData, UserCancellable,
    error::TwmqError,
    hooks::TransactionContext,
    job::{BorrowedJob, JobError, JobResult, RequeuePosition, ToJobError},
};

use crate::{
    metrics::{ExecutorFamily, ExecutorOperation, MetricChain, OperationOutcome, OperationTimer},
    solana_executor::{
        rpc_cache::SolanaRpcCache,
        storage::{LockError, SolanaTransactionAttempt, SolanaTransactionStorage, TransactionLock},
    },
    transaction_registry::TransactionRegistry,
    webhook::{
        WebhookJobHandler,
        envelope::{ExecutorStage, HasTransactionMetadata, HasWebhookOptions, WebhookCapable},
    },
};

/// Both representations come from the same canonical, verified message.
pub(super) struct ValidatedWire {
    pub encoded: String,
    pub bytes: Vec<u8>,
}

// Keep the existing whole-second schedule for lock contention.
const LOCK_RETRY_DELAY: Duration = Duration::from_secs(1);
const NETWORK_ERROR_RETRY_DELAY: Duration = Duration::from_secs(2);
const MAX_SEND_ATTEMPTS_WITHOUT_TRANSACTION: u32 = 500;
const MAX_RECONCILIATION_CHECKS: u32 = 500;
const RECOVERY_PARK_DELAY: Duration = Duration::from_secs(3600);
const PROCESS_TIMEOUT: Duration = Duration::from_secs(90); // shorter than the 120s storage lock

#[path = "receipt_check.rs"]
mod receipt_check;

type CheckedClaim = Action<Arc<RecoveryJournal>, String, SolanaTransactionAttempt>;

// ========== JOB DATA ==========
#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(rename_all = "camelCase")]
pub struct SolanaExecutorJobData {
    pub transaction_id: String,
    pub transaction: SolanaTransactionOptions,
    pub signing_credential: SigningCredential,
    #[serde(default)]
    pub webhook_options: Vec<WebhookOptions>,
}

/// Pool preflight must include the same memo and budget as the actual send.
/// The ID distinguishes otherwise identical instructions under one blockhash.
pub fn instruction_transaction(
    instructions: &[SolanaInstructionData],
    id: &str,
    compute_unit_limit: Option<u32>,
    compute_unit_price: Option<u64>,
) -> SolanaTransaction {
    transaction_with_memo(
        instructions,
        format!("thirdweb-engine:{id}"),
        None,
        compute_unit_limit,
        compute_unit_price,
    )
}

pub(super) fn transaction_with_memo(
    instructions: &[SolanaInstructionData],
    memo: String,
    loaded_data_limit: Option<u32>,
    compute_unit_limit: Option<u32>,
    compute_unit_price: Option<u64>,
) -> SolanaTransaction {
    let mut resolved =
        Vec::with_capacity(instructions.len() + 1 + usize::from(loaded_data_limit.is_some()));
    if let Some(bytes) = loaded_data_limit {
        let ix = solana_compute_budget_interface::ComputeBudgetInstruction::set_loaded_accounts_data_size_limit(bytes);
        resolved.push(SolanaInstructionData {
            program_id: ix.program_id,
            accounts: vec![],
            data: base64::engine::general_purpose::STANDARD.encode(ix.data),
            encoding: InstructionDataEncoding::Base64,
        });
    }
    resolved.extend_from_slice(instructions);
    resolved.push(SolanaInstructionData {
        program_id: spl_memo_interface::v3::id(),
        accounts: vec![],
        data: base64::engine::general_purpose::STANDARD.encode(memo),
        encoding: InstructionDataEncoding::Base64,
    });
    SolanaTransaction {
        input: SolanaTransactionInput::new_with_instructions(resolved),
        compute_unit_limit,
        compute_unit_price,
    }
}

impl HasWebhookOptions for SolanaExecutorJobData {
    fn webhook_options(&self) -> Vec<WebhookOptions> {
        self.webhook_options.clone()
    }
}

impl HasTransactionMetadata for SolanaExecutorJobData {
    fn transaction_id(&self) -> String {
        self.transaction_id.clone()
    }
}

// ========== SUCCESS RESULT ==========
#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(rename_all = "camelCase")]
pub struct SolanaExecutorResult {
    pub transaction_id: String,
    pub signature: String,
    pub signer_address: String,
    pub chain_id: String,
    pub submission_attempt_number: u32,
    pub slot: u64,
    pub block_time: Option<i64>,
    pub transaction: EncodedTransactionWithStatusMeta,
}

// ========== ERROR TYPES ==========
#[derive(Serialize, Deserialize, Debug, Clone, thiserror::Error)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE", tag = "errorCode")]
pub enum SolanaExecutorError {
    #[error("Failed to build transaction: {inner_error}")]
    #[serde(rename_all = "camelCase")]
    TransactionBuildFailed { inner_error: String },

    #[error("Serialized transaction blockhash is not yet visible to the RPC node")]
    BlockhashNotVisible,

    #[error("Failed to sign transaction: {inner_error}")]
    #[serde(rename_all = "camelCase")]
    SigningFailed { inner_error: EngineError },

    #[error("Failed to send transaction: {inner_error}")]
    #[serde(rename_all = "camelCase")]
    SendFailed { inner_error: EngineError },

    #[error("Transaction failed on-chain: {reason}")]
    #[serde(rename_all = "camelCase")]
    TransactionFailed { reason: String },

    #[error("RPC error: {inner_error}")]
    #[serde(rename_all = "camelCase")]
    RpcError { inner_error: EngineError },

    #[error("Adaptive Solana quote unavailable: {reason}")]
    AdaptiveQuoteUnavailable { reason: String },

    #[error("Failed to get priority fees: {inner_error}")]
    #[serde(rename_all = "camelCase")]
    PriorityFeeError { inner_error: EngineError },

    #[error(
        "Blockhash expired, retrying with new blockhash (resubmission {submission_attempt_number})"
    )]
    #[serde(rename_all = "camelCase")]
    BlockhashExpired { submission_attempt_number: u32 },

    #[error("Max retries exceeded: {max_retries}")]
    #[serde(rename_all = "camelCase")]
    MaxRetriesExceeded { max_retries: u32 },

    #[error("Transaction sent successfully")]
    #[serde(rename_all = "camelCase")]
    TransactionSent {
        /// The signature of the sent transaction
        signature: String,
        /// Resubmission attempt number of this transaction
        submission_attempt_number: u32,
    },

    #[error("Transaction not yet confirmed")]
    #[serde(rename_all = "camelCase")]
    NotYetConfirmed {
        /// The signature of the transaction we're waiting for
        signature: String,
    },

    #[error("Failed to acquire lock: another worker is processing")]
    #[serde(rename_all = "camelCase")]
    LockHeldByAnotherWorker,

    #[error("Lost lock during execution")]
    LockLost,

    #[error("Internal error: {message}")]
    InternalError { message: String },

    #[error("Transaction outcome unresolved; recovery evidence retained: {reason}")]
    #[serde(rename_all = "camelCase")]
    RecoveryRequired { signature: String, reason: String },

    #[error("Transaction cancelled by user")]
    UserCancelled,
}

impl From<LockError> for SolanaExecutorError {
    fn from(e: LockError) -> Self {
        match e {
            LockError::AlreadyLocked => SolanaExecutorError::LockHeldByAnotherWorker,
            LockError::QueueLeaseLost => SolanaExecutorError::LockLost,
            LockError::RedisError(msg) => SolanaExecutorError::InternalError { message: msg },
        }
    }
}

impl From<TwmqError> for SolanaExecutorError {
    fn from(error: TwmqError) -> Self {
        SolanaExecutorError::InternalError {
            message: format!("Queue error: {error}"),
        }
    }
}

impl UserCancellable for SolanaExecutorError {
    fn user_cancelled() -> Self {
        SolanaExecutorError::UserCancelled
    }
}

impl SolanaExecutorError {
    fn is_preparation_failure(&self) -> bool {
        matches!(
            self,
            Self::TransactionBuildFailed { .. }
                | Self::SigningFailed { .. }
                | Self::MaxRetriesExceeded { .. }
        )
    }

    /// Check if this is actually a successful send (not an error)
    pub fn is_send_success(&self) -> bool {
        matches!(self, SolanaExecutorError::TransactionSent { .. })
    }

    /// Get the signature if this error contains one
    pub fn signature(&self) -> Option<&str> {
        match self {
            SolanaExecutorError::TransactionSent { signature, .. } => Some(signature.as_str()),
            SolanaExecutorError::NotYetConfirmed { signature } => Some(signature.as_str()),
            _ => None,
        }
    }
}

// ========== HANDLER ==========
pub struct SolanaExecutorJobHandler {
    /// Whole-second queue delay for ordinary confirmation observations only.
    pub confirmation_poll_interval: Duration,
    pub solana_signer: Arc<SolanaSigner>,
    pub rpc_cache: Arc<SolanaRpcCache>,
    pub storage: Arc<SolanaTransactionStorage>,
    pub webhook_queue: Arc<Queue<WebhookJobHandler>>,
    pub transaction_registry: Arc<TransactionRegistry>,
}

impl ExecutorStage for SolanaExecutorJobHandler {
    fn stage_name() -> &'static str {
        "solana_executor"
    }

    fn executor_name() -> &'static str {
        "solana_executor"
    }
}

impl WebhookCapable for SolanaExecutorJobHandler {
    fn webhook_queue(&self) -> &Arc<Queue<WebhookJobHandler>> {
        &self.webhook_queue
    }
}

impl DurableExecution for SolanaExecutorJobHandler {
    type Output = SolanaExecutorResult;
    type ErrorData = SolanaExecutorError;
    type JobData = SolanaExecutorJobData;

    #[tracing::instrument(
        skip(self, job),
        fields(
            transaction_id = job.job.id,
            stage = Self::stage_name()
        )
    )]
    async fn process(
        &self,
        job: &BorrowedJob<Self::JobData>,
    ) -> JobResult<Self::Output, Self::ErrorData> {
        let timer = OperationTimer::start(
            ExecutorFamily::Solana,
            MetricChain::Solana(job.job.data.transaction.execution_options.chain_id),
            ExecutorOperation::Handler,
        );
        // Keep early journal/lock errors inside the measured result. Ordinary
        // provisional-status polls are requeues, not terminal errors. Dropping
        // the entire handler future records cancellation through the timer.
        let result = engine_core::recovery::fairness::scope(
            engine_core::recovery::fairness::ChainScope::Solana(
                job.job.data.transaction.execution_options.chain_id,
            ),
            async {
                let data = &job.job.data;
                let transaction_id = &data.transaction_id;

                if job.id() != transaction_id {
                    return Err(SolanaExecutorError::InternalError {
                        message: "Queue ID does not match its Solana request".into(),
                    }
                    .nack(Some(RECOVERY_PARK_DELAY), RequeuePosition::Last));
                }
                let (lock, attempt) = self
                    .storage
                    .claim_attempt(transaction_id, job.queue_lease())
                    .await
                    .map_err(|e| {
                        let delay = match e {
                            LockError::AlreadyLocked | LockError::QueueLeaseLost => {
                                LOCK_RETRY_DELAY
                            }
                            LockError::RedisError(_) => NETWORK_ERROR_RETRY_DELAY,
                        };
                        SolanaExecutorError::from(e).nack(Some(delay), RequeuePosition::Last)
                    })?;

                let result = tokio::time::timeout(PROCESS_TIMEOUT, async {
                    let action = Self::check_claim(data, attempt).await?;
                    // Project the already committed failure even if this
                    // endpoint is offline or no longer configured.
                    if let Action::Rejected(journal) = &action {
                        return self.preparation_result(journal, data, &lock, None).await;
                    }
                    let rpc_client = self
                        .rpc_cache
                        .get_verified(data.transaction.execution_options.chain_id)
                        .await
                        .map_err(|inner_error| {
                            SolanaExecutorError::RpcError { inner_error }
                                .nack(Some(NETWORK_ERROR_RETRY_DELAY), RequeuePosition::Last)
                        })?;
                    self.rpc_cache.leaders.attach(
                        data.transaction.execution_options.chain_id,
                        &rpc_client,
                        matches!(action, Action::Prepare(_)),
                    );
                    self.execute_claim(&rpc_client, data, &lock, job.job.attempts, action)
                        .await
                })
                .await
                .unwrap_or_else(|_| {
                    Err(SolanaExecutorError::InternalError {
                message:
                    "Solana processing deadline exceeded; any persisted attempt will be reconciled"
                        .into(),
            }
            .nack(Some(NETWORK_ERROR_RETRY_DELAY), RequeuePosition::Last))
                });

                if let Err(e) = lock.release().await {
                    warn!(transaction_id = %transaction_id, error = ?e, "Failed to release lock");
                }

                result
            },
        )
        .await;
        timer.finish(match &result {
            Ok(_) => OperationOutcome::Success,
            Err(JobError::Nack { .. }) => OperationOutcome::Requeue,
            Err(JobError::Fail(_)) => OperationOutcome::Error,
        });
        result
    }

    async fn on_success(
        &self,
        job: &BorrowedJob<Self::JobData>,
        success_data: SuccessHookData<'_, Self::Output>,
        tx: &mut TransactionContext<'_>,
    ) {
        let transaction_id = &job.job.data.transaction_id;
        info!(
            transaction_id = %transaction_id,
            signature = %success_data.result.signature,
            slot = success_data.result.slot,
            "Transaction confirmed"
        );

        if let Ok(fingerprint) =
            crate::solana_executor::storage::solana_admission_fingerprint(&job.job.data)
        {
            self.storage.add_terminal_admission_command(
                tx.pipeline(),
                transaction_id,
                &fingerprint,
                "completed",
                false,
            );
        }
        self.storage
            .add_delete_attempt_command(tx.pipeline(), transaction_id);
        self.transaction_registry
            .add_remove_command(tx.pipeline(), transaction_id);

        if let Err(e) = self.queue_success_webhook(job, success_data, tx) {
            error!(
                transaction_id = %transaction_id,
                error = ?e,
                "Failed to queue success webhook"
            );
        }
    }

    async fn on_fail(
        &self,
        job: &BorrowedJob<Self::JobData>,
        fail_data: FailHookData<'_, Self::ErrorData>,
        tx: &mut TransactionContext<'_>,
    ) {
        let transaction_id = &job.job.data.transaction_id;
        error!(
            transaction_id = %transaction_id,
            error = ?fail_data.error,
            "Transaction permanently failed"
        );

        // Cancellation and infrastructure failures do not establish the on-chain outcome.
        // Keep their signed attempt available for explicit reconciliation.
        if let Ok(fingerprint) =
            crate::solana_executor::storage::solana_admission_fingerprint(&job.job.data)
        {
            match fail_data.error {
                SolanaExecutorError::TransactionFailed { .. } => {
                    self.storage.add_terminal_admission_command(
                        tx.pipeline(),
                        transaction_id,
                        &fingerprint,
                        "failed",
                        false,
                    )
                }
                error if error.is_preparation_failure() => {
                    self.storage.add_terminal_admission_command(
                        tx.pipeline(),
                        transaction_id,
                        &fingerprint,
                        "failed",
                        true,
                    )
                }
                _ => {}
            }
        }
        if matches!(
            fail_data.error,
            SolanaExecutorError::TransactionFailed { .. }
        ) {
            self.storage
                .add_delete_attempt_command(tx.pipeline(), transaction_id);
        }
        self.transaction_registry
            .add_remove_command(tx.pipeline(), transaction_id);

        if let Err(e) = self.queue_fail_webhook(job, fail_data, tx) {
            error!(
                transaction_id = %transaction_id,
                error = ?e,
                "Failed to queue fail webhook"
            );
        }
    }

    async fn on_nack(
        &self,
        job: &BorrowedJob<Self::JobData>,
        nack_data: NackHookData<'_, Self::ErrorData>,
        tx: &mut TransactionContext<'_>,
    ) {
        let transaction_id = &job.job.data.transaction_id;

        if job.id() != transaction_id {
            // Never send a webhook derived from another queue ID's payload.
            return;
        }

        match nack_data.error {
            // Special case: TransactionSent is actually a success, send success webhook with stage="send"
            SolanaExecutorError::TransactionSent {
                signature,
                submission_attempt_number,
            } => {
                info!(
                    transaction_id = %transaction_id,
                    signature = %signature,
                    submission_attempt_number = submission_attempt_number,
                    "Transaction sent to RPC"
                );

                #[derive(serde::Serialize, Clone)]
                #[serde(rename_all = "camelCase")]
                struct TransactionSentPayload {
                    signature: String,
                    submission_attempt_number: u32,
                }

                let payload = TransactionSentPayload {
                    signature: signature.clone(),
                    submission_attempt_number: *submission_attempt_number,
                };

                if let Err(e) = self.queue_webhook_with_custom_payload(
                    job,
                    payload,
                    crate::webhook::envelope::StageEvent::Success,
                    "send",
                    tx,
                ) {
                    error!(
                        transaction_id = %transaction_id,
                        error = ?e,
                        "Failed to queue send webhook"
                    );
                }
            }

            // Don't send webhook for NotYetConfirmed - silent retry
            SolanaExecutorError::NotYetConfirmed { .. } => {}
            SolanaExecutorError::RecoveryRequired { signature, reason } => {
                warn!(transaction_id = %transaction_id, %signature, %reason,
                    "Solana outcome unresolved; operator reconciliation required");
                // This is pending operator attention, never evidence of on-chain
                // failure. Publish through the same fenced NACK transaction. A
                // still-parked job can notify again after its one-hour delay.
                if let Err(e) = self.queue_nack_webhook(job, nack_data, tx) {
                    error!(transaction_id = %transaction_id, error = ?e,
                        "Failed to queue recovery-required webhook");
                }
            }

            // For all other errors (network errors, RPC errors, etc.), send nack webhook
            _ => {
                warn!(
                    transaction_id = %transaction_id,
                    error = ?nack_data.error,
                    "Retrying after error"
                );
                if let Err(e) = self.queue_nack_webhook(job, nack_data, tx) {
                    error!(
                        transaction_id = %transaction_id,
                        error = ?e,
                        "Failed to queue nack webhook"
                    );
                }
            }
        }
    }
}

impl SolanaExecutorJobHandler {
    /// Helper to convert Solana RPC errors with context
    fn to_engine_solana_error(
        &self,
        e: &solana_rpc_client_api::client_error::Error,
        chain_id: &str,
    ) -> EngineError {
        e.to_engine_solana_error(chain_id)
    }

    /// Get priority fee at a given percentile
    /// ALWAYS NACK on error - this is a network operation that can always be retried
    async fn get_percentile_compute_unit_price(
        &self,
        rpc_client: &RpcClient,
        writable_accounts: &[Pubkey],
        percentile: u8,
        chain_id: &str,
    ) -> JobResult<u64, SolanaExecutorError> {
        let mut fee_history = rpc_client
            .get_recent_prioritization_fees(writable_accounts)
            .await
            .map_err(|e| {
                warn!(
                    chain_id = %chain_id,
                    "Failed to get priority fees"
                );
                let engine_error = self.to_engine_solana_error(&e, chain_id);
                SolanaExecutorError::PriorityFeeError {
                    inner_error: engine_error,
                }
                .nack(Some(NETWORK_ERROR_RETRY_DELAY), RequeuePosition::Last)
            })?;

        fee_history.sort_by_key(|a| a.prioritization_fee);
        let percentile_index =
            ((percentile as f64 / 100.0) * fee_history.len() as f64).round() as usize;

        let result = if percentile_index < fee_history.len() {
            fee_history[percentile_index].prioritization_fee
        } else {
            // Fallback to max if index out of bounds
            let fallback = fee_history
                .last()
                .map(|f| f.prioritization_fee)
                .unwrap_or(0);
            warn!(
                chain_id = %chain_id,
                percentile_index = percentile_index,
                history_len = fee_history.len(),
                "Priority fee percentile out of bounds"
            );
            fallback
        };

        Ok(result)
    }

    fn get_writable_accounts(instructions: &[SolanaInstructionData]) -> Vec<Pubkey> {
        instructions
            .iter()
            .flat_map(|inst| {
                inst.accounts
                    .iter()
                    .filter(|a| a.is_writable)
                    .map(|a| a.pubkey)
            })
            .collect()
    }

    /// Validate the queue payload once, after acquiring its exact processing
    /// lock. A takeover may have bound a signature while this job waited.
    /// The subsequent broadcast and terminal writes check authority again.
    async fn check_claim(
        data: &SolanaExecutorJobData,
        attempt: Option<SolanaTransactionAttempt>,
    ) -> JobResult<CheckedClaim, SolanaExecutorError> {
        let admission = if let Some(journal) = engine_core::recovery::global() {
            let payload = serde_json::to_value(data).map_err(|_| {
                SolanaExecutorError::InternalError {
                    message: "Cannot encode reconciliation payload".into(),
                }
                .nack(Some(RECOVERY_PARK_DELAY), RequeuePosition::Last)
            })?;
            let row = crate::finality::validate_reconciliation_payload(
                &journal,
                "solana",
                &data.transaction_id,
                &payload,
            )
            .await
            .map_err(Self::recovery_nack)?;
            Some(claim::Admission {
                journal,
                key: row.replay_key,
                terminal: row.state == AdmissionState::Terminal,
            })
        } else {
            None
        };
        claim::resolve(admission, attempt, |stored| {
            format!("solana:{}:{}", data.transaction.execution_options.chain_id.as_str(), stored.signature)
        }).ok_or_else(|| SolanaExecutorError::InternalError {
            message: "Redis attempt conflicts with the durable signature reservation. Reconcile before execution".into(),
        }.nack(Some(RECOVERY_PARK_DELAY), RequeuePosition::Last))
    }

    /// Reconcile durable signed bytes before considering a new signature. A receipt
    /// cache miss or elapsed wall time never permits rebuilding a transaction.
    async fn execute_claim(
        &self,
        rpc_client: &RpcClient,
        job_data: &SolanaExecutorJobData,
        lock: &TransactionLock,
        job_attempt_number: u32,
        action: CheckedClaim,
    ) -> JobResult<SolanaExecutorResult, SolanaExecutorError> {
        // Caller-provided hashes can be newer than the finalized bank. Admission
        // and preflight must see those hashes without lowering durable settlement:
        // reconcile_status always requires finalized status and a matching receipt.
        let submission_commitment = match job_data.transaction.input {
            SolanaTransactionInput::Serialized(_) => CommitmentConfig::processed(),
            SolanaTransactionInput::Instructions(_) => CommitmentConfig::finalized(),
        };
        let (attempt, terminal) = match action {
            Action::Reconcile { attempt, terminal } => (attempt, terminal),
            Action::Restore {
                journal,
                key,
                terminal,
            } => (
                self.restore_retained_attempt(&journal, job_data, &key, lock)
                    .await?,
                terminal,
            ),
            Action::Rejected(journal) => {
                // A durable refusal can outlive the Redis job.
                return self
                    .preparation_result(&journal, job_data, lock, None)
                    .await;
            }
            Action::Prepare(journal) => {
                // Queue delivery count includes signer outages and lease
                // contention. It cannot permanently close a pinned local
                // signer job merely because the key was later restored.
                let exhausted = job_attempt_number > MAX_SEND_ATTEMPTS_WITHOUT_TRANSACTION;
                let pinned = matches!(
                    job_data.signing_credential,
                    SigningCredential::SolanaEnvironment { .. }
                        | SigningCredential::SolanaPool { .. }
                );
                let result = if exhausted && !pinned {
                    Err(SolanaExecutorError::MaxRetriesExceeded {
                        max_retries: MAX_SEND_ATTEMPTS_WITHOUT_TRANSACTION,
                    }
                    .fail())
                } else {
                    let result = self
                        .build_and_submit_first_attempt(
                            rpc_client,
                            job_data,
                            lock,
                            submission_commitment,
                        )
                        .await;
                    if exhausted
                        && matches!(
                            &result,
                            Err(JobError::Nack {
                                error: SolanaExecutorError::BlockhashNotVisible
                                    | SolanaExecutorError::AdaptiveQuoteUnavailable { .. },
                                ..
                            })
                        )
                    {
                        Err(SolanaExecutorError::MaxRetriesExceeded {
                            max_retries: MAX_SEND_ATTEMPTS_WITHOUT_TRANSACTION,
                        }
                        .fail())
                    } else {
                        result
                    }
                };
                return match result {
                    Err(JobError::Fail(error)) if error.is_preparation_failure() => {
                        let Some(journal) = journal else {
                            return Err(error.fail());
                        };
                        self.preparation_result(&journal, job_data, lock, Some(error))
                            .await
                    }
                    other => other,
                };
            }
        };
        self.reconcile_existing_attempt(
            rpc_client,
            job_data,
            attempt,
            lock,
            submission_commitment,
            terminal,
        )
        .await
    }

    /// Redis failure status and webhooks are projections of the first durable
    /// unsigned decision. An authorization racing it must keep reconciling.
    async fn preparation_result(
        &self,
        journal: &Arc<RecoveryJournal>,
        job_data: &SolanaExecutorJobData,
        lock: &TransactionLock,
        failure: Option<SolanaExecutorError>,
    ) -> JobResult<SolanaExecutorResult, SolanaExecutorError> {
        let id = &job_data.transaction_id;
        let uncertain = || {
            Self::recovery_nack(crate::recovery::error(
                "Cannot prove an unsigned Solana failure; retain for reconciliation",
            ))
        };
        let payload = serde_json::to_value(job_data).map_err(|_| uncertain())?;
        self.verify_lock(lock, id).await?;
        let evidence = match failure {
            Some(error) => {
                let proof = serde_json::to_value(error).map_err(|_| uncertain())?;
                journal
                    .record_solana_preparation_failure(id, &payload, proof)
                    .await
            }
            None => journal.solana_preparation_failure(id, &payload).await,
        }
        .map_err(crate::recovery::from_journal_error)
        .map_err(Self::recovery_nack)?
        .ok_or_else(uncertain)?;
        let error: SolanaExecutorError =
            serde_json::from_value(evidence).map_err(|_| uncertain())?;
        if !error.is_preparation_failure() {
            return Err(uncertain());
        }
        self.verify_lock(lock, id).await?;
        Err(error.fail())
    }

    /// Existing identities can reconcile or retransmit their exact bytes. They
    /// never return to transaction construction, including after expiry.
    async fn reconcile_existing_attempt(
        &self,
        rpc_client: &RpcClient,
        job_data: &SolanaExecutorJobData,
        mut attempt: SolanaTransactionAttempt,
        lock: &TransactionLock,
        submission_commitment: CommitmentConfig,
        journal_terminal: bool,
    ) -> JobResult<SolanaExecutorResult, SolanaExecutorError> {
        let transaction_id = &job_data.transaction_id;
        let chain_id_str = &job_data.transaction.execution_options.chain_id;
        if attempt.reconciliation_checks >= MAX_RECONCILIATION_CHECKS && !journal_terminal {
            return Err(Self::park(
                &attempt,
                "reconciliation budget exhausted; resume explicitly",
            ));
        }
        let previous = attempt.clone();
        attempt.reconciliation_checks = attempt.reconciliation_checks.saturating_add(1);
        self.storage
            .advance(transaction_id, &previous, &attempt, lock)
            .await
            .map_err(|e| self.handle_redis_error(e, transaction_id))?;

        // History lookup also finds landed transactions after the recent cache rotates.
        if let Some(result) = self
            .reconcile_status(rpc_client, job_data, &attempt)
            .await?
        {
            return result;
        }

        if journal_terminal {
            return Err(Self::park(
                &attempt,
                "Durable final outcome awaits matching RPC evidence before Redis cleanup",
            ));
        }

        // Legacy records have no reproducible signed bytes and historically stored the
        // wrong hash for serialized inputs. They may be confirmed, never rebuilt.
        if attempt.signed_transaction.is_none() {
            return Err(Self::park(&attempt, "legacy attempt lacks signed bytes"));
        }
        let expired = if let Some(last_valid_height) = attempt.blockhash_last_valid_height {
            rpc_client
                .get_block_height_with_commitment(CommitmentConfig::finalized())
                .await
                .map_err(|e| self.rpc_error(&e, chain_id_str.as_str()))?
                > last_valid_height
        } else {
            // Serialized inputs have no trustworthy lastValidBlockHeight. A false
            // validity result can also mean a lagging node/noncanonical hash.
            // Preserve evidence and stop rather than inventing an expiry bound.
            let valid = rpc_client
                .is_blockhash_valid(&attempt.blockhash, submission_commitment)
                .await
                .map_err(|e| self.rpc_error(&e, chain_id_str.as_str()))?;
            if !valid {
                if let Some(result) = self
                    .reconcile_status(rpc_client, job_data, &attempt)
                    .await?
                {
                    return result;
                }
                return Err(Self::park(
                    &attempt,
                    "serialized blockhash no longer valid; expiry height unknown",
                ));
            }
            false
        };
        if !expired {
            return self
                .broadcast_attempt(
                    rpc_client,
                    job_data,
                    attempt,
                    lock,
                    submission_commitment.commitment,
                )
                .await;
        }

        // Ordering matters: a transaction can land between the first status query
        // and the expiry check. Query history again AFTER finalized expiry.
        if let Some(result) = self
            .reconcile_status(rpc_client, job_data, &attempt)
            .await?
        {
            return result;
        }
        // A historical null is not proof of non-execution: a load-balanced RPC
        // can answer from a lagging or pruned history node. Even after finalized
        // expiry, refreshing a signature could execute an already-landed intent
        // twice. Preserve evidence for operator reconciliation instead.
        Err(Self::park(
            &attempt,
            "blockhash expired but execution outcome is unknown; automatic re-signing disabled",
        ))
    }

    /// Called only after the absence/binding gates and unsigned retry limit in
    /// execute_claim. Reserve the first signed identity before Redis/send.
    async fn build_and_submit_first_attempt(
        &self,
        rpc_client: &RpcClient,
        job_data: &SolanaExecutorJobData,
        lock: &TransactionLock,
        submission_commitment: CommitmentConfig,
    ) -> JobResult<SolanaExecutorResult, SolanaExecutorError> {
        let transaction_id = &job_data.transaction_id;
        let chain_id_str = &job_data.transaction.execution_options.chain_id;
        let signer_address = job_data.transaction.execution_options.signer_address;
        let submission_attempt_number = 1;
        // Serialized transactions preserve their caller-provided hash. Fetching a new
        // blockhash here and recording it would associate unrelated validity metadata.
        let (recent_blockhash, last_valid_height) = match &job_data.transaction.input {
            SolanaTransactionInput::Instructions(_) => {
                let (hash, height) = rpc_client
                    .get_latest_blockhash_with_commitment(submission_commitment)
                    .await
                    .map_err(|e| self.rpc_error(&e, chain_id_str.as_str()))?;
                (hash, Some(height))
            }
            SolanaTransactionInput::Serialized(_) => (solana_hash::Hash::default(), None),
        };

        let options = &job_data.transaction.execution_options;
        let mut observation = None;
        let versioned_tx = match &job_data.transaction.input {
            SolanaTransactionInput::Instructions(i) => {
                let build = |compute_unit_price| {
                    instruction_transaction(
                        &i.instructions,
                        transaction_id,
                        options.compute_unit_limit,
                        compute_unit_price,
                    )
                    .to_versioned_transaction(signer_address, recent_blockhash)
                };
                let percentile_price = async |percentile| {
                    self.get_percentile_compute_unit_price(
                        rpc_client,
                        &Self::get_writable_accounts(&i.instructions),
                        percentile,
                        chain_id_str.as_str(),
                    )
                    .await
                };
                match options.priority_fee {
                    None => build(None),
                    Some(SolanaPriorityFee::Manual {
                        micro_lamports_per_unit,
                    }) => build(Some(micro_lamports_per_unit)),
                    Some(SolanaPriorityFee::Auto) => build(Some(percentile_price(75).await?)),
                    Some(SolanaPriorityFee::Percentile { percentile }) => {
                        build(Some(percentile_price(percentile).await?))
                    }
                    Some(SolanaPriorityFee::Adaptive { .. }) => {
                        let (tx, sample) = self
                            .rpc_cache
                            .landing
                            .prepare(rpc_client, job_data, &i.instructions, recent_blockhash)
                            .await
                            .map_err(|err| match err {
                                QuoteError::Invalid(inner_error) => {
                                    SolanaExecutorError::TransactionBuildFailed { inner_error }
                                        .fail()
                                }
                                QuoteError::Unavailable(reason) => {
                                    SolanaExecutorError::AdaptiveQuoteUnavailable {
                                        reason: reason.into(),
                                    }
                                    .nack(Some(NETWORK_ERROR_RETRY_DELAY), RequeuePosition::Last)
                                }
                            })?;
                        observation = sample;
                        Ok(tx)
                    }
                }
                .map_err(|e| {
                    SolanaExecutorError::TransactionBuildFailed {
                        inner_error: e.to_string(),
                    }
                    .fail()
                })?
            }
            SolanaTransactionInput::Serialized(_) => {
                if matches!(
                    options.priority_fee,
                    Some(SolanaPriorityFee::Adaptive { .. })
                ) {
                    return Err(SolanaExecutorError::TransactionBuildFailed {
                        inner_error: "Serialized transactions cannot use adaptive pricing".into(),
                    }
                    .fail());
                }
                // For serialized transactions: ignore execution options to avoid invalidating signatures
                let solana_tx = SolanaTransaction {
                    input: job_data.transaction.input.clone(),
                    compute_unit_limit: None,
                    compute_unit_price: None,
                };

                solana_tx
                    .to_versioned_transaction(signer_address, recent_blockhash)
                    .map_err(|e| {
                        error!(
                            transaction_id = %transaction_id,
                            error = %e,
                            "Failed to deserialize compiled transaction"
                        );
                        SolanaExecutorError::TransactionBuildFailed {
                            inner_error: e.to_string(),
                        }
                        .fail()
                    })?
            }
        };

        let actual_blockhash = *versioned_tx.message.recent_blockhash();
        if matches!(
            job_data.transaction.input,
            SolanaTransactionInput::Serialized(_)
        ) {
            if !rpc_client
                .is_blockhash_valid(&actual_blockhash, submission_commitment)
                .await
                .map_err(|e| self.rpc_error(&e, chain_id_str.as_str()))?
            {
                // A lagging/load-balanced RPC is not evidence of malformed input.
                // Retry before signing or reserving a wire identity; the existing
                // unsigned-job retry budget bounds permanently invalid inputs.
                return Err(SolanaExecutorError::BlockhashNotVisible
                    .nack(Some(NETWORK_ERROR_RETRY_DELAY), RequeuePosition::Last));
            }
        }

        let signed_tx = self
            .solana_signer
            .try_sign(versioned_tx, signer_address, &job_data.signing_credential)
            .map_err(|failure| {
                use engine_core::signer::SolanaSigningError;
                match failure {
                    SolanaSigningError::Invalid(inner_error) =>
                        SolanaExecutorError::SigningFailed { inner_error }.fail(),
                    SolanaSigningError::Unavailable(inner_error) => {
                        warn!(transaction_id = %transaction_id, "Restore the pinned Solana signing key to resume");
                        SolanaExecutorError::SigningFailed { inner_error }
                            .nack(Some(RECOVERY_PARK_DELAY), RequeuePosition::Last)
                    }
                }
            })?;

        let signature = *signed_tx.signatures.first().ok_or_else(|| {
            SolanaExecutorError::TransactionBuildFailed {
                inner_error: "Signed transaction has no signature".into(),
            }
            .fail()
        })?;
        let bytes = encode_transaction_wire(&signed_tx).map_err(|e| {
            SolanaExecutorError::TransactionBuildFailed {
                inner_error: e.to_string(),
            }
            .fail()
        })?;
        let mut attempt = SolanaTransactionAttempt::new(
            signature,
            actual_blockhash,
            last_valid_height,
            submission_attempt_number,
            base64::engine::general_purpose::STANDARD.encode(bytes),
        );
        // This wire is still private and unreserved. A failed round-trip
        // cannot imply an unknown network result. Persist the refusal once.
        let wire = Self::validated_attempt_wire(job_data, &attempt).map_err(|_| {
            SolanaExecutorError::TransactionBuildFailed {
                inner_error: "Fresh Solana transaction failed wire validation".into(),
            }
            .fail()
        })?;
        // The external reservation precedes Redis. If this projection is lost,
        // restore only these retained bytes through the separate recovery budget.
        self.verify_lock(lock, transaction_id).await?;
        self.authorize_attempt(job_data, &attempt).await?;
        // Insert the first debit together with the new projection. A lost
        // reply conservatively consumes the credit even if no send occurred.
        attempt.broadcast_attempts = 1;
        attempt.last_broadcast_at = crate::metrics::current_timestamp_ms();
        if !self
            .storage
            .store_attempt_if_not_exists(transaction_id, &attempt, lock)
            .await
            .map_err(|e| self.handle_redis_error(e, transaction_id))?
        {
            return Err(
                SolanaExecutorError::LockLost.nack(Some(LOCK_RETRY_DELAY), RequeuePosition::Last)
            );
        }
        if let Some(sample) = observation {
            self.rpc_cache
                .landing
                .track(options.chain_id, signature, sample)
                .await;
        }
        self.dispatch_persisted(
            rpc_client,
            job_data,
            attempt,
            lock,
            submission_commitment.commitment,
            wire,
        )
        .await
    }

    fn park(attempt: &SolanaTransactionAttempt, reason: &str) -> JobError<SolanaExecutorError> {
        SolanaExecutorError::RecoveryRequired {
            signature: attempt.signature.to_string(),
            reason: reason.into(),
        }
        .nack(Some(RECOVERY_PARK_DELAY), RequeuePosition::Last)
    }

    fn rpc_error(
        &self,
        error: &solana_rpc_client_api::client_error::Error,
        chain: &str,
    ) -> JobError<SolanaExecutorError> {
        SolanaExecutorError::RpcError {
            inner_error: self.to_engine_solana_error(error, chain),
        }
        .nack(Some(NETWORK_ERROR_RETRY_DELAY), RequeuePosition::Last)
    }

    /// Some means a status is known, including a not-yet-final status. Never rebuild
    /// while any execution is visible, even if it has not reached requested commitment.
    async fn reconcile_status(
        &self,
        rpc_client: &RpcClient,
        job_data: &SolanaExecutorJobData,
        attempt: &SolanaTransactionAttempt,
    ) -> JobResult<Option<JobResult<SolanaExecutorResult, SolanaExecutorError>>, SolanaExecutorError>
    {
        let statuses = rpc_client
            .get_signature_statuses_with_history(&[attempt.signature])
            .await
            .map_err(|e| {
                self.rpc_error(&e, job_data.transaction.execution_options.chain_id.as_str())
            })?;
        if statuses.value.len() != 1 {
            return Err(SolanaExecutorError::InternalError {
                message: "RPC returned wrong status count".into(),
            }
            .nack(Some(NETWORK_ERROR_RETRY_DELAY), RequeuePosition::Last));
        }
        let Some(status) = &statuses.value[0] else {
            let options = &job_data.transaction.execution_options;
            if matches!(
                options.priority_fee,
                Some(SolanaPriorityFee::Adaptive {
                    max_lamports: 1..,
                    ..
                })
            ) {
                self.rpc_cache
                    .landing
                    .missing(options.chain_id, attempt.signature, statuses.context.slot)
                    .await;
            }
            return Ok(None);
        };
        use super::finality::{Status, receipt_matches, status as classify};
        use solana_transaction_status_client_types::TransactionConfirmationStatus;
        let commitment = CommitmentConfig::finalized();
        match classify(
            status.slot,
            statuses.context.slot,
            status.satisfies_commitment(commitment),
            status.confirmation_status == Some(TransactionConfirmationStatus::Finalized),
            &status.err,
            &status.status,
        ) {
            Status::Inconsistent => {
                return Err(SolanaExecutorError::InternalError {
                    message: "RPC returned inconsistent transaction status".into(),
                }
                .nack(Some(NETWORK_ERROR_RETRY_DELAY), RequeuePosition::Last));
            }
            Status::Pending => {
                let confirmations = if status.confirmation_status
                    == Some(TransactionConfirmationStatus::Confirmed)
                {
                    status.confirmations
                } else {
                    None
                };
                let delay = super::finality::confirmed_delay(
                    self.confirmation_poll_interval,
                    confirmations,
                );
                return Ok(Some(Err(SolanaExecutorError::NotYetConfirmed {
                    signature: attempt.signature.to_string(),
                }
                .nack(Some(delay), RequeuePosition::Last))));
            }
            Status::ReadReceipt => {}
        }
        let details = rpc_client
            .get_transaction_with_config(
                &attempt.signature,
                RpcTransactionConfig {
                    encoding: Some(UiTransactionEncoding::Json),
                    commitment: Some(commitment),
                    max_supported_transaction_version: Some(0),
                },
            )
            .await
            .map_err(|e| {
                self.rpc_error(&e, job_data.transaction.execution_options.chain_id.as_str())
            })?;
        // A provider returning inconsistent receipt state must not turn a failed
        // execution into success, or bind a result from a different slot.
        let expected_signature = attempt.signature.to_string();
        let signature_matches = matches!(
            &details.transaction.transaction,
            solana_transaction_status_client_types::EncodedTransaction::Json(transaction)
                if transaction.signatures.first() == Some(&expected_signature)
        );
        if !receipt_matches(
            status.slot,
            details.slot,
            signature_matches,
            &status.err.clone().map(Into::into),
            details
                .transaction
                .meta
                .as_ref()
                .map(|meta| (&meta.err, &meta.status)),
        ) {
            return Err(SolanaExecutorError::InternalError {
                message: "Inconsistent transaction receipt; retry reconciliation".into(),
            }
            .nack(Some(NETWORK_ERROR_RETRY_DELAY), RequeuePosition::Last));
        }
        crate::finality::record_solana_terminal(
            &job_data.transaction_id,
            job_data.transaction.execution_options.chain_id.as_str(),
            &expected_signature,
            details.slot,
            status.err.is_none(),
        )
        .await
        .map_err(Self::recovery_nack)?;
        if matches!(
            job_data.transaction.execution_options.priority_fee,
            Some(SolanaPriorityFee::Adaptive { .. })
        ) && let Some(meta) = &details.transaction.meta
        {
            self.rpc_cache
                .landing
                .finalized(
                    job_data.transaction.execution_options.chain_id,
                    attempt.signature,
                    details.slot,
                    status.err.is_none(),
                    meta.fee,
                )
                .await;
        }
        if let Some(error) = &status.err {
            return Ok(Some(Err(SolanaExecutorError::TransactionFailed {
                reason: format!("{error:?}"),
            }
            .fail())));
        }
        Ok(Some(Ok(SolanaExecutorResult {
            transaction_id: job_data.transaction_id.clone(),
            signature: attempt.signature.to_string(),
            signer_address: job_data
                .transaction
                .execution_options
                .signer_address
                .to_string(),
            chain_id: job_data
                .transaction
                .execution_options
                .chain_id
                .as_str()
                .into(),
            submission_attempt_number: attempt.submission_attempt_number,
            slot: details.slot,
            block_time: details.block_time,
            transaction: details.transaction,
        })))
    }

    async fn broadcast_attempt(
        &self,
        rpc_client: &RpcClient,
        job_data: &SolanaExecutorJobData,
        mut attempt: SolanaTransactionAttempt,
        lock: &TransactionLock,
        commitment: CommitmentLevel,
    ) -> JobResult<SolanaExecutorResult, SolanaExecutorError> {
        let now = crate::metrics::current_timestamp_ms();
        if !attempt.counters().can_send(now) {
            return Err(SolanaExecutorError::NotYetConfirmed {
                signature: attempt.signature.to_string(),
            }
            .nack(Some(self.confirmation_poll_interval), RequeuePosition::Last));
        }
        let wire = Self::validated_attempt_wire(job_data, &attempt)?;
        let previous = attempt.clone();
        if attempt.restored_from_journal {
            let Some(journal) = engine_core::recovery::global() else {
                return Err(Self::park(
                    &attempt,
                    "restored attempt requires its recovery journal",
                ));
            };
            let payload = serde_json::to_value(job_data)
                .map_err(|_| Self::park(&attempt, "cannot encode retained recovery payload"))?;
            // A grant is durable before dispatch. Lost replies, cancellation, or
            // losing the Redis owner burn credit; repeated restoration cannot
            // replenish this allowance or shorten its two-second spacing.
            let grant = journal
                .before_solana_recovery_broadcast(
                    &job_data.transaction_id,
                    &payload,
                    &Self::durable_attempt_payload(job_data, &attempt),
                )
                .await
                .map_err(crate::recovery::from_journal_error)
                .map_err(Self::recovery_nack)?;
            match grant {
                engine_core::recovery::SolanaRecoveryBroadcast::Granted { broadcasts, at_ms } => {
                    attempt.broadcast_attempts = broadcasts;
                    attempt.last_broadcast_at = at_ms;
                }
                engine_core::recovery::SolanaRecoveryBroadcast::Wait { retry_after_ms } => {
                    return Err(SolanaExecutorError::NotYetConfirmed {
                        signature: attempt.signature.to_string(),
                    }
                    .nack(
                        Some(Duration::from_millis(retry_after_ms)),
                        RequeuePosition::Last,
                    ));
                }
                engine_core::recovery::SolanaRecoveryBroadcast::Exhausted => {
                    return Err(SolanaExecutorError::NotYetConfirmed {
                        signature: attempt.signature.to_string(),
                    }
                    .nack(Some(self.confirmation_poll_interval), RequeuePosition::Last));
                }
            }
        } else {
            // Original sends count before I/O. Their Redis allowance is never
            // reused after the durable journal activates recovery mode.
            attempt.broadcast_attempts += 1;
            attempt.last_broadcast_at = now;
        }
        self.storage
            .advance(&job_data.transaction_id, &previous, &attempt, lock)
            .await
            .map_err(|e| self.handle_redis_error(e, &job_data.transaction_id))?;
        self.dispatch_persisted(rpc_client, job_data, attempt, lock, commitment, wire)
            .await
    }

    async fn dispatch_persisted(
        &self,
        rpc_client: &RpcClient,
        job_data: &SolanaExecutorJobData,
        attempt: SolanaTransactionAttempt,
        lock: &TransactionLock,
        commitment: CommitmentLevel,
        wire: ValidatedWire,
    ) -> JobResult<SolanaExecutorResult, SolanaExecutorError> {
        if !attempt.restored_from_journal {
            self.authorize_attempt(job_data, &attempt).await?;
        }
        // A lease may expire while the authority is committing peers. Check
        // ownership after the final journal await, just before the RPC.
        self.verify_lock(lock, &job_data.transaction_id).await?;
        let config = RpcSendTransactionConfig {
            skip_preflight: false,
            preflight_commitment: Some(commitment),
            encoding: Some(UiTransactionEncoding::Base64),
            max_retries: Some(0),
            ..Default::default()
        };
        let primary =
            rpc_client.send::<String>(RpcRequest::SendTransaction, json!([wire.encoded, config]));
        let expected = attempt.signature.to_string();
        let sent = match self
            .rpc_cache
            .leaders
            .get(job_data.transaction.execution_options.chain_id)
        {
            Some(router) => {
                router
                    .dispatch(primary, rpc_client, &wire, commitment, &expected, lock)
                    .await
            }
            None => primary.await,
        };
        match sent {
            Ok(signature) if signature == expected => Err(SolanaExecutorError::TransactionSent {
                signature,
                submission_attempt_number: attempt.submission_attempt_number,
            }
            .nack(Some(self.confirmation_poll_interval), RequeuePosition::Last)),
            Ok(_) => Err(SolanaExecutorError::InternalError {
                message: "RPC returned a different signature; reconcile persisted transaction"
                    .into(),
            }
            .nack(Some(NETWORK_ERROR_RETRY_DELAY), RequeuePosition::Last)),
            // Preflight is not global non-execution evidence, even on send #1:
            // serialized inputs may already have been submitted by the caller.
            // A lost response can also precede a later preflight failure. Preserve
            // the signed identity until finalized status and a matching receipt;
            // expiry alone parks an unknown outcome instead of making it terminal.
            Err(e) => Err(SolanaExecutorError::SendFailed {
                inner_error: self.to_engine_solana_error(
                    &e,
                    job_data.transaction.execution_options.chain_id.as_str(),
                ),
            }
            .nack(Some(NETWORK_ERROR_RETRY_DELAY), RequeuePosition::Last)),
        }
    }

    // Publication may finish during the next health check. Retrying must rerun
    // the same journal/identity gates; every permanent halt keeps the long park.
    fn recovery_nack(inner_error: EngineError) -> JobError<SolanaExecutorError> {
        crate::recovery::nack(inner_error, RECOVERY_PARK_DELAY, |inner_error| {
            SolanaExecutorError::RpcError { inner_error }
        })
    }

    fn durable_attempt_payload(
        job_data: &SolanaExecutorJobData,
        attempt: &SolanaTransactionAttempt,
    ) -> serde_json::Value {
        let mut durable_attempt = attempt.clone();
        durable_attempt.broadcast_attempts = 0;
        durable_attempt.last_broadcast_at = 0;
        durable_attempt.reconciliation_checks = 0;
        durable_attempt.restored_from_journal = false;
        json!({"chainId":job_data.transaction.execution_options.chain_id.as_str(),
            "signature":attempt.signature.to_string(), "attempt":durable_attempt})
    }

    fn validated_attempt_wire(
        job_data: &SolanaExecutorJobData,
        attempt: &SolanaTransactionAttempt,
    ) -> JobResult<ValidatedWire, SolanaExecutorError> {
        let wire = attempt
            .signed_transaction
            .as_ref()
            .ok_or_else(|| Self::park(attempt, "missing signed bytes"))?;
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(wire)
            .map_err(|_| Self::park(attempt, "invalid persisted wire encoding"))?;
        let decoded = decode_transaction_wire(&bytes)
            .map_err(|_| Self::park(attempt, "invalid persisted transaction"))?;
        if decoded.signatures.first() != Some(&attempt.signature)
            || decoded.message.recent_blockhash() != &attempt.blockhash
            || decoded.message.static_account_keys().first()
                != Some(&job_data.transaction.execution_options.signer_address)
            || decoded.uses_durable_nonce()
            || !landing::matches_request(job_data, &decoded)
            || decoded.verify_and_hash_message().is_err()
            || encode_transaction_wire(&decoded).ok().as_deref() != Some(bytes.as_slice())
        {
            return Err(Self::park(
                attempt,
                "persisted transaction identity does not match its attempt or signer",
            ));
        }
        Ok(ValidatedWire {
            encoded: wire.clone(),
            bytes,
        })
    }

    async fn restore_retained_attempt(
        &self,
        journal: &Arc<engine_core::recovery::RecoveryJournal>,
        job_data: &SolanaExecutorJobData,
        binding: &str,
        lock: &TransactionLock,
    ) -> JobResult<SolanaTransactionAttempt, SolanaExecutorError> {
        let invalid = || {
            SolanaExecutorError::InternalError {
            message: "Retained Solana attempt is missing, inconsistent or unsupported; reconcile before execution".into(),
        }.nack(Some(RECOVERY_PARK_DELAY), RequeuePosition::Last)
        };
        let payload = serde_json::to_value(job_data).map_err(|_| invalid())?;
        // This verifies immutable admission and activates the durable recovery
        // mode. It returns data, never network permission. Cancellation may leave
        // that safe mode active; the next owner can repeat this exact restoration.
        let retained = journal
            .prepare_solana_restore(&job_data.transaction_id, &payload)
            .await
            .map_err(crate::recovery::from_journal_error)
            .map_err(Self::recovery_nack)?
            .ok_or_else(invalid)?;
        let mut attempt = Self::checked_retained_attempt(job_data, binding, &retained)?;
        // Redis counters cannot establish how much of the original allowance was
        // spent. Restored sends use the separate cumulative journal allowance.
        attempt.restored_from_journal = true;
        attempt.broadcast_attempts = retained.recovery_broadcasts;
        attempt.last_broadcast_at = retained.last_recovery_broadcast_at;
        attempt.reconciliation_checks = 0;
        if !self
            .storage
            .restore_attempt_if_absent(&job_data.transaction_id, &attempt, lock)
            .await
            .map_err(|e| self.handle_redis_error(e, &job_data.transaction_id))?
        {
            return Err(SolanaExecutorError::InternalError {
                message:
                    "Solana attempt appeared during restoration; retry under its existing identity"
                        .into(),
            }
            .nack(Some(NETWORK_ERROR_RETRY_DELAY), RequeuePosition::Last));
        }
        self.verify_lock(lock, &job_data.transaction_id).await?;
        Ok(attempt)
    }

    async fn authorize_attempt(
        &self,
        job_data: &SolanaExecutorJobData,
        attempt: &SolanaTransactionAttempt,
    ) -> JobResult<(), SolanaExecutorError> {
        if attempt.restored_from_journal {
            return Err(Self::park(
                attempt,
                "restored attempts require a durable recovery send grant",
            ));
        }
        if let Some(journal) = engine_core::recovery::global() {
            let payload = serde_json::to_value(job_data).map_err(|_| {
                Self::recovery_nack(crate::recovery::error("Cannot encode Solana admission"))
            })?;
            let replay_key = format!(
                "solana:{}:{}",
                job_data.transaction.execution_options.chain_id.as_str(),
                attempt.signature
            );
            let broadcast = engine_core::recovery::Broadcast::new(
                "solana",
                &job_data.transaction_id,
                &replay_key,
                &payload,
                Self::durable_attempt_payload(job_data, attempt),
            )
            .map_err(crate::recovery::from_journal_error)
            .map_err(Self::recovery_nack)?;
            journal
                .before_broadcast_batch(vec![broadcast])
                .await
                .map_err(crate::recovery::from_journal_error)
                .map_err(Self::recovery_nack)?;
        }
        Ok(())
    }

    async fn verify_lock(
        &self,
        lock: &TransactionLock,
        transaction_id: &str,
    ) -> JobResult<(), SolanaExecutorError> {
        match lock.still_held().await {
            Ok(true) => Ok(()),
            Ok(false) => {
                warn!(transaction_id = %transaction_id, "Lost lock");
                Err(SolanaExecutorError::LockLost
                    .nack(Some(LOCK_RETRY_DELAY), RequeuePosition::Last))
            }
            Err(e) => Err(SolanaExecutorError::InternalError {
                message: format!("Failed to check lock: {e}"),
            }
            .nack(Some(NETWORK_ERROR_RETRY_DELAY), RequeuePosition::Last)),
        }
    }

    fn handle_redis_error(
        &self,
        error: twmq::redis::RedisError,
        transaction_id: &str,
    ) -> JobError<SolanaExecutorError> {
        if error.to_string().contains("lock lost") {
            warn!(transaction_id = %transaction_id, "Lock lost during Redis operation");
            SolanaExecutorError::LockLost.nack(Some(LOCK_RETRY_DELAY), RequeuePosition::Last)
        } else {
            SolanaExecutorError::InternalError {
                message: format!("Redis error: {error}"),
            }
            .nack(Some(NETWORK_ERROR_RETRY_DELAY), RequeuePosition::Last)
        }
    }
}

#[cfg(test)]
#[path = "recovery_tests.rs"]
mod recovery_tests;
