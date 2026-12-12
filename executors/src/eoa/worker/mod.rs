use alloy::consensus::Transaction;
use alloy::primitives::{Address, U256};
use alloy::providers::Provider;
use engine_core::{
    chain::{Chain, ChainService},
    credentials::{KmsClientCache, SigningCredential},
    error::AlloyRpcErrorToEngineError,
    signer::EoaSigner,
};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use std::{sync::Arc, time::Duration};
use twmq::Queue;
use twmq::redis::aio::ConnectionManager;
use twmq::{
    DurableExecution, FailHookData, NackHookData, SuccessHookData,
    hooks::TransactionContext,
    job::{BorrowedJob, JobResult, RequeuePosition, ToJobResult},
};

use crate::eoa::store::{AtomicEoaExecutorStore, EoaExecutorStore, EoaHealth, SubmissionResult};
use crate::metrics::{
    EoaMetrics, ExecutorFamily, ExecutorOperation, MetricChain, OperationOutcome, OperationTimer,
    calculate_duration_seconds, current_timestamp_ms, measure_eoa, record_eoa_cycle,
    record_eoa_job_processing_time,
};
use crate::webhook::WebhookJobHandler;

pub mod confirm;
pub mod error;
mod send;
mod transaction;

#[cfg(test)]
mod scheduling_tests;

use error::{EoaExecutorWorkerError, SendContext};

const MAX_PENDING_TRANSACTION_AGE_MS: u64 = 24 * 60 * 60 * 1000;
const MAX_STALE_PENDING_PER_CYCLE: u64 = 500;

// ========== JOB DATA ==========
#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(rename_all = "camelCase")]
pub struct EoaExecutorWorkerJobData {
    pub eoa_address: Address,
    pub chain_id: u64,
    pub noop_signing_credential: SigningCredential,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(rename_all = "camelCase")]
pub struct EoaExecutorWorkerResult {
    // what we did
    /// Number of transactions we recovered from borrowed state
    pub recovered_transactions: u32,

    /// Number of transactions we confirmed
    pub confirmed_transactions: u32,

    /// Number of mined transactions whose execution reverted in this cycle
    pub failed_transactions: u32,

    /// Number of transactions we sent
    pub sent_transactions: u32,

    /// Number of transactions that got replaced in the mempool and are now pending
    pub replaced_transactions: u32,

    // what we have left
    /// Number of transactions currently in the submitted state
    pub submitted_transactions: u32,

    /// Number of transactions currently in the pending state
    pub pending_transactions: u32,

    /// Number of transactions currently in the borrowed state
    pub borrowed_transactions: u32,

    /// Number of recycled nonces
    pub recycled_nonces: u32,
}

impl EoaExecutorWorkerResult {
    pub fn is_work_remaining(&self) -> bool {
        self.pending_transactions > 0
            || self.borrowed_transactions > 0
            || self.recycled_nonces > 0
            || self.submitted_transactions > 0
    }

    fn into_job_result(self, delegation: Option<bool>) -> JobResult<Self, EoaExecutorWorkerError> {
        if !self.is_work_remaining() {
            return Ok(self);
        }

        // Yield the queue slot after each bounded send cycle, but do not put
        // useful unsigned backlog behind TWMQ's one-second minimum delay.
        // Unknown dispatches do not increment these progress counters. Keep
        // ordinary polling delays unless non-delegation was positively read.
        let delay = match delegation {
            Some(true) => Some(Duration::from_secs(2)),
            Some(false)
                if self.pending_transactions > 0
                    && (self.sent_transactions > 0 || self.recovered_transactions > 0) =>
            {
                None
            }
            _ => Some(Duration::from_millis(200)),
        };
        Err(EoaExecutorWorkerError::WorkRemaining { result: self })
            .map_err_nack(delay, RequeuePosition::Last)
    }
}

// ========== MAIN WORKER ==========
/// EOA Executor Worker
///
/// ## Core Workflow:
/// 1. **Acquire Lock Aggressively** - Takes over stalled workers using force acquisition. This is a lock over EOA:CHAIN
/// 2. **Crash Recovery** - Rebroadcasts borrowed transactions, handles deterministic failures
/// 3. **Confirmation Flow** - Fetches receipts, confirms transactions, handles nonce sync, requeues replaced transactions
/// 4. **Send Flow** - Processes recycled nonces first, then new transactions with in-flight budget control
/// 5. **Lock Release** - Explicit release in finally pattern as per spec
///
/// ## Key Features:
/// - **Atomic Operations**: All state transitions use Redis WATCH/MULTI/EXEC for durability
/// - **Borrowed State**: Mid-send crash recovery with atomic pending->borrowed->submitted transitions
/// - **Nonce Management**: Optimistic nonce tracking with recycled nonce priority
/// - **Error Classification**: Spec-compliant deterministic vs. possibly-sent error handling
/// - **Circuit Breakers**: Automatic recycled nonce nuking when threshold exceeded
/// - **Health Monitoring**: Balance checking with configurable thresholds
pub struct EoaExecutorJobHandler<CS>
where
    CS: ChainService + Send + Sync + 'static,
{
    pub chain_service: Arc<CS>,
    pub webhook_queue: Arc<Queue<WebhookJobHandler>>,

    pub redis: ConnectionManager,
    pub redis_client: twmq::redis::Client,
    pub namespace: Option<String>,

    pub eoa_signer: Arc<EoaSigner>,
    pub max_inflight: u64, // Note: Spec uses MAX_INFLIGHT_PER_EOA constant
    pub broadcast_concurrency: usize,
    pub max_recycled_nonces: u64, // Note: Spec uses MAX_RECYCLED_THRESHOLD constant

    // EOA metrics abstraction with encapsulated configuration
    pub eoa_metrics: EoaMetrics,

    // KMS client cache for AWS KMS credentials
    pub kms_client_cache: KmsClientCache,

    // TTL for completed transactions
    pub completed_transaction_ttl_seconds: u64,
}

impl<CS> DurableExecution for EoaExecutorJobHandler<CS>
where
    CS: ChainService + Send + Sync + 'static,
{
    type Output = EoaExecutorWorkerResult;
    type ErrorData = EoaExecutorWorkerError;
    type JobData = EoaExecutorWorkerJobData;

    #[tracing::instrument(name = "eoa_executor_worker", skip_all, fields(eoa = ?job.job.data.eoa_address, chain_id = job.job.data.chain_id))]
    async fn process(
        &self,
        job: &BorrowedJob<Self::JobData>,
    ) -> JobResult<Self::Output, Self::ErrorData> {
        let timer = OperationTimer::start(
            ExecutorFamily::Eoa,
            MetricChain::Evm(job.job.data.chain_id),
            ExecutorOperation::Handler,
        );
        let operation = async {
            let data = &job.job.data;

            // 1. GET CHAIN
            let chain = self
                .chain_service
                .get_chain(data.chain_id)
                .map_err(|e| EoaExecutorWorkerError::ChainServiceError {
                    chain_id: data.chain_id,
                    message: format!("Failed to get chain: {e}"),
                })
                .map_err_nack(Some(Duration::from_secs(10)), RequeuePosition::Last)?;

            let worker_id = format!("{}:{}", uuid::Uuid::new_v4(), job.lease_token);

            // 2. CREATE SCOPED STORE (acquires lock)
            let scoped = measure_eoa(
                data.chain_id,
                ExecutorOperation::WalletLockAcquire,
                EoaExecutorStore::new(
                    self.redis.clone(),
                    self.namespace.clone(),
                    data.eoa_address,
                    data.chain_id,
                    self.completed_transaction_ttl_seconds,
                )
                .acquire_eoa_lock_aggressively(
                    &worker_id,
                    self.eoa_metrics.clone(),
                    &self.redis_client,
                ),
            )
            .await
            .map_err(|e| Into::<EoaExecutorWorkerError>::into(e).handle())?;

            let chain_id = chain.chain_id();

            // Inject KMS cache into the noop signing credential (after deserialization from Redis)
            let noop_signing_credential = data
                .noop_signing_credential
                .clone()
                .with_aws_kms_cache(&self.kms_client_cache);

            let worker = EoaExecutorWorker {
                store: scoped,
                chain,
                eoa: data.eoa_address,
                chain_id: data.chain_id,
                noop_signing_credential,

                max_inflight: if chain_id == 1628 {
                    20
                } else {
                    self.max_inflight
                },
                broadcast_concurrency: self.broadcast_concurrency,
                max_recycled_nonces: self.max_recycled_nonces,
                webhook_queue: self.webhook_queue.clone(),
                signer: self.eoa_signer.clone(),
                kms_client_cache: self.kms_client_cache.clone(),
            };

            let job_start_time = current_timestamp_ms();
            let workflow_result = worker.execute_main_workflow().await;

            // Always release lock, regardless of workflow success/failure
            if let Err(e) = worker.release_eoa_lock().await {
                tracing::error!(error = ?e, worker_id = worker_id, "Error releasing EOA lock");
            }

            // Propagate workflow error after releasing lock
            let result = workflow_result?;

            record_eoa_cycle(data.chain_id, &result);

            // Record EOA job processing metrics
            let job_end_time = current_timestamp_ms();
            let job_duration = calculate_duration_seconds(job_start_time, job_end_time);
            record_eoa_job_processing_time(data.chain_id, job_duration);

            tracing::info!(
                eoa = ?data.eoa_address,
                chain_id = data.chain_id,
                worker_id = worker_id,
                job_duration_seconds = job_duration,
                work_remaining = result.is_work_remaining(),
                result = ?result,
                "JOB_LIFECYCLE - EOA executor job completed"
            );

            result.into_job_result(Some(false))
        };
        let result = engine_core::recovery::fairness::scope(
            engine_core::recovery::fairness::ChainScope::Evm(job.job.data.chain_id),
            operation,
        )
        .await;
        timer.finish(match &result {
            Ok(_) => OperationOutcome::Success,
            Err(twmq::job::JobError::Nack { .. }) => OperationOutcome::Requeue,
            Err(twmq::job::JobError::Fail(_)) => OperationOutcome::Error,
        });
        result
    }

    async fn on_success(
        &self,
        _job: &BorrowedJob<Self::JobData>,
        _success_data: SuccessHookData<'_, Self::Output>,
        _tx: &mut TransactionContext<'_>,
    ) {
        // Lock is already released in process() with ownership checking
    }

    async fn on_nack(
        &self,
        _job: &BorrowedJob<Self::JobData>,
        _nack_data: NackHookData<'_, Self::ErrorData>,
        _tx: &mut TransactionContext<'_>,
    ) {
        // Lock is already released in process() with ownership checking
    }

    async fn on_fail(
        &self,
        _job: &BorrowedJob<Self::JobData>,
        _fail_data: FailHookData<'_, Self::ErrorData>,
        _tx: &mut TransactionContext<'_>,
    ) {
        // Lock is already released in process() with ownership checking
    }
}

pub struct EoaExecutorWorker<C: Chain> {
    pub store: AtomicEoaExecutorStore,
    pub chain: C,

    pub eoa: Address,
    pub chain_id: u64,
    pub noop_signing_credential: SigningCredential,

    pub max_inflight: u64,
    pub broadcast_concurrency: usize,
    pub max_recycled_nonces: u64,

    pub webhook_queue: Arc<Queue<WebhookJobHandler>>,
    pub signer: Arc<EoaSigner>,
    pub kms_client_cache: KmsClientCache,
}

impl<C: Chain> EoaExecutorWorker<C> {
    /// Execute the main EOA worker workflow
    async fn execute_main_workflow(
        &self,
    ) -> JobResult<EoaExecutorWorkerResult, EoaExecutorWorkerError> {
        measure_eoa(
            self.chain_id,
            ExecutorOperation::CullPending,
            self.cull_stale_pending_transactions(),
        )
        .await
        .inspect_err(|e| {
            tracing::error!(
                error = ?e,
                eoa = ?self.eoa,
                chain_id = self.chain_id,
                "Error culling stale pending transactions"
            );
        })
        .map_err(|e| e.handle())?;

        // 1. CRASH RECOVERY
        let start_time = current_timestamp_ms();
        let recovered = measure_eoa(
            self.chain_id,
            ExecutorOperation::RecoverBorrowed,
            self.recover_borrowed_state(),
        )
        .await
        .inspect_err(|e| {
            tracing::error!(error = ?e, "Error in recover_borrowed_state");
        })
        .map_err(|e| e.handle())?;
        let duration = calculate_duration_seconds(start_time, current_timestamp_ms());
        tracing::info!(
            eoa = ?self.eoa,
            chain_id = self.chain_id,
            worker_id = self.store.worker_id(),
            duration_seconds = duration,
            recovered_count = recovered,
            "JOB_LIFECYCLE - Crash recovery completed"
        );

        // 2. CONFIRM FLOW
        let start_time = current_timestamp_ms();
        let confirmations_report = measure_eoa(
            self.chain_id,
            ExecutorOperation::Confirm,
            self.confirm_flow(),
        )
        .await
        .inspect_err(|e| {
            tracing::error!(error = ?e, "Error in confirm flow");
        })
        .map_err(|e| e.handle())?;
        let duration = calculate_duration_seconds(start_time, current_timestamp_ms());
        tracing::info!(
            eoa = ?self.eoa,
            chain_id = self.chain_id,
            worker_id = self.store.worker_id(),
            duration_seconds = duration,
            confirmed = confirmations_report.moved_to_success,
            failed = confirmations_report.moved_to_failed,
            replaced = confirmations_report.moved_to_pending,
            "JOB_LIFECYCLE - Confirm flow completed"
        );

        // 3. SEND FLOW
        let start_time = current_timestamp_ms();
        let sent = measure_eoa(self.chain_id, ExecutorOperation::Send, self.send_flow())
            .await
            .inspect_err(|e| {
                tracing::error!(error = ?e, "Error in send_flow");
            })
            .map_err(|e| e.handle())?;
        let duration = calculate_duration_seconds(start_time, current_timestamp_ms());
        tracing::info!(
            eoa = ?self.eoa,
            chain_id = self.chain_id,
            worker_id = self.store.worker_id(),
            duration_seconds = duration,
            sent_count = sent,
            "JOB_LIFECYCLE - Send flow completed"
        );

        // 4. CHECK FOR REMAINING WORK
        let counts = self
            .store
            .get_all_counts()
            .await
            .map_err(EoaExecutorWorkerError::from)
            .inspect_err(|e| {
                tracing::error!(error = ?e, "Error in get_all_counts");
            })
            .map_err(|e| e.handle())?;

        tracing::info!(
            recovered = recovered,
            confirmed = confirmations_report.moved_to_success,
            failed = confirmations_report.moved_to_failed,
            replacements = confirmations_report.moved_to_pending,
            currently_submitted = counts.submitted_transactions,
            currently_pending = counts.pending_transactions,
            currently_borrowed = counts.borrowed_transactions,
            currently_recycled = counts.recycled_nonces,
            "JOB_LIFECYCLE - Check for remaining work completed"
        );

        Ok(EoaExecutorWorkerResult {
            recovered_transactions: recovered,
            confirmed_transactions: confirmations_report.moved_to_success as u32,
            failed_transactions: confirmations_report.moved_to_failed as u32,
            sent_transactions: sent,
            replaced_transactions: confirmations_report.moved_to_pending as u32,
            submitted_transactions: counts.submitted_transactions as u32,
            pending_transactions: counts.pending_transactions as u32,
            borrowed_transactions: counts.borrowed_transactions as u32,
            recycled_nonces: counts.recycled_nonces as u32,
        })
    }

    // ========== STALE TRANSACTION CULLING ==========
    #[tracing::instrument(skip_all)]
    async fn cull_stale_pending_transactions(&self) -> Result<(), EoaExecutorWorkerError> {
        let now_ms = current_timestamp_ms();
        let cutoff = now_ms.saturating_sub(MAX_PENDING_TRANSACTION_AGE_MS);

        let stale = self
            .store
            .peek_pending_transactions_older_than(cutoff, MAX_STALE_PENDING_PER_CYCLE)
            .await
            .map_err(EoaExecutorWorkerError::from)?;

        if stale.is_empty() {
            return Ok(());
        }

        tracing::warn!(
            eoa = ?self.eoa,
            chain_id = self.chain_id,
            count = stale.len(),
            cutoff_unix_ms = cutoff,
            max_age_ms = MAX_PENDING_TRANSACTION_AGE_MS,
            "Culling stale pending transactions older than max age"
        );

        let failures: Vec<(&crate::eoa::store::PendingTransaction, EoaExecutorWorkerError)> = stale
            .iter()
            .map(|p| {
                let age_ms = now_ms.saturating_sub(p.queued_at);
                (
                    p,
                    EoaExecutorWorkerError::InternalError {
                        message: format!(
                            "Transaction exceeded maximum pending age of {}ms (was pending for {}ms); failing to prevent zombie retries",
                            MAX_PENDING_TRANSACTION_AGE_MS, age_ms
                        ),
                    },
                )
            })
            .collect();

        let report = self
            .store
            .fail_pending_transactions_batch(failures, self.webhook_queue.clone())
            .await
            .map_err(EoaExecutorWorkerError::from)?;

        if report.retained > 0 {
            tracing::warn!(
                published = report.published,
                terminal_cleanup = report.terminal_cleanup,
                retained = report.retained,
                "Stale pending entries require reconciliation; continuing the worker cycle"
            );
        }

        Ok(())
    }

    // ========== CRASH RECOVERY ==========
    #[tracing::instrument(skip_all)]
    async fn recover_borrowed_state(&self) -> Result<u32, EoaExecutorWorkerError> {
        let borrowed_transactions = self.store.peek_borrowed_transactions().await?;
        if borrowed_transactions.is_empty() {
            return Ok(0);
        }
        let mut borrowed_transactions = self.store.hydrate_all(borrowed_transactions).await?;

        if borrowed_transactions.is_empty() {
            return Ok(0);
        }

        tracing::warn!(
            "Reconciling {} retained borrowed transactions after interruption or uncertain dispatch",
            borrowed_transactions.len()
        );

        // Sort borrowed transactions by nonce to ensure proper ordering
        borrowed_transactions.sort_by_key(|tx| tx.signed_transaction.nonce());

        // A crash can leave the Redis projection behind a durable final outcome.
        // Restore it to submitted and revalidate the final receipt; never rebroadcast.
        let mut submission_results = Vec::new();
        let mut to_broadcast = Vec::new();
        for borrowed in borrowed_transactions {
            let terminal_hash = if let Some(journal) = engine_core::recovery::global() {
                crate::finality::terminal_eoa_projection(
                    &journal,
                    &borrowed.user_request,
                    borrowed.signed_transaction.nonce(),
                )
                .await
                .map_err(crate::recovery::eoa_error)?
            } else {
                None
            };
            if let Some(hash) = terminal_hash {
                let mut transaction: crate::eoa::store::SubmittedTransaction = borrowed.into();
                transaction.data.transaction_hash = hash.to_string();
                submission_results.push(SubmissionResult {
                    transaction,
                    result: crate::eoa::store::SubmissionResultType::Reconcile,
                });
            } else {
                measure_eoa(
                    self.chain_id,
                    ExecutorOperation::DurableAuthorization,
                    crate::recovery::before_eoa(
                        &borrowed.user_request,
                        &borrowed.signed_transaction,
                    ),
                )
                .await?;
                to_broadcast.push(borrowed);
            }
        }
        // Broadcast tuning must not increase the existing borrowed-receipt
        // lookup fanout. Release the read permit before awaiting the raw send.
        let receipt_slots = tokio::sync::Semaphore::new(32);
        let receipt_slots = &receipt_slots;
        let recovery_results =
            futures::stream::iter(to_broadcast.into_iter().map(|borrowed| async move {
                let hash = *borrowed.signed_transaction.hash();
                // A matching inclusion permits receipt polling, not a terminal outcome.
                // Wrong-hash, absent or failed reads are unknown; retry the original wire.
                let receipt = {
                    let _permit = receipt_slots
                        .acquire()
                        .await
                        .expect("local receipt semaphore is never closed");
                    measure_eoa(self.chain_id, ExecutorOperation::RpcReceipt, async {
                        self.chain.provider().get_transaction_receipt(hash).await
                    })
                    .await
                };
                if let Ok(Some(receipt)) = receipt {
                    if receipt.transaction_hash == hash
                        && receipt.block_number.is_some()
                        && receipt.block_hash.is_some()
                    {
                        return SubmissionResult {
                            transaction: borrowed.into(),
                            result: crate::eoa::store::SubmissionResultType::Reconcile,
                        };
                    }
                }
                let send_result =
                    measure_eoa(self.chain_id, ExecutorOperation::RpcBroadcast, async {
                        self.chain
                            .provider()
                            .send_tx_envelope(borrowed.signed_transaction.clone().into())
                            .await
                    })
                    .await;
                SubmissionResult::from_send_result(
                    &borrowed,
                    send_result,
                    SendContext::Rebroadcast,
                    &self.chain,
                )
            }))
            .buffered(self.broadcast_concurrency)
            .collect::<Vec<_>>()
            .await;
        submission_results.extend(recovery_results);

        // Preserve the EIP-7702 send barrier if any recovered borrowed tx is type-4
        // (in case a crash occurred after moving to borrowed).
        let recovered_eip7702_nonce = submission_results
            .iter()
            .filter(|result| {
                matches!(
                    result.transaction.user_request.transaction_type_data,
                    Some(engine_core::transaction::TransactionTypeData::Eip7702(_))
                )
            })
            .map(|result| result.transaction.nonce)
            .max();

        // Process all results in one batch operation
        let report = self
            .store
            .process_borrowed_transactions(submission_results, self.webhook_queue.clone())
            .await?;

        if let Some(barrier_nonce) = recovered_eip7702_nonce {
            if report.moved_to_submitted > 0 || report.retained_uncertain > 0 {
                let mut health = self.get_eoa_health().await?;
                let updated = health
                    .eip7702_barrier_nonce
                    .map_or(barrier_nonce, |existing| existing.max(barrier_nonce));
                if health.eip7702_barrier_nonce != Some(updated) {
                    health.eip7702_barrier_nonce = Some(updated);
                    self.store.update_health_data(&health).await?;
                }
            }
        }

        tracing::info!(
            submitted = report.moved_to_submitted,
            uncertain = report.retained_uncertain,
            "Borrowed recovery cycle completed"
        );
        Ok(report.moved_to_submitted as u32)
    }

    // ========== HEALTH ACCESSOR ==========

    /// Get EOA health, initializing it if it doesn't exist
    /// This method ensures the health data is always available for the worker
    async fn get_eoa_health(&self) -> Result<EoaHealth, EoaExecutorWorkerError> {
        let store_health = self.store.get_eoa_health().await?;

        match store_health {
            Some(health) => Ok(health),
            None => {
                // Initialize with fresh data from chain
                let balance = self
                    .chain
                    .provider()
                    .get_balance(self.eoa)
                    .await
                    .map_err(|e| {
                        let engine_error = e.to_engine_error(&self.chain);
                        EoaExecutorWorkerError::RpcError {
                            message: format!(
                                "Failed to get balance during initialization: {engine_error}"
                            ),
                            inner_error: engine_error,
                        }
                    })?;

                let now = current_timestamp_ms();

                let health = EoaHealth {
                    balance,
                    balance_threshold: U256::ZERO,
                    balance_fetched_at: now,
                    last_confirmation_at: now,
                    last_nonce_movement_at: now,
                    nonce_resets: Vec::new(),
                    last_finality_poll_at: 0,
                    finality_scan_offset: 0,
                    eip7702_barrier_nonce: None,
                };

                // Save to store
                self.store.update_health_data(&health).await?;
                Ok(health)
            }
        }
    }

    #[tracing::instrument(skip_all, fields(eoa = ?self.eoa, chain_id = self.chain.chain_id()))]
    async fn update_balance_threshold(&self) -> Result<(), EoaExecutorWorkerError> {
        let mut health = self.get_eoa_health().await?;

        tracing::info!("Updating balance threshold");
        let balance_threshold = self
            .chain
            .provider()
            .get_balance(self.eoa)
            .await
            .map_err(|e| {
                let engine_error = e.to_engine_error(&self.chain);
                EoaExecutorWorkerError::RpcError {
                    message: format!("Failed to get balance: {engine_error}"),
                    inner_error: engine_error,
                }
            })?;

        health.balance_threshold = balance_threshold;
        self.store.update_health_data(&health).await?;
        Ok(())
    }

    async fn release_eoa_lock(self) -> Result<(), EoaExecutorWorkerError> {
        self.store.release_eoa_lock().await?;
        Ok(())
    }
}
