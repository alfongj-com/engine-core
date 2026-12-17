use alloy::consensus::Transaction;
use alloy::primitives::{Address, U256};
use alloy::providers::Provider;
use engine_core::{
    chain::{Chain, ChainService},
    credentials::{KmsClientCache, SigningCredential},
    error::AlloyRpcErrorToEngineError,
    signer::EoaSigner,
};
use futures::{StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use std::{sync::Arc, time::Duration};
use twmq::Queue;
use twmq::redis::aio::ConnectionManager;
use twmq::{
    DurableExecution,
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
mod dispatch;
pub mod error;
mod fee_reads;
mod send;
mod transaction;
pub(crate) use transaction::honors_fee_policy;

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
    fn cycle(&self) -> dispatch::Cycle {
        dispatch::Cycle {
            unsigned: self.pending_transactions > 0,
            submitted: self.submitted_transactions > 0,
            recovering: self.borrowed_transactions > 0 || self.recycled_nonces > 0,
            progressed: self.sent_transactions > 0 || self.recovered_transactions > 0,
        }
    }

    pub fn is_work_remaining(&self) -> bool {
        self.cycle().remaining()
    }

    fn into_job_result(
        self,
        delegation: Option<bool>,
        full: bool,
    ) -> JobResult<Self, EoaExecutorWorkerError> {
        let cycle = self.cycle();
        if !cycle.remaining() {
            return Ok(self);
        }
        let delay = cycle.delay(delegation, full);
        Err(EoaExecutorWorkerError::WorkRemaining { result: self })
            .map_err_nack(delay, RequeuePosition::Last)
    }
}

/// One queue turn for an address and chain.
///
/// Recover signed attempts and check receipts before assigning fresh nonces.
/// Recycled nonces take priority. Redis writes check the current lock owner
/// so a worker that lost its lease cannot commit over its successor.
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
    pub max_inflight: u64,
    pub broadcast_concurrency: usize,
    pub preparation_concurrency: usize,
    /// Retained for source compatibility. Gaps are never discarded by count.
    pub max_recycled_nonces: u64,

    // EOA metrics abstraction with encapsulated configuration
    pub eoa_metrics: EoaMetrics,

    // KMS client cache for AWS KMS credentials
    pub kms_client_cache: KmsClientCache,

    // Cached on-chain delegation probe (address, chain_id) -> has_code.
    // Already-delegated senders stay serialized (window = 1) so delegate
    // CREATE calls cannot collide with pipelined sender nonces.
    pub delegation_cache: moka::future::Cache<(Address, u64), bool>,

    // TTL for completed transactions
    pub completed_transaction_ttl_seconds: u64,
}

pub fn default_delegation_cache() -> moka::future::Cache<(Address, u64), bool> {
    moka::future::Cache::builder()
        .max_capacity(10_000)
        .time_to_live(Duration::from_secs(60 * 5))
        .time_to_idle(Duration::from_secs(60))
        .build()
}

async fn probe_sender_delegation<C: Chain>(
    cache: &moka::future::Cache<(Address, u64), bool>,
    chain: &C,
    sender: Address,
) -> Option<bool> {
    let chain_id = chain.chain_id();
    cache
        .try_get_with((sender, chain_id), async {
            chain
                .provider()
                .get_code_at(sender)
                .await
                .map(|code| !code.is_empty())
        })
        .await
        .inspect_err(|e| {
            tracing::warn!(
                error = ?e,
                eoa = ?sender,
                chain_id,
                "Unknown sender delegation, limiting the nonce window to one"
            );
        })
        .ok()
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

            // Validate the endpoint even for work restored without a fresh
            // HTTP admission. On uncertainty leave the wallet queue intact.
            self.chain_service
                .verify_chain_id(data.chain_id)
                .await
                .map_err(|e| EoaExecutorWorkerError::ChainServiceError {
                    chain_id: data.chain_id,
                    message: e.to_string(),
                })
                .map_err_nack(Some(Duration::from_secs(10)), RequeuePosition::Last)?;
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

            // Preserve single-inflight serialization for senders that already have
            // on-chain EIP-7702 delegation (or any bytecode), and fail closed to 1
            // if the code check fails transiently.
            let delegation =
                probe_sender_delegation(&self.delegation_cache, &chain, data.eoa_address).await;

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

                max_inflight: dispatch::window(self.max_inflight, chain_id, delegation),
                broadcast_concurrency: self.broadcast_concurrency,
                preparation_concurrency: self.preparation_concurrency,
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
            let (result, full) = workflow_result?;

            record_eoa_cycle(data.chain_id, &result);

            // Record EOA job processing metrics
            let job_end_time = current_timestamp_ms();
            let job_duration = calculate_duration_seconds(job_start_time, job_end_time);
            record_eoa_job_processing_time(data.chain_id, job_duration);

            tracing::debug!(
                eoa = ?data.eoa_address,
                chain_id = data.chain_id,
                worker_id = worker_id,
                job_duration_seconds = job_duration,
                work_remaining = result.is_work_remaining(),
                result = ?result,
                "EOA executor cycle completed"
            );

            result.into_job_result(delegation, full)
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

    fn interruptible(&self, error: &Self::ErrorData, delay: Duration) -> bool {
        matches!(error, EoaExecutorWorkerError::WorkRemaining { result }
            if result.cycle().interruptible(delay))
    }

    fn drain_zset(&self, data: &Self::JobData) -> Option<String> {
        Some(
            crate::eoa::store::EoaExecutorStoreKeys::new(
                data.eoa_address,
                data.chain_id,
                self.namespace.clone(),
            )
            .pending_transactions_zset_name(),
        )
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
    pub preparation_concurrency: usize,
    /// Retained for source compatibility. Gaps are never discarded by count.
    pub max_recycled_nonces: u64,

    pub webhook_queue: Arc<Queue<WebhookJobHandler>>,
    pub signer: Arc<EoaSigner>,
    pub kms_client_cache: KmsClientCache,
}

impl<C: Chain> EoaExecutorWorker<C> {
    /// Execute the main EOA worker workflow
    async fn execute_main_workflow(
        &self,
    ) -> JobResult<(EoaExecutorWorkerResult, bool), EoaExecutorWorkerError> {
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

        // 2. CONFIRM FLOW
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

        // 3. SEND FLOW
        let (sent, full) = measure_eoa(
            self.chain_id,
            ExecutorOperation::Send,
            self.send_with_window(),
        )
        .await
        .inspect_err(|e| {
            tracing::error!(error = ?e, "Error in send_flow");
        })
        .map_err(|e| e.handle())?;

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

        Ok((
            EoaExecutorWorkerResult {
                recovered_transactions: recovered,
                confirmed_transactions: confirmations_report.moved_to_success as u32,
                failed_transactions: confirmations_report.moved_to_failed as u32,
                sent_transactions: sent,
                replaced_transactions: confirmations_report.moved_to_pending as u32,
                submitted_transactions: counts.submitted_transactions as u32,
                pending_transactions: counts.pending_transactions as u32,
                borrowed_transactions: counts.borrowed_transactions as u32,
                recycled_nonces: counts.recycled_nonces as u32,
            },
            full,
        ))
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

        // Redis can lag a durable final outcome. Validate every admission
        // before starting receipt reads. Bounded concurrent lookups share
        // healthy journal observations and preserve input nonce order.
        let owner = engine_core::recovery::global();
        let journal = owner.as_ref();
        let checked = futures::stream::iter(borrowed_transactions)
            .map(|borrowed| async move {
                let proof = match journal {
                    Some(journal) => crate::finality::terminal_eoa_projection(
                        journal,
                        &borrowed.user_request,
                        borrowed.signed_transaction.nonce(),
                    )
                    .await
                    .map_err(crate::recovery::eoa_error)?,
                    None => None,
                };
                Ok::<_, EoaExecutorWorkerError>((borrowed, proof))
            })
            .buffered(32)
            .try_collect::<Vec<_>>()
            .await?;

        let mut submission_results = Vec::with_capacity(checked.len());
        let mut retained = Vec::new();
        for (borrowed, proof) in checked {
            if let Some(hash) = proof {
                // Restore the recorded winner without another send or event.
                let mut transaction: crate::eoa::store::SubmittedTransaction = borrowed.into();
                transaction.data.transaction_hash = hash.to_string();
                submission_results.push(SubmissionResult {
                    transaction,
                    result: crate::eoa::store::SubmissionResultType::Reconcile,
                });
            } else {
                retained.push(borrowed);
            }
        }
        submission_results.extend(
            self.dispatch_reserved_transactions(&retained, SendContext::Rebroadcast)
                .await?,
        );

        // Persist the EIP-7702 send barrier BEFORE moving the durable borrowed
        // reservation into submitted state so a crash right after promotion cannot
        // lose the barrier. If recovery deterministically rejects/returns the tx
        // to pending, clear the barrier immediately afterward.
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

        let mut previous_barrier = None;
        let mut updated_barrier = None;
        if let Some(barrier_nonce) = recovered_eip7702_nonce {
            let mut health = self.get_eoa_health().await?;
            previous_barrier = health.eip7702_barrier_nonce;
            let updated =
                previous_barrier.map_or(barrier_nonce, |existing| existing.max(barrier_nonce));
            if previous_barrier != Some(updated) {
                health.eip7702_barrier_nonce = Some(updated);
                self.store.update_health_data(&health).await?;
                updated_barrier = Some(updated);
            }
        }

        // Process all results in one batch operation
        let report = self
            .store
            .process_borrowed_transactions(submission_results, self.webhook_queue.clone())
            .await?;

        if let Some(barrier_nonce) = updated_barrier
            && report.moved_to_submitted == 0
            && report.retained_uncertain == 0
            && !self.has_inflight_eip7702_transaction(barrier_nonce).await?
        {
            let mut health = self.get_eoa_health().await?;
            if health.eip7702_barrier_nonce == Some(barrier_nonce) {
                health.eip7702_barrier_nonce = previous_barrier;
                self.store.update_health_data(&health).await?;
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
                    fast_finality_poll: false,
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

#[cfg(test)]
mod delegation_probe_tests {
    use super::*;
    use alloy::providers::ProviderBuilder;
    use engine_core::chain::ConfiguredChain;
    use serde_json::{Value, json};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    async fn mock_code_chain(
        responses: Vec<Option<String>>,
    ) -> (
        ConfiguredChain,
        Arc<AtomicUsize>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        let responses = Arc::new(responses);
        let server = tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let observed = observed.clone();
                let responses = responses.clone();
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let (start, len) = loop {
                        let mut tmp = [0u8; 4096];
                        let n = stream.read(&mut tmp).await.unwrap();
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&tmp[..n]);
                        if let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            let len = String::from_utf8_lossy(&buf[..end])
                                .lines()
                                .find_map(|line| {
                                    let (k, v) = line.split_once(':')?;
                                    k.eq_ignore_ascii_case("content-length")
                                        .then(|| v.trim().parse::<usize>().unwrap())
                                })
                                .unwrap();
                            break (end + 4, len);
                        }
                    };
                    while buf.len() < start + len {
                        let mut tmp = [0u8; 4096];
                        let n = stream.read(&mut tmp).await.unwrap();
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&tmp[..n]);
                    }
                    let req: Value = serde_json::from_slice(&buf[start..start + len]).unwrap();
                    assert_eq!(req["method"], "eth_getCode");
                    let idx = observed.fetch_add(1, Ordering::SeqCst);
                    let reply = match responses.get(idx).and_then(|r| r.as_ref()) {
                        Some(code) => json!({"jsonrpc":"2.0","id":req["id"],"result":code}),
                        None => json!({
                            "jsonrpc":"2.0",
                            "id":req["id"],
                            "error":{"code":-32000,"message":"temporary rpc failure"}
                        }),
                    }
                    .to_string();
                    let bytes = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                        reply.len()
                    );
                    let _ = stream.write_all(bytes.as_bytes()).await;
                });
            }
        });
        let mut chain = ConfiguredChain::local_anvil().unwrap();
        chain.provider = ProviderBuilder::new()
            .disable_recommended_fillers()
            .connect_http(url.parse().unwrap());
        (chain, calls, server)
    }

    #[tokio::test]
    async fn probe_sender_delegation_caps_delegated_and_unknown_senders_while_caching_healthy_reads()
     {
        let cache = default_delegation_cache();

        // 1. Non-delegated EOA (`0x`) gets full window and is cached.
        let (chain, calls, server) = mock_code_chain(vec![Some("0x".into())]).await;
        let plain_eoa = Address::repeat_byte(0x11);
        let first = probe_sender_delegation(&cache, &chain, plain_eoa).await;
        let second = probe_sender_delegation(&cache, &chain, plain_eoa).await;
        assert_eq!(first, Some(false));
        assert_eq!(second, Some(false));
        assert_eq!(dispatch::window(50, chain.chain_id(), first), 50);
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "healthy result must be cached"
        );
        server.abort();

        // 2. Already-delegated EOA (`0xef0100 || target`) stays serialized at window = 1.
        let delegated_code = format!("0xef0100{}", hex::encode(Address::repeat_byte(0x99)));
        let (chain, calls, server) = mock_code_chain(vec![Some(delegated_code)]).await;
        let delegated_eoa = Address::repeat_byte(0x22);
        let probe = probe_sender_delegation(&cache, &chain, delegated_eoa).await;
        assert_eq!(probe, Some(true));
        assert_eq!(dispatch::window(50, chain.chain_id(), probe), 1);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        server.abort();

        // 3. Transient RPC failure returns None (window = 1) and is NOT cached.
        let (chain, calls, server) = mock_code_chain(vec![None, Some("0x".into())]).await;
        let flaky_eoa = Address::repeat_byte(0x33);
        let unknown = probe_sender_delegation(&cache, &chain, flaky_eoa).await;
        assert_eq!(unknown, None);
        assert_eq!(dispatch::window(50, chain.chain_id(), unknown), 1);
        let recovered = probe_sender_delegation(&cache, &chain, flaky_eoa).await;
        assert_eq!(recovered, Some(false));
        assert_eq!(dispatch::window(50, chain.chain_id(), recovered), 50);
        assert_eq!(calls.load(Ordering::SeqCst), 2, "errors must not be cached");
        server.abort();
    }
}
