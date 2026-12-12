use crate::metrics::{
    ExecutorFamily, ExecutorOperation, MetricChain, OperationOutcome, OperationTimer, measure_eoa,
};
use std::sync::Arc;

use alloy::{
    consensus::{Signed, TypedTransaction},
    primitives::Address,
};
use twmq::redis::{AsyncCommands, Pipeline, aio::MultiplexedConnection};

use crate::{
    eoa::{
        EoaExecutorStore,
        events::EoaExecutorEvent,
        store::{
            BorrowedTransactionData, ConfirmedTransaction, EoaExecutorStoreKeys, EoaHealth,
            PendingTransaction, SubmittedTransactionDehydrated, TransactionAttempt,
            TransactionStoreError,
            borrowed::{BorrowedProcessingReport, ProcessBorrowedTransactions, SubmissionResult},
            pending::{
                MovePendingToBorrowedWithIncrementedNonces, MovePendingToBorrowedWithRecycledNonces,
            },
            submitted::{
                CleanAndGetRecycledNonces, CleanSubmittedTransactions, CleanupReport,
                SubmittedNoopTransaction,
            },
        },
        worker::error::EoaExecutorWorkerError,
    },
    webhook::{WebhookJobHandler, queue_webhook_envelopes},
};

const MAX_RETRIES: u32 = 10;
const RETRY_BASE_DELAY_MS: u64 = 10;

pub trait SafeRedisTransaction: Send + Sync {
    type ValidationData;
    type OperationResult;

    fn name(&self) -> &str;
    fn operation(
        &self,
        pipeline: &mut Pipeline,
        validation_data: Self::ValidationData,
    ) -> Self::OperationResult;
    fn validation(
        &self,
        conn: &mut MultiplexedConnection,
        store: &EoaExecutorStore,
    ) -> impl Future<Output = Result<Self::ValidationData, TransactionStoreError>> + Send;
    fn watch_keys(&self) -> Vec<String>;
}

/// An EOA store with an owner token and an exclusive transaction connection.
///
/// Obtain it through `EoaExecutorStore::acquire_eoa_lock_aggressively`. State
/// transitions validate the owner before committing; reads remain available
/// through the underlying store. Losing ownership rejects subsequent writes.
pub struct AtomicEoaExecutorStore {
    pub store: EoaExecutorStore,
    pub worker_id: String,
    pub eoa_metrics: crate::metrics::EoaMetrics,
    // WATCH state belongs to a physical connection. Never share it with queue workers
    // or use a reconnecting manager within a transaction.
    pub(super) transaction_connection: tokio::sync::Mutex<MultiplexedConnection>,
}

/// Published failures, removed terminal scheduling and retained entries.
/// A healthy refusal of one intent must not block another intent's cleanup.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct PendingFailureReport {
    pub published: usize,
    /// Removed only stale pending membership for an exact already-terminal ID.
    pub terminal_cleanup: usize,
    pub retained: usize,
}

impl std::ops::Deref for AtomicEoaExecutorStore {
    type Target = EoaExecutorStore;

    fn deref(&self) -> &Self::Target {
        &self.store
    }
}

impl AtomicEoaExecutorStore {
    /// Get the EOA address this store is scoped to
    pub fn eoa(&self) -> Address {
        self.store.eoa
    }

    /// Get the chain ID this store is scoped to
    pub fn chain_id(&self) -> u64 {
        self.store.chain_id
    }

    /// Get the worker ID this store is scoped to
    pub fn worker_id(&self) -> &str {
        &self.worker_id
    }

    /// Read the current owner without mutating the projection or WATCH state.
    /// This is a boundary check, not a lease: an already-started network call
    /// can finish after another worker takes ownership.
    pub(crate) async fn ensure_eoa_lock_owned(&self) -> Result<(), TransactionStoreError> {
        let owner: Option<String> = measure_eoa(
            self.chain_id,
            ExecutorOperation::RedisOwnerRead,
            self.redis.clone().get(self.eoa_lock_key_name()),
        )
        .await?;
        if owner.as_deref() != Some(self.worker_id()) {
            return Err(self.eoa_lock_lost_error());
        }
        Ok(())
    }

    /// Release EOA lock following the spec's finally pattern
    pub async fn release_eoa_lock(self) -> Result<EoaExecutorStore, TransactionStoreError> {
        // Use existing utility method that handles all the atomic lock checking
        match self
            .with_lock_check(|pipeline| {
                let lock_key = self.eoa_lock_key_name();
                pipeline.del(&lock_key);
            })
            .await
        {
            Ok(()) => {
                tracing::debug!(
                    eoa = ?self.eoa(),
                    chain_id = self.chain_id(),
                    worker_id = self.worker_id(),
                    "Successfully released EOA lock"
                );
                Ok(self.store)
            }
            Err(TransactionStoreError::LockLost { .. }) => {
                // Lock was already taken over, which is fine for release
                tracing::debug!(
                    eoa = ?self.eoa(),
                    chain_id = self.chain_id(),
                    worker_id = self.worker_id(),
                    "Lock already released or taken over by another worker"
                );
                Ok(self.store)
            }
            Err(e) => {
                // Other errors shouldn't fail the worker, just log
                tracing::warn!(
                    eoa = ?self.eoa(),
                    chain_id = self.chain_id(),
                    worker_id = self.worker_id(),
                    error = ?e,
                    "Failed to release EOA lock"
                );
                Ok(self.store)
            }
        }
    }

    /// Atomically move multiple pending transactions to borrowed state using incremented nonces
    ///
    /// The transactions must have sequential nonces starting from the current optimistic count.
    /// This operation validates nonce ordering and atomically moves all transactions.
    #[tracing::instrument(skip_all, fields(transactions_length = transactions.len()))]
    pub async fn atomic_move_pending_to_borrowed_with_incremented_nonces(
        &self,
        transactions: &[BorrowedTransactionData],
    ) -> Result<usize, TransactionStoreError> {
        let (moved_count, new_optimistic_tx_count) = self
            .execute_with_watch_and_retry(&MovePendingToBorrowedWithIncrementedNonces {
                transactions,
                keys: &self.keys,
                eoa: self.eoa,
                chain_id: self.chain_id,
            })
            .await?;

        if let Some(new_optimistic_tx_count) = new_optimistic_tx_count {
            tracing::info!(
                new_optimistic_tx_count = new_optimistic_tx_count,
                "Updated optimistic transaction count to {new_optimistic_tx_count}"
            );
        }

        Ok(moved_count)
    }

    /// Atomically move multiple pending transactions to borrowed state using recycled nonces
    ///
    /// All nonces must exist in the recycled nonces set. This operation validates nonce
    /// availability and atomically moves all transactions.
    pub async fn atomic_move_pending_to_borrowed_with_recycled_nonces(
        &self,
        transactions: &[BorrowedTransactionData],
    ) -> Result<usize, TransactionStoreError> {
        self.execute_with_watch_and_retry(&MovePendingToBorrowedWithRecycledNonces {
            transactions,
            keys: &self.keys,
        })
        .await
    }

    /// Build Redis writes and commit them only while this worker owns the EOA.
    /// The closure may run again after a conflict, so it should only build commands.
    pub async fn with_lock_check<F, T, R>(&self, operation: F) -> Result<T, TransactionStoreError>
    where
        F: Fn(&mut Pipeline) -> R,
        T: From<R>,
    {
        let lock_key = self.eoa_lock_key_name();
        let wait = OperationTimer::start(
            ExecutorFamily::Eoa,
            MetricChain::Evm(self.chain_id),
            ExecutorOperation::RedisConnectionWait,
        );
        let mut connection_guard = self.transaction_connection.lock().await;
        wait.finish(OperationOutcome::Success);
        let conn = &mut *connection_guard;
        let mut retry_count = 0;

        loop {
            if retry_count >= MAX_RETRIES {
                return Err(TransactionStoreError::InternalError {
                    message: format!(
                        "Exceeded max retries ({}) for lock check on {}:{}",
                        MAX_RETRIES,
                        self.eoa(),
                        self.chain_id()
                    ),
                });
            }

            // Exponential backoff after first retry
            if retry_count > 0 {
                let delay_ms = RETRY_BASE_DELAY_MS * (1 << (retry_count - 1).min(6));
                let backoff = OperationTimer::start(
                    ExecutorFamily::Eoa,
                    MetricChain::Evm(self.chain_id),
                    ExecutorOperation::RedisBackoff,
                );
                tokio::time::sleep(tokio::time::Duration::from_millis(delay_ms)).await;
                backoff.finish(OperationOutcome::Success);
                tracing::debug!(
                    retry_count = retry_count,
                    delay_ms = delay_ms,
                    eoa = ?self.eoa(),
                    chain_id = self.chain_id(),
                    "Retrying lock check operation"
                );
            }

            // WATCH the EOA lock
            let _: () = measure_eoa(
                self.chain_id,
                ExecutorOperation::RedisWatch,
                twmq::redis::cmd("WATCH").arg(&lock_key).query_async(conn),
            )
            .await?;

            // Check if we still own the lock
            let current_owner: Option<String> = measure_eoa(
                self.chain_id,
                ExecutorOperation::RedisOwnerRead,
                conn.get(&lock_key),
            )
            .await?;
            match current_owner {
                Some(owner) if owner == self.worker_id() => {
                    // We still own it, proceed
                }
                _ => {
                    // Lost ownership - immediately fail
                    let _: () = twmq::redis::cmd("UNWATCH").query_async(conn).await?;
                    return Err(self.eoa_lock_lost_error());
                }
            }

            // Build pipeline with operation
            let mut pipeline = twmq::redis::pipe();
            pipeline.atomic();
            let result = operation(&mut pipeline);

            // Execute with WATCH protection
            let timer = OperationTimer::start(
                ExecutorFamily::Eoa,
                MetricChain::Evm(self.chain_id),
                ExecutorOperation::RedisCommit,
            );
            let execution = pipeline
                .query_async::<Option<Vec<twmq::redis::Value>>>(conn)
                .await;
            timer.finish(match &execution {
                Ok(Some(_)) => OperationOutcome::Success,
                Ok(None) => OperationOutcome::Conflict,
                Err(_) => OperationOutcome::Error,
            });
            match execution {
                Ok(Some(_)) => return Ok(T::from(result)),
                Ok(None) => {
                    // WATCH failed, check if it was our lock or someone else's
                    let still_own_lock: Option<String> = measure_eoa(
                        self.chain_id,
                        ExecutorOperation::RedisOwnerRead,
                        conn.get(&lock_key),
                    )
                    .await?;
                    if still_own_lock.as_deref() != Some(self.worker_id()) {
                        return Err(self.eoa_lock_lost_error());
                    }
                    // Our lock is fine, someone else's WATCH failed - retry
                    retry_count += 1;
                    continue;
                }
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Watch the owner and operation-specific state on one exclusive connection,
    /// validate, then commit. A nil EXEC retries validation; a Redis error exits
    /// without replaying a transaction whose outcome may be uncertain.
    async fn execute_with_watch_and_retry<T: SafeRedisTransaction>(
        &self,
        safe_tx: &T,
    ) -> Result<T::OperationResult, TransactionStoreError> {
        let lock_key = self.eoa_lock_key_name();
        let wait = OperationTimer::start(
            ExecutorFamily::Eoa,
            MetricChain::Evm(self.chain_id),
            ExecutorOperation::RedisConnectionWait,
        );
        let mut connection_guard = self.transaction_connection.lock().await;
        wait.finish(OperationOutcome::Success);
        let conn = &mut *connection_guard;
        let mut retry_count = 0;

        loop {
            if retry_count >= MAX_RETRIES {
                return Err(TransactionStoreError::InternalError {
                    message: format!(
                        "Exceeded max retries ({}) for {} on {}:{}",
                        MAX_RETRIES,
                        safe_tx.name(),
                        self.eoa,
                        self.chain_id
                    ),
                });
            }

            // Exponential backoff after first retry
            if retry_count > 0 {
                let delay_ms = RETRY_BASE_DELAY_MS * (1 << (retry_count - 1).min(6));
                let backoff = OperationTimer::start(
                    ExecutorFamily::Eoa,
                    MetricChain::Evm(self.chain_id),
                    ExecutorOperation::RedisBackoff,
                );
                tokio::time::sleep(tokio::time::Duration::from_millis(delay_ms)).await;
                backoff.finish(OperationOutcome::Success);
                tracing::debug!(
                    retry_count = retry_count,
                    delay_ms = delay_ms,
                    eoa = ?self.eoa,
                    chain_id = self.chain_id,
                    operation = safe_tx.name(),
                    "Retrying atomic operation"
                );
            }

            // WATCH all specified keys including lock
            let mut watch_cmd = twmq::redis::cmd("WATCH");
            watch_cmd.arg(&lock_key);
            for key in safe_tx.watch_keys() {
                watch_cmd.arg(key);
            }
            let _: () = measure_eoa(
                self.chain_id,
                ExecutorOperation::RedisWatch,
                watch_cmd.query_async(conn),
            )
            .await?;

            // Check lock ownership
            let current_owner: Option<String> = measure_eoa(
                self.chain_id,
                ExecutorOperation::RedisOwnerRead,
                conn.get(&lock_key),
            )
            .await?;
            if current_owner.as_deref() != Some(self.worker_id()) {
                let _: () = twmq::redis::cmd("UNWATCH").query_async(conn).await?;
                return Err(TransactionStoreError::LockLost {
                    eoa: self.eoa,
                    chain_id: self.chain_id,
                    worker_id: self.worker_id().to_string(),
                });
            }

            // Execute validation
            match measure_eoa(
                self.chain_id,
                ExecutorOperation::RedisValidation,
                safe_tx.validation(conn, &self.store),
            )
            .await
            {
                Ok(validation_data) => {
                    // Build and execute pipeline
                    let mut pipeline = twmq::redis::pipe();
                    pipeline.atomic();
                    let result = safe_tx.operation(&mut pipeline, validation_data);

                    let timer = OperationTimer::start(
                        ExecutorFamily::Eoa,
                        MetricChain::Evm(self.chain_id),
                        ExecutorOperation::RedisCommit,
                    );
                    let execution = pipeline
                        .query_async::<Option<Vec<twmq::redis::Value>>>(conn)
                        .await;
                    timer.finish(match &execution {
                        Ok(Some(_)) => OperationOutcome::Success,
                        Ok(None) => OperationOutcome::Conflict,
                        Err(_) => OperationOutcome::Error,
                    });
                    match execution {
                        Ok(Some(_)) => return Ok(result),
                        Ok(None) => {
                            // WATCH failed, check if it was our lock
                            let still_own_lock: Option<String> = measure_eoa(
                                self.chain_id,
                                ExecutorOperation::RedisOwnerRead,
                                conn.get(&lock_key),
                            )
                            .await?;
                            if still_own_lock.as_deref() != Some(self.worker_id()) {
                                return Err(TransactionStoreError::LockLost {
                                    eoa: self.eoa,
                                    chain_id: self.chain_id,
                                    worker_id: self.worker_id().to_string(),
                                });
                            }
                            // State changed, retry
                            retry_count += 1;
                            continue;
                        }
                        Err(error) => return Err(error.into()),
                    }
                }
                Err(e) => {
                    // Validation failed, unwatch and return error
                    let _: () = twmq::redis::cmd("UNWATCH").query_async(conn).await?;
                    return Err(e);
                }
            }
        }
    }

    /// Update EOA health data
    pub async fn update_health_data(
        &self,
        health: &EoaHealth,
    ) -> Result<(), TransactionStoreError> {
        let health_json = serde_json::to_string(health)?;
        self.with_lock_check(|pipeline| {
            let health_key = self.eoa_health_key_name();
            pipeline.set(&health_key, &health_json);
        })
        .await
    }

    /// Synchronize nonces with the chain
    ///
    /// Part of standard nonce management flow, called in the confirm stage when chain nonce advances, and we need to update our cached nonce
    #[tracing::instrument(skip_all, fields(current_chain_tx_count = current_chain_tx_count))]
    pub async fn update_cached_transaction_count(
        &self,
        current_chain_tx_count: u64,
    ) -> Result<(), TransactionStoreError> {
        let now = chrono::Utc::now().timestamp_millis().max(0) as u64;

        // First, read current health data
        let current_health = self.get_eoa_health().await?;
        let optimistic_nonce = match self.get_optimistic_transaction_count().await {
            Ok(nonce) => Some(nonce),
            Err(TransactionStoreError::NonceSyncRequired { .. }) => None,
            Err(e) => return Err(e),
        };

        // Prepare health update if health data exists
        let health_update = if let Some(mut health) = current_health {
            health.last_nonce_movement_at = now;
            health.last_confirmation_at = now;

            tracing::info!(
                current_chain_tx_count = current_chain_tx_count,
                "Updated health data with last nonce movement at {now}"
            );

            Some(serde_json::to_string(&health)?)
        } else {
            tracing::info!(
                current_chain_tx_count = current_chain_tx_count,
                "No health data found, initializing with fresh data"
            );
            None
        };

        self.with_lock_check(|pipeline| {
            let tx_count_key = self.last_transaction_count_key_name();

            // Update cached transaction count
            pipeline.set(&tx_count_key, current_chain_tx_count);

            if let Some(optimistic_nonce) = optimistic_nonce {
                if current_chain_tx_count > optimistic_nonce {
                    tracing::warn!(
                        current_chain_tx_count = current_chain_tx_count,
                        optimistic_nonce = optimistic_nonce,
                        "Optimistic nonce was behind fresh chain transaction count, updating to match"
                    );
                    pipeline.set(
                        self.optimistic_transaction_count_key_name(),
                        current_chain_tx_count,
                    );
                }
            } else {
                // Initialize optimistic nonce for new EOAs
                tracing::info!(
                    current_chain_tx_count = current_chain_tx_count,
                    "Initializing optimistic nonce for new EOA"
                );
                pipeline.set(
                    self.optimistic_transaction_count_key_name(),
                    current_chain_tx_count,
                );
            }

            // Update health data only if it exists
            if let Some(ref health_json) = health_update {
                let health_key = self.eoa_health_key_name();
                pipeline.set(&health_key, health_json);
                tracing::info!(
                    current_chain_tx_count = current_chain_tx_count,
                    "Updated health data with last nonce movement at {now}"
                );
            } else {
                tracing::info!(
                    current_chain_tx_count = current_chain_tx_count,
                    "No health data found, skipping health data update"
                );
            }
        })
        .await
    }

    /// Add a gas bump attempt (new hash) to submitted transactions
    pub async fn add_gas_bump_attempt(
        &self,
        submitted_transaction: &SubmittedTransactionDehydrated,
        signed_transaction: Signed<TypedTransaction>,
    ) -> Result<(), TransactionStoreError> {
        let new_hash = signed_transaction.hash().to_string();

        // Create new attempt
        let new_attempt = TransactionAttempt {
            transaction_id: submitted_transaction.transaction_id.clone(),
            details: signed_transaction,
            sent_at: chrono::Utc::now().timestamp_millis().max(0) as u64,
            attempt_number: 0, // Will be set correctly when reading all attempts
        };

        // Serialize the new attempt
        let attempt_json = serde_json::to_string(&new_attempt)?;

        // Get key names
        let attempts_list_key =
            self.transaction_attempts_list_name(&submitted_transaction.transaction_id);
        let submitted_key = self.submitted_transactions_zset_name();

        let hash_to_id_key = self.transaction_hash_to_id_key_name(&new_hash);

        let (submitted_transaction_string, nonce) =
            submitted_transaction.to_redis_string_with_nonce();

        // Now perform the atomic update
        self.with_lock_check(|pipeline| {
            // Add new hash:id to submitted (keeping old ones)
            pipeline.zadd(&submitted_key, &submitted_transaction_string, nonce);

            // Still maintain separate hash-to-ID mapping for backward compatibility
            pipeline.set(&hash_to_id_key, &submitted_transaction.transaction_id);

            // Simply push the new attempt to the attempts list
            pipeline.lpush(&attempts_list_key, &attempt_json);
        })
        .await
    }

    /// Reset nonces to specified value
    ///
    /// This is called when we have too many recycled nonces and detect something wrong
    /// We want to start fresh, with the chain nonce as the new optimistic nonce
    #[tracing::instrument(skip_all)]
    pub async fn reset_nonces(
        &self,
        current_chain_tx_count: u64,
    ) -> Result<(), TransactionStoreError> {
        let reset_tx = ResetNoncesTransaction {
            keys: &self.store.keys,
            current_chain_tx_count,
        };

        let reset_result = self.execute_with_watch_and_retry(&reset_tx).await;

        match &reset_result {
            Ok(()) => {
                tracing::info!(
                    current_chain_tx_count = current_chain_tx_count,
                    "Reset nonces successfully"
                );
            }
            Err(e) => {
                tracing::error!(
                    current_chain_tx_count = current_chain_tx_count,
                    error = ?e,
                    "Failed to reset nonces"
                );
            }
        }

        reset_result
    }

    /// Fail a transaction that's in the pending state (remove from pending and fail)
    /// This is used for deterministic failures during preparation that should not retry
    pub async fn fail_pending_transaction(
        &self,
        pending_transaction: &PendingTransaction,
        error: EoaExecutorWorkerError,
        webhook_queue: Arc<twmq::Queue<WebhookJobHandler>>,
    ) -> Result<PendingFailureReport, TransactionStoreError> {
        self.fail_pending_transactions_batch(vec![(pending_transaction, error)], webhook_queue)
            .await
    }

    /// Publish only entries with durable failure authority in one fenced Redis
    /// operation. Exact terminal entries get scheduler-only cleanup; nonterminal
    /// refusals/retryable entries stay untouched. Global journal, storage or owner
    /// failures still abort. The report counts only committed Redis effects.
    pub async fn fail_pending_transactions_batch(
        &self,
        mut failures: Vec<(&PendingTransaction, EoaExecutorWorkerError)>,
        webhook_queue: Arc<twmq::Queue<WebhookJobHandler>>,
    ) -> Result<PendingFailureReport, TransactionStoreError> {
        if failures.is_empty() {
            return Ok(PendingFailureReport::default());
        }

        let requested = failures.len();
        self.ensure_eoa_lock_owned().await?;
        let mut terminal_cleanup = Vec::new();
        if let Some(journal) = engine_core::recovery::global() {
            journal.ensure_healthy().await.map_err(|error| {
                TransactionStoreError::InternalError {
                    message: error.to_string(),
                }
            })?;
            let mut eligible = Vec::with_capacity(failures.len());
            for (pending, error) in failures {
                // A retained failure is an irreversible decision. Retryable or
                // post-dispatch errors cannot authorize it, including HTTP
                // throttling on binaries predating the classifier correction.
                let transient_http = matches!(
                    &error,
                    EoaExecutorWorkerError::RpcError {
                        inner_error: engine_core::error::EngineError::RpcError {
                            kind: engine_core::error::RpcErrorKind::TransportHttpError {
                                status: 408 | 429,
                                ..
                            },
                            ..
                        },
                        ..
                    }
                );
                if transient_http
                    || crate::eoa::worker::error::is_retryable_preparation_error(&error)
                {
                    continue;
                }
                // Missing/foreign IDs are per-intent refusals, not storage or
                // deployment failures. Admissions never disappear while this
                // journal owner is live; the mutation below rechecks identity
                // and authority under its own serialized FULL transaction.
                match journal.admission("eoa", &pending.transaction_id).await {
                    Ok(Some(_)) => {}
                    Ok(None) | Err(engine_core::recovery::RecoveryError::Conflict) => continue,
                    Err(error) => {
                        return Err(TransactionStoreError::InternalError {
                            message: error.to_string(),
                        });
                    }
                }
                self.ensure_eoa_lock_owned().await?;
                let payload = serde_json::to_value(&pending.user_request)?;
                let retained = match journal
                    .record_eoa_preparation_failure(
                        &pending.transaction_id,
                        &payload,
                        serde_json::to_value(&error)?,
                    )
                    .await
                {
                    Ok(Some(error)) => error,
                    Ok(None) => {
                        // This mutation already checked the exact original
                        // payload. Terminal authority is immutable; only its
                        // stale scheduler membership may be removed, with no
                        // replacement failure/status/TTL/webhook publication.
                        let record = journal
                            .admission("eoa", &pending.transaction_id)
                            .await
                            .map_err(|error| TransactionStoreError::InternalError {
                                message: error.to_string(),
                            })?;
                        if record.is_some_and(|record| {
                            record.state == engine_core::recovery::AdmissionState::Terminal
                                && record.payload == payload
                        }) {
                            terminal_cleanup.push(pending.transaction_id.as_str());
                        }
                        continue;
                    }
                    Err(engine_core::recovery::RecoveryError::Conflict) => continue,
                    Err(error) => {
                        return Err(TransactionStoreError::InternalError {
                            message: error.to_string(),
                        });
                    }
                };
                self.ensure_eoa_lock_owned().await?;
                // The first committed failure, not a later cleanup error, is
                // the notification/status authority after a process crash.
                eligible.push((pending, serde_json::from_value(retained)?));
            }
            failures = eligible;
            journal.ensure_healthy().await.map_err(|error| {
                TransactionStoreError::InternalError {
                    message: error.to_string(),
                }
            })?;
        }
        let report = PendingFailureReport {
            published: failures.len(),
            terminal_cleanup: terminal_cleanup.len(),
            retained: requested - failures.len() - terminal_cleanup.len(),
        };
        if report.published + report.terminal_cleanup == 0 {
            return Ok(report);
        }

        let mut pipeline = twmq::redis::pipe();
        pipeline.atomic();

        let pending_key = self.pending_transactions_zset_name();
        let now = chrono::Utc::now().timestamp_millis().max(0) as u64;

        // Remove all transaction IDs from pending state in a single ZREM operation
        let transaction_ids: Vec<&str> = failures
            .iter()
            .map(|(p, _)| p.transaction_id.as_str())
            .chain(terminal_cleanup)
            .collect();
        pipeline.zrem(&pending_key, &transaction_ids);

        // Update transaction data with failure for each transaction
        for (pending_transaction, error) in &failures {
            let tx_data_key = self.transaction_data_key_name(&pending_transaction.transaction_id);

            pipeline.hset(&tx_data_key, "completed_at", now);
            pipeline.hset(&tx_data_key, "failure_reason", error.to_string());
            pipeline.hset(&tx_data_key, "status", "failed");

            // Add TTL expiration
            let ttl_seconds = self.completed_transaction_ttl_seconds as i64;
            pipeline.expire(&tx_data_key, ttl_seconds);
            pipeline.expire(
                self.transaction_attempts_list_name(&pending_transaction.transaction_id),
                ttl_seconds,
            );
        }

        // Queue webhooks for all failures
        let mut tx_context = webhook_queue.transaction_context_from_pipeline(&mut pipeline);
        for (pending_transaction, error) in &failures {
            let event = EoaExecutorEvent {
                transaction_id: pending_transaction.transaction_id.clone(),
                address: pending_transaction.user_request.from,
            };

            let fail_envelope = event.transaction_failed_envelope(error.clone(), 1);

            if !pending_transaction.user_request.webhook_options.is_empty() {
                if let Err(e) = queue_webhook_envelopes(
                    fail_envelope,
                    pending_transaction.user_request.webhook_options.clone(),
                    &mut tx_context,
                    webhook_queue.clone(),
                ) {
                    tracing::error!(
                        transaction_id = %pending_transaction.transaction_id,
                        error = ?e,
                        "Failed to queue webhook for batch fail"
                    );
                }
            }
        }

        self.execute_with_watch_and_retry(&CommitPendingCleanup {
            keys: &self.keys,
            transaction_ids,
            pipeline,
        })
        .await?;

        tracing::info!(
            published = report.published,
            terminal_cleanup = report.terminal_cleanup,
            retained = report.retained,
            eoa = ?self.eoa(),
            chain_id = self.chain_id(),
            worker_id = %self.worker_id(),
            "JOB_LIFECYCLE - Committed pending failure and terminal scheduling cleanup"
        );

        Ok(report)
    }

    pub async fn clean_submitted_transactions(
        &self,
        confirmed_transactions: &[ConfirmedTransaction],
        transaction_counts: crate::TransactionCounts,
        webhook_queue: Arc<twmq::Queue<WebhookJobHandler>>,
    ) -> Result<CleanupReport, TransactionStoreError> {
        self.execute_with_watch_and_retry(&CleanSubmittedTransactions {
            confirmed_transactions,
            transaction_counts,
            keys: &self.keys,
            webhook_queue,
            eoa_metrics: &self.eoa_metrics,
            completed_transaction_ttl_seconds: self.store.completed_transaction_ttl_seconds,
        })
        .await
    }

    /// Process borrowed transactions with given submission results
    /// This method retains uncertain attempts or moves acknowledged/reconciled attempts to submitted
    /// based on the submission results, and queues appropriate webhook events
    pub async fn process_borrowed_transactions(
        &self,
        results: Vec<SubmissionResult>,
        webhook_queue: Arc<twmq::Queue<WebhookJobHandler>>,
    ) -> Result<BorrowedProcessingReport, TransactionStoreError> {
        self.execute_with_watch_and_retry(&ProcessBorrowedTransactions {
            results,
            keys: &self.keys,
            webhook_queue,
            eoa_metrics: &self.eoa_metrics,
        })
        .await
    }

    pub async fn clean_and_get_recycled_nonces(&self) -> Result<Vec<u64>, TransactionStoreError> {
        self.execute_with_watch_and_retry(&CleanAndGetRecycledNonces { keys: &self.keys })
            .await
    }

    pub async fn process_noop_transactions(
        &self,
        noop_transactions: &[SubmittedNoopTransaction],
    ) -> Result<(), TransactionStoreError> {
        if noop_transactions.is_empty() {
            return Ok(());
        }

        self.with_lock_check(|pipeline| {
            let recycled_key = self.recycled_nonces_zset_name();
            let submitted_key = self.submitted_transactions_zset_name();

            pipeline.zrem(
                &recycled_key,
                noop_transactions
                    .iter()
                    .map(|tx| tx.nonce)
                    .collect::<Vec<_>>(),
            );

            pipeline.zadd_multiple(
                submitted_key,
                &noop_transactions
                    .iter()
                    .map(|tx| {
                        let (tx_string, nonce) = tx.to_redis_string_with_nonce();
                        (nonce, tx_string)
                    })
                    .collect::<Vec<_>>(),
            );
        })
        .await
    }
}

/// SafeRedisTransaction implementation for resetting nonces
pub struct ResetNoncesTransaction<'a> {
    pub keys: &'a EoaExecutorStoreKeys,
    pub current_chain_tx_count: u64,
}

impl SafeRedisTransaction for ResetNoncesTransaction<'_> {
    type ValidationData = Option<String>;
    type OperationResult = ();

    fn name(&self) -> &str {
        "reset nonces"
    }

    fn watch_keys(&self) -> Vec<String> {
        vec![
            self.keys.optimistic_transaction_count_key_name(),
            self.keys.last_transaction_count_key_name(),
            self.keys.recycled_nonces_zset_name(),
            self.keys.manual_reset_key_name(),
            self.keys.submitted_transactions_zset_name(),
            self.keys.borrowed_transactions_hashmap_name(),
        ]
    }

    async fn validation(
        &self,
        conn: &mut MultiplexedConnection,
        store: &EoaExecutorStore,
    ) -> Result<Self::ValidationData, TransactionStoreError> {
        let (submitted, borrowed): (u64, u64) = twmq::redis::pipe()
            .zcard(self.keys.submitted_transactions_zset_name())
            .hlen(self.keys.borrowed_transactions_hashmap_name())
            .query_async(conn)
            .await?;
        if submitted != 0 || borrowed != 0 {
            return Err(TransactionStoreError::UnresolvedNonceReservations);
        }
        let now = chrono::Utc::now().timestamp_millis().max(0) as u64;

        // Get current health data to prepare update
        let current_health = store.get_eoa_health().await?;
        let health_update = if let Some(mut health) = current_health {
            health.nonce_resets.push(now);
            // Keep only the last 5 nonce reset timestamps
            if health.nonce_resets.len() > 5 {
                health.nonce_resets.drain(0..health.nonce_resets.len() - 5);
            }
            // Update nonce movement timestamp since we're resetting to a new chain nonce
            health.last_nonce_movement_at = now;
            health.last_confirmation_at = now;
            Some(serde_json::to_string(&health)?)
        } else {
            None
        };

        Ok(health_update)
    }

    fn operation(
        &self,
        pipeline: &mut twmq::redis::Pipeline,
        health_update: Self::ValidationData,
    ) -> Self::OperationResult {
        let optimistic_key = self.keys.optimistic_transaction_count_key_name();
        let cached_nonce_key = self.keys.last_transaction_count_key_name();
        let recycled_key = self.keys.recycled_nonces_zset_name();
        let manual_reset_key = self.keys.manual_reset_key_name();

        // Update health data only if it exists
        if let Some(ref health_json) = health_update {
            let health_key = self.keys.eoa_health_key_name();
            pipeline.set(&health_key, health_json);
        }

        // Reset the optimistic nonce
        pipeline.set(&optimistic_key, self.current_chain_tx_count);

        // Reset the cached nonce
        pipeline.set(&cached_nonce_key, self.current_chain_tx_count);

        // Reset the recycled nonces
        pipeline.del(recycled_key);

        // Delete the manual reset key
        pipeline.del(&manual_reset_key);
    }
}

/// Failing a pending request must not overwrite a reservation created while RPC
/// preparation was in flight. Membership and the owner token are checked together.
struct CommitPendingCleanup<'a> {
    keys: &'a EoaExecutorStoreKeys,
    transaction_ids: Vec<&'a str>,
    pipeline: Pipeline,
}

impl SafeRedisTransaction for CommitPendingCleanup<'_> {
    type ValidationData = ();
    type OperationResult = ();

    fn name(&self) -> &str {
        "publish pending failures and remove terminal scheduling"
    }

    fn watch_keys(&self) -> Vec<String> {
        vec![self.keys.pending_transactions_zset_name()]
    }

    async fn validation(
        &self,
        conn: &mut MultiplexedConnection,
        _store: &EoaExecutorStore,
    ) -> Result<(), TransactionStoreError> {
        let mut pipeline = twmq::redis::pipe();
        for id in &self.transaction_ids {
            pipeline.zscore(self.keys.pending_transactions_zset_name(), id);
        }
        let scores: Vec<Option<u64>> = pipeline.query_async(conn).await?;
        for (id, score) in self.transaction_ids.iter().zip(scores) {
            if score.is_none() {
                return Err(TransactionStoreError::TransactionNotInPendingQueue {
                    transaction_id: (*id).to_owned(),
                });
            }
        }
        Ok(())
    }

    fn operation(&self, pipeline: &mut Pipeline, (): ()) {
        for command in self.pipeline.cmd_iter() {
            pipeline.add_command(command.clone());
        }
    }
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
