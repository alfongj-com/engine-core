use alloy::{consensus::Transaction, providers::Provider};
use engine_core::{
    chain::Chain, error::AlloyRpcErrorToEngineError, transaction::TransactionTypeData,
};
use futures::StreamExt;

use crate::{
    eoa::{
        EoaExecutorStore,
        store::{BorrowedTransaction, NO_OP_TRANSACTION_ID, PendingTransaction, SubmissionResult},
        worker::{
            EoaExecutorWorker,
            error::{
                EoaExecutorWorkerError, SendContext, is_retryable_preparation_error,
                should_update_balance_threshold,
            },
        },
    },
    metrics::{ExecutorOperation, calculate_duration_seconds, current_timestamp_ms, measure_eoa},
};

fn is_eip7702_request(tx: &crate::eoa::EoaTransactionRequest) -> bool {
    matches!(
        tx.transaction_type_data,
        Some(TransactionTypeData::Eip7702(_))
    )
}

// Bound a worker cycle independently from the larger mempool window. A slow
// durable store must not defer receipt polling behind thousands of signatures.
const MAX_NEW_TRANSACTIONS_PER_CYCLE: u64 = 256;
const PREPARATION_CONCURRENCY: usize = 32;
// NOOP combines preparation and dispatch; never exceed its prior ceiling.
const NOOP_CONCURRENCY: usize = 32;

const HEALTH_CHECK_INTERVAL_MS: u64 = 60 * 5 * 1000; // 5 minutes in milliseconds

/// Authorize in input order while bounded, ordered RPC futures are driven.
/// Only authorization errors stop the producer. RPC outcomes remain ordinary
/// values, including uncertain sends. A known authorization error suppresses
/// buffered work before its first dispatch poll. Already-started calls drain
/// before the error returns; callers then retain the entire borrowed batch.
async fn authorize_then_dispatch<A, AF, D, DF, T, E>(
    count: usize,
    concurrency: usize,
    authorize: A,
    dispatch: D,
) -> Result<Vec<T>, E>
where
    A: Fn(usize) -> AF,
    AF: Future<Output = Result<(), E>>,
    D: Fn(usize) -> DF,
    DF: Future<Output = T>,
{
    assert!(concurrency > 0, "broadcast concurrency must be positive");
    let authorization_failed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let producer = futures::stream::unfold(
        (0usize, false, authorize, authorization_failed.clone()),
        |(index, stopped, authorize, authorization_failed)| async move {
            if stopped || index == count {
                return None;
            }
            let authorization = authorize(index).await;
            let stopped = authorization.is_err();
            if stopped {
                authorization_failed.store(true, std::sync::atomic::Ordering::Release);
            }
            Some((
                (index, authorization),
                (index + 1, stopped, authorize, authorization_failed),
            ))
        },
    );
    let outcomes = producer
        .map(|(index, authorization)| {
            let authorization_failed = authorization_failed.clone();
            let dispatch = &dispatch;
            async move {
                authorization?;
                // Buffered refills before polling sends. A later immediately
                // ready authorization may already have failed: do not start a
                // known-revoked prefix merely because it entered the buffer.
                // Check only once, before constructing/polling network work.
                if authorization_failed.load(std::sync::atomic::Ordering::Acquire) {
                    return Ok(None);
                }
                Ok(Some(dispatch(index).await))
            }
        })
        .buffered(concurrency)
        .collect::<Vec<Result<Option<T>, E>>>()
        .await;
    // This synchronous collect cannot cancel a pending journal commit or send.
    // Suppression is possible only alongside the included authorization error;
    // it never becomes a terminal transaction outcome or partial success.
    let completed = outcomes.into_iter().collect::<Result<Vec<_>, E>>()?;
    Ok(completed.into_iter().flatten().collect())
}

impl<C: Chain> EoaExecutorWorker<C> {
    /// Fence durable authorization on both sides of its awaited work.
    /// Ownership can still change after the final read; previously authorized
    /// calls may finish, and stale Redis state commits remain owner-fenced.
    async fn authorize_while_owned<F>(&self, authorization: F) -> Result<(), EoaExecutorWorkerError>
    where
        F: Future<Output = Result<(), EoaExecutorWorkerError>>,
    {
        self.store.ensure_eoa_lock_owned().await?;
        authorization.await?;
        self.store.ensure_eoa_lock_owned().await?;
        Ok(())
    }

    /// The caller has already atomically reserved every signed transaction in
    /// borrowed state. An authorization failure leaves ALL reservations there,
    /// even when earlier RPC calls were acknowledged while it was awaited.
    async fn dispatch_reserved_transactions(
        &self,
        transactions: &[BorrowedTransaction],
    ) -> Result<Vec<SubmissionResult>, EoaExecutorWorkerError> {
        authorize_then_dispatch(
            transactions.len(),
            self.broadcast_concurrency,
            |index| {
                let borrowed = &transactions[index];
                measure_eoa(
                    self.chain_id,
                    ExecutorOperation::DurableAuthorization,
                    self.authorize_while_owned(crate::recovery::before_eoa(
                        &borrowed.user_request,
                        &borrowed.signed_transaction,
                    )),
                )
            },
            |index| async move {
                let borrowed = &transactions[index];
                let sent = measure_eoa(self.chain_id, ExecutorOperation::RpcBroadcast, async {
                    self.chain
                        .provider()
                        .send_tx_envelope(borrowed.signed_transaction.clone().into())
                        .await
                })
                .await;
                SubmissionResult::from_send_result(
                    borrowed,
                    sent,
                    SendContext::InitialBroadcast,
                    &self.chain,
                )
            },
        )
        .await
    }

    // ========== SEND FLOW ==========
    #[tracing::instrument(skip_all, fields(worker_id = self.store.worker_id))]
    pub async fn send_flow(&self) -> Result<u32, EoaExecutorWorkerError> {
        let start_time = current_timestamp_ms();

        // 1. Get EOA health (initializes if needed) and check if we should update balance
        let mut health = self.get_eoa_health().await?;
        let now = EoaExecutorStore::now();

        tracing::info!(
            duration_seconds = calculate_duration_seconds(start_time, current_timestamp_ms()),
            eoa = ?self.eoa,
            chain_id = self.chain_id,
            worker_id = %self.store.worker_id,
            "JOB_LIFECYCLE - send_flow: Got EOA health"
        );

        // Update balance if it's stale
        // TODO: refactor this, very ugly
        if health.balance <= health.balance_threshold {
            if should_refresh_low_balance(now, health.balance_fetched_at) {
                let balance = self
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

                health.balance = balance;
                health.balance_fetched_at = now;
                self.store.update_health_data(&health).await?;
            }

            if health.balance <= health.balance_threshold {
                tracing::warn!(
                    "EOA has insufficient balance (<= {} wei), skipping send flow",
                    health.balance_threshold
                );
                return Err(EoaExecutorWorkerError::EoaOutOfFunds {
                    balance: health.balance,
                    balance_threshold: health.balance_threshold,
                });
            }
        }

        tracing::info!(
            duration_seconds = calculate_duration_seconds(start_time, current_timestamp_ms()),
            eoa = ?self.eoa,
            chain_id = self.chain_id,
            worker_id = %self.store.worker_id,
            "JOB_LIFECYCLE - send_flow: Completed balance check"
        );

        // Enforce EIP-7702 type-4 send barrier: wait until canonical nonce
        // progress past the type-4 transaction is observed and no type-4 tx
        // remains in-flight before signing subsequent transactions.
        if let Some(barrier_nonce) = health.eip7702_barrier_nonce {
            let cached_nonce = self.store.get_cached_transaction_count().await?;
            let still_inflight = self.has_inflight_eip7702_transaction(barrier_nonce).await?;
            if cached_nonce <= barrier_nonce || still_inflight {
                tracing::info!(
                    barrier_nonce,
                    cached_nonce,
                    still_inflight,
                    eoa = ?self.eoa,
                    chain_id = self.chain_id,
                    worker_id = %self.store.worker_id,
                    "EIP-7702 barrier active; deferring subsequent transactions until canonical settlement"
                );
                return Ok(0);
            }
            health.eip7702_barrier_nonce = None;
            self.store.update_health_data(&health).await?;
        }

        let mut total_sent = 0;

        // 2. Process recycled nonces first
        let recycled_start = current_timestamp_ms();
        let (recycled_sent, recycled_empty) = self.process_recycled_nonces_with_status().await?;
        total_sent += recycled_sent;

        tracing::info!(
            duration_seconds = calculate_duration_seconds(recycled_start, current_timestamp_ms()),
            total_duration_seconds = calculate_duration_seconds(start_time, current_timestamp_ms()),
            transactions_sent = total_sent,
            eoa = ?self.eoa,
            chain_id = self.chain_id,
            worker_id = %self.store.worker_id,
            "JOB_LIFECYCLE - send_flow: Completed processing recycled nonces"
        );

        // 3. Only proceed to new nonces if we successfully used all recycled nonces
        let clean_start = current_timestamp_ms();
        let remaining_recycled = if recycled_empty {
            0
        } else {
            self.store.clean_and_get_recycled_nonces().await?.len()
        };

        tracing::info!(
            duration_seconds = calculate_duration_seconds(clean_start, current_timestamp_ms()),
            remaining_recycled = remaining_recycled,
            eoa = ?self.eoa,
            chain_id = self.chain_id,
            worker_id = %self.store.worker_id,
            "JOB_LIFECYCLE - send_flow: Cleaned and got recycled nonces"
        );

        if remaining_recycled == 0 {
            let budget_start = current_timestamp_ms();
            let inflight_budget = self.store.get_inflight_budget(self.max_inflight).await?;

            tracing::info!(
                duration_seconds = calculate_duration_seconds(budget_start, current_timestamp_ms()),
                total_duration_seconds = calculate_duration_seconds(start_time, current_timestamp_ms()),
                inflight_budget = inflight_budget,
                eoa = ?self.eoa,
                chain_id = self.chain_id,
                worker_id = %self.store.worker_id,
                "JOB_LIFECYCLE - send_flow: Got inflight budget"
            );

            if inflight_budget > 0 {
                let new_tx_start = current_timestamp_ms();
                total_sent += self.process_new_transactions(inflight_budget).await?;

                tracing::info!(
                    duration_seconds = calculate_duration_seconds(new_tx_start, current_timestamp_ms()),
                    total_duration_seconds = calculate_duration_seconds(start_time, current_timestamp_ms()),
                    transactions_sent = total_sent,
                    eoa = ?self.eoa,
                    chain_id = self.chain_id,
                    worker_id = %self.store.worker_id,
                    "JOB_LIFECYCLE - send_flow: Completed processing new transactions"
                );
            } else {
                tracing::warn!("No inflight budget, not sending new transactions");
            }
        } else {
            tracing::warn!(
                "Still have {} recycled nonces, not sending new transactions",
                remaining_recycled
            );
        }

        tracing::info!(
            total_sent = total_sent,
            total_duration_seconds = calculate_duration_seconds(start_time, current_timestamp_ms()),
            eoa = ?self.eoa,
            chain_id = self.chain_id,
            worker_id = %self.store.worker_id,
            "JOB_LIFECYCLE - send_flow: Completed send flow"
        );

        Ok(total_sent)
    }

    async fn has_inflight_eip7702_transaction(
        &self,
        max_nonce: u64,
    ) -> Result<bool, EoaExecutorWorkerError> {
        let submitted = self.store.get_all_submitted_transactions().await?;
        for tx in submitted {
            if tx.nonce > max_nonce || tx.transaction_id == NO_OP_TRANSACTION_ID {
                continue;
            }
            if let Some(data) = self.store.get_transaction_data(&tx.transaction_id).await? {
                if is_eip7702_request(&data.user_request) {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    #[cfg(test)]
    async fn process_recycled_nonces(&self) -> Result<u32, EoaExecutorWorkerError> {
        self.process_recycled_nonces_with_status()
            .await
            .map(|(sent, _)| sent)
    }

    async fn process_recycled_nonces_with_status(
        &self,
    ) -> Result<(u32, bool), EoaExecutorWorkerError> {
        let mut total_sent: usize = 0;
        let mut is_pending_empty = false;

        // Loop to handle preparation failures and refill with new transactions
        for _ in 0..10 {
            let recycled_nonces = self.store.clean_and_get_recycled_nonces().await?;

            if recycled_nonces.is_empty() {
                return Ok((total_sent as u32, true));
            }

            // Get pending transactions to match with recycled nonces
            let pending_txs = self
                .store
                .peek_pending_transactions(recycled_nonces.len() as u64)
                .await?;

            // Pair recycled nonces with pending transactions
            let mut build_tasks = Vec::new();

            for (i, nonce) in recycled_nonces.iter().enumerate() {
                if let Some(p_tx) = pending_txs.get(i) {
                    // Never assign a recycled gap nonce (below already-submitted higher
                    // nonces) to an EIP-7702 type-4 transaction, whose self-authorization
                    // can consume the next nonce on-chain.
                    if is_eip7702_request(&p_tx.user_request) {
                        break;
                    }
                    build_tasks
                        .push(self.build_and_sign_single_transaction_with_retries(p_tx, *nonce));
                } else {
                    // No more pending transactions for this recycled nonce
                    is_pending_empty = true;
                    break;
                }
            }

            if build_tasks.is_empty() {
                break;
            }

            // Build and sign all transactions in parallel
            let prepared_results = futures::stream::iter(build_tasks)
                .buffered(PREPARATION_CONCURRENCY)
                .collect::<Vec<_>>()
                .await;
            let retryable_failure = prepared_results.iter().any(|result| {
                result
                    .as_ref()
                    .err()
                    .is_some_and(is_retryable_preparation_error)
            });
            let prepared_results_with_pending = pending_txs
                .iter()
                .take(prepared_results.len())
                .zip(prepared_results.into_iter())
                .collect::<Vec<_>>();

            let cleaned_results = self
                .clean_prepration_results(prepared_results_with_pending, false)
                .await?;

            if cleaned_results.is_empty() {
                if retryable_failure {
                    return Ok((total_sent as u32, false));
                }
                // Deterministic failures removed work; try another pending batch.
                continue;
            }

            // Move prepared transactions to borrowed state with recycled nonces
            let moved_count = self
                .store
                .atomic_move_pending_to_borrowed_with_recycled_nonces(
                    &cleaned_results
                        .iter()
                        .map(|borrowed_tx| borrowed_tx.data.clone())
                        .collect::<Vec<_>>(),
                )
                .await?;

            tracing::debug!(
                moved_count = moved_count,
                total_prepared = cleaned_results.len(),
                "Moved transactions to borrowed state using recycled nonces"
            );

            let submission_results = self
                .dispatch_reserved_transactions(&cleaned_results)
                .await?;

            // Use batch processing to handle all submission results
            let processing_report = self
                .store
                .process_borrowed_transactions(submission_results, self.webhook_queue.clone())
                .await?;

            tracing::debug!(
                "Processed {} borrowed transactions: {} moved to submitted, {} moved to pending, {} failed",
                processing_report.total_processed,
                processing_report.moved_to_submitted,
                processing_report.moved_to_pending,
                processing_report.failed_transactions
            );

            total_sent += processing_report.moved_to_submitted;
            if retryable_failure {
                // Keep failed pending work and its available nonce for the next
                // cycle. In particular, do not replace it with a NOOP.
                return Ok((total_sent as u32, false));
            }
        }

        if is_pending_empty {
            let recycled_nonces = self.store.clean_and_get_recycled_nonces().await?;
            if recycled_nonces.is_empty() {
                return Ok((total_sent as u32, true));
            }
            // send_noop_transaction already commits each NOOP to Redis via
            // process_noop_transactions before broadcasting.
            let build_tasks = recycled_nonces
                .into_iter()
                .map(|nonce| self.send_noop_transaction(nonce));

            let _send_results = futures::stream::iter(build_tasks)
                .buffered(self.broadcast_concurrency.min(NOOP_CONCURRENCY))
                .collect::<Vec<_>>()
                .await;
        }

        Ok((total_sent as u32, false))
    }

    /// Clean preparation results to only contain successful transactions.
    ///
    /// If `should_break_on_failure` is true, the function will break on the first failure.
    ///
    /// Otherwise, it will continue to process all transactions.
    ///
    /// `should_break_on_failure` is used to handle incremented nonce processing
    /// where we want to break on the first failure to maintain nonce continuity.
    ///
    /// Regardless of break condition, all errors are still processed for non-retryable errors, and cleaned up
    async fn clean_prepration_results(
        &self,
        results: Vec<(
            &PendingTransaction,
            Result<BorrowedTransaction, EoaExecutorWorkerError>,
        )>,
        should_break_on_failure: bool,
    ) -> Result<Vec<BorrowedTransaction>, EoaExecutorWorkerError> {
        let mut cleaned_results = Vec::new();
        let mut balance_threshold_update_needed = false;
        let mut failure_occurred = false;
        let mut non_retryable_failures = Vec::new();

        for (pending, result) in results.into_iter() {
            match (failure_occurred, result) {
                (false, Ok(borrowed_data)) => {
                    cleaned_results.push(borrowed_data);
                }
                (_, Err(e)) => {
                    // Track balance threshold issues

                    if should_break_on_failure {
                        failure_occurred = true;
                    }

                    if let EoaExecutorWorkerError::TransactionSimulationFailed {
                        inner_error, ..
                    } = &e
                    {
                        if should_update_balance_threshold(inner_error) {
                            balance_threshold_update_needed = true;
                        }
                    } else if let EoaExecutorWorkerError::RpcError { inner_error, .. } = &e
                        && should_update_balance_threshold(inner_error)
                    {
                        balance_threshold_update_needed = true;
                    }

                    // For deterministic build failures, collect for batch processing
                    if !is_retryable_preparation_error(&e) {
                        tracing::error!(
                            error = ?e,
                            transaction_id = pending.transaction_id,
                            "Permanent preparation error observed; attempting durable failure decision",
                        );
                        non_retryable_failures.push((pending, e.clone()));
                    }
                }
                (true, Ok(_)) => continue,
            }
        }

        // Batch fail all non-retryable failures in a single Redis pipeline
        if !non_retryable_failures.is_empty() {
            let report = self
                .store
                .fail_pending_transactions_batch(non_retryable_failures, self.webhook_queue.clone())
                .await?;
            if report.retained > 0 {
                tracing::warn!(
                    published = report.published,
                    terminal_cleanup = report.terminal_cleanup,
                    retained = report.retained,
                    "Preparation failures without durable failure authority remain for reconciliation"
                );
            }
        }

        if balance_threshold_update_needed && let Err(e) = self.update_balance_threshold().await {
            tracing::error!(error = ?e, "Failed to update balance threshold");
        }

        Ok(cleaned_results)
    }

    /// Process new transactions with fixed iterations and simple sequential nonces
    async fn process_new_transactions(&self, budget: u64) -> Result<u32, EoaExecutorWorkerError> {
        if budget == 0 {
            tracing::warn!("No budget to process new transactions");
            return Ok(0);
        }

        let function_start = current_timestamp_ms();
        let mut total_sent: usize = 0;
        let mut remaining_budget = budget.min(MAX_NEW_TRANSACTIONS_PER_CYCLE);

        // Fixed number of iterations to avoid infinite loops
        for iteration in 0..10 {
            if remaining_budget == 0 {
                break;
            }

            let iteration_start = current_timestamp_ms();

            // Get pending transactions and optimistic nonce in one operation
            let fetch_start = current_timestamp_ms();
            let (pending_txs, optimistic_nonce) = self
                .store
                .peek_pending_transactions_with_optimistic_nonce(remaining_budget)
                .await?;

            let mut batch_size = pending_txs.len().min(remaining_budget as usize);
            // Treat any EIP-7702 type-4 transaction as a send barrier: never
            // assign consecutive nonces to subsequent transactions in the same
            // batch because a self-authorization increments the sender nonce
            // beyond +1 on-chain.
            if let Some(eip7702_idx) = pending_txs
                .iter()
                .take(batch_size)
                .position(|tx| is_eip7702_request(&tx.user_request))
            {
                batch_size = eip7702_idx + 1;
            }

            tracing::info!(
                duration_seconds = calculate_duration_seconds(fetch_start, current_timestamp_ms()),
                iteration = iteration,
                pending_count = pending_txs.len(),
                optimistic_nonce = optimistic_nonce,
                batch_size = batch_size,
                eoa = ?self.eoa,
                chain_id = self.chain_id,
                worker_id = %self.store.worker_id,
                "JOB_LIFECYCLE - process_new_transactions: Got pending transactions and optimistic nonce"
            );

            if pending_txs.is_empty() {
                break;
            }

            tracing::debug!(
                iteration = iteration,
                batch_size = batch_size,
                starting_nonce = optimistic_nonce,
                remaining_budget = remaining_budget,
                "Processing new transaction batch"
            );

            // Build and sign all transactions in parallel with sequential nonces
            let build_start = current_timestamp_ms();
            let build_tasks: Vec<_> = pending_txs
                .iter()
                .take(batch_size)
                .enumerate()
                .map(|(i, tx)| {
                    let expected_nonce = optimistic_nonce + i as u64;
                    self.build_and_sign_single_transaction_with_retries(tx, expected_nonce)
                })
                .collect();

            let prepared_results = futures::stream::iter(build_tasks)
                .buffered(PREPARATION_CONCURRENCY)
                .collect::<Vec<_>>()
                .await;

            let retryable_failure = prepared_results.iter().any(|result| {
                result
                    .as_ref()
                    .err()
                    .is_some_and(is_retryable_preparation_error)
            });

            tracing::info!(
                duration_seconds = calculate_duration_seconds(build_start, current_timestamp_ms()),
                iteration = iteration,
                batch_size = batch_size,
                eoa = ?self.eoa,
                chain_id = self.chain_id,
                worker_id = %self.store.worker_id,
                "JOB_LIFECYCLE - process_new_transactions: Built and signed transactions"
            );

            let prepared_results_with_pending = pending_txs
                .iter()
                .take(batch_size)
                .zip(prepared_results.into_iter())
                .collect::<Vec<_>>();

            // Clean preparation results (handles failures and removes bad transactions)
            let clean_start = current_timestamp_ms();
            let cleaned_results = self
                .clean_prepration_results(prepared_results_with_pending, true)
                .await?;

            tracing::info!(
                duration_seconds = calculate_duration_seconds(clean_start, current_timestamp_ms()),
                iteration = iteration,
                cleaned_count = cleaned_results.len(),
                eoa = ?self.eoa,
                chain_id = self.chain_id,
                worker_id = %self.store.worker_id,
                "JOB_LIFECYCLE - process_new_transactions: Cleaned preparation results"
            );

            if cleaned_results.is_empty() {
                // Refill only after deterministic failures removed work. A
                // transient failure keeps the same pending IDs; yield rather
                // than repeating the entire retry budget ten times this cycle.
                if retryable_failure {
                    break;
                }
                continue;
            }

            let eip7702_barrier_nonce = cleaned_results
                .iter()
                .filter(|borrowed| is_eip7702_request(&borrowed.user_request))
                .map(|borrowed| borrowed.signed_transaction.tx().nonce())
                .max();
            if let Some(barrier_nonce) = eip7702_barrier_nonce {
                let mut health = self.get_eoa_health().await?;
                let updated = health
                    .eip7702_barrier_nonce
                    .map_or(barrier_nonce, |existing| existing.max(barrier_nonce));
                health.eip7702_barrier_nonce = Some(updated);
                self.store.update_health_data(&health).await?;
            }

            // Move prepared transactions to borrowed state with incremented nonces
            let move_start = current_timestamp_ms();
            let moved_count = self
                .store
                .atomic_move_pending_to_borrowed_with_incremented_nonces(
                    &cleaned_results
                        .iter()
                        .map(|borrowed_tx| borrowed_tx.data.clone())
                        .collect::<Vec<_>>(),
                )
                .await?;

            tracing::info!(
                duration_seconds = calculate_duration_seconds(move_start, current_timestamp_ms()),
                iteration = iteration,
                moved_count = moved_count,
                total_prepared = cleaned_results.len(),
                eoa = ?self.eoa,
                chain_id = self.chain_id,
                worker_id = %self.store.worker_id,
                "JOB_LIFECYCLE - process_new_transactions: Moved transactions to borrowed state"
            );

            // Authorization and RPC dispatch overlap; all durable/owner fences
            // still precede the corresponding wire and all results stay ordered.
            let send_start = current_timestamp_ms();
            let submission_results = self
                .dispatch_reserved_transactions(&cleaned_results)
                .await?;

            tracing::info!(
                duration_seconds = calculate_duration_seconds(send_start, current_timestamp_ms()),
                iteration = iteration,
                transactions_sent = cleaned_results.len(),
                eoa = ?self.eoa,
                chain_id = self.chain_id,
                worker_id = %self.store.worker_id(),
                "JOB_LIFECYCLE - process_new_transactions: Authorized and sent reserved transactions"
            );

            // Use batch processing to handle all submission results
            let process_start = current_timestamp_ms();
            let processing_report = self
                .store
                .process_borrowed_transactions(submission_results, self.webhook_queue.clone())
                .await?;

            tracing::info!(
                duration_seconds = calculate_duration_seconds(process_start, current_timestamp_ms()),
                iteration = iteration,
                total_processed = processing_report.total_processed,
                moved_to_submitted = processing_report.moved_to_submitted,
                moved_to_pending = processing_report.moved_to_pending,
                failed_transactions = processing_report.failed_transactions,
                eoa = ?self.eoa,
                chain_id = self.chain_id,
                worker_id = %self.store.worker_id,
                "JOB_LIFECYCLE - process_new_transactions: Processed submission results"
            );

            total_sent += processing_report.moved_to_submitted;

            // Update remaining budget by actual nonce consumption
            remaining_budget = remaining_budget.saturating_sub(
                (processing_report.moved_to_submitted + processing_report.retained_uncertain)
                    as u64,
            );

            tracing::info!(
                iteration_duration_seconds = calculate_duration_seconds(iteration_start, current_timestamp_ms()),
                total_duration_seconds = calculate_duration_seconds(function_start, current_timestamp_ms()),
                iteration = iteration,
                eoa = ?self.eoa,
                chain_id = self.chain_id,
                worker_id = %self.store.worker_id,
                "JOB_LIFECYCLE - process_new_transactions: Completed iteration"
            );

            if let Some(barrier_nonce) = eip7702_barrier_nonce {
                if processing_report.retained_uncertain > 0
                    || self.has_inflight_eip7702_transaction(barrier_nonce).await?
                {
                    break;
                }
                let mut health = self.get_eoa_health().await?;
                if health.eip7702_barrier_nonce == Some(barrier_nonce) {
                    health.eip7702_barrier_nonce = None;
                    self.store.update_health_data(&health).await?;
                }
            }

            if retryable_failure {
                break; // The valid prefix was sent; retain/yield its unsigned suffix.
            }
        }

        tracing::info!(
            total_sent = total_sent,
            initial_budget = budget,
            remaining_budget = remaining_budget,
            total_duration_seconds = calculate_duration_seconds(function_start, current_timestamp_ms()),
            eoa = ?self.eoa,
            chain_id = self.chain_id,
            worker_id = %self.store.worker_id,
            "JOB_LIFECYCLE - process_new_transactions: Completed processing new transactions"
        );

        Ok(total_sent as u32)
    }
}

fn should_refresh_low_balance(now: u64, balance_fetched_at: u64) -> bool {
    now.checked_sub(balance_fetched_at)
        .is_none_or(|elapsed| elapsed > HEALTH_CHECK_INTERVAL_MS)
}

#[cfg(test)]
mod balance_cooldown_tests {
    use super::*;

    #[test]
    fn future_balance_timestamp_refreshes_immediately_after_clock_rollback() {
        assert!(should_refresh_low_balance(1_000, 2_000));
        assert!(!should_refresh_low_balance(
            1_000 + HEALTH_CHECK_INTERVAL_MS,
            1_000
        ));
        assert!(should_refresh_low_balance(
            1_000 + HEALTH_CHECK_INTERVAL_MS + 1,
            1_000
        ));
    }
}

#[cfg(test)]
#[path = "send_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "send_dispatch_tests.rs"]
mod dispatch_tests;
