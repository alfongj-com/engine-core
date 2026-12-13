use super::dispatch;
use super::fee_reads::FeeReads;
use alloy::providers::Provider;
use engine_core::{chain::Chain, error::AlloyRpcErrorToEngineError};
use futures::StreamExt;

use crate::{
    eoa::{
        EoaExecutorStore,
        store::{BorrowedTransaction, PendingTransaction, SubmissionResult},
        worker::{
            EoaExecutorWorker,
            error::{
                EoaExecutorWorkerError, SendContext, is_retryable_preparation_error,
                should_update_balance_threshold,
            },
        },
    },
    metrics::{ExecutorOperation, measure_eoa},
};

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
        // One slot here represents a whole group of immediately runnable
        // RPCs. Do not authorize it until all its slots are free. In particular
        // a later group cannot reuse a check made while its slot was occupied.
        // A grant is bounded independently of the configured RPC concurrency.
        let (groups, width) = dispatch::layout(self.broadcast_concurrency)
            .ok_or_else(|| crate::recovery::eoa_required("Invalid broadcast concurrency"))?;
        let ranges: Vec<_> = transactions.chunks(width).collect();
        let results = authorize_then_dispatch(
            ranges.len(),
            groups,
            |index| {
                measure_eoa(
                    self.chain_id,
                    ExecutorOperation::DurableAuthorization,
                    self.authorize_while_owned(crate::recovery::before_eoa_range(ranges[index])),
                )
            },
            |index| {
                futures::future::join_all(
                    ranges[index]
                        .iter()
                        .map(|borrowed| self.dispatch_wire(borrowed)),
                )
            },
        )
        .await?;
        Ok(results.into_iter().flatten().collect())
    }

    async fn dispatch_wire(&self, borrowed: &BorrowedTransaction) -> SubmissionResult {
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
    }

    // ========== SEND FLOW ==========
    pub async fn send_flow(&self) -> Result<u32, EoaExecutorWorkerError> {
        self.send_with_window().await.map(|(sent, _)| sent)
    }

    /// Return the number sent and whether the fresh nonce budget was used
    /// up. Uncertain dispatches never count as acknowledged progress.
    #[tracing::instrument(skip_all, fields(worker_id = self.store.worker_id))]
    pub(super) async fn send_with_window(&self) -> Result<(u32, bool), EoaExecutorWorkerError> {
        // 1. Get EOA health (initializes if needed) and check if we should update balance
        let mut health = self.get_eoa_health().await?;
        let now = EoaExecutorStore::now();

        // Update balance if it's stale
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

        let (sent, recycled_empty) = self.process_recycled_nonces_with_status().await?;

        // 3. Only proceed to new nonces if we successfully used all recycled nonces
        let remaining_recycled = if recycled_empty {
            0
        } else {
            self.store.clean_and_get_recycled_nonces().await?.len()
        };

        if remaining_recycled != 0 {
            tracing::warn!(
                "Still have {} recycled nonces, not sending new transactions",
                remaining_recycled
            );
            return Ok((sent, false));
        }

        let budget = self.store.get_inflight_budget(self.max_inflight).await?;
        let fresh = if budget == 0 {
            0
        } else {
            self.process_new_transactions(budget).await?
        };
        Ok((sent + fresh, u64::from(fresh) >= budget))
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

            is_pending_empty = pending_txs.len() < recycled_nonces.len();
            if pending_txs.is_empty() {
                break;
            }
            let (cleaned_results, retryable_failure) = self
                .prepare_batch(&pending_txs, recycled_nonces.iter().copied(), false)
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

    /// Quote requests may overlap. Nonces, gas checks, retry budgets and
    /// error decisions still belong to the original pending entries.
    async fn prepare_batch(
        &self,
        transactions: &[PendingTransaction],
        nonces: impl Iterator<Item = u64> + Send,
        sequential: bool,
    ) -> Result<(Vec<BorrowedTransaction>, bool), EoaExecutorWorkerError> {
        let fees = FeeReads::default();
        let builds = transactions
            .iter()
            .zip(nonces)
            .map(|(tx, nonce)| self.prepare(tx, nonce, &fees))
            .collect::<Vec<_>>();
        let prepared = futures::stream::iter(builds)
            .buffered(PREPARATION_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;
        let retryable = prepared.iter().any(|result| {
            result
                .as_ref()
                .err()
                .is_some_and(is_retryable_preparation_error)
        });
        let results = transactions.iter().zip(prepared).collect();
        Ok((
            self.clean_preparation_results(results, sequential).await?,
            retryable,
        ))
    }

    /// Sequential allocation can use only the valid prefix. Recycled slots
    /// are independent. Both paths handle every permanent failure.
    async fn clean_preparation_results(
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
                    if should_break_on_failure {
                        failure_occurred = true;
                    }

                    if let EoaExecutorWorkerError::TransactionSimulationFailed {
                        inner_error, ..
                    }
                    | EoaExecutorWorkerError::RpcError { inner_error, .. } = &e
                    {
                        balance_threshold_update_needed |=
                            should_update_balance_threshold(inner_error);
                    }

                    // For deterministic build failures, collect for batch processing
                    if !is_retryable_preparation_error(&e) {
                        tracing::error!(
                            error = ?e,
                            transaction_id = pending.transaction_id,
                            "Permanent preparation error observed; attempting durable failure decision",
                        );
                        non_retryable_failures.push((pending, e));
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
        let mut total_sent: usize = 0;
        let mut remaining_budget = budget.min(MAX_NEW_TRANSACTIONS_PER_CYCLE);

        // Fixed number of iterations to avoid infinite loops
        for iteration in 0..10 {
            if remaining_budget == 0 {
                break;
            }

            // Get pending transactions and optimistic nonce in one operation
            let (pending_txs, optimistic_nonce) = self
                .store
                .peek_pending_transactions_with_optimistic_nonce(remaining_budget)
                .await?;

            let batch_size = pending_txs.len().min(remaining_budget as usize);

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

            // Validate the exclusive end before any RPC or signature. A
            // wrapped nonce would refer to a different replay identity.
            let end =
                crate::eoa::nonce::end(optimistic_nonce, batch_size as u64).ok_or_else(|| {
                    crate::recovery::eoa_required("Nonce range exceeds exact storage bounds")
                })?;
            let (cleaned_results, retryable_failure) = self
                .prepare_batch(&pending_txs[..batch_size], optimistic_nonce..end, true)
                .await?;

            if cleaned_results.is_empty() {
                // Refill only after deterministic failures removed work. A
                // transient failure keeps the same pending IDs; yield rather
                // than repeating the entire retry budget ten times this cycle.
                if retryable_failure {
                    break;
                }
                continue;
            }

            // Move prepared transactions to borrowed state with incremented nonces
            self.store
                .atomic_move_pending_to_borrowed_with_incremented_nonces(
                    &cleaned_results
                        .iter()
                        .map(|borrowed_tx| borrowed_tx.data.clone())
                        .collect::<Vec<_>>(),
                )
                .await?;

            // Authorize ranges in order and preserve the order of the results,
            // even if later RPCs finish before earlier ones.
            let submission_results = self
                .dispatch_reserved_transactions(&cleaned_results)
                .await?;

            // Use batch processing to handle all submission results
            let processing_report = self
                .store
                .process_borrowed_transactions(submission_results, self.webhook_queue.clone())
                .await?;

            total_sent += processing_report.moved_to_submitted;

            // Update remaining budget by actual nonce consumption
            remaining_budget = remaining_budget.saturating_sub(
                (processing_report.moved_to_submitted + processing_report.retained_uncertain)
                    as u64,
            );

            if retryable_failure {
                break; // The valid prefix was sent; retain/yield its unsigned suffix.
            }
        }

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
