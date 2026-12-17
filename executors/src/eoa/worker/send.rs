use super::dispatch;
use super::fee_reads::FeeReads;
use alloy::{
    consensus::{Signed, Transaction, TxEnvelope, TypedTransaction},
    eips::eip2718::Encodable2718,
    primitives::B256,
    providers::Provider,
    transports::{TransportErrorKind, TransportResult},
};
use engine_core::{
    chain::Chain, error::AlloyRpcErrorToEngineError, transaction::TransactionTypeData,
};
use futures::StreamExt;

use crate::{
    eoa::{
        EoaExecutorStore,
        store::{
            BorrowedTransaction, NO_OP_TRANSACTION_ID, PendingTransaction, SubmissionResult,
            SubmissionResultType,
        },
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

fn is_eip7702_request(tx: &crate::eoa::EoaTransactionRequest) -> bool {
    matches!(
        tx.transaction_type_data,
        Some(TransactionTypeData::Eip7702(_))
    )
}

// Bound a worker cycle independently from the larger mempool window. A slow
// durable store must not defer receipt polling behind thousands of signatures.
const MAX_NEW_TRANSACTIONS_PER_CYCLE: u64 = 256;

const HEALTH_CHECK_INTERVAL_MS: u64 = 60 * 5 * 1000; // 5 minutes in milliseconds

/// Authorize in input order while bounded, ordered RPC futures are driven.
/// Only authorization errors stop the producer. RPC outcomes remain ordinary
/// values, including uncertain sends. A known authorization error suppresses
/// buffered work before its first dispatch poll. Already-started calls drain
/// before the error returns; callers then retain the entire borrowed batch.
async fn authorize_then_dispatch<A, AF, D, DF, G, T, E>(
    count: usize,
    concurrency: usize,
    authorize: A,
    dispatch: D,
) -> Result<Vec<T>, E>
where
    A: Fn(usize) -> AF,
    AF: Future<Output = Result<G, E>>,
    D: Fn(usize, G) -> DF,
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
                let grant = authorization?;
                // Buffered refills before polling sends. A later immediately
                // ready authorization may already have failed: do not start a
                // known-revoked prefix merely because it entered the buffer.
                // Check only once, before constructing/polling network work.
                if authorization_failed.load(std::sync::atomic::Ordering::Acquire) {
                    return Ok(None);
                }
                Ok(Some(dispatch(index, grant).await))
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
    pub(super) async fn authorize_while_owned<F>(
        &self,
        authorization: F,
    ) -> Result<(), EoaExecutorWorkerError>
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
    pub(super) async fn dispatch_reserved_transactions(
        &self,
        transactions: &[BorrowedTransaction],
        context: SendContext,
    ) -> Result<Vec<SubmissionResult>, EoaExecutorWorkerError> {
        // The producer handles only one grant at a time. A new group must
        // have room for all of its sends before it starts checking receipts.
        let (groups, width) = dispatch::layout(
            self.broadcast_concurrency,
            context == SendContext::InitialBroadcast,
        )
        .ok_or_else(|| crate::recovery::eoa_required("Invalid broadcast concurrency"))?;
        let ranges = &transactions.chunks(width).collect::<Vec<_>>();
        let results = authorize_then_dispatch(
            ranges.len(),
            groups,
            |index| async move {
                let rows = ranges[index];
                // On recovery probe up to 32 hashes in parallel, before
                // checking ownership. A slow read cannot carry an old grant
                // across a takeover. Even positive hits require the full
                // journal check before any change to the Redis projection.
                let included = match context {
                    SendContext::InitialBroadcast => None,
                    SendContext::Rebroadcast => Some(
                        futures::future::join_all(rows.iter().map(|tx| self.has_inclusion(tx)))
                            .await,
                    ),
                };
                measure_eoa(
                    self.chain_id,
                    ExecutorOperation::DurableAuthorization,
                    self.authorize_while_owned(crate::recovery::before_eoa_range(rows)),
                )
                .await?;
                Ok::<_, EoaExecutorWorkerError>(included)
            },
            |index, included| {
                futures::future::join_all(ranges[index].iter().enumerate().map(|(i, tx)| {
                    self.dispatch_wire(tx, context, included.as_ref().is_some_and(|hits| hits[i]))
                }))
            },
        )
        .await?;
        Ok(results.into_iter().flatten().collect())
    }

    /// A matching inclusion permits polling. It cannot establish finality.
    async fn has_inclusion(&self, tx: &BorrowedTransaction) -> bool {
        let hash = *tx.signed_transaction.hash();
        let receipt = measure_eoa(self.chain_id, ExecutorOperation::RpcReceipt, async {
            self.chain.provider().get_transaction_receipt(hash).await
        })
        .await;
        matches!(receipt, Ok(Some(receipt)) if receipt.transaction_hash == hash
                && receipt.block_number.is_some() && receipt.block_hash.is_some())
    }

    async fn dispatch_wire(
        &self,
        borrowed: &BorrowedTransaction,
        context: SendContext,
        included: bool,
    ) -> SubmissionResult {
        if included {
            return SubmissionResult {
                transaction: borrowed.into(),
                result: SubmissionResultType::Reconcile,
            };
        }
        let sent = measure_eoa(
            self.chain_id,
            ExecutorOperation::RpcBroadcast,
            self.broadcast_signed(borrowed.signed_transaction.clone()),
        )
        .await;
        SubmissionResult::from_send_result(borrowed, sent, context, &self.chain)
    }

    pub(super) async fn broadcast_signed(
        &self,
        tx: Signed<TypedTransaction>,
    ) -> TransportResult<()> {
        let hash = *tx.hash();
        let envelope: TxEnvelope = tx.into();
        self.broadcast_wire(hash, &envelope.encoded_2718()).await
    }

    /// All initial, borrowed, replacement, gap and NOOP sends compare the
    /// reply with the exact local hash. The journal verifies that this hash
    /// commits to the authorized EIP-2718 bytes before any dispatch.
    pub(super) async fn broadcast_wire(&self, expected: B256, bytes: &[u8]) -> TransportResult<()> {
        let reply = self
            .chain
            .provider()
            .send_raw_transaction(bytes)
            .await
            .map(|pending| pending.tx_hash().0);
        dispatch::check_ack(expected.0, reply, || {
            TransportErrorKind::custom_str("RPC returned a different transaction hash")
        })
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

        // 2. Reconcile EIP-7702 type-4 send barrier before dispatching fresh nonces.
        // While a durable borrowed or submitted type-4 reservation remains at or below
        // `barrier_nonce`, keep the barrier active. Once no reservation remains:
        // - If `optimistic_nonce <= barrier_nonce` or `barrier_nonce` was recycled,
        //   no finalized reservation exists at `barrier_nonce` (orphaned/rolled-back
        //   barrier), so clear immediately.
        // - Otherwise the type-4 transaction was finalized and cleaned up; retain the
        //   barrier until canonical `latest` nonce advances past `barrier_nonce`.
        let mut active_barrier = None;
        if let Some(barrier_nonce) = health.eip7702_barrier_nonce {
            let still_inflight = self.has_inflight_eip7702_transaction(barrier_nonce).await?;
            if still_inflight {
                tracing::info!(
                    barrier_nonce,
                    still_inflight,
                    eoa = ?self.eoa,
                    chain_id = self.chain_id,
                    worker_id = %self.store.worker_id,
                    "EIP-7702 barrier active; deferring subsequent transactions until canonical settlement"
                );
                active_barrier = Some(barrier_nonce);
            } else {
                let optimistic_nonce = self.store.get_optimistic_transaction_count().await?;
                let recycled_nonces = self.store.get_recycled_nonces().await?;
                let reservation_absent =
                    optimistic_nonce <= barrier_nonce || recycled_nonces.contains(&barrier_nonce);

                if !reservation_absent {
                    let cached_nonce = self.store.get_cached_transaction_count().await?;
                    let mut canonical_nonce = cached_nonce;
                    if canonical_nonce <= barrier_nonce {
                        let onchain_nonce = self
                            .chain
                            .provider()
                            .get_transaction_count(self.eoa)
                            .await
                            .map_err(|e| {
                                let engine_error = e.to_engine_error(&self.chain);
                                EoaExecutorWorkerError::RpcError {
                                    message: format!(
                                        "Failed to reconcile canonical nonce after EIP-7702 barrier: {engine_error}"
                                    ),
                                    inner_error: engine_error,
                                }
                            })?;
                        if onchain_nonce > cached_nonce {
                            self.store
                                .update_cached_transaction_count(onchain_nonce)
                                .await?;
                            health = self.get_eoa_health().await?;
                            canonical_nonce = onchain_nonce;
                        }
                    }
                    if canonical_nonce <= barrier_nonce {
                        tracing::info!(
                            barrier_nonce,
                            canonical_nonce,
                            optimistic_nonce,
                            eoa = ?self.eoa,
                            chain_id = self.chain_id,
                            worker_id = %self.store.worker_id,
                            "EIP-7702 barrier retained after cleanup while latest canonical nonce still lags"
                        );
                        active_barrier = Some(barrier_nonce);
                    }
                }

                if active_barrier.is_none() {
                    health.eip7702_barrier_nonce = None;
                    self.store.update_health_data(&health).await?;
                }
            }
        }

        // 3. Process recycled nonces first. Even when an EIP-7702 barrier is active,
        // recycled gaps strictly below `barrier_nonce` must still be NOOP-filled so
        // the barriered type-4 transaction is not permanently blocked by a lower gap.
        let (sent, recycled_empty) = self
            .process_recycled_nonces_with_status(active_barrier)
            .await?;

        if active_barrier.is_some() {
            return Ok((sent, false));
        }

        // 4. Only proceed to new nonces if we successfully used all recycled nonces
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

    pub(super) async fn has_inflight_eip7702_transaction(
        &self,
        barrier_nonce: u64,
    ) -> Result<bool, EoaExecutorWorkerError> {
        let borrowed = self.store.peek_borrowed_transactions().await?;
        for tx in borrowed {
            if tx.signed_transaction.nonce() > barrier_nonce
                || tx.transaction_id == NO_OP_TRANSACTION_ID
            {
                continue;
            }
            if matches!(tx.signed_transaction.tx(), TypedTransaction::Eip7702(_)) {
                return Ok(true);
            }
        }
        // Bounded single-nonce lookup avoids scanning unrelated older submitted
        // transactions and never fetches attempt history lists.
        let submitted = self
            .store
            .get_submitted_transactions_for_nonce(barrier_nonce)
            .await?;
        let mut seen = std::collections::HashSet::new();
        for tx in submitted {
            if tx.transaction_id == NO_OP_TRANSACTION_ID || !seen.insert(tx.transaction_id.clone())
            {
                continue;
            }
            if let Some(request) = self
                .store
                .get_transaction_user_request(&tx.transaction_id)
                .await?
                && is_eip7702_request(&request)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    #[cfg(test)]
    async fn process_recycled_nonces(&self) -> Result<u32, EoaExecutorWorkerError> {
        self.process_recycled_nonces_with_status(None)
            .await
            .map(|(sent, _)| sent)
    }

    async fn process_recycled_nonces_with_status(
        &self,
        active_barrier: Option<u64>,
    ) -> Result<(u32, bool), EoaExecutorWorkerError> {
        let mut total_sent: usize = 0;

        // While an EIP-7702 barrier is active, never assign pending user transactions
        // into recycled slots ahead of the barriered transaction, and never fill slots
        // at or above the barrier. Only NOOP-fill gaps strictly below `barrier_nonce`
        // so the barriered transaction can execute and settle on-chain.
        if let Some(barrier_nonce) = active_barrier {
            let recycled_nonces = self.store.clean_and_get_recycled_nonces().await?;
            for nonce in recycled_nonces
                .into_iter()
                .filter(|&nonce| nonce < barrier_nonce)
            {
                if let Err(error) = self.send_noop_transaction(nonce).await {
                    tracing::warn!(nonce, "NOOP gap fill stopped before higher nonces");
                    return Err(error);
                }
                total_sent += 1;
            }
            return Ok((total_sent as u32, false));
        }

        let mut needs_noop_fill = false;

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

            // Never assign a recycled gap nonce (below already-submitted higher nonces)
            // to an EIP-7702 type-4 transaction or reorder later pending transactions
            // ahead of it. Any recycled slots left uncovered by the eligible non-7702
            // prefix fall through to the ordinary NOOP gap filler below.
            let eligible_len = pending_txs
                .iter()
                .position(|tx| is_eip7702_request(&tx.user_request))
                .unwrap_or(pending_txs.len());
            let eligible_pending = &pending_txs[..eligible_len];

            needs_noop_fill = eligible_pending.len() < recycled_nonces.len();
            if eligible_pending.is_empty() {
                break;
            }
            let (cleaned_results, retryable_failure) = self
                .prepare_batch(eligible_pending, recycled_nonces.iter().copied(), false)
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
                .dispatch_reserved_transactions(&cleaned_results, SendContext::InitialBroadcast)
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

        if needs_noop_fill {
            let recycled_nonces = self.store.clean_and_get_recycled_nonces().await?;
            if recycled_nonces.is_empty() {
                return Ok((total_sent as u32, true));
            }
            // Legacy holes are exceptional. Stop at the first uncertain
            // identity so no higher NOOP or fresh send crosses the gap.
            for nonce in recycled_nonces {
                if let Err(error) = self.send_noop_transaction(nonce).await {
                    tracing::warn!(nonce, "NOOP gap fill stopped before higher nonces");
                    return Err(error);
                }
                total_sent += 1;
            }
        }

        Ok((total_sent as u32, false))
    }

    fn preparation_limit(&self) -> Result<usize, EoaExecutorWorkerError> {
        dispatch::preparation_limit(self.preparation_concurrency, self.broadcast_concurrency)
            .ok_or_else(|| crate::recovery::eoa_required("Invalid EVM worker concurrency"))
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
            .buffered(self.preparation_limit()?)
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

            let mut batch_size = pending_txs.len().min(remaining_budget as usize);
            // Treat any EIP-7702 type-4 transaction as a send barrier: never
            // assign consecutive nonces to subsequent transactions in the same
            // batch because a type-4 authorization changes account state/nonces.
            if let Some(eip7702_idx) = pending_txs
                .iter()
                .take(batch_size)
                .position(|tx| is_eip7702_request(&tx.user_request))
            {
                batch_size = eip7702_idx + 1;
            }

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

            let eip7702_barrier_nonce = cleaned_results
                .iter()
                .filter(|borrowed| is_eip7702_request(&borrowed.user_request))
                .map(|borrowed| borrowed.signed_transaction.tx().nonce())
                .max();

            // Move prepared transactions to borrowed state with incremented nonces
            self.store
                .atomic_move_pending_to_borrowed_with_incremented_nonces(
                    &cleaned_results
                        .iter()
                        .map(|borrowed_tx| borrowed_tx.data.clone())
                        .collect::<Vec<_>>(),
                )
                .await?;

            // Persist the barrier only after the durable borrowed reservation commits
            // (a crash between move and health update is covered by recover_borrowed_state,
            // which persists the barrier before promoting any borrowed type-4 tx).
            let mut previous_barrier = None;
            let mut updated_barrier = None;
            if let Some(barrier_nonce) = eip7702_barrier_nonce {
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

            // Authorize ranges in order and preserve the order of the results,
            // even if later RPCs finish before earlier ones.
            let submission_results = self
                .dispatch_reserved_transactions(&cleaned_results, SendContext::InitialBroadcast)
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

            if let Some(barrier_nonce) = updated_barrier {
                if processing_report.retained_uncertain > 0
                    || self.has_inflight_eip7702_transaction(barrier_nonce).await?
                {
                    break;
                }
                let mut health = self.get_eoa_health().await?;
                if health.eip7702_barrier_nonce == Some(barrier_nonce) {
                    health.eip7702_barrier_nonce = previous_barrier;
                    self.store.update_health_data(&health).await?;
                }
            } else if eip7702_barrier_nonce.is_some() {
                break;
            }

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
