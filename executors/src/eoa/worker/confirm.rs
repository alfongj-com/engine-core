use alloy::{
    consensus::Transaction,
    primitives::B256,
    providers::{Provider, RootProvider},
    rpc::types::BlockNumberOrTag,
};
use engine_core::{
    chain::Chain,
    error::{AlloyRpcErrorToEngineError, EngineError},
    finality::{FinalityAssessment, FinalityPolicy, assess_receipt_finality},
};
use futures::StreamExt;
use serde::{Deserialize, Serialize};

use crate::{
    FlashblocksTransactionCount,
    eoa::{
        EoaExecutorStore,
        store::{
            CleanupReport, ConfirmedTransaction, SubmittedTransactionDehydrated,
            TransactionStoreError,
        },
        worker::{
            EoaExecutorWorker,
            error::{EoaExecutorWorkerError, should_update_balance_threshold},
        },
    },
    metrics::{ExecutorOperation, measure_eoa},
};

use super::dispatch::{self, MAX_RECEIPTS_PER_POLL};

const RECEIPT_RPC_CONCURRENCY: usize = 32;
const FINALITY_RPC_CONCURRENCY: usize = 8;

const NONCE_STALL_LIMIT_MS: u64 = 60_000; // 1 minute in milliseconds - after this time, attempt gas bump

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConfirmedTransactionWithRichReceipt {
    pub nonce: u64,
    pub transaction_hash: String,
    pub transaction_id: String,
    pub receipt: alloy::rpc::types::TransactionReceipt,
}

/// Missing or failed receipt reads are unknown outcomes. The store may only
/// requeue a different intent when a known receipt proves same-nonce replacement.
async fn fetch_confirmed_transaction_receipts(
    chain_id: u64,
    provider: &RootProvider,
    submitted_txs: Vec<SubmittedTransactionDehydrated>,
) -> Vec<ConfirmedTransactionWithRichReceipt> {
    let receipt_futures = submitted_txs.into_iter().filter_map(|tx| {
        let hash = match tx.transaction_hash.parse::<B256>() {
            Ok(hash) => hash,
            Err(_) => {
                tracing::warn!(transaction_hash = tx.transaction_hash, "Invalid stored hash; keeping outcome unresolved");
                return None;
            }
        };
        Some(async move {
            match measure_eoa(chain_id, ExecutorOperation::RpcSettlementReceipt, async {
                provider.get_transaction_receipt(hash).await
            }).await {
                Ok(Some(receipt)) if receipt.transaction_hash == hash => Some(ConfirmedTransactionWithRichReceipt {
                    nonce: tx.nonce,
                    transaction_hash: tx.transaction_hash.clone(),
                    transaction_id: tx.transaction_id.clone(),
                    receipt,
                }),
                Ok(Some(_)) => {
                    tracing::warn!(transaction_hash = tx.transaction_hash, "RPC returned a receipt for a different hash; keeping outcome unresolved");
                    None
                }
                Ok(None) => None,
                Err(error) => {
                    tracing::warn!(transaction_hash = tx.transaction_hash, error = %engine_core::error::rpc_error_diagnostic(&error), "Receipt query failed; keeping outcome unresolved");
                    None
                }
            }
        })
    });
    futures::stream::iter(receipt_futures)
        .buffer_unordered(RECEIPT_RPC_CONCURRENCY)
        .filter_map(|receipt| async move { receipt })
        .collect()
        .await
}

/// A scheduling hint, never settlement evidence. Avoid querying every receipt
/// while the policy head still predates its sender nonce. A stale-low answer
/// delays work; a false-high answer still passes the independent receipt gate.
/// Unsupported finality tags fail closed instead of silently polling `latest`.
async fn receipt_candidate_count(
    chain: &impl Chain,
    sender: alloy::primitives::Address,
    latest_count: u64,
) -> Result<u64, EngineError> {
    let tag = match chain.finality_policy() {
        FinalityPolicy::Finalized => BlockNumberOrTag::Finalized,
        FinalityPolicy::Depth { confirmations: 0 } => return Ok(latest_count),
        FinalityPolicy::Depth { confirmations } => {
            let head = chain
                .provider()
                .get_block_number()
                .await
                .map_err(|error| error.to_engine_error(chain))?;
            let Some(height) = head.checked_sub(confirmations) else {
                return Ok(0);
            };
            BlockNumberOrTag::Number(height)
        }
    };
    chain
        .provider()
        .get_transaction_count(sender)
        .block_id(tag.into())
        .await
        .map_err(|error| error.to_engine_error(chain))
}

#[cfg(test)]
#[path = "receipt_tests.rs"]
mod receipt_tests;

#[path = "gap_replay.rs"]
mod gap_replay;

impl<C: Chain> EoaExecutorWorker<C> {
    // ========== CONFIRM FLOW ==========
    #[tracing::instrument(skip_all, fields(worker_id = self.store.worker_id))]
    pub async fn confirm_flow(&self) -> Result<CleanupReport, EoaExecutorWorkerError> {
        // Get fresh on-chain transaction counts (both latest and preconfirmed)
        let transaction_counts = self
            .chain
            .provider()
            .get_transaction_counts_with_flashblocks_support(
                self.eoa,
                self.chain.use_pending_for_preconfirmation(),
            )
            .await
            .map_err(|e| {
                let engine_error = e.to_engine_error(&self.chain);
                EoaExecutorWorkerError::RpcError {
                    message: format!("Failed to get transaction counts: {engine_error}"),
                    inner_error: engine_error,
                }
            })?;

        // Pipeline initial state reads into a single Redis round trip
        let (manual_reset, mut cached_tx_count, initial_health_json, initial_gap_replay): (
            bool,
            Option<u64>,
            Option<String>,
            Option<String>,
        ) = twmq::redis::pipe()
            .exists(self.store.manual_reset_key_name())
            .get(self.store.last_transaction_count_key_name())
            .get(self.store.eoa_health_key_name())
            .get(self.gap_replay_key())
            .query_async(&mut self.store.redis.clone())
            .await
            .map_err(TransactionStoreError::from)?;

        let mut cached_health: Option<crate::eoa::store::EoaHealth> = initial_health_json
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(TransactionStoreError::from)?;
        let mut prefetched_gap_replay = Some(initial_gap_replay);

        if manual_reset {
            tracing::info!("Manual reset scheduled, executing now");
            match self.store.reset_nonces(transaction_counts.latest).await {
                Err(TransactionStoreError::UnresolvedNonceReservations) => {
                    tracing::warn!("Deferring manual nonce reset until signed attempts settle");
                }
                Ok(()) => {
                    cached_tx_count = Some(transaction_counts.latest);
                    cached_health = None;
                    prefetched_gap_replay = None;
                }
                Err(e) => return Err(e.into()),
            }
        }

        let cached_transaction_count = match cached_tx_count {
            Some(cached_nonce) => cached_nonce,
            None => {
                tracing::warn!(
                    cached_transaction_count = transaction_counts.latest,
                    "Nonce sync required, store was uninitialized, updating cached transaction count with current chain transaction count"
                );
                self.store
                    .update_cached_transaction_count(transaction_counts.latest)
                    .await?;
                cached_health = None;
                transaction_counts.latest
            }
        };

        // A rollback or a stalled submitted suffix can contain many nonce gaps.
        // Recover existing wires on a separate bounded cadence; neither an RPC
        // error nor an accepted rebroadcast is counted as new useful work.
        self.replay_submitted_gap_with_cache(
            transaction_counts.latest,
            cached_transaction_count,
            prefetched_gap_replay,
            &mut cached_health,
        )
        .await?;

        // Only canonical nonce progress resets the stall clock. A sequencer's
        // preconfirmation can stay ahead indefinitely without inclusion.
        if transaction_counts.latest <= cached_transaction_count {
            let current_health = match cached_health.as_ref() {
                Some(health) => health,
                None => {
                    let loaded = self.get_eoa_health().await?;
                    cached_health.insert(loaded)
                }
            };
            let now = EoaExecutorStore::now();
            // No nonce progress - check if we should attempt gas bumping for stalled nonce
            let time_since_movement = now.saturating_sub(current_health.last_nonce_movement_at);

            // Check if EOA has sufficient funds before attempting gas bump
            let is_out_of_funds = current_health.balance <= current_health.balance_threshold;
            let balance = current_health.balance;
            let balance_threshold = current_health.balance_threshold;

            // These indexed counts cost one Redis round trip only after a
            // threshold is reached. Mined-but-unfinalized attempts and an idle
            // signer cannot justify replacement or a stuck-signer alert.
            let waiting = if time_since_movement > NONCE_STALL_LIMIT_MS
                || self.store.eoa_metrics.is_stuck(time_since_movement)
            {
                Some(
                    self.store
                        .get_nonce_work_counts(transaction_counts.latest)
                        .await?,
                )
            } else {
                None
            };
            if time_since_movement > NONCE_STALL_LIMIT_MS
                && waiting
                    .as_ref()
                    .is_some_and(|work| work.current_nonce_attempts > 0)
            {
                if is_out_of_funds {
                    tracing::warn!(
                        time_since_movement = time_since_movement,
                        stall_timeout = NONCE_STALL_LIMIT_MS,
                        balance = ?balance,
                        balance_threshold = ?balance_threshold,
                        "Nonce has been stalled, but EOA is out of funds - skipping gas bump"
                    );
                } else {
                    tracing::info!(
                        time_since_movement = time_since_movement,
                        stall_timeout = NONCE_STALL_LIMIT_MS,
                        current_chain_nonce = transaction_counts.latest,
                        cached_transaction_count = cached_transaction_count,
                        "Nonce has been stalled, attempting gas bump"
                    );

                    // Attempt gas bump for the next expected nonce
                    if let Err(e) = self
                        .attempt_gas_bump_for_stalled_nonce(transaction_counts.latest)
                        .await
                    {
                        tracing::warn!(
                            error = ?e,
                            bumped_nonce = transaction_counts.latest,
                            preconfirmed_nonce = transaction_counts.preconfirmed,
                            latest_nonce = transaction_counts.latest,
                            "Gas bump failed; preserving submitted intent for reconciliation"
                        );
                    }
                    // Gas bump may have updated balance_threshold or last_nonce_movement_at
                    cached_health = None;
                }
            }

            // Check if EOA is stuck and record metric using the clean EoaMetrics abstraction
            let time_since_movement_seconds = time_since_movement as f64 / 1000.0;
            if self.store.eoa_metrics.is_stuck(time_since_movement)
                && waiting.as_ref().is_some_and(|work| {
                    work.pending > 0 || work.borrowed > 0 || work.unmined_attempts > 0
                })
            {
                tracing::warn!(
                    time_since_movement = time_since_movement,
                    stuck_threshold = self.store.eoa_metrics.stuck_threshold_seconds,
                    eoa = ?self.eoa,
                    chain_id = self.chain_id,
                    out_of_funds = is_out_of_funds,
                    "EOA is stuck - nonce hasn't moved for too long"
                );

                // Record stuck EOA metric (low cardinality - only problematic EOAs) with out_of_funds status
                self.store.eoa_metrics.record_stuck_eoa(
                    self.eoa,
                    self.chain_id,
                    time_since_movement_seconds,
                    is_out_of_funds,
                );
            }

            tracing::debug!("No nonce progress, still going ahead with confirm flow");
        }

        tracing::info!(
            current_chain_nonce_latest = transaction_counts.latest,
            current_chain_nonce_preconfirmed = transaction_counts.preconfirmed,
            cached_transaction_count = cached_transaction_count,
            "Processing confirmations"
        );

        // Keep the consumed-count high-water mark as an allocator floor. A
        // lower observation activates exact-wire recovery above; it never opens
        // historical nonce slots for different intents.
        if transaction_counts.latest < cached_transaction_count {
            tracing::warn!(
                latest = transaction_counts.latest,
                cached_transaction_count,
                "Observed nonce rollback; preserving allocator floor and replaying retained wires"
            );
        } else if transaction_counts.latest > cached_transaction_count {
            self.store
                .update_cached_transaction_count(transaction_counts.latest)
                .await?;
            cached_health = None;
        }

        // Settlement polling has its own cadence; provisional nonce observation
        // above still frees the mempool window on every send cycle.
        let mut health = match cached_health {
            Some(health) => health,
            None => self.get_eoa_health().await?,
        };
        let now = EoaExecutorStore::now();
        if !dispatch::poll_due(now, health.last_finality_poll_at, health.fast_finality_poll) {
            return Ok(CleanupReport::default());
        }
        // Spend the hint before the continuity and receipt reads. An error, crash or incomplete
        // page leaves the ordinary interval for the next attempt.
        health.fast_finality_poll = false;
        health.last_finality_poll_at = now;
        self.store.update_health_data(&health).await?;
        // Check prior settled history even if this wallet currently has no
        // receipt candidates (for example latest nonce fell after a deep reorg).
        crate::finality::check_continuity(&self.chain)
            .await
            .map_err(crate::recovery::eoa_error)?;
        let candidate_count = measure_eoa(
            self.chain_id,
            ExecutorOperation::FinalityCandidates,
            receipt_candidate_count(&self.chain, self.eoa, transaction_counts.latest),
        )
        .await
        .map_err(|inner_error| EoaExecutorWorkerError::RpcError {
            message: "Finality candidate nonce unavailable".into(),
            inner_error,
        })?;
        let (waiting_txs, next_offset) = self
            .store
            .get_submitted_transaction_page(
                candidate_count,
                health.finality_scan_offset,
                MAX_RECEIPTS_PER_POLL,
            )
            .await?;
        if next_offset != health.finality_scan_offset {
            health.finality_scan_offset = next_offset;
            self.store.update_health_data(&health).await?;
        }
        if waiting_txs.is_empty() {
            return Ok(CleanupReport::default());
        }

        let requested = waiting_txs.len();
        let confirmed_txs =
            fetch_confirmed_transaction_receipts(self.chain_id, self.chain.provider(), waiting_txs)
                .await;

        // Process confirmed transactions
        let mut successes = Vec::new();
        // Block evidence is shared only within this cycle. Distinct blocks are
        // checked concurrently with a separate bound; no stale/global cache can
        // suppress continuity checks or cross endpoint/policy boundaries.
        let mut blocks = std::collections::HashMap::new();
        for tx in &confirmed_txs {
            use alloy::consensus::TxReceipt;
            if tx
                .receipt
                .inner
                .status_or_post_state()
                .as_eip658()
                .is_some()
            {
                blocks
                    .entry((tx.receipt.block_number, tx.receipt.block_hash))
                    .or_insert_with(|| tx.receipt.clone());
            }
        }
        let block_assessments: std::collections::HashMap<_, _> =
            futures::stream::iter(blocks.into_iter().map(|(key, receipt)| async move {
                (
                    key,
                    crate::finality::assess(&self.chain, receipt.transaction_hash, &receipt).await,
                )
            }))
            .buffer_unordered(FINALITY_RPC_CONCURRENCY)
            .collect()
            .await;
        // Queue a bounded number of terminal decisions together. Keep the
        // transaction, its receipt and its policy witness in the same future.
        let candidates = confirmed_txs.into_iter().filter_map(|tx| {
            use alloy::consensus::TxReceipt;
            if tx
                .receipt
                .inner
                .status_or_post_state()
                .as_eip658()
                .is_none()
            {
                return None;
            }
            let expected_hash = tx.receipt.transaction_hash;
            let key = (tx.receipt.block_number, tx.receipt.block_hash);
            let Some(assessment) = block_assessments.get(&key) else {
                return None;
            };
            let finality = match assessment {
                Ok(FinalityAssessment::Finalized(evidence)) => evidence.clone(),
                Ok(_) => return None, // Inclusion/orphaning never authorizes cleanup or a new nonce.
                Err(error) => {
                    tracing::warn!(transaction_id = tx.transaction_id, error = %error,
                        "Finality unavailable; preserving submitted identity");
                    return None;
                }
            };
            let (kind, id) = if tx.transaction_id == crate::eoa::store::NO_OP_TRANSACTION_ID {
                (
                    "eoa_noop",
                    format!(
                        "__engine_noop:{}:{:#x}:{}",
                        self.chain_id, self.eoa, tx.nonce
                    ),
                )
            } else {
                ("eoa", tx.transaction_id.clone())
            };
            Some(async move {
                if let Some(journal) = engine_core::recovery::global() {
                    let replay = format!("evm:{}:{:#x}:{}", self.chain_id, self.eoa, tx.nonce);
                    let matched = journal
                        .record_eoa_terminal(kind, &id, &replay, serde_json::json!({
                            "chainId": self.chain_id, "transactionHash": expected_hash,
                            "outcome": if tx.receipt.status() { "success" } else { "reverted" },
                            "finality": finality,
                        }))
                        .await
                        .map_err(crate::recovery::eoa_journal_error)?;
                    if !matched {
                        tracing::warn!(transaction_id = tx.transaction_id, "Receipt does not match the durable reservation; retaining submitted evidence");
                        return Ok::<_, EoaExecutorWorkerError>(None);
                    }
                }
                Ok(Some((tx, finality)))
            })
        });
        let mut settled =
            futures::stream::iter(candidates).buffered(dispatch::terminal_window(requested));
        while let Some(result) = settled.next().await {
            let Some((tx, finality)) = result? else {
                continue;
            };
            let receipt_data = match serde_json::to_string(&tx.receipt) {
                Ok(receipt_json) => receipt_json,
                Err(e) => {
                    tracing::warn!(
                        transaction_id = ?tx.transaction_id,
                        hash = tx.transaction_hash,
                        error = ?e,
                        "Failed to serialize receipt as JSON, using debug format"
                    );
                    format!("{:?}", tx.receipt)
                }
            };

            tracing::info!(
                transaction_id = ?tx.transaction_id,
                nonce = tx.nonce,
                hash = tx.transaction_hash,
                "Transaction confirmed"
            );

            successes.push(ConfirmedTransaction {
                nonce: tx.nonce,
                transaction_hash: tx.transaction_hash,
                transaction_id: tx.transaction_id,
                receipt: tx.receipt,
                receipt_serialized: receipt_data,
                finality,
            });
        }

        if successes.is_empty() {
            return Ok(CleanupReport::default());
        }
        let report = self
            .store
            .clean_submitted_transactions(
                &successes,
                transaction_counts,
                self.webhook_queue.clone(),
            )
            .await?;

        // Update health timestamp to reflect nonce movement from confirmations
        // even if latest hasn't caught up yet (e.g. flashblocks preconfirmed ahead of latest)
        let now = EoaExecutorStore::now();
        health.last_nonce_movement_at = now;
        health.last_confirmation_at = now;
        health.fast_finality_poll = dispatch::ReceiptPage {
            requested,
            settled: successes.len(),
            succeeded: report.moved_to_success,
            reverted: report.moved_to_failed,
            requeued: report.moved_to_pending,
            cross_nonce: !report.cross_nonce_violations.is_empty(),
            conflicting_hashes: !report.per_nonce_violations.is_empty(),
            unresolved: !report.nonces_without_receipts.is_empty(),
        }
        .fast_poll();
        if let Err(e) = self.store.update_health_data(&health).await {
            tracing::warn!(
                error = ?e,
                "Failed to update health timestamp after confirming transactions"
            );
        }

        Ok(report)
    }

    // ========== GAS BUMP METHODS ==========

    /// Attempt to gas bump a stalled transaction for the next expected nonce
    async fn attempt_gas_bump_for_stalled_nonce(
        &self,
        expected_nonce: u64,
    ) -> Result<bool, EoaExecutorWorkerError> {
        tracing::info!(
            nonce = expected_nonce,
            "Attempting gas bump for stalled nonce"
        );

        // Get all transaction IDs for this nonce
        let submitted_transactions = self
            .store
            .get_submitted_transactions_for_nonce(expected_nonce)
            .await?;

        // Never let one nonce outgrow the journal or the offline rebuild
        // group. Exact-wire replay and finality polling continue at the cap.
        if submitted_transactions.len() >= engine_core::recovery::MAX_REBUILD_ATTEMPTS {
            return Ok(false);
        }
        // Identify newest transaction and validate stall age via lightweight HMGET
        // before spending receipt RPCs on transactions that are ineligible for a bump.
        let newest_transaction = if submitted_transactions.len() == 1 {
            submitted_transactions.first()
        } else {
            submitted_transactions
                .iter()
                .max_by_key(|tx| tx.submitted_at)
        };

        let Some(newest_transaction) = newest_transaction else {
            tracing::warn!(
                nonce = expected_nonce,
                "Stalled nonce has no original request; preserving recovery evidence for reconciliation"
            );
            return Ok(false);
        };

        let Some((user_request, created_at)) = self
            .store
            .get_transaction_request_and_created_at(&newest_transaction.transaction_id)
            .await?
        else {
            tracing::warn!(
                nonce = expected_nonce,
                "Stalled nonce has no original request; preserving recovery evidence for reconciliation"
            );
            return Ok(false);
        };

        let transaction_id = &newest_transaction.transaction_id;
        tracing::info!(
            transaction_id = ?transaction_id,
            nonce = expected_nonce,
            "Found newest transaction for gas bump"
        );

        let delay = super::dispatch::replacement_delay_ms(submitted_transactions.len());
        let last_submission = created_at.max(newest_transaction.submitted_at);
        if EoaExecutorStore::now().saturating_sub(last_submission) < delay
            || !self.store.claim_replacement(expected_nonce, delay).await?
        {
            return Ok(false);
        }

        // A consumed nonce may briefly disagree with a receipt backend. Never
        // replace a canonically included attempt just because latest-count is stale.
        for attempt in &submitted_transactions {
            let Ok(hash) = attempt.transaction_hash.parse::<B256>() else {
                return Ok(false);
            };
            match self.chain.provider().get_transaction_receipt(hash).await {
                Ok(Some(receipt)) => {
                    match assess_receipt_finality(&self.chain, hash, &receipt).await {
                        Ok(FinalityAssessment::Orphaned) => {}
                        Ok(FinalityAssessment::Pending { canonical: false }) => {}
                        _ => return Ok(false),
                    }
                }
                Ok(None) => {}
                Err(_) => return Ok(false),
            }
        }

        // Build typed transaction -> manually bump -> sign
        let typed_tx = match self
            .build_typed_transaction(&user_request, expected_nonce)
            .await
        {
            Ok(tx) => tx,
            Err(e) => {
                // Check if this is a balance threshold issue during simulation
                if let EoaExecutorWorkerError::TransactionSimulationFailed { inner_error, .. } = &e
                {
                    if should_update_balance_threshold(inner_error)
                        && let Err(e) = self.update_balance_threshold().await
                    {
                        tracing::error!("Failed to update balance threshold: {}", e);
                    }
                } else if let EoaExecutorWorkerError::RpcError { inner_error, .. } = &e
                    && should_update_balance_threshold(inner_error)
                    && let Err(e) = self.update_balance_threshold().await
                {
                    tracing::error!("Failed to update balance threshold: {}", e);
                }
                // Check if nonce has moved ahead since we started the gas bump
                // This handles the race condition where the original transaction
                // confirmed between our initial nonce check and the gas bump attempt
                let fresh_transaction_counts = match self
                    .chain
                    .provider()
                    .get_transaction_counts_with_flashblocks_support(
                        self.eoa,
                        self.chain.use_pending_for_preconfirmation(),
                    )
                    .await
                {
                    Ok(counts) => counts,
                    Err(rpc_error) => {
                        tracing::warn!(
                            transaction_id = ?transaction_id,
                            nonce = expected_nonce,
                            error = ?e,
                            rpc_check_error = %engine_core::error::rpc_error_diagnostic(&rpc_error),
                            "Failed to build typed transaction for gas bump and also failed to check nonce"
                        );
                        return Err(e);
                    }
                };

                // If nonce has moved ahead, the transaction likely confirmed
                // Break out of gas bump flow and let regular confirmation flow handle it
                if fresh_transaction_counts.latest > expected_nonce {
                    tracing::info!(
                        transaction_id = ?transaction_id,
                        nonce = expected_nonce,
                        current_preconfirmed_nonce = fresh_transaction_counts.preconfirmed,
                        current_latest_nonce = fresh_transaction_counts.latest,
                        "Gas bump simulation failed after canonical nonce progress; returning to confirmation flow"
                    );

                    if let Ok(mut health) = self.get_eoa_health().await {
                        let now = EoaExecutorStore::now();
                        health.last_nonce_movement_at = now;
                        health.last_confirmation_at = now;
                        if let Err(update_err) = self.store.update_health_data(&health).await {
                            tracing::warn!(
                                error = ?update_err,
                                nonce = expected_nonce,
                                "Detected nonce movement but failed to refresh health data"
                            );
                        }
                    }
                    // Return success to break out of gas bump flow
                    // The regular confirmation flow will handle the confirmed transaction
                    return Ok(true);
                }

                tracing::warn!(
                    transaction_id = ?transaction_id,
                    nonce = expected_nonce,
                    current_preconfirmed_nonce = fresh_transaction_counts.preconfirmed,
                    current_latest_nonce = fresh_transaction_counts.latest,
                    error = ?e,
                    "Failed to build typed transaction for gas bump and nonce has not moved ahead"
                );
                return Err(e);
            }
        };
        let Some(bumped_typed_tx) =
            self.apply_gas_bump_to_typed_transaction(typed_tx, 120, &user_request)
        else {
            tracing::info!(
                transaction_id = ?transaction_id,
                nonce = expected_nonce,
                "Caller fee ceiling leaves no permitted increase; preserving submitted intent"
            );
            return Ok(false);
        };
        // KMS can return a different signature for identical fees. Check
        // prices against the latest durable wire before requesting one.
        if let Some(journal) = engine_core::recovery::global() {
            let replay = format!("evm:{}:{:#x}:{expected_nonce}", self.chain_id, self.eoa);
            let retained = journal
                .latest_eoa_attempt(transaction_id, &replay)
                .await
                .map_err(crate::recovery::eoa_journal_error)?
                .ok_or_else(|| crate::recovery::eoa_required("Missing prior EVM attempt"))?;
            let prior = crate::recovery::decode_retained_evm(&retained, expected_nonce)?;
            crate::recovery::validate_eoa_wire(&user_request, &prior)?;
            let old = (prior.max_fee_per_gas(), prior.max_priority_fee_per_gas());
            let new = (
                bumped_typed_tx.max_fee_per_gas(),
                bumped_typed_tx.max_priority_fee_per_gas(),
            );
            if new.1.is_some() != old.1.is_some() || new.0 < old.0 || new.1 < old.1 || new == old {
                return Ok(false);
            }
        }
        let bumped_tx = match self
            .sign_transaction(bumped_typed_tx, &user_request.signing_credential)
            .await
        {
            Ok(tx) => tx,
            Err(e) => {
                tracing::warn!(
                    transaction_id = ?transaction_id,
                    nonce = expected_nonce,
                    error = ?e,
                    "Failed to sign transaction for gas bump"
                );
                return Err(e);
            }
        };

        // The journal is the authority. A refused grant must leave no
        // Redis evidence. Gap replay repairs a crash after the grant.
        self.authorize_while_owned(crate::recovery::before_eoa(&user_request, &bumped_tx))
            .await?;
        let fresh = self
            .store
            .add_gas_bump_attempt(
                &SubmittedTransactionDehydrated {
                    nonce: expected_nonce,
                    transaction_hash: bumped_tx.hash().to_string(),
                    transaction_id: transaction_id.clone(),
                    submitted_at: EoaExecutorStore::now(),
                    queued_at: created_at,
                },
                bumped_tx.clone(),
            )
            .await?;

        if !fresh {
            return Ok(false);
        }
        self.store.ensure_eoa_lock_owned().await?;
        match self.broadcast_signed(bumped_tx).await {
            Ok(_) => {
                tracing::info!(
                    transaction_id = ?transaction_id,
                    nonce = expected_nonce,
                    "Successfully sent gas bumped transaction"
                );
                Ok(true)
            }
            Err(e) => {
                tracing::warn!(
                    transaction_id = ?transaction_id,
                    nonce = expected_nonce,
                    error = %engine_core::error::rpc_error_diagnostic(&e),
                    "Failed to send gas bumped transaction"
                );
                // Don't fail the worker, just log the error
                Err(EoaExecutorWorkerError::RpcError {
                    message: String::from("Failed to send gas bumped transaction"),
                    inner_error: e.to_engine_error(&self.chain),
                })
            }
        }
    }
}
