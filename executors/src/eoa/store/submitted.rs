use std::{
    collections::{BTreeMap, HashMap, HashSet},
    ops::Deref,
    sync::Arc,
};

use serde::{Deserialize, Serialize};
use twmq::redis::{Pipeline, aio::MultiplexedConnection};

use crate::{
    TransactionCounts,
    eoa::{
        EoaExecutorStore, EoaTransactionRequest,
        events::EoaExecutorEvent,
        store::{
            ConfirmedTransaction, EoaExecutorStoreKeys, NO_OP_TRANSACTION_ID,
            TransactionStoreError, atomic::SafeRedisTransaction,
        },
    },
    metrics::{EoaMetrics, calculate_duration_seconds, current_timestamp_ms},
    webhook::{WebhookJobHandler, queue_webhook_envelopes},
};

#[derive(Debug, Clone)]
pub struct SubmittedTransaction {
    pub data: SubmittedTransactionDehydrated,
    pub user_request: EoaTransactionRequest,
}

impl Deref for SubmittedTransaction {
    type Target = SubmittedTransactionDehydrated;
    fn deref(&self) -> &Self::Target {
        &self.data
    }
}

#[derive(Debug, Clone)]
pub struct SubmittedNoopTransaction {
    pub nonce: u64,
    pub transaction_hash: String,
}

/// String representation is: {transaction_hash}:{transaction_id}:{queued_at}:{submitted_at}
pub type SubmittedTransactionStringWithNonce = (String, u64);

impl SubmittedNoopTransaction {
    pub fn to_redis_string_with_nonce(&self) -> SubmittedTransactionStringWithNonce {
        (
            format!("{}:{}:0:0", self.transaction_hash, NO_OP_TRANSACTION_ID),
            self.nonce,
        )
    }

    pub fn to_legacy_redis_string_with_nonce(&self) -> SubmittedTransactionStringWithNonce {
        (
            format!("{}:{}:0", self.transaction_hash, NO_OP_TRANSACTION_ID),
            self.nonce,
        )
    }
}

#[derive(Debug, Clone)]
pub enum SubmittedTransactionHydrated {
    Noop(SubmittedNoopTransaction),
    Real(SubmittedTransaction),
}

impl SubmittedTransactionHydrated {
    pub fn hash(&self) -> &str {
        match self {
            SubmittedTransactionHydrated::Noop(tx) => &tx.transaction_hash,
            SubmittedTransactionHydrated::Real(tx) => &tx.transaction_hash,
        }
    }

    pub fn nonce(&self) -> u64 {
        match self {
            SubmittedTransactionHydrated::Noop(tx) => tx.nonce,
            SubmittedTransactionHydrated::Real(tx) => tx.nonce,
        }
    }

    pub fn transaction_id(&self) -> &str {
        match self {
            SubmittedTransactionHydrated::Noop(_) => NO_OP_TRANSACTION_ID,
            SubmittedTransactionHydrated::Real(tx) => &tx.transaction_id,
        }
    }

    pub fn to_redis_string_with_nonce(&self) -> SubmittedTransactionStringWithNonce {
        match self {
            SubmittedTransactionHydrated::Noop(tx) => tx.to_redis_string_with_nonce(),
            SubmittedTransactionHydrated::Real(tx) => tx.to_redis_string_with_nonce(),
        }
    }

    pub fn to_legacy_redis_string_with_nonce(&self) -> SubmittedTransactionStringWithNonce {
        match self {
            SubmittedTransactionHydrated::Noop(tx) => tx.to_legacy_redis_string_with_nonce(),
            SubmittedTransactionHydrated::Real(tx) => tx.to_legacy_redis_string_with_nonce(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmittedTransactionDehydrated {
    pub nonce: u64,
    pub transaction_hash: String,
    pub transaction_id: String,
    pub submitted_at: u64,
    pub queued_at: u64,
}

impl SubmittedTransactionDehydrated {
    pub fn from_redis_strings(redis_strings: &[SubmittedTransactionStringWithNonce]) -> Vec<Self> {
        redis_strings
            .iter()
            .filter_map(|(member, nonce)| {
                let parsed = Self::from_redis_string(member, *nonce);
                if parsed.is_none() {
                    tracing::warn!(
                        nonce,
                        member_bytes = member.len(),
                        member_preview = %member.chars().take(256).collect::<String>(),
                        "Ignoring malformed EOA submitted member; reconcile the retained journal before removing it"
                    );
                }
                parsed
            })
            .collect()
    }

    fn from_redis_string(member: &str, nonce: u64) -> Option<Self> {
        let parts: Vec<_> = member.split(':').collect();
        let (hash, id, queued, submitted) = match parts.as_slice() {
            ["v2", hash, id, queued, submitted] => {
                let bytes = hex::decode(id).ok()?;
                let decoded = String::from_utf8(bytes).ok()?;
                // Canonical encoding is needed to remove this exact member later.
                if !decoded.contains(':') || hex::encode(decoded.as_bytes()) != *id {
                    return None;
                }
                (*hash, decoded, *queued, *submitted)
            }
            [hash, id, queued] => (*hash, (*id).to_owned(), *queued, "0"),
            [hash, id, queued, submitted] => (*hash, (*id).to_owned(), *queued, *submitted),
            _ => return None,
        };
        Some(Self {
            transaction_hash: hash.to_owned(),
            transaction_id: id,
            nonce,
            queued_at: queued.parse().ok()?,
            submitted_at: submitted.parse().ok()?,
        })
    }

    /// Returns the string representation of the submitted transaction with the nonce
    ///
    /// This is used to add the transaction to the submitted state in Redis
    ///
    /// The format is:
    ///
    /// ```text
    /// hash:transaction_id:queued_at
    /// ```
    ///
    /// The nonce is the value of the transaction in the submitted state, and is used as the score of the submitted zset
    pub fn to_redis_string_with_nonce(&self) -> SubmittedTransactionStringWithNonce {
        (
            if self.transaction_id.contains(':') {
                format!(
                    "v2:{}:{}:{}:{}",
                    self.transaction_hash,
                    hex::encode(self.transaction_id.as_bytes()),
                    self.queued_at,
                    self.submitted_at
                )
            } else {
                format!(
                    "{}:{}:{}:{}",
                    self.transaction_hash, self.transaction_id, self.queued_at, self.submitted_at
                )
            },
            self.nonce,
        )
    }

    pub fn to_legacy_redis_string_with_nonce(&self) -> SubmittedTransactionStringWithNonce {
        (
            format!(
                "{}:{}:{}",
                self.transaction_hash, self.transaction_id, self.queued_at
            ),
            self.nonce,
        )
    }
}

static SUBMITTED_NONCE_GROUPS_SCRIPT: std::sync::LazyLock<twmq::redis::Script> =
    std::sync::LazyLock::new(|| {
        twmq::redis::Script::new(
            r#"
            -- Process a prefix of whole groups. Large pages must make
            -- progress without dropping any sibling of a winning hash.
            local total = 0
            local rows = {}
            for _, nonce in ipairs(ARGV) do
                local size = redis.call('ZCOUNT', KEYS[1], nonce, nonce)
                if size > 4096 then return redis.error_reply('Oversized legacy nonce group requires offline repair') end
                if total + size > 4096 then break end
                total = total + size
                local group = redis.call('ZRANGEBYSCORE', KEYS[1], nonce, nonce, 'WITHSCORES')
                for _, value in ipairs(group) do rows[#rows + 1] = value end
            end
            return {rows, redis.call('GET', KEYS[2]), redis.call('GET', KEYS[3])}
        "#,
        )
    });

pub struct CleanSubmittedTransactions<'a> {
    pub transaction_counts: TransactionCounts,
    pub confirmed_transactions: &'a [ConfirmedTransaction],
    pub keys: &'a EoaExecutorStoreKeys,
    pub webhook_queue: Arc<twmq::Queue<WebhookJobHandler>>,
    pub eoa_metrics: &'a EoaMetrics,
    pub completed_transaction_ttl_seconds: u64,
}

impl<'a> CleanSubmittedTransactions<'a> {
    /// Collect Redis submitted-zset members and hash-to-id key to remove in batch
    fn collect_submitted_removal(
        &self,
        tx: &SubmittedTransactionHydrated,
        zrem_members: &mut Vec<String>,
        del_hash_keys: &mut Vec<String>,
    ) {
        let (submitted_tx_redis_string, _nonce) = tx.to_redis_string_with_nonce();
        zrem_members.push(submitted_tx_redis_string);

        // Also remove the legacy formatted key if present
        let (submitted_tx_legacy_redis_string, _nonce) = tx.to_legacy_redis_string_with_nonce();
        zrem_members.push(submitted_tx_legacy_redis_string);

        del_hash_keys.push(self.keys.transaction_hash_to_id_key_name(tx.hash()));
    }
}

pub struct CleanAndGetRecycledNonces<'a> {
    pub keys: &'a EoaExecutorStoreKeys,
}

#[derive(Debug, Default)]
pub struct CleanupReport {
    pub total_hashes_processed: usize,
    pub unique_transaction_ids: usize,
    pub noop_count: usize,
    pub moved_to_success: usize,
    pub moved_to_failed: usize,
    pub moved_to_pending: usize,

    /// Any transaction ID values that have multiple nonces in the submitted state
    pub cross_nonce_violations: Vec<(String, Vec<u64>)>, // (transaction_id, nonces)

    /// Any nonces that have multiple confirmations (very rare, indicates re-org)
    pub per_nonce_violations: Vec<(u64, Vec<String>)>, // (nonce, confirmed_hashes)

    /// Nonces with no known receipt; they remain unresolved, not proven replaced.
    pub nonces_without_receipts: Vec<(u64, Vec<String>)>, // (nonce, hashes)
}

/// This operation takes receipts and RPC transaction counts (exclusive next nonces).
///
/// It fetches only nonce groups referenced by finalized receipts. A stale
/// latest or pending count cannot invalidate a finalized receipt.
/// A bounded group read prevents unrelated retained history from being hydrated.
/// For each nonce:
/// - it will go through all the hashes for that nonce
/// - a receipt ends the intent as success or failure according to its execution status
/// - if a different intent has a receipt at the same nonce, it may be moved to pending
/// - if no receipt proves what consumed the nonce, it stays submitted for reconciliation
///
/// It will also deduplicate transactions by ID, so if any of the hashes for that ID are in the confirmed transactions,
/// this hash will not be moved back to pending.
///
/// ***IMPORTANT***: This should not happen with different nonces. A transaction ID should only appear once in the submitted state.
/// Multiple submissions for the same transaction ID with different nonces can cause duplicate transactions
/// Multiple submissions for the same transaction ID with the same nonce is fine, because this indicated gas bumps.
impl SafeRedisTransaction for CleanSubmittedTransactions<'_> {
    type ValidationData = (Vec<SubmittedTransactionHydrated>, Option<u64>, Option<u64>);
    type OperationResult = CleanupReport;

    fn name(&self) -> &str {
        "clean submitted transactions"
    }

    fn watch_keys(&self) -> Vec<String> {
        vec![
            self.keys.submitted_transactions_zset_name(),
            self.keys.last_transaction_count_key_name(),
            self.keys.optimistic_transaction_count_key_name(),
        ]
    }

    async fn validation(
        &self,
        conn: &mut MultiplexedConnection,
        store: &EoaExecutorStore,
    ) -> Result<Self::ValidationData, TransactionStoreError> {
        for confirmed in self.confirmed_transactions {
            if confirmed.receipt.transaction_hash.to_string() != confirmed.transaction_hash
                || confirmed.receipt.block_number != Some(confirmed.finality.block_number)
                || confirmed.receipt.block_hash != Some(confirmed.finality.block_hash)
                || confirmed.finality.checkpoint_number < confirmed.finality.block_number
            {
                return Err(TransactionStoreError::InternalError {
                    message: "Finality evidence does not match the receipt".into(),
                });
            }
        }
        // Only nonce groups with positive finalized evidence can change. Do not
        // hydrate an entire retained history while waiting for the chain head.
        // The zset stays WATCHed through the later EXEC, so membership cannot
        // change between this read and terminal/replacement cleanup.
        let nonces: std::collections::BTreeSet<_> = self
            .confirmed_transactions
            .iter()
            .map(|tx| tx.nonce)
            .collect();
        if nonces.is_empty() {
            return Ok((Vec::new(), None, None));
        }
        if nonces
            .last()
            .is_some_and(|n| *n >= crate::eoa::nonce::MAX_CURSOR)
        {
            return Err(TransactionStoreError::InternalError {
                message: "Finalized nonce exceeds the exact cursor range".into(),
            });
        }
        let mut query = SUBMITTED_NONCE_GROUPS_SCRIPT.prepare_invoke();
        query
            .key(self.keys.submitted_transactions_zset_name())
            .key(self.keys.last_transaction_count_key_name())
            .key(self.keys.optimistic_transaction_count_key_name());
        for nonce in nonces {
            query.arg(nonce);
        }
        let (submitted_txs, consumed, optimistic): (
            Vec<SubmittedTransactionStringWithNonce>,
            Option<u64>,
            Option<u64>,
        ) = query.invoke_async(conn).await?;
        let submitted_txs = SubmittedTransactionDehydrated::from_redis_strings(&submitted_txs);
        let hydrated = store.hydrate_all_submitted(submitted_txs).await?;
        Ok((hydrated, consumed, optimistic))
    }

    fn operation(
        &self,
        pipeline: &mut Pipeline,
        (submitted_txs, consumed, optimistic): Self::ValidationData,
    ) -> Self::OperationResult {
        let now = current_timestamp_ms();
        let now_str = now.to_string();
        let submitted_key = self.keys.submitted_transactions_zset_name();
        let ttl_seconds = self.completed_transaction_ttl_seconds as i64;

        // Evidence is applicable only to the exact retained hash/ID/nonce.
        // A repeated terminal receipt has no remaining member and is a no-op.
        let members: HashSet<_> = submitted_txs
            .iter()
            .map(|tx| (tx.hash(), tx.transaction_id(), tx.nonce()))
            .collect();
        let confirmed: Vec<_> = self
            .confirmed_transactions
            .iter()
            .filter(|tx| {
                members.contains(&(
                    tx.transaction_hash.as_str(),
                    tx.transaction_id.as_str(),
                    tx.nonce,
                ))
            })
            .collect();
        let confirmed_hashes: HashSet<&str> = confirmed
            .iter()
            .map(|tx| tx.transaction_hash.as_str())
            .collect();

        let confirmed_ids: HashMap<&str, &ConfirmedTransaction> = confirmed
            .iter()
            .filter(|tx| tx.transaction_id != NO_OP_TRANSACTION_ID)
            .map(|tx| (tx.transaction_id.as_str(), *tx))
            .collect();

        // Publish the strongest matching receipt and its removal together.
        // No count hint, unrelated hash, or replayed receipt can advance the
        // allocator. A revert and a NOOP consume a nonce just like a success.
        if let Some(highest) = confirmed.iter().map(|tx| tx.nonce).max() {
            let floor = highest + 1; // bounded in validation, including nonce zero
            let next = floor.max(consumed.unwrap_or_default());
            if consumed != Some(next) {
                pipeline.set(self.keys.last_transaction_count_key_name(), next);
            }
            if optimistic.is_none_or(|cursor| cursor < next) {
                pipeline.set(self.keys.optimistic_transaction_count_key_name(), next);
            }
        }

        // Nonce progress alone cannot identify which transaction executed. RPC
        // receipt lag/outages must not cause an intent to be sent at a new nonce.
        let nonces_with_receipts: HashSet<u64> = submitted_txs
            .iter()
            .filter(|tx| confirmed_hashes.contains(tx.hash()))
            .map(|tx| tx.nonce())
            .collect();

        // Detect violations
        let mut report = detect_violations(&submitted_txs, &confirmed_hashes);

        // Process every hash and track unique IDs
        let mut processed_ids = HashSet::new();

        let mut replaced_transactions = Vec::with_capacity(submitted_txs.len());
        let mut zrem_members = Vec::with_capacity(submitted_txs.len() * 2);
        let mut del_hash_keys = Vec::with_capacity(submitted_txs.len());

        for tx in &submitted_txs {
            let tx_nonce = tx.nonce();

            // Do business logic only once per unique transaction_id
            let is_first_occurrence = processed_ids.insert(tx.transaction_id());

            if is_first_occurrence {
                match (tx.transaction_id(), confirmed_ids.get(tx.transaction_id())) {
                    // if the transaction id is noop, we don't do anything but still clean up
                    (NO_OP_TRANSACTION_ID, _) => {
                        if nonces_with_receipts.contains(&tx_nonce) {
                            report.noop_count += 1;
                        }
                    }

                    // A mined revert consumes the nonce just like success. It is
                    // terminal for this intent and must never recycle or retry it.
                    (id, Some(confirmed_tx)) => {
                        let data_key_name = self.keys.transaction_data_key_name(id);
                        let succeeded = confirmed_tx.receipt.status();
                        let finality_json = serde_json::to_string(&confirmed_tx.finality)
                            .expect("finality evidence contains only serializable primitives");

                        if succeeded {
                            pipeline.hset_multiple(
                                &data_key_name,
                                &[
                                    ("status", "confirmed"),
                                    ("completed_at", now_str.as_str()),
                                    ("receipt", confirmed_tx.receipt_serialized.as_str()),
                                    ("finality", finality_json.as_str()),
                                ],
                            );
                        } else {
                            pipeline.hset_multiple(
                                &data_key_name,
                                &[
                                    ("status", "failed"),
                                    ("failure_reason", "Transaction reverted on-chain"),
                                    ("completed_at", now_str.as_str()),
                                    ("receipt", confirmed_tx.receipt_serialized.as_str()),
                                    ("finality", finality_json.as_str()),
                                ],
                            );
                        }

                        // Add TTL expiration
                        pipeline.expire(&data_key_name, ttl_seconds);
                        pipeline.expire(self.keys.transaction_attempts_list_name(id), ttl_seconds);

                        if let SubmittedTransactionHydrated::Real(tx) = tx {
                            // This measures time to inclusion for either execution outcome.
                            let queued_to_mined_duration =
                                calculate_duration_seconds(tx.queued_at, now);
                            // Record metrics using the clean EoaMetrics abstraction
                            self.eoa_metrics.record_transaction_confirmed(
                                self.keys.eoa,
                                self.keys.chain_id,
                                queued_to_mined_duration,
                            );
                            if !tx.user_request.webhook_options.is_empty() {
                                let event = EoaExecutorEvent {
                                    transaction_id: tx.transaction_id.clone(),
                                    address: tx.user_request.from,
                                };

                                let mut tx_context = self
                                    .webhook_queue
                                    .transaction_context_from_pipeline(pipeline);
                                let queued = if succeeded {
                                    queue_webhook_envelopes(
                                        event.transaction_confirmed_envelope(
                                            (*confirmed_tx).clone(),
                                        ),
                                        tx.user_request.webhook_options.clone(),
                                        &mut tx_context,
                                        self.webhook_queue.clone(),
                                    )
                                } else {
                                    queue_webhook_envelopes(
                                        event
                                            .transaction_reverted_envelope((*confirmed_tx).clone()),
                                        tx.user_request.webhook_options.clone(),
                                        &mut tx_context,
                                        self.webhook_queue.clone(),
                                    )
                                };
                                if let Err(e) = queued {
                                    tracing::error!(
                                        "Failed to queue webhook for confirmed transaction: {}",
                                        e
                                    );
                                }
                            }
                        }

                        if succeeded {
                            report.moved_to_success += 1;
                        } else {
                            report.moved_to_failed += 1;
                        }
                    }

                    // SCENARIO 2: Transaction ID was NOT confirmed - check if we should replace it
                    _ => {
                        if let SubmittedTransactionHydrated::Real(tx) = tx {
                            // Only move to pending (replaced) if it's within the latest transaction count range
                            // This prevents false replacements due to flashblocks propagation delays
                            if tx_nonce < self.transaction_counts.latest
                                && nonces_with_receipts.contains(&tx_nonce)
                            {
                                // zadd_multiple expects (score, member)
                                replaced_transactions
                                    .push((tx.queued_at, tx.transaction_id.clone()));

                                if !tx.user_request.webhook_options.is_empty() {
                                    let event = EoaExecutorEvent {
                                        transaction_id: tx.transaction_id.clone(),
                                        address: tx.user_request.from,
                                    };

                                    let success_envelope =
                                        event.transaction_replaced_envelope(tx.data.clone());

                                    let mut tx_context = self
                                        .webhook_queue
                                        .transaction_context_from_pipeline(pipeline);
                                    if let Err(e) = queue_webhook_envelopes(
                                        success_envelope,
                                        tx.user_request.webhook_options.clone(),
                                        &mut tx_context,
                                        self.webhook_queue.clone(),
                                    ) {
                                        tracing::error!(
                                            "Failed to queue webhook for replaced transaction: {}",
                                            e
                                        );
                                    }
                                }

                                report.moved_to_pending += 1;
                            } else {
                                // Transaction is beyond latest confirmed nonce, keep it in submitted state
                                // This happens when preconfirmed > latest due to flashblocks
                                tracing::debug!(
                                    transaction_id = tx.transaction_id,
                                    transaction_hash = tx.transaction_hash,
                                    tx_nonce = tx_nonce,
                                    latest_confirmed_nonce = self.transaction_counts.latest,
                                    preconfirmed_nonce = self.transaction_counts.preconfirmed,
                                    "Keeping transaction submitted until a receipt proves its outcome or replacement"
                                );
                                // Don't increment any counter - transaction stays in submitted state
                                // Note: We still need to check if we should clean up this hash below
                            }
                        }
                    }
                }
            }

            // Redis cleanup logic: Clean up hashes based on transaction-level decisions
            match (tx.transaction_id(), confirmed_ids.get(tx.transaction_id())) {
                // SCENARIO 1: Transaction ID was confirmed - remove ALL hashes (even if beyond latest due to flashblocks)
                (_, Some(_)) => {
                    self.collect_submitted_removal(tx, &mut zrem_members, &mut del_hash_keys);
                }
                // A NOOP is still a signed nonce reservation. Counts alone are
                // provisional; retain it until its nonce has final receipt proof.
                (NO_OP_TRANSACTION_ID, _) => {
                    if nonces_with_receipts.contains(&tx_nonce) {
                        self.collect_submitted_removal(tx, &mut zrem_members, &mut del_hash_keys);
                    }
                }
                // SCENARIO 2: Transaction ID was NOT confirmed - only clean up if within latest confirmed nonce range
                _ => {
                    if let SubmittedTransactionHydrated::Real(_) = tx {
                        if tx_nonce < self.transaction_counts.latest
                            && nonces_with_receipts.contains(&tx_nonce)
                        {
                            self.collect_submitted_removal(
                                tx,
                                &mut zrem_members,
                                &mut del_hash_keys,
                            );
                        }
                        // If beyond latest confirmed nonce, keep in submitted state (don't clean up)
                    }
                }
            }
        }

        if !zrem_members.is_empty() {
            pipeline.zrem(&submitted_key, &zrem_members);
        }
        if !del_hash_keys.is_empty() {
            pipeline.del(&del_hash_keys);
        }

        if !replaced_transactions.is_empty() {
            pipeline.zadd_multiple(
                self.keys.pending_transactions_zset_name(),
                &replaced_transactions,
            );
        }

        // Finalize report stats
        report.total_hashes_processed = submitted_txs.len();
        report.unique_transaction_ids = processed_ids.len();

        report
    }
}

fn detect_violations(
    submitted_txs: &[SubmittedTransactionHydrated],
    confirmed_hashes: &HashSet<&str>,
) -> CleanupReport {
    let mut report = CleanupReport::default();
    let mut txs_by_nonce: BTreeMap<u64, Vec<&SubmittedTransaction>> = BTreeMap::new();
    let mut transaction_id_to_nonces: HashMap<&str, Vec<u64>> = HashMap::new();

    // Group real submitted transactions directly without intermediate Vec
    for tx in submitted_txs {
        if let SubmittedTransactionHydrated::Real(tx) = tx {
            txs_by_nonce.entry(tx.nonce).or_default().push(tx);
            transaction_id_to_nonces
                .entry(&tx.transaction_id)
                .or_default()
                .push(tx.nonce);
        }
    }

    // Check cross-nonce violations in place
    for (transaction_id, mut unique_nonces) in transaction_id_to_nonces {
        unique_nonces.sort_unstable();
        unique_nonces.dedup();
        if unique_nonces.len() > 1 {
            report
                .cross_nonce_violations
                .push((transaction_id.to_string(), unique_nonces));
        }
    }

    // Check per-nonce violations and nonces without receipts in a single pass
    for (nonce, txs) in txs_by_nonce {
        let confirmed_hashes_for_nonce: Vec<String> = txs
            .iter()
            .filter(|tx| confirmed_hashes.contains(tx.transaction_hash.as_str()))
            .map(|tx| tx.transaction_hash.clone())
            .collect();

        if confirmed_hashes_for_nonce.len() > 1 {
            report
                .per_nonce_violations
                .push((nonce, confirmed_hashes_for_nonce));
        } else if confirmed_hashes_for_nonce.is_empty() {
            let hashes: Vec<String> = txs.iter().map(|tx| tx.transaction_hash.clone()).collect();
            report.nonces_without_receipts.push((nonce, hashes));
        }
    }

    report
}

pub struct RecyclePlan {
    next: u64,
    holes: Vec<u64>,
    consumed: Option<u64>,
    change_cursor: bool,
}

impl SafeRedisTransaction for CleanAndGetRecycledNonces<'_> {
    type ValidationData = RecyclePlan;
    type OperationResult = Vec<u64>;

    fn name(&self) -> &str {
        "clean and get recycled nonces"
    }

    fn watch_keys(&self) -> Vec<String> {
        vec![
            self.keys.recycled_nonces_zset_name(),
            self.keys.last_transaction_count_key_name(),
            self.keys.optimistic_transaction_count_key_name(),
            self.keys.submitted_transactions_zset_name(),
            self.keys.borrowed_transactions_hashmap_name(),
        ]
    }

    async fn validation(
        &self,
        conn: &mut MultiplexedConnection,
        _store: &EoaExecutorStore,
    ) -> Result<Self::ValidationData, TransactionStoreError> {
        // Pipeline all 5 independent reads within the same WATCH window
        let (
            highest_submitted,
            borrowed,
            cached_tx_count,
            recycled_nonces,
            current_optimistic_tx_count,
        ): (
            Vec<SubmittedTransactionStringWithNonce>,
            Vec<(String, String)>,
            Option<u64>,
            Vec<(u64, u64)>,
            Option<u64>,
        ) = twmq::redis::pipe()
            .zrange_withscores(self.keys.submitted_transactions_zset_name(), -1, -1)
            .hgetall(self.keys.borrowed_transactions_hashmap_name())
            .get(self.keys.last_transaction_count_key_name())
            .zrange_withscores(self.keys.recycled_nonces_zset_name(), 0, -1)
            .get(self.keys.optimistic_transaction_count_key_name())
            .query_async(conn)
            .await?;

        let mut occupied = std::collections::HashSet::new();
        let mut highest = highest_submitted.first().map(|tx| tx.1);
        for (id, value) in borrowed {
            let tx = super::BorrowedTransactionData::from_field(id, &value)?;
            let nonce = alloy::consensus::Transaction::nonce(&tx.signed_transaction);
            highest = highest.max(Some(nonce));
            if !recycled_nonces.is_empty() {
                occupied.insert(nonce);
            }
        }

        // Old unfinalized receipts can outlive newer settled ones. Always
        // include the observed consumed count, even when old reservations remain;
        // otherwise cleanup rewinds allocation into already-bound replay keys.
        let Some(count) = cached_tx_count else {
            return Err(TransactionStoreError::NonceSyncRequired {
                eoa: self.keys.eoa,
                chain_id: self.keys.chain_id,
            });
        };
        let invalid = || TransactionStoreError::InternalError {
            message: "Inconsistent or out-of-range nonce reservations".into(),
        };
        let floor = crate::eoa::nonce::cleanup(count, highest).ok_or_else(invalid)?;
        // Absence of a projection is not evidence that a nonce was released.
        // Only an explicitly recycled, contiguous trailing suffix can lower
        // the cursor. Never cross a consumed or still-reserved position.
        let mut next = current_optimistic_tx_count.unwrap_or(floor).max(floor);
        if next > crate::eoa::nonce::MAX_CURSOR {
            return Err(invalid());
        }
        for &(nonce, _) in recycled_nonces.iter().rev() {
            if nonce < floor || nonce.saturating_add(1) < next {
                break;
            }
            if nonce.checked_add(1) == Some(next) {
                next = nonce;
            }
        }
        let mut holes = Vec::new();
        let mut remove_consumed = false;
        for (nonce, score) in recycled_nonces {
            if nonce != score || nonce >= crate::eoa::nonce::MAX_CURSOR {
                return Err(invalid());
            }
            remove_consumed |= nonce < count;
            if crate::eoa::nonce::recyclable(count, next, nonce) {
                if occupied.contains(&nonce) {
                    return Err(invalid());
                }
                holes.push(nonce);
            }
        }
        // Legacy recycled entries may only fill genuine gaps. Check the
        // submitted set in this same WATCH window, only for surviving holes.
        if !holes.is_empty() {
            let mut pipe = twmq::redis::pipe();
            let key = self.keys.submitted_transactions_zset_name();
            for n in &holes {
                pipe.zcount(&key, n, n);
            }
            let active: Vec<u64> = pipe.query_async(conn).await?;
            if active.len() != holes.len() || active.iter().any(|count| *count != 0) {
                return Err(invalid());
            }
        }
        Ok(RecyclePlan {
            next,
            holes,
            consumed: remove_consumed.then_some(count),
            change_cursor: current_optimistic_tx_count != Some(next),
        })
    }

    fn operation(
        &self,
        pipeline: &mut Pipeline,
        plan: Self::ValidationData,
    ) -> Self::OperationResult {
        let key = self.keys.recycled_nonces_zset_name();
        pipeline.zrembyscore(&key, plan.next.saturating_sub(1), "+inf");
        if let Some(consumed) = plan.consumed {
            pipeline.zrembyscore(&key, "-inf", format!("({consumed}"));
        }
        if plan.change_cursor {
            pipeline.set(self.keys.optimistic_transaction_count_key_name(), plan.next);
        }
        plan.holes
    }
}

#[cfg(test)]
#[path = "submitted_member_tests.rs"]
mod member_tests;
