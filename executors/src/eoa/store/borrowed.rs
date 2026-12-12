use std::{collections::HashSet, sync::Arc};

use twmq::Queue;
use twmq::redis::{AsyncCommands, Pipeline, aio::MultiplexedConnection};

use crate::eoa::EoaExecutorStore;
use crate::eoa::{
    events::EoaExecutorEvent,
    store::{
        EoaExecutorStoreKeys, TransactionStoreError, atomic::SafeRedisTransaction,
        submitted::SubmittedTransaction,
    },
};
use crate::metrics::{EoaMetrics, calculate_duration_seconds, current_timestamp_ms};
use crate::webhook::{WebhookJobHandler, queue_webhook_envelopes};

#[derive(Debug, Clone)]
pub enum SubmissionResultType {
    Success,
    /// Restore submitted projection without asserting a new network send.
    Reconcile,
    /// Dispatch returned an error; preserve the exact borrowed signed bytes.
    Uncertain,
}

/// Result of a submission attempt
#[derive(Debug, Clone)]
pub struct SubmissionResult {
    pub transaction: SubmittedTransaction,
    pub result: SubmissionResultType,
}

impl SubmissionResult {
    pub fn transaction_id(&self) -> &str {
        &self.transaction.transaction_id
    }
}

/// Batch operation to process borrowed transactions
pub struct ProcessBorrowedTransactions<'a> {
    pub results: Vec<SubmissionResult>,
    pub keys: &'a EoaExecutorStoreKeys,
    pub webhook_queue: Arc<Queue<WebhookJobHandler>>,
    pub eoa_metrics: &'a EoaMetrics,
}

#[derive(Debug, Default)]
pub struct BorrowedProcessingReport {
    pub total_processed: usize,
    pub moved_to_submitted: usize,
    pub retained_uncertain: usize,
    pub moved_to_pending: usize,
    pub failed_transactions: usize,
    pub webhook_events_queued: usize,
    pub ignored_not_in_borrowed: usize,
}

impl SafeRedisTransaction for ProcessBorrowedTransactions<'_> {
    type ValidationData = Vec<usize>;
    type OperationResult = BorrowedProcessingReport;

    fn name(&self) -> &str {
        "process borrowed transactions"
    }

    fn watch_keys(&self) -> Vec<String> {
        vec![self.keys.borrowed_transactions_hashmap_name()]
    }

    async fn validation(
        &self,
        conn: &mut MultiplexedConnection,
        _store: &EoaExecutorStore,
    ) -> Result<Self::ValidationData, TransactionStoreError> {
        // Get all borrowed transaction IDs
        let borrowed_transaction_ids: HashSet<String> = conn
            .hkeys(self.keys.borrowed_transactions_hashmap_name())
            .await?;

        // Filter submission results to only include those that exist in borrowed state
        let mut valid_indices = Vec::with_capacity(self.results.len());
        for (idx, result) in self.results.iter().enumerate() {
            let transaction_id = result.transaction_id();
            if borrowed_transaction_ids.contains(transaction_id) {
                valid_indices.push(idx);
            } else {
                tracing::warn!(
                    transaction_id = ?transaction_id,
                    nonce = result.transaction.nonce,
                    "Submission result not found in borrowed state, ignoring"
                );
            }
        }

        Ok(valid_indices)
    }

    fn operation(
        &self,
        pipeline: &mut Pipeline,
        valid_indices: Self::ValidationData,
    ) -> Self::OperationResult {
        let mut report = BorrowedProcessingReport::default();
        let borrowed_key = self.keys.borrowed_transactions_hashmap_name();
        let submitted_key = self.keys.submitted_transactions_zset_name();
        let sent_timestamp = current_timestamp_ms();

        let mut hdel_ids = Vec::with_capacity(valid_indices.len());
        let mut zadd_items = Vec::with_capacity(valid_indices.len());

        for &idx in &valid_indices {
            let result = &self.results[idx];
            let transaction_id = result.transaction_id();
            if matches!(result.result, SubmissionResultType::Uncertain) {
                // Do not mutate status, recycle the nonce, or announce success.
                // The next worker cycle reconciles/rebroadcasts these same bytes.
                report.retained_uncertain += 1;
                continue;
            }

            hdel_ids.push(transaction_id);

            // Add attempt to attempts list (using transaction hash as attempt data)
            // let attempt_json = serde_json::to_string(&result.transaction.hash).unwrap();
            // todo figure out what to do about attempts
            // pipeline.lpush(&attempts_key, &attempt_json);

            match &result.result {
                SubmissionResultType::Success | SubmissionResultType::Reconcile => {
                    // Record metrics: transaction queued to sent
                    if matches!(result.result, SubmissionResultType::Success) {
                        let queued_to_sent_duration = calculate_duration_seconds(
                            result.transaction.queued_at,
                            sent_timestamp,
                        );
                        self.eoa_metrics.record_transaction_sent(
                            self.keys.eoa,
                            self.keys.chain_id,
                            queued_to_sent_duration,
                        );
                    }

                    // Add to submitted zset (zadd_multiple expects (score, member))
                    let (submitted_tx_redis_string, nonce) =
                        result.transaction.to_redis_string_with_nonce();
                    zadd_items.push((nonce, submitted_tx_redis_string));

                    // Update hash-to-ID mapping
                    let hash_to_id_key = self
                        .keys
                        .transaction_hash_to_id_key_name(&result.transaction.transaction_hash);
                    pipeline.set(&hash_to_id_key, transaction_id);

                    // Update transaction data status
                    let tx_data_key = self.keys.transaction_data_key_name(transaction_id);
                    pipeline.hset(&tx_data_key, "status", "submitted");

                    // Queue webhook event using user_request from SubmissionResult
                    if matches!(result.result, SubmissionResultType::Success)
                        && !result.transaction.user_request.webhook_options.is_empty()
                    {
                        let event = EoaExecutorEvent {
                            address: result.transaction.user_request.from,
                            transaction_id: transaction_id.to_string(),
                        };
                        let envelope =
                            event.send_attempt_success_envelope(result.transaction.data.clone());
                        let mut tx_context = self
                            .webhook_queue
                            .transaction_context_from_pipeline(pipeline);
                        if let Err(e) = queue_webhook_envelopes(
                            envelope,
                            result.transaction.user_request.webhook_options.clone(),
                            &mut tx_context,
                            self.webhook_queue.clone(),
                        ) {
                            tracing::error!("Failed to queue webhook for success: {}", e);
                        } else {
                            report.webhook_events_queued += 1;
                        }
                    }

                    report.moved_to_submitted += 1;
                }
                SubmissionResultType::Uncertain => unreachable!("handled before mutation"),
            }
        }

        if !hdel_ids.is_empty() {
            pipeline.hdel(&borrowed_key, &hdel_ids);
        }
        if !zadd_items.is_empty() {
            pipeline.zadd_multiple(&submitted_key, &zadd_items);
        }

        report.total_processed = valid_indices.len();
        report.ignored_not_in_borrowed = self.results.len() - valid_indices.len();
        report
    }
}
