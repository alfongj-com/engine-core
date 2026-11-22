use std::collections::HashSet;

use alloy::{consensus::Transaction, primitives::Address};
use twmq::redis::{Pipeline, aio::MultiplexedConnection};

use crate::eoa::{
    EoaExecutorStore,
    store::{
        BorrowedTransactionData, EoaExecutorStoreKeys, TransactionStoreError,
        atomic::SafeRedisTransaction,
    },
};

/// Atomic operation to move pending transactions to borrowed state using incremented nonces
///
/// This operation validates that:
/// 1. The nonces in the vector are sequential with no gaps
/// 2. The lowest nonce matches the current optimistic transaction count
/// 3. All transactions exist in the pending queue
///
/// Then atomically:
/// 1. Removes transactions from pending queue
/// 2. Adds transactions to borrowed state
/// 3. Updates optimistic transaction count to highest nonce + 1
pub struct MovePendingToBorrowedWithIncrementedNonces<'a> {
    pub transactions: &'a [BorrowedTransactionData],
    pub keys: &'a EoaExecutorStoreKeys,
    pub eoa: Address,
    pub chain_id: u64,
}

impl SafeRedisTransaction for MovePendingToBorrowedWithIncrementedNonces<'_> {
    type ValidationData = Vec<String>; // serialized borrowed transactions
    type OperationResult = (usize, Option<u64>); // number of transactions processed, new optimistic nonce

    fn name(&self) -> &str {
        "pending->borrowed with incremented nonces"
    }

    fn watch_keys(&self) -> Vec<String> {
        vec![
            self.keys.optimistic_transaction_count_key_name(),
            self.keys.borrowed_transactions_hashmap_name(),
            self.keys.pending_transactions_zset_name(),
        ]
    }

    async fn validation(
        &self,
        conn: &mut MultiplexedConnection,
        _store: &EoaExecutorStore,
    ) -> Result<Self::ValidationData, TransactionStoreError> {
        if self.transactions.is_empty() {
            return Err(TransactionStoreError::InternalError {
                message: "Cannot process empty transaction list".to_string(),
            });
        }

        validate_unique_allocations(self.transactions)?;

        // Pipeline optimistic nonce read with pending membership check (ZMSCORE)
        let mut pipe = twmq::redis::pipe();
        pipe.get(self.keys.optimistic_transaction_count_key_name());
        let mut zmscore = twmq::redis::cmd("ZMSCORE");
        zmscore.arg(self.keys.pending_transactions_zset_name());
        for tx in self.transactions {
            zmscore.arg(&tx.transaction_id);
        }
        pipe.add_command(zmscore);
        let (current_optimistic, scores): (Option<u64>, Vec<Option<u64>>) =
            pipe.query_async(conn).await?;

        let current_optimistic_nonce =
            current_optimistic.ok_or(TransactionStoreError::NonceSyncRequired {
                eoa: self.eoa,
                chain_id: self.chain_id,
            })?;

        // Extract and validate nonces
        let mut nonces: Vec<u64> = self
            .transactions
            .iter()
            .map(|tx| tx.signed_transaction.nonce())
            .collect();
        nonces.sort_unstable();

        // Check that nonces are sequential with no gaps
        for (i, &nonce) in nonces.iter().enumerate() {
            let expected_nonce =
                current_optimistic_nonce
                    .checked_add(i as u64)
                    .ok_or_else(|| TransactionStoreError::InternalError {
                        message: "Nonce range overflow".into(),
                    })?;
            if nonce != expected_nonce {
                return Err(TransactionStoreError::InternalError {
                    message: format!(
                        "Non-sequential nonces detected: expected {expected_nonce}, found {nonce} at position {i}"
                    ),
                });
            }
        }

        if nonces.last() == Some(&u64::MAX) {
            return Err(TransactionStoreError::InternalError {
                message: "Nonce range overflow".into(),
            });
        }

        for (tx, score) in self.transactions.iter().zip(scores.iter()) {
            if score.is_none() {
                return Err(TransactionStoreError::TransactionNotInPendingQueue {
                    transaction_id: tx.transaction_id.clone(),
                });
            }
        }

        // Pre-serialize all borrowed transaction data
        let mut serialized_transactions = Vec::with_capacity(self.transactions.len());
        for tx in self.transactions {
            let borrowed_json =
                serde_json::to_string(tx).map_err(|e| TransactionStoreError::InternalError {
                    message: format!("Failed to serialize borrowed transaction: {e}"),
                })?;
            serialized_transactions.push(borrowed_json);
        }

        Ok(serialized_transactions)
    }

    fn operation(
        &self,
        pipeline: &mut Pipeline,
        serialized_transactions: Self::ValidationData,
    ) -> Self::OperationResult {
        let borrowed_key = self.keys.borrowed_transactions_hashmap_name();
        let pending_key = self.keys.pending_transactions_zset_name();
        let optimistic_key = self.keys.optimistic_transaction_count_key_name();

        let pending_ids: Vec<&str> = self
            .transactions
            .iter()
            .map(|tx| tx.transaction_id.as_str())
            .collect();
        let borrowed_entries: Vec<(&str, &str)> = self
            .transactions
            .iter()
            .zip(serialized_transactions.iter())
            .map(|(tx, json)| (tx.transaction_id.as_str(), json.as_str()))
            .collect();

        if !pending_ids.is_empty() {
            // Remove from pending queue
            pipeline.zrem(&pending_key, &pending_ids);
            // Add to borrowed state
            pipeline.hset_multiple(&borrowed_key, &borrowed_entries);
        }

        let new_optimistic_tx_count = self
            .transactions
            .iter()
            .map(|tx| tx.signed_transaction.nonce())
            .max()
            .map(|nonce| nonce + 1);

        // Update optimistic tx count to highest nonce + 1, if we have a new optimistic nonce
        if let Some(new_optimistic_tx_count) = new_optimistic_tx_count {
            pipeline.set(&optimistic_key, new_optimistic_tx_count);
        }

        (self.transactions.len(), new_optimistic_tx_count)
    }
}

/// Atomic operation to move pending transactions to borrowed state using recycled nonces
///
/// This operation validates that:
/// 1. All nonces exist in the recycled nonces set
/// 2. All transactions exist in the pending queue
///
/// Then atomically:
/// 1. Removes nonces from recycled set
/// 2. Removes transactions from pending queue
/// 3. Adds transactions to borrowed state
pub struct MovePendingToBorrowedWithRecycledNonces<'a> {
    pub transactions: &'a [BorrowedTransactionData],
    pub keys: &'a EoaExecutorStoreKeys,
}

impl SafeRedisTransaction for MovePendingToBorrowedWithRecycledNonces<'_> {
    type ValidationData = Vec<String>; // serialized borrowed transactions
    type OperationResult = usize; // number of transactions processed

    fn name(&self) -> &str {
        "pending->borrowed with recycled nonces"
    }

    fn watch_keys(&self) -> Vec<String> {
        vec![
            self.keys.recycled_nonces_zset_name(),
            self.keys.borrowed_transactions_hashmap_name(),
            self.keys.pending_transactions_zset_name(),
        ]
    }

    async fn validation(
        &self,
        conn: &mut MultiplexedConnection,
        _store: &EoaExecutorStore,
    ) -> Result<Self::ValidationData, TransactionStoreError> {
        if self.transactions.is_empty() {
            return Err(TransactionStoreError::InternalError {
                message: "Cannot process empty transaction list".to_string(),
            });
        }

        validate_unique_allocations(self.transactions)?;

        // Pipeline recycled nonces read with pending membership check (ZMSCORE)
        let mut pipe = twmq::redis::pipe();
        pipe.zrange(self.keys.recycled_nonces_zset_name(), 0, -1);
        let mut zmscore = twmq::redis::cmd("ZMSCORE");
        zmscore.arg(self.keys.pending_transactions_zset_name());
        for tx in self.transactions {
            zmscore.arg(&tx.transaction_id);
        }
        pipe.add_command(zmscore);
        let (recycled_nonces, scores): (HashSet<u64>, Vec<Option<u64>>) =
            pipe.query_async(conn).await?;

        // Verify all nonces are in recycled set
        for tx in self.transactions {
            let nonce = tx.signed_transaction.nonce();
            if !recycled_nonces.contains(&nonce) {
                return Err(TransactionStoreError::NonceNotInRecycledSet { nonce });
            }
        }

        for (tx, score) in self.transactions.iter().zip(scores.iter()) {
            if score.is_none() {
                return Err(TransactionStoreError::TransactionNotInPendingQueue {
                    transaction_id: tx.transaction_id.clone(),
                });
            }
        }

        // Pre-serialize all borrowed transaction data
        let mut serialized_transactions = Vec::with_capacity(self.transactions.len());
        for tx in self.transactions {
            let borrowed_json =
                serde_json::to_string(tx).map_err(|e| TransactionStoreError::InternalError {
                    message: format!("Failed to serialize borrowed transaction: {e}"),
                })?;
            serialized_transactions.push(borrowed_json);
        }

        Ok(serialized_transactions)
    }

    fn operation(
        &self,
        pipeline: &mut Pipeline,
        serialized_transactions: Self::ValidationData,
    ) -> Self::OperationResult {
        let recycled_key = self.keys.recycled_nonces_zset_name();
        let pending_key = self.keys.pending_transactions_zset_name();
        let borrowed_key = self.keys.borrowed_transactions_hashmap_name();

        let nonces: Vec<u64> = self
            .transactions
            .iter()
            .map(|tx| tx.signed_transaction.nonce())
            .collect();
        let pending_ids: Vec<&str> = self
            .transactions
            .iter()
            .map(|tx| tx.transaction_id.as_str())
            .collect();
        let borrowed_entries: Vec<(&str, &str)> = self
            .transactions
            .iter()
            .zip(serialized_transactions.iter())
            .map(|(tx, json)| (tx.transaction_id.as_str(), json.as_str()))
            .collect();

        if !pending_ids.is_empty() {
            // Remove nonces from recycled set
            pipeline.zrem(&recycled_key, &nonces);
            // Remove from pending queue
            pipeline.zrem(&pending_key, &pending_ids);
            // Add to borrowed state
            pipeline.hset_multiple(&borrowed_key, &borrowed_entries);
        }

        self.transactions.len()
    }
}

fn validate_unique_allocations(
    transactions: &[BorrowedTransactionData],
) -> Result<(), TransactionStoreError> {
    let mut nonces = HashSet::with_capacity(transactions.len());
    let mut ids = HashSet::with_capacity(transactions.len());
    for tx in transactions {
        if !nonces.insert(tx.signed_transaction.nonce()) || !ids.insert(&tx.transaction_id) {
            return Err(TransactionStoreError::InternalError {
                message: "A nonce allocation batch must contain unique transaction IDs and nonces"
                    .into(),
            });
        }
    }
    Ok(())
}
