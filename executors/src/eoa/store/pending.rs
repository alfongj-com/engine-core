//! Reserve exactly the prepared IDs in one Redis turn. Watching the entire
//! pending sorted set makes every unrelated admission invalidate the batch.
use super::{AtomicEoaExecutorStore, BorrowedTransactionData, TransactionStoreError};
use crate::{
    eoa::nonce,
    metrics::{
        ExecutorFamily, ExecutorOperation, MetricChain, OperationOutcome, OperationTimer,
        measure_eoa,
    },
};
use alloy::consensus::Transaction;
use std::{collections::HashSet, sync::LazyLock};
use twmq::redis::Script;

// KEYS = current owner, pending, borrowed, cursor or recycled set.
// ARGV = worker, first, end, then (id, nonce, signed record) triples.
// Redis does not roll back a script on error. Read all preconditions, including
// key types, before the first mutation. Keep cursor and identity as strings.
static CLAIM: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r#"
    if redis.call('GET', KEYS[1]) ~= ARGV[1] then return {'owner',''} end
    local fresh = ARGV[2] ~= ''
    if fresh then
        local cursor = redis.call('GET', KEYS[4])
        if not cursor then return {'missing',''} end
        if cursor ~= ARGV[2] then return {'cursor', cursor} end
    end
    for i=4,#ARGV,3 do
        local id, nonce = ARGV[i], ARGV[i+1]
        if not redis.call('ZSCORE', KEYS[2], id) then return {'pending',id} end
        if redis.call('HEXISTS', KEYS[3], id) == 1 then return {'borrowed',id} end
        if not fresh then
            local score = redis.call('ZSCORE', KEYS[4], nonce)
            if not score or tonumber(score) ~= tonumber(nonce) then return {'recycled',nonce} end
        end
    end
    for i=4,#ARGV,3 do
        redis.call('HSET', KEYS[3], ARGV[i], ARGV[i+2])
        redis.call('ZREM', KEYS[2], ARGV[i])
        if not fresh then redis.call('ZREM', KEYS[4], ARGV[i+1]) end
    end
    if fresh then redis.call('SET', KEYS[4], ARGV[3]) end
    return {'ok',''}
    "#,
    )
});

enum Source {
    Fresh,
    Recycled,
}

fn invalid(message: &str) -> TransactionStoreError {
    TransactionStoreError::InternalError {
        message: message.into(),
    }
}

impl AtomicEoaExecutorStore {
    /// Reserve a contiguous range at the current optimistic cursor.
    pub async fn atomic_move_pending_to_borrowed_with_incremented_nonces(
        &self,
        transactions: &[BorrowedTransactionData],
    ) -> Result<usize, TransactionStoreError> {
        self.claim(transactions, Source::Fresh).await
    }

    /// Fill existing gaps without changing the optimistic cursor.
    pub async fn atomic_move_pending_to_borrowed_with_recycled_nonces(
        &self,
        transactions: &[BorrowedTransactionData],
    ) -> Result<usize, TransactionStoreError> {
        self.claim(transactions, Source::Recycled).await
    }

    async fn claim(
        &self,
        transactions: &[BorrowedTransactionData],
        source: Source,
    ) -> Result<usize, TransactionStoreError> {
        if transactions.is_empty() {
            return Err(invalid("Cannot reserve an empty transaction list"));
        }
        let mut ids = HashSet::with_capacity(transactions.len());
        let mut nonces = HashSet::with_capacity(transactions.len());
        let mut first = u64::MAX;
        let mut last = 0;
        for tx in transactions {
            let n = tx.signed_transaction.nonce();
            if n >= nonce::MAX_CURSOR {
                return Err(invalid("Nonce range exceeds exact storage bounds"));
            }
            if !ids.insert(&tx.transaction_id) || !nonces.insert(n) {
                return Err(invalid(
                    "A reservation requires distinct transaction IDs and nonces",
                ));
            }
            first = first.min(n);
            last = last.max(n);
        }

        let mut command = CLAIM.prepare_invoke();
        command
            .key(self.eoa_lock_key_name())
            .key(self.pending_transactions_zset_name())
            .key(self.borrowed_transactions_hashmap_name())
            .arg(self.worker_id());
        match source {
            Source::Fresh => {
                let end = nonce::reservation_end(first, last, transactions.len() as u64)
                    .ok_or_else(|| invalid("Non-sequential nonce reservation"))?;
                command
                    .key(self.optimistic_transaction_count_key_name())
                    .arg(first)
                    .arg(end);
            }
            Source::Recycled => {
                command
                    .key(self.recycled_nonces_zset_name())
                    .arg("")
                    .arg("");
            }
        }
        for tx in transactions {
            command
                .arg(&tx.transaction_id)
                .arg(tx.signed_transaction.nonce())
                .arg(serde_json::to_string(tx)?);
        }

        // As for WATCH, use the owner's non-reconnecting connection. A lost
        // acknowledgement is ambiguous. Never replay it or dispatch on error.
        let wait = OperationTimer::start(
            ExecutorFamily::Eoa,
            MetricChain::Evm(self.chain_id),
            ExecutorOperation::RedisConnectionWait,
        );
        let mut connection = self.transaction_connection.lock().await;
        wait.finish(OperationOutcome::Success);
        measure_eoa(self.chain_id, ExecutorOperation::RedisCommit, async {
            let (decision, value): (String, String) =
                command.invoke_async(&mut *connection).await?;
            let number = || {
                value
                    .parse()
                    .map_err(|_| invalid("Invalid nonce in reservation reply"))
            };
            match decision.as_str() {
                "ok" => Ok(transactions.len()),
                "owner" => Err(self.eoa_lock_lost_error()),
                "missing" => Err(self.nonce_sync_required_error()),
                "cursor" => Err(TransactionStoreError::OptimisticNonceChanged {
                    expected: first,
                    actual: number()?,
                }),
                "pending" => Err(TransactionStoreError::TransactionNotInPendingQueue {
                    transaction_id: value,
                }),
                "borrowed" => Err(TransactionStoreError::TransactionConflict {
                    transaction_id: value,
                }),
                "recycled" => {
                    Err(TransactionStoreError::NonceNotInRecycledSet { nonce: number()? })
                }
                _ => Err(invalid("Unknown reservation decision")),
            }
        })
        .await
    }
}
