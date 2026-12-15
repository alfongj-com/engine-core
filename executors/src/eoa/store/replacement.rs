//! Owner-fenced projection of an already authorized fee replacement.
use super::*;
use crate::eoa::store::{MAX_UNFINALIZED_ATTEMPTS, SubmittedTransactionStringWithNonce};
use engine_core::recovery::MAX_REBUILD_ATTEMPTS;

pub(super) struct Project<'a> {
    pub keys: &'a EoaExecutorStoreKeys,
    pub submitted: &'a SubmittedTransactionDehydrated,
    pub attempt: String,
}

impl SafeRedisTransaction for Project<'_> {
    type ValidationData = bool;
    type OperationResult = bool;

    fn name(&self) -> &str {
        "project fee replacement"
    }

    fn watch_keys(&self) -> Vec<String> {
        vec![
            self.keys.submitted_transactions_zset_name(),
            self.keys
                .transaction_attempts_list_name(&self.submitted.transaction_id),
            self.keys
                .transaction_hash_to_id_key_name(&self.submitted.transaction_hash),
        ]
    }

    async fn validation(
        &self,
        conn: &mut MultiplexedConnection,
        _store: &EoaExecutorStore,
    ) -> Result<bool, TransactionStoreError> {
        let tx = self.submitted;
        let id = &tx.transaction_id;
        let conflict = || TransactionStoreError::TransactionConflict {
            transaction_id: id.clone(),
        };
        let key = self.keys.submitted_transactions_zset_name();
        let (rows, attempts, alias, total): (
            Vec<SubmittedTransactionStringWithNonce>,
            usize,
            Option<String>,
            u64,
        ) = twmq::redis::pipe()
            .cmd("ZRANGEBYSCORE")
            .arg(&key)
            .arg(tx.nonce)
            .arg(tx.nonce)
            .arg("WITHSCORES")
            .arg("LIMIT")
            .arg(0)
            .arg(MAX_REBUILD_ATTEMPTS + 1)
            .llen(self.keys.transaction_attempts_list_name(id))
            .get(
                self.keys
                    .transaction_hash_to_id_key_name(&tx.transaction_hash),
            )
            .zcard(&key)
            .query_async(conn)
            .await?;
        let members = SubmittedTransactionDehydrated::from_redis_strings(&rows);
        if members.is_empty()
            || members.len() != rows.len()
            || members.iter().any(|member| &member.transaction_id != id)
            || alias.as_ref().is_some_and(|mapped| mapped != id)
        {
            return Err(conflict());
        }
        if members
            .iter()
            .any(|member| member.transaction_hash == tx.transaction_hash)
        {
            return Ok(false);
        }
        if members.len() >= MAX_REBUILD_ATTEMPTS
            || attempts >= MAX_REBUILD_ATTEMPTS
            || total >= MAX_UNFINALIZED_ATTEMPTS
        {
            return Err(TransactionStoreError::CapacityExceeded);
        }
        Ok(true)
    }

    fn operation(&self, pipeline: &mut Pipeline, fresh: bool) -> bool {
        let tx = self.submitted;
        let alias = self
            .keys
            .transaction_hash_to_id_key_name(&tx.transaction_hash);
        if fresh {
            let (member, nonce) = tx.to_redis_string_with_nonce();
            pipeline
                .zadd(self.keys.submitted_transactions_zset_name(), member, nonce)
                .set(alias, &tx.transaction_id)
                .lpush(
                    self.keys.transaction_attempts_list_name(&tx.transaction_id),
                    &self.attempt,
                );
        } else {
            // Even an idempotent result must complete the watched transaction.
            pipeline.get(alias);
        }
        fresh
    }
}

// Claim time before the remote estimate or signature. A lost response or
// unchanged fee still consumes a cooldown, even after a worker takeover.
static CLAIM: std::sync::LazyLock<twmq::redis::Script> = std::sync::LazyLock::new(|| {
    twmq::redis::Script::new(
        r#"
        if redis.call('GET',KEYS[1]) ~= ARGV[1] then return -1 end
        if redis.call('ZCARD',KEYS[2]) >= tonumber(ARGV[2]) then return 0 end
        if redis.call('SET',KEYS[3],1,'NX','PX',ARGV[3]) then return 1 end
        return 0
    "#,
    )
});

impl AtomicEoaExecutorStore {
    pub(crate) async fn claim_replacement(
        &self,
        nonce: u64,
        delay_ms: u64,
    ) -> Result<bool, TransactionStoreError> {
        let result: i32 = CLAIM
            .key(self.eoa_lock_key_name())
            .key(self.submitted_transactions_zset_name())
            .key(format!("{}:bump:{nonce}", self.eoa_health_key_name()))
            .arg(self.worker_id())
            .arg(MAX_UNFINALIZED_ATTEMPTS)
            .arg(delay_ms)
            .invoke_async(&mut self.redis.clone())
            .await?;
        match result {
            1 => Ok(true),
            0 => Ok(false),
            _ => Err(self.eoa_lock_lost_error()),
        }
    }
}
