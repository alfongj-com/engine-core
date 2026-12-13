//! The recovery journal owns request identity. Project the immutable request,
//! registry and wallet wakeup in one Redis turn. No intermediate state can be
//! observed by a worker retiring its Active ID (TWMQ COMPLETE_DRAIN).
use super::*;
use crate::{eoa::worker::EoaExecutorWorkerJobData, transaction_registry::TransactionRegistry};
use std::sync::LazyLock;
use twmq::{DurableExecution, IdempotencyMode, Queue, redis::Script};

static ADD: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r#"
    local types = {'hash','zset','hash','hash','hash','set','list','hash','hash','zset','set'}
    for i=1,#KEYS do
        local actual = redis.call('TYPE', KEYS[i]).ok
        if actual ~= 'none' and actual ~= types[i] then return -3 end
    end
    local id, request, now, limit, wallet = ARGV[1], ARGV[2], ARGV[3], tonumber(ARGV[4]), ARGV[5]
    local existing = redis.call('HGET', KEYS[1], 'user_request')
    if existing then
        if existing ~= request or redis.call('HEXISTS', KEYS[1], 'status') == 0 then return -1 end
    else
        if redis.call('EXISTS', KEYS[1]) == 1 or redis.call('ZSCORE',KEYS[2],id) then return -1 end
        if redis.call('ZCARD', KEYS[2]) >= limit then return -2 end
    end
    local schedule, advance = false, false
    if wallet then
        local owner = redis.call('HGET', KEYS[3], id)
        if owner and owner ~= 'eoa_executor' then return -1 end
        if redis.call('SISMEMBER', KEYS[11], wallet) == 1 then return -3 end
        if redis.call('SISMEMBER', KEYS[6], wallet) == 0 then
            if redis.call('HEXISTS', KEYS[9], wallet) == 1 or redis.call('ZSCORE', KEYS[10], wallet)
                or redis.call('LPOS', KEYS[7], wallet) then return -3 end
            schedule = true
        elseif redis.call('HEXISTS', KEYS[4], wallet) == 0
            or redis.call('HEXISTS', KEYS[5], 'created_at') == 0
            or redis.call('HEXISTS', KEYS[5], 'attempts') == 0 then return -3
        elseif redis.call('HEXISTS', KEYS[9], wallet) == 0 then
            if redis.call('ZSCORE', KEYS[10], wallet) then
                advance = not existing and redis.call('HGET', KEYS[5], 'wake_on_arrival') == '1'
            elseif not redis.call('LPOS', KEYS[7], wallet) then return -3 end
        end
    end
    -- No writes until every type, capacity and ownership check has passed.
    if not existing then
        redis.call('HSET', KEYS[1], 'user_request', request, 'status', 'pending', 'created_at', now)
        redis.call('ZADD', KEYS[2], now, id)
    end
    if wallet then
        redis.call('HSET', KEYS[3], id, 'eoa_executor')
        if schedule then
            redis.call('HSET', KEYS[4], wallet, ARGV[6])
            redis.call('DEL', KEYS[5])
            redis.call('HSET', KEYS[5], 'created_at', ARGV[7], 'attempts', 0)
            redis.call('SADD', KEYS[6], wallet)
            redis.call('RPUSH', KEYS[7], wallet)
            redis.call('HDEL', KEYS[8], wallet)
        elseif advance then
            -- Only an existing delayed owner may be made eligible. A
            -- normal poll still applies cancellation and borrows a lease.
            redis.call('ZADD', KEYS[10], 'XX', 0, wallet)
            redis.call('HDEL', KEYS[5], 'wake_on_arrival')
        end
    end
    return 1
"#,
    )
});

impl EoaExecutorStore {
    /// Store-only projection used by callers managing their own worker.
    pub async fn add_transaction(
        &self,
        request: EoaTransactionRequest,
    ) -> Result<(), TransactionStoreError> {
        self.project(&request, None).await
    }

    pub async fn admit<H: DurableExecution<JobData = EoaExecutorWorkerJobData>>(
        &self,
        request: EoaTransactionRequest,
        registry: &TransactionRegistry,
        queue: &Queue<H>,
    ) -> Result<(), TransactionStoreError> {
        if queue.options.idempotency_mode != IdempotencyMode::Active
            || request.from != self.keys.eoa
            || request.chain_id != self.keys.chain_id
        {
            return Err(TransactionStoreError::InternalError {
                message: "incorrect EOA admission queue or scope".into(),
            });
        }
        let job = EoaExecutorWorkerJobData {
            eoa_address: request.from,
            chain_id: request.chain_id,
            noop_signing_credential: request.signing_credential.clone(),
        };
        let id = format!("eoa_{}_{}", request.from, request.chain_id);
        let keys = [
            registry.registry_key(),
            queue.job_data_hash_name(),
            queue.job_meta_hash_name(&id),
            queue.dedupe_set_name(),
            queue.pending_list_name(),
            queue.job_result_hash_name(),
            queue.active_hash_name(),
            queue.delayed_zset_name(),
            queue.pending_cancellation_set_name(),
        ];
        self.project(&request, Some((keys, id, serde_json::to_string(&job)?)))
            .await
    }

    async fn project(
        &self,
        request: &EoaTransactionRequest,
        wake: Option<([String; 9], String, String)>,
    ) -> Result<(), TransactionStoreError> {
        let id = &request.transaction_id;
        let now = chrono::Utc::now().timestamp_millis().max(0) as u64;
        let mut call = ADD.prepare_invoke();
        call.key(self.transaction_data_key_name(id))
            .key(self.pending_transactions_zset_name())
            .arg(id)
            .arg(serde_json::to_string(request)?)
            .arg(now)
            .arg(MAX_PENDING_TRANSACTIONS);
        if let Some((keys, wallet, data)) = wake {
            for key in keys {
                call.key(key);
            }
            call.arg(wallet).arg(data).arg(now / 1000);
        }
        match call.invoke_async::<i64>(&mut self.redis.clone()).await? {
            1 => Ok(()),
            -1 => Err(TransactionStoreError::TransactionConflict {
                transaction_id: id.clone(),
            }),
            -2 => Err(TransactionStoreError::CapacityExceeded),
            _ => Err(TransactionStoreError::InternalError {
                message: "incomplete or malformed EOA worker projection requires reconciliation"
                    .into(),
            }),
        }
    }
}
