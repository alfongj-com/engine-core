//! Completion of a single-queue retry. Hooks run once in Rust. Their Redis
//! commands still need the watched transaction. Without hook writes, the
//! lease check and the entire requeue fit in one Redis operation.

use super::*;

const REQUEUE: &str = r#"
    if not redis.call('GET', KEYS[1]) then return 0 end
    local id = ARGV[1]
    if redis.call('HGET', KEYS[3], 'lease_token') ~= ARGV[2]
        or redis.call('HEXISTS', KEYS[2], id) ~= 1 then
        return redis.error_reply('missing active retry owner')
    end

    -- Lua errors do not roll back writes. Check the two remaining key
    -- types before touching the lease. Rust supplies the score and limit.
    local delayed = ARGV[5] ~= ''
    local function valid_type(key, expected)
        local actual = redis.call('TYPE', key).ok
        return actual == 'none' or actual == expected
    end
    if not valid_type(KEYS[4], 'list')
        or not valid_type(KEYS[5], delayed and 'zset' or 'list') then
        return redis.error_reply('invalid retry key type')
    end
    redis.call('DEL', KEYS[1])
    redis.call('HDEL', KEYS[2], id)
    redis.call('HDEL', KEYS[3], 'lease_token')
    redis.call('LPUSH', KEYS[4], ARGV[3])
    redis.call('LTRIM', KEYS[4], 0, ARGV[4])
    if delayed then
        redis.call('HSET', KEYS[3], 'reentry_position', ARGV[6])
        redis.call('ZADD', KEYS[5], ARGV[5], id)
    elseif ARGV[6] == 'first' then
        redis.call('LPUSH', KEYS[5], id)
    else
        redis.call('RPUSH', KEYS[5], id)
    end
    return 1
"#;
static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| redis::Script::new(REQUEUE));

impl<H: DurableExecution> Queue<H> {
    pub(super) async fn commit_retry(
        &self,
        job: &BorrowedJob<H::JobData>,
        (lease, meta): (&str, &str),
        error: &H::ErrorData,
        delay: Option<Duration>,
        position: RequeuePosition,
        mut hooks: Pipeline,
    ) -> Result<(), TwmqError> {
        let sampled = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let record = diagnostics::encode_record(&JobErrorRecord {
            attempt: job.job.attempts,
            error,
            details: JobErrorType::nack(delay, position),
            created_at: sampled.as_secs(),
        })?;
        let keys = self.keys();
        let errors = self.job_errors_list_name(job.id());
        let destination = if delay.is_some() {
            &keys.delayed_zset
        } else {
            &keys.pending_list
        };
        let targets = [lease, keys.active_hash.as_str(), meta, &errors, destination];
        let last = (diagnostics::MAX_JOB_ERROR_RECORDS - 1).to_string();
        let due = delay
            .map(|d| deadline::score(deadline::nack_millis(sampled, d)))
            .unwrap_or_default();
        let args = [
            job.id(),
            &job.lease_token,
            &record,
            &last,
            &due,
            position.as_str(),
        ];

        if hooks.is_empty() {
            // A zero return means the lease expired or was already consumed.
            // Do not retry ambiguous transport failures or use an old checkout.
            let _: bool = timings::measure(
                QueueType::Single,
                Phase::Exec,
                SCRIPT
                    .key(&targets[..])
                    .arg(&args[..])
                    .invoke_async(&mut self.redis.clone()),
            )
            .await?;
        } else {
            // EVAL works even after a script-cache flush. A missing EVALSHA
            // inside EXEC would let hook writes commit without the retry.
            hooks
                .cmd("EVAL")
                .arg(REQUEUE)
                .arg(targets.len())
                .arg(&targets[..])
                .arg(&args[..]);
            self.transaction_connections
                .commit_if_leased(QueueType::Single, lease, hooks)
                .await?;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "requeue_tests.rs"]
mod tests;
