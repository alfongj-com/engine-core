//! Lease-checked retries use the same operation for a single queue and
//! each lane. Hooked retries validate and apply their effects in one
//! script. The no-hook fast path sends only the retry arguments.
use super::*;

pub(crate) const REQUEUE: &str = r#"
    if not redis.call('GET', KEYS[1]) then return 0 end
    local id = ARGV[1]
    if redis.call('HGET', KEYS[3], 'lease_token') ~= ARGV[2]
        or redis.call('HEXISTS', KEYS[2], id) ~= 1
        or (ARGV[7] and redis.call('HGET', KEYS[3], 'lane_id') ~= ARGV[7]) then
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
    -- The producer can race the worker's final empty read. If new work
    -- is already present, this retry is due now. Otherwise let the next
    -- fresh admission shorten this one idle wait inside its own script.
    local due = ARGV[5]
    local wake = false
    if KEYS[6] then
        if not delayed then return redis.error_reply('wake requires a delay') end
        if redis.call('ZCARD', KEYS[6]) > 0 then due = '0' else wake = true end
    end
    if ARGV.check_only then return 1 end
    redis.call('DEL', KEYS[1])
    redis.call('HDEL', KEYS[2], id)
    redis.call('HDEL', KEYS[3], 'lease_token', 'wake_on_arrival')
    redis.call('LPUSH', KEYS[4], ARGV[3])
    redis.call('LTRIM', KEYS[4], 0, ARGV[4])
    if delayed then
        redis.call('HSET', KEYS[3], 'reentry_position', ARGV[6])
        if wake then redis.call('HSET', KEYS[3], 'wake_on_arrival', 1) end
        redis.call('ZADD', KEYS[5], due, id)
    elseif ARGV[6] == 'first' then
        redis.call('LPUSH', KEYS[5], id)
    else
        redis.call('RPUSH', KEYS[5], id)
    end
    return 1
"#;
static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| redis::Script::new(REQUEUE));

pub(super) struct Retry<'a> {
    pub redis: &'a ConnectionManager,
    pub dedup: &'a str,
    pub lease: &'a str,
    pub meta: &'a str,
    pub active: &'a str,
    pub errors: &'a str,
    pub target: &'a str,
    pub lane: Option<&'a str>,
    pub wake_on_arrival: Option<String>,
}

impl Retry<'_> {
    pub(super) async fn commit<D: Clone, E: Serialize>(
        self,
        job: &BorrowedJob<D>,
        error: &E,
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
        let targets = [
            self.lease,
            self.active,
            self.meta,
            self.errors,
            self.target,
            self.wake_on_arrival.as_deref().unwrap_or_default(),
        ];
        let targets = if self.wake_on_arrival.is_some() {
            &targets[..]
        } else {
            &targets[..5]
        };
        let kind = if self.lane.is_some() {
            QueueType::Multilane
        } else {
            QueueType::Single
        };
        let last = (diagnostics::MAX_JOB_ERROR_RECORDS - 1).to_string();
        let due = delay
            .map(|d| delay_score(sampled, d))
            .transpose()?
            .unwrap_or_default();
        let args = [
            job.id(),
            &job.lease_token,
            &record,
            &last,
            &due,
            position.as_str(),
            self.lane.unwrap_or_default(),
        ];
        let args = if self.lane.is_some() {
            &args[..]
        } else {
            &args[..6]
        };

        if hooks.is_empty() {
            // A zero return means the lease expired or was already consumed.
            // Do not retry ambiguous transport failures or use an old checkout.
            let _: bool = timings::measure(
                kind,
                Phase::Exec,
                SCRIPT
                    .key(targets)
                    .arg(args)
                    .invoke_async(&mut self.redis.clone()),
            )
            .await?;
        } else {
            // The transaction adapter recognizes only the fixed retry
            // body and calls it directly in its validation and write passes.
            hooks
                .cmd("EVAL")
                .arg(REQUEUE)
                .arg(targets.len())
                .arg(targets)
                .arg(args);
            transaction::Lease {
                key: self.lease,
                meta: self.meta,
                token: &job.lease_token,
                active: self.active,
                id: job.id(),
                lane: self.lane,
                dedup: self.dedup,
            }
            .commit(self.redis, hooks)
            .await?;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "requeue_tests.rs"]
mod tests;
