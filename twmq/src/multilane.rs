use crate::metrics::{self as timings, Phase, QueueType, Timer};
use std::borrow::Cow;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use redis::{AsyncCommands, Pipeline, RedisResult, aio::ConnectionManager};
use tokio::sync::Semaphore;
use tokio::time::sleep;
use tracing::Instrument;

use crate::{
    CancelResult, DurableExecution, FailHookData, NackHookData, QueueInternalErrorHookData,
    SuccessHookData, UserCancellable, delay_to_queue_seconds,
    error::TwmqError,
    hooks::TransactionContext,
    job::{
        BorrowedJob, DelayOptions, Job, JobError, JobErrorRecord, JobErrorType, JobOptions,
        JobResult, JobStatus, RequeuePosition,
    },
    queue::QueueOptions,
    shutdown::WorkerHandle,
};

static MULTILANE_PUSH_SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| {
    redis::Script::new(
        r#"
        local queue_id = ARGV[1]
        local lane_id = ARGV[2]
        local job_id = ARGV[3]
        local job_data = ARGV[4]
        local now = ARGV[5]
        local delay = ARGV[6]
        local reentry_position = ARGV[7]  -- "first" or "last"

        local lanes_zset_name = KEYS[1]
        local lane_delayed_zset_name = KEYS[2]
        local lane_pending_list_name = KEYS[3]
        local job_data_hash_name = KEYS[4]
        local job_meta_hash_name = KEYS[5]
        local dedupe_set_name = KEYS[6]

        -- Check if job already exists in any queue
        if redis.call('SISMEMBER', dedupe_set_name, job_id) == 1 then
            -- Job with this ID already exists, skip
            return { 0, job_id }
        end

        -- Store job data
        redis.call('HSET', job_data_hash_name, job_id, job_data)

        -- Add to deduplication set
        redis.call('SADD', dedupe_set_name, job_id)

        -- Add lane to lanes zset if not exists (score 0 means never processed)
        redis.call('ZADD', lanes_zset_name, 'NX', 0, lane_id)

        -- Store job metadata and add to appropriate queue based on delay
        local delay_num = tonumber(delay)
        if delay_num > 0 then
            local process_at = now + delay_num
            redis.call('HSET', job_meta_hash_name, 'created_at', now, 'attempts', 0, 'lane_id', lane_id, 'reentry_position', reentry_position)
            redis.call('ZADD', lane_delayed_zset_name, process_at, job_id)
        else
            redis.call('HSET', job_meta_hash_name, 'created_at', now, 'attempts', 0, 'lane_id', lane_id)
            -- Non-delayed job always goes to end of pending
            redis.call('RPUSH', lane_pending_list_name, job_id)
        end

        return { 1, job_id }
        "#,
    )
});

static MULTILANE_COUNT_SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| {
    redis::Script::new(
        r#"
        local lanes_zset = KEYS[1]
        local queue_id = ARGV[1]
        local kind = ARGV[2]

        local lanes = redis.call('ZRANGE', lanes_zset, 0, -1)
        local total = 0
        local prefix = 'twmq_multilane:' .. queue_id .. ':lane:'

        if kind == 'pending' then
            for _, lane in ipairs(lanes) do
                total = total + redis.call('LLEN', prefix .. lane .. ':pending')
            end
        elseif kind == 'active' then
            for _, lane in ipairs(lanes) do
                total = total + redis.call('HLEN', prefix .. lane .. ':active')
            end
        elseif kind == 'delayed' then
            for _, lane in ipairs(lanes) do
                total = total + redis.call('ZCARD', prefix .. lane .. ':delayed')
            end
        end

        return total
        "#,
    )
});

static MULTILANE_CANCEL_SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| {
    redis::Script::new(
        r#"
        local queue_id = ARGV[1]
        local job_id = ARGV[2]
        local now = ARGV[3]

        local lanes_zset = KEYS[1]
        local failed_list = KEYS[2]
        local pending_cancellation_set = KEYS[3]
        local job_meta_hash = KEYS[4]
        local job_data_hash = KEYS[5]

        -- Get the lane for this job
        local lane_id = redis.call('HGET', job_meta_hash, 'lane_id')
        if not lane_id then
            return "not_found"
        end

        local lane_pending_list = 'twmq_multilane:' .. queue_id .. ':lane:' .. lane_id .. ':pending'
        local lane_delayed_zset = 'twmq_multilane:' .. queue_id .. ':lane:' .. lane_id .. ':delayed'
        local lane_active_hash = 'twmq_multilane:' .. queue_id .. ':lane:' .. lane_id .. ':active'

        -- Try to remove from pending queue
        if redis.call('LREM', lane_pending_list, 0, job_id) > 0 then
            -- Move to failed state with cancellation
            redis.call('LPUSH', failed_list, job_id)
            redis.call('HSET', job_meta_hash, 'finished_at', now)
            return "cancelled_immediately"
        end

        -- Try to remove from delayed queue
        if redis.call('ZREM', lane_delayed_zset, job_id) > 0 then
            -- Move to failed state with cancellation
            redis.call('LPUSH', failed_list, job_id)
            redis.call('HSET', job_meta_hash, 'finished_at', now)
            return "cancelled_immediately"
        end

        -- Check if job is active
        if redis.call('HEXISTS', lane_active_hash, job_id) == 1 then
            -- Add to pending cancellations set
            redis.call('SADD', pending_cancellation_set, job_id)
            return "cancellation_pending"
        end

        return "not_found"
        "#,
    )
});

static MULTILANE_POP_BATCH_SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| {
    redis::Script::new(
        r#"
        local queue_id = ARGV[1]
        local now = tonumber(ARGV[2])
        local batch_size = tonumber(ARGV[3])
        local lease_seconds = tonumber(ARGV[4])
        local pop_id = ARGV[5]

        if batch_size > 0 and (not lease_seconds or lease_seconds < 1) then
            return redis.error_reply('ERR lease_seconds must be at least 1')
        end

        local lanes_zset_name = KEYS[1]
        local job_data_hash_name = KEYS[2]
        local pending_cancellation_set = KEYS[3]
        local failed_list_name = KEYS[4]
        local success_list_name = KEYS[5]

        local result_jobs = {}
        local timed_out_jobs = {}
        local cancelled_jobs = {}
        local cleaned_lanes = {}

        -- Helper function to cleanup expired leases at most once per lane per script invocation
        local function cleanup_lane_leases(lane_id)
            if cleaned_lanes[lane_id] then
                return
            end
            cleaned_lanes[lane_id] = true

            local lane_active_hash = 'twmq_multilane:' .. queue_id .. ':lane:' .. lane_id .. ':active'
            local lane_pending_list = 'twmq_multilane:' .. queue_id .. ':lane:' .. lane_id .. ':pending'

            local active_jobs = redis.call('HKEYS', lane_active_hash)

            for _, job_id in ipairs(active_jobs) do
                local job_meta_hash = 'twmq_multilane:' .. queue_id .. ':job:' .. job_id .. ':meta'

                local current_lease_token = redis.call('HGET', job_meta_hash, 'lease_token')

                if current_lease_token then
                    local lease_key = 'twmq_multilane:' .. queue_id .. ':job:' .. job_id .. ':lease:' .. current_lease_token
                    local lease_exists = redis.call('EXISTS', lease_key)

                    if lease_exists == 0 then
                        redis.call('HINCRBY', job_meta_hash, 'attempts', 1)
                        redis.call('HDEL', job_meta_hash, 'lease_token')
                        redis.call('HDEL', lane_active_hash, job_id)
                        redis.call('LPUSH', lane_pending_list, job_id)
                        table.insert(timed_out_jobs, {lane_id, job_id})
                    end
                else
                    redis.call('HINCRBY', job_meta_hash, 'attempts', 1)
                    redis.call('HDEL', lane_active_hash, job_id)
                    redis.call('LPUSH', lane_pending_list, job_id)
                    table.insert(timed_out_jobs, {lane_id, job_id})
                end
            end
        end

        -- Helper function to move delayed jobs to pending for a specific lane
        local function process_delayed_jobs(lane_id)
            local lane_delayed_zset = 'twmq_multilane:' .. queue_id .. ':lane:' .. lane_id .. ':delayed'
            local lane_pending_list = 'twmq_multilane:' .. queue_id .. ':lane:' .. lane_id .. ':pending'

            local delayed_jobs = redis.call('ZRANGEBYSCORE', lane_delayed_zset, 0, now)
            for _, job_id in ipairs(delayed_jobs) do
                local job_meta_hash = 'twmq_multilane:' .. queue_id .. ':job:' .. job_id .. ':meta'
                local reentry_position = redis.call('HGET', job_meta_hash, 'reentry_position') or 'last'

                redis.call('ZREM', lane_delayed_zset, job_id)
                redis.call('HDEL', job_meta_hash, 'reentry_position')

                if reentry_position == 'first' then
                    redis.call('LPUSH', lane_pending_list, job_id)
                else
                    redis.call('RPUSH', lane_pending_list, job_id)
                end
            end
        end

        -- Helper function to pop one job from a lane
        local function pop_job_from_lane(lane_id)
            local lane_pending_list = 'twmq_multilane:' .. queue_id .. ':lane:' .. lane_id .. ':pending'
            local lane_active_hash = 'twmq_multilane:' .. queue_id .. ':lane:' .. lane_id .. ':active'

            -- New jobs and 'last' retries join on the right. Borrow from
            -- the left, where timeout recovery and 'first' retries enter.
            local job_id = redis.call('LPOP', lane_pending_list)
            if not job_id then
                return nil
            end

            local job_data = redis.call('HGET', job_data_hash_name, job_id)
            if not job_data then
                return nil
            end

            local job_meta_hash = 'twmq_multilane:' .. queue_id .. ':job:' .. job_id .. ':meta'
            local created_at = redis.call('HGET', job_meta_hash, 'created_at') or now
            local attempts = redis.call('HINCRBY', job_meta_hash, 'attempts', 1)

            local lease_token = now .. '_' .. job_id .. '_' .. attempts .. '_' .. pop_id
            local lease_key = 'twmq_multilane:' .. queue_id .. ':job:' .. job_id .. ':lease:' .. lease_token

            redis.call('SET', lease_key, '1', 'EX', lease_seconds)
            redis.call('HSET', job_meta_hash, 'processed_at', now, 'lease_token', lease_token)
            redis.call('HSET', lane_active_hash, job_id, attempts)

            return {job_id, job_data, tostring(attempts), tostring(created_at), tostring(now), lease_token}
        end

        -- Step 1: Process pending cancellations first
        local cancel_requests = redis.call('SMEMBERS', pending_cancellation_set)

        for _, job_id in ipairs(cancel_requests) do
            local job_meta_hash = 'twmq_multilane:' .. queue_id .. ':job:' .. job_id .. ':meta'
            local lane_id = redis.call('HGET', job_meta_hash, 'lane_id')

            if lane_id then
                local lane_active_hash = 'twmq_multilane:' .. queue_id .. ':lane:' .. lane_id .. ':active'
                cleanup_lane_leases(lane_id)

                if redis.call('HEXISTS', lane_active_hash, job_id) == 1 then
                    -- Still processing, keep in cancellation set
                else
                    -- Job finished processing, check outcome
                    local lane_pending_list = 'twmq_multilane:' .. queue_id .. ':lane:' .. lane_id .. ':pending'
                    local lane_delayed_zset = 'twmq_multilane:' .. queue_id .. ':lane:' .. lane_id .. ':delayed'
                    local is_delayed = redis.call('ZSCORE', lane_delayed_zset, job_id) ~= false
                    local is_pending = redis.call('LPOS', lane_pending_list, job_id) ~= false
                    -- Historical success entries must not defeat cancellation
                    -- of a reused ID that is now recovered or delayed.
                    if not is_pending and not is_delayed and redis.call('LPOS', success_list_name, job_id) then
                        -- Current work already completed; leave history intact.
                    else
                        if is_pending then
                            redis.call('LREM', lane_pending_list, 0, job_id)
                        end
                        if is_delayed then
                            redis.call('ZREM', lane_delayed_zset, job_id)
                        end
                        redis.call('LREM', failed_list_name, 0, job_id)
                        redis.call('LPUSH', failed_list_name, job_id)
                        redis.call('HSET', job_meta_hash, 'finished_at', now)
                        table.insert(cancelled_jobs, {lane_id, job_id})
                    end
                    redis.call('SREM', pending_cancellation_set, job_id)
                end
            else
                -- Metadata was already pruned; drop the orphaned cancellation entry.
                redis.call('SREM', pending_cancellation_set, job_id)
            end
        end

        -- Step 2: Efficient lane processing
        local lanes_with_scores = redis.call('ZRANGE', lanes_zset_name, 0, -1, 'WITHSCORES')
        local total_lanes = #lanes_with_scores / 2

        if total_lanes == 0 then
            return {result_jobs, cancelled_jobs, timed_out_jobs}
        end

        -- Support housekeeping-only polls (always_poll with 0 available permits)
        -- without altering lane scheduling scores so round-robin order is preserved.
        if batch_size == 0 then
            for i = 1, total_lanes do
                local lane_id = lanes_with_scores[i * 2 - 1]
                local last_score = tonumber(lanes_with_scores[i * 2])
                if last_score ~= now then
                    cleanup_lane_leases(lane_id)
                    process_delayed_jobs(lane_id)
                end
            end
            return {result_jobs, cancelled_jobs, timed_out_jobs}
        end

        local next_lane = {}
        for i = 1, total_lanes - 1 do
            next_lane[i] = i + 1
        end
        next_lane[total_lanes] = 1

        local jobs_popped = 0
        local prev = total_lanes
        local curr = 1
        local remaining_lanes = total_lanes

        while jobs_popped < batch_size and remaining_lanes > 0 do
            local lane_id = lanes_with_scores[curr * 2 - 1]
            local last_score = tonumber(lanes_with_scores[curr * 2])

            -- Only cleanup if not visited this batch (score != now)
            if last_score ~= now then
                cleanup_lane_leases(lane_id)
                process_delayed_jobs(lane_id)
                redis.call('ZADD', lanes_zset_name, now, lane_id)
                lanes_with_scores[curr * 2] = tostring(now)
            end

            -- Try to pop a job from this lane
            local job_result = pop_job_from_lane(lane_id)

            if job_result then
                table.insert(result_jobs, {lane_id, job_result[1], job_result[2], job_result[3], job_result[4], job_result[5], job_result[6]})
                jobs_popped = jobs_popped + 1
                prev = curr
                curr = next_lane[curr]
            else
                -- Check if lane should be removed from Redis
                local lane_pending_list = 'twmq_multilane:' .. queue_id .. ':lane:' .. lane_id .. ':pending'
                local lane_delayed_zset = 'twmq_multilane:' .. queue_id .. ':lane:' .. lane_id .. ':delayed'
                local lane_active_hash = 'twmq_multilane:' .. queue_id .. ':lane:' .. lane_id .. ':active'

                if redis.call('LLEN', lane_pending_list) == 0
                    and redis.call('ZCARD', lane_delayed_zset) == 0
                    and redis.call('HLEN', lane_active_hash) == 0 then
                    redis.call('ZREM', lanes_zset_name, lane_id)
                end

                -- Unlink empty lane in O(1) while preserving round-robin order
                remaining_lanes = remaining_lanes - 1
                if remaining_lanes > 0 then
                    local nxt = next_lane[curr]
                    next_lane[prev] = nxt
                    curr = nxt
                end
            end
        end

        return {result_jobs, cancelled_jobs, timed_out_jobs}
        "#,
    )
});

static MULTILANE_PRUNE_TERMINAL_SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| {
    redis::Script::new(
        r#"
        local queue_id = KEYS[1]
        local list_name = KEYS[2]
        local job_data_hash = KEYS[3]
        local results_hash = KEYS[4]
        local dedupe_set_name = KEYS[5]
        local other_terminal_list = KEYS[6]
        local pending_cancellations = KEYS[7]

        local max_len = tonumber(ARGV[1])

        local job_ids_to_delete = redis.call('LRANGE', list_name, max_len, -1)
        local actually_deleted = 0

        if #job_ids_to_delete > 0 then
            -- Trim first so LPOS observes only retained references. Keep
            -- shared records while either terminal list still names the ID.
            -- LTRIM 0 -1 retains everything, so zero retention needs DEL.
            if max_len == 0 then
                redis.call('DEL', list_name)
            else
                redis.call('LTRIM', list_name, 0, max_len - 1)
            end
            for _, j_id in ipairs(job_ids_to_delete) do
                local job_meta_hash = 'twmq_multilane:' .. queue_id .. ':job:' .. j_id .. ':meta'
                local lane_id = redis.call('HGET', job_meta_hash, 'lane_id')
                local can_delete = true

                if lane_id then
                    -- Check O(1) live states before O(N) list scans, short-circuiting on first hit.
                    -- Redis missing bulk replies become Lua false, not nil.
                    local lane_prefix = 'twmq_multilane:' .. queue_id .. ':lane:' .. lane_id
                    if redis.call('HEXISTS', lane_prefix .. ':active', j_id) == 1
                        or redis.call('ZSCORE', lane_prefix .. ':delayed', j_id) ~= false
                        or redis.call('LPOS', lane_prefix .. ':pending', j_id) ~= false then
                        can_delete = false
                    end
                end

                if can_delete
                    and redis.call('LPOS', list_name, j_id) == false
                    and redis.call('LPOS', other_terminal_list, j_id) == false then
                    local errors_list_name = 'twmq_multilane:' .. queue_id .. ':job:' .. j_id .. ':errors'

                    redis.call('SREM', dedupe_set_name, j_id)
                    -- No retained/live record remains for this cancellation.
                    redis.call('SREM', pending_cancellations, j_id)
                    redis.call('HDEL', job_data_hash, j_id)
                    redis.call('HDEL', results_hash, j_id)
                    redis.call('DEL', job_meta_hash, errors_list_name)
                    actually_deleted = actually_deleted + 1
                end
            end
        end

        return actually_deleted
        "#,
    )
});

struct MultilaneKeys {
    lanes_zset: String,
    success_list: String,
    failed_list: String,
    job_data_hash: String,
    job_result_hash: String,
    dedupe_set: String,
    pending_cancellation_set: String,
}

impl MultilaneKeys {
    fn new(queue_id: &str) -> Self {
        Self {
            lanes_zset: format!("twmq_multilane:{queue_id}:lanes"),
            success_list: format!("twmq_multilane:{queue_id}:success"),
            failed_list: format!("twmq_multilane:{queue_id}:failed"),
            job_data_hash: format!("twmq_multilane:{queue_id}:jobs:data"),
            job_result_hash: format!("twmq_multilane:{queue_id}:jobs:result"),
            dedupe_set: format!("twmq_multilane:{queue_id}:dedup"),
            pending_cancellation_set: format!("twmq_multilane:{queue_id}:pending_cancellations"),
        }
    }
}

/// A multilane queue that provides fair load balancing across multiple lanes
/// while maintaining the same reliability guarantees as the single-lane queue.
pub struct MultilaneQueue<H>
where
    H: DurableExecution,
{
    pub redis: ConnectionManager,
    #[cfg(test)]
    pub(crate) poll_count: std::sync::atomic::AtomicUsize,
    transaction_connections: crate::transaction::TransactionConnections,
    keys: MultilaneKeys,
    handler: Arc<H>,
    options: QueueOptions,
    /// Unique identifier for this multilane queue instance
    queue_id: String,
}

/// Represents a job that can be pushed to a specific lane
pub struct MultilanePushableJob<H>
where
    H: DurableExecution,
{
    options: JobOptions<H::JobData>,
    queue: Arc<MultilaneQueue<H>>,
    lane_id: String,
}

impl<H: DurableExecution> MultilaneQueue<H> {
    pub async fn new(
        redis_url: &str,
        queue_id: &str,
        options: Option<QueueOptions>,
        handler: H,
    ) -> Result<Self, TwmqError> {
        let client = redis::Client::open(redis_url)?;
        let redis = client.get_connection_manager().await?;

        let queue = Self {
            redis,
            #[cfg(test)]
            poll_count: std::sync::atomic::AtomicUsize::new(0),
            transaction_connections: crate::transaction::TransactionConnections::new(client),
            keys: MultilaneKeys::new(queue_id),
            queue_id: queue_id.to_string(),
            options: options.unwrap_or_default(),
            handler: Arc::new(handler),
        };

        Ok(queue)
    }

    pub fn arc(self) -> Arc<Self> {
        Arc::new(self)
    }

    /// Create a job for a specific lane
    pub fn job_for_lane(
        self: Arc<Self>,
        lane_id: &str,
        data: H::JobData,
    ) -> MultilanePushableJob<H> {
        MultilanePushableJob {
            options: JobOptions::new(data),
            queue: self,
            lane_id: lane_id.to_string(),
        }
    }

    pub fn queue_id(&self) -> &str {
        &self.queue_id
    }

    // Redis key naming methods with proper multilane namespacing
    pub fn lanes_zset_name(&self) -> String {
        self.keys.lanes_zset.clone()
    }

    pub fn lane_pending_list_name(&self, lane_id: &str) -> String {
        format!("twmq_multilane:{}:lane:{}:pending", self.queue_id, lane_id)
    }

    pub fn lane_delayed_zset_name(&self, lane_id: &str) -> String {
        format!("twmq_multilane:{}:lane:{}:delayed", self.queue_id, lane_id)
    }

    pub fn lane_active_hash_name(&self, lane_id: &str) -> String {
        format!("twmq_multilane:{}:lane:{}:active", self.queue_id, lane_id)
    }

    pub fn success_list_name(&self) -> String {
        self.keys.success_list.clone()
    }

    pub fn failed_list_name(&self) -> String {
        self.keys.failed_list.clone()
    }

    pub fn job_data_hash_name(&self) -> String {
        self.keys.job_data_hash.clone()
    }

    pub fn job_meta_hash_name(&self, job_id: &str) -> String {
        format!("twmq_multilane:{}:job:{}:meta", self.queue_id, job_id)
    }

    pub fn job_errors_list_name(&self, job_id: &str) -> String {
        format!("twmq_multilane:{}:job:{}:errors", self.queue_id, job_id)
    }

    pub fn job_result_hash_name(&self) -> String {
        self.keys.job_result_hash.clone()
    }

    pub fn dedupe_set_name(&self) -> String {
        self.keys.dedupe_set.clone()
    }

    pub fn pending_cancellation_set_name(&self) -> String {
        self.keys.pending_cancellation_set.clone()
    }

    pub fn lease_key_name(&self, job_id: &str, lease_token: &str) -> String {
        format!(
            "twmq_multilane:{}:job:{}:lease:{}",
            self.queue_id, job_id, lease_token
        )
    }

    fn borrowed_lease_and_meta<'a>(
        &self,
        job: &'a BorrowedJob<H::JobData>,
    ) -> (Cow<'a, str>, Cow<'a, str>) {
        if let Some(lease) = job.queue_lease() {
            (
                Cow::Borrowed(lease.lease_key()),
                Cow::Borrowed(lease.metadata_key()),
            )
        } else {
            (
                Cow::Owned(self.lease_key_name(&job.job.id, &job.lease_token)),
                Cow::Owned(self.job_meta_hash_name(&job.job.id)),
            )
        }
    }

    /// Push a job to a specific lane
    pub async fn push_to_lane(
        &self,
        lane_id: &str,
        job_options: JobOptions<H::JobData>,
    ) -> Result<Job<H::JobData>, TwmqError> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();

        let job = Job {
            id: job_options.id.clone(),
            data: job_options.data,
            attempts: 0,
            created_at: now,
            processed_at: None,
            finished_at: None,
        };

        let job_data = serde_json::to_string(&job.data)?;

        let delay = job_options.delay.unwrap_or(DelayOptions {
            delay: Duration::ZERO,
            position: RequeuePosition::Last,
        });

        let delay_secs = delay_to_queue_seconds(delay.delay);

        let _result: (i32, String) = MULTILANE_PUSH_SCRIPT
            .key(&self.keys.lanes_zset)
            .key(self.lane_delayed_zset_name(lane_id))
            .key(self.lane_pending_list_name(lane_id))
            .key(&self.keys.job_data_hash)
            .key(self.job_meta_hash_name(&job.id))
            .key(&self.keys.dedupe_set)
            .arg(&self.queue_id)
            .arg(lane_id)
            .arg(&job_options.id)
            .arg(&job_data)
            .arg(now)
            .arg(delay_secs)
            .arg(delay.position.as_str())
            .invoke_async(&mut self.redis.clone())
            .await?;

        Ok(job)
    }

    /// Get job by ID (works across all lanes)
    pub async fn get_job(&self, job_id: &str) -> Result<Option<Job<H::JobData>>, TwmqError> {
        let mut conn = self.redis.clone();
        let meta_key = self.job_meta_hash_name(job_id);
        let (job_data_t_json, meta_fields): (
            Option<String>,
            (
                Option<String>,
                Option<String>,
                Option<String>,
                Option<String>,
            ),
        ) = redis::pipe()
            .hget(&self.keys.job_data_hash, job_id)
            .cmd("HMGET")
            .arg(&meta_key)
            .arg("attempts")
            .arg("created_at")
            .arg("processed_at")
            .arg("finished_at")
            .query_async(&mut conn)
            .await?;

        if let Some(data_json) = job_data_t_json {
            let data_t: H::JobData = serde_json::from_str(&data_json)?;
            let (attempts_s, created_at_s, processed_at_s, finished_at_s) = meta_fields;

            let attempts: u32 = attempts_s.and_then(|s| s.parse().ok()).unwrap_or(0);
            let created_at: u64 = created_at_s.and_then(|s| s.parse().ok()).unwrap_or(0);
            let processed_at: Option<u64> = processed_at_s.and_then(|s| s.parse().ok());
            let finished_at: Option<u64> = finished_at_s.and_then(|s| s.parse().ok());

            Ok(Some(Job {
                id: job_id.to_string(),
                data: data_t,
                attempts,
                created_at,
                processed_at,
                finished_at,
            }))
        } else {
            Ok(None)
        }
    }

    /// Count jobs by status across all lanes or for a specific lane
    pub async fn count(
        &self,
        status: JobStatus,
        lane_id: Option<&str>,
    ) -> Result<usize, TwmqError> {
        let mut conn = self.redis.clone();

        let count = match status {
            JobStatus::Pending => {
                if let Some(lane) = lane_id {
                    conn.llen(self.lane_pending_list_name(lane)).await?
                } else {
                    MULTILANE_COUNT_SCRIPT
                        .key(&self.keys.lanes_zset)
                        .arg(&self.queue_id)
                        .arg("pending")
                        .invoke_async(&mut conn)
                        .await?
                }
            }
            JobStatus::Active => {
                if let Some(lane) = lane_id {
                    conn.hlen(self.lane_active_hash_name(lane)).await?
                } else {
                    MULTILANE_COUNT_SCRIPT
                        .key(&self.keys.lanes_zset)
                        .arg(&self.queue_id)
                        .arg("active")
                        .invoke_async(&mut conn)
                        .await?
                }
            }
            JobStatus::Delayed => {
                if let Some(lane) = lane_id {
                    conn.zcard(self.lane_delayed_zset_name(lane)).await?
                } else {
                    MULTILANE_COUNT_SCRIPT
                        .key(&self.keys.lanes_zset)
                        .arg(&self.queue_id)
                        .arg("delayed")
                        .invoke_async(&mut conn)
                        .await?
                }
            }
            JobStatus::Success => conn.llen(&self.keys.success_list).await?,
            JobStatus::Failed => conn.llen(&self.keys.failed_list).await?,
        };

        Ok(count)
    }

    pub async fn lanes_count(&self) -> Result<usize, TwmqError> {
        let mut conn = self.redis.clone();
        let count: usize = conn.zcard(&self.keys.lanes_zset).await?;
        Ok(count)
    }

    /// Cancel a job by ID (works across all lanes)
    pub async fn cancel_job(&self, job_id: &str) -> Result<CancelResult, TwmqError> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();

        let result: String = MULTILANE_CANCEL_SCRIPT
            .key(&self.keys.lanes_zset)
            .key(&self.keys.failed_list)
            .key(&self.keys.pending_cancellation_set)
            .key(self.job_meta_hash_name(job_id))
            .key(&self.keys.job_data_hash)
            .arg(&self.queue_id)
            .arg(job_id)
            .arg(now)
            .invoke_async(&mut self.redis.clone())
            .await?;

        match result.as_str() {
            "cancelled_immediately" => {
                if let Err(e) = self.process_cancelled_job(job_id).await {
                    tracing::error!(
                        job_id = job_id,
                        error = ?e,
                        "Failed to process immediately cancelled job"
                    );
                }
                Ok(CancelResult::CancelledImmediately)
            }
            "cancellation_pending" => Ok(CancelResult::CancellationPending),
            "not_found" => Ok(CancelResult::NotFound),
            _ => Err(TwmqError::Runtime {
                message: format!("Unexpected cancel result: {result}"),
            }),
        }
    }

    /// Start the multilane worker
    pub fn work(self: &Arc<Self>) -> WorkerHandle<MultilaneQueue<H>> {
        let (shutdown_tx, mut shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let semaphore = Arc::new(Semaphore::new(self.options.local_concurrency));
        let completed = Arc::new(tokio::sync::Notify::new());
        let handler = self.handler.clone();
        let outer_queue_clone = self.clone();

        let join_handle = tokio::spawn(async move {
            let mut interval = tokio::time::interval(outer_queue_clone.options.polling_interval);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let handler_clone = handler.clone();
            let always_poll = outer_queue_clone.options.always_poll;

            tracing::info!(
                "Multilane worker started for queue: {}",
                outer_queue_clone.queue_id()
            );

            loop {
                tokio::select! {
                    biased;
                    _ = &mut shutdown_rx => {
                        tracing::info!("Shutdown signal received for multilane queue: {}", outer_queue_clone.queue_id());
                        break;
                    }

                    // Completed permits refill backlog immediately; the timer still
                    // discovers external work and performs lease/delay housekeeping.
                    _ = async {
                        tokio::select! {
                            _ = interval.tick() => {},
                            _ = completed.notified() => {},
                        }
                    } => {
                        let queue_clone = outer_queue_clone.clone();
                        let available_permits = semaphore.available_permits();

                        if available_permits == 0 && !always_poll {
                            tracing::trace!("No permits available, waiting...");
                            continue;
                        }

                        tracing::trace!("Available permits: {}", available_permits);

                        // A Redis reconnect can outlast shutdown. Cancel only
                        // acquisition: an applied pop with an unseen reply leaves
                        // leases to expire; no handler or completion is cancelled.
                        let popped = tokio::select! {
                            biased;
                            _ = &mut shutdown_rx => {
                                tracing::info!("Shutdown interrupted queue polling");
                                break;
                            }
                            result = timings::measure(QueueType::Multilane, Phase::PopBatch,
                                queue_clone.pop_batch_jobs(available_permits)) => result,
                        };
                        match popped {
                            Ok(jobs) => {
                                tracing::trace!("Got {} jobs across lanes", jobs.len());

                                for (lane_id, job) in jobs {
                                    let permit = semaphore.clone().acquire_owned().await.unwrap();
                                    let queue_clone = queue_clone.clone();
                                    let job_id = job.id().to_string();
                                    let handler_clone = handler_clone.clone();
                                    let completed = completed.clone();
                                    let dispatch_timer = Timer::start(QueueType::Multilane, Phase::DispatchWait);
                                    let span = tracing::info_span!(
                                        "twmq_multilane_worker",
                                        job_id,
                                        lane_id = lane_id.as_str()
                                    );

                                    tokio::spawn(async move {
                                        dispatch_timer.finish(timings::Outcome::Success);
                                        let timer = Timer::start(QueueType::Multilane, Phase::Handler);
                                        let result = handler_clone.process(&job).await;
                                        timer.finish_job(&result);

                                        if let Err(e) = timings::measure(
                                            QueueType::Multilane,
                                            Phase::Complete,
                                            queue_clone.complete_job_in_lane(&lane_id, &job, result),
                                        )
                                        .await
                                        {
                                            tracing::error!(
                                                "Failed to complete job {} handling: {:?}",
                                                job.id(),
                                                e
                                            );
                                        }

                                        drop(permit);
                                        completed.notify_one();
                                    }.instrument(span));
                                }
                            }
                            Err(e) => {
                                tracing::error!("Failed to pop batch jobs: {:?}", e);
                                tokio::select! {
                                    biased;
                                    _ = &mut shutdown_rx => break,
                                    _ = sleep(Duration::from_millis(1000)) => {},
                                }
                            }
                        };
                    }
                }
            }

            // Graceful shutdown
            tracing::info!(
                "Waiting for {} active jobs to complete for multilane queue: {}",
                outer_queue_clone.options.local_concurrency - semaphore.available_permits(),
                outer_queue_clone.queue_id()
            );

            let _permits: Vec<_> = (0..outer_queue_clone.options.local_concurrency)
                .map(|_| semaphore.clone().acquire_owned())
                .collect::<futures::future::JoinAll<_>>()
                .await
                .into_iter()
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| TwmqError::Runtime {
                    message: format!("Failed to acquire permits during shutdown: {e}"),
                })?;

            tracing::info!(
                "All jobs completed, multilane worker shutdown complete for queue: {}",
                outer_queue_clone.queue_id()
            );
            Ok(())
        });

        WorkerHandle {
            join_handle,
            shutdown_tx,
            queue: self.clone(),
        }
    }

    /// Pop jobs from multiple lanes in a fair round-robin manner with full atomicity
    pub async fn pop_batch_jobs(
        self: &Arc<Self>,
        batch_size: usize,
    ) -> RedisResult<Vec<(String, BorrowedJob<H::JobData>)>> {
        if batch_size > 0 && self.options.lease_duration.as_secs() == 0 {
            return Err(redis::RedisError::from((
                redis::ErrorKind::InvalidClientConfig,
                "lease_duration must be at least 1 second",
            )));
        }

        #[cfg(test)]
        self.poll_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();

        let results_from_lua: (
            Vec<(String, String, String, String, String, String, String)>,
            Vec<(String, String)>,
            Vec<(String, String)>,
        ) = timings::measure(
            QueueType::Multilane,
            Phase::RedisPop,
            MULTILANE_POP_BATCH_SCRIPT
                .key(&self.keys.lanes_zset)
                .key(&self.keys.job_data_hash)
                .key(&self.keys.pending_cancellation_set)
                .key(&self.keys.failed_list)
                .key(&self.keys.success_list)
                .arg(&self.queue_id)
                .arg(now)
                .arg(batch_size)
                .arg(self.options.lease_duration.as_secs())
                .arg(nanoid::nanoid!())
                .invoke_async(&mut self.redis.clone()),
        )
        .await?;

        let (job_results, cancelled_jobs, timed_out_jobs) = results_from_lua;

        // Log lease timeouts and cancellations with lane context
        for (lane_id, job_id) in &timed_out_jobs {
            tracing::warn!(
                job_id = job_id,
                lane_id = lane_id,
                "Job lease expired, moved back to pending"
            );
        }
        for (lane_id, job_id) in &cancelled_jobs {
            tracing::info!(
                job_id = job_id,
                lane_id = lane_id,
                "Job cancelled by user request"
            );
        }

        let mut jobs = Vec::with_capacity(job_results.len());
        for (
            lane_id,
            job_id_str,
            job_data_t_json,
            attempts_str,
            created_at_str,
            processed_at_str,
            lease_token,
        ) in job_results
        {
            match serde_json::from_str::<H::JobData>(&job_data_t_json) {
                Ok(data_t) => {
                    let attempts: u32 = attempts_str.parse().unwrap_or(1);
                    let created_at: u64 = created_at_str.parse().unwrap_or(now);
                    let processed_at: u64 = processed_at_str.parse().unwrap_or(now);

                    let job = Job {
                        id: job_id_str,
                        data: data_t,
                        attempts,
                        created_at,
                        processed_at: Some(processed_at),
                        finished_at: None,
                    };

                    let metadata_key = self.job_meta_hash_name(&job.id);
                    let lease_key = self.lease_key_name(&job.id, &lease_token);
                    let borrowed =
                        BorrowedJob::new(job, lease_token).with_lease_keys(metadata_key, lease_key);
                    jobs.push((lane_id, borrowed));
                }
                Err(e) => {
                    tracing::error!(
                        job_id = job_id_str,
                        lane_id = lane_id,
                        error = ?e,
                        "Failed to deserialize job data. Spawning task to move job to failed state.",
                    );

                    let queue_clone = self.clone();
                    tokio::spawn(async move {
                        let job: Job<Option<H::JobData>> = Job {
                            id: job_id_str,
                            data: None,
                            attempts: attempts_str.parse().unwrap_or(1),
                            created_at: created_at_str.parse().unwrap_or(now),
                            processed_at: processed_at_str.parse().ok(),
                            finished_at: Some(now),
                        };

                        let twmq_error: TwmqError = e.into();

                        if let Err(e) = queue_clone
                            .complete_job_queue_error_in_lane(
                                &lane_id,
                                &job,
                                &lease_token,
                                &twmq_error.into(),
                            )
                            .await
                        {
                            tracing::error!(
                                job_id = job.id,
                                lane_id = lane_id,
                                error = ?e,
                                "Failed to complete job fail handling successfully",
                            );
                        }
                    });
                }
            }
        }

        // Process cancelled jobs through hook system
        for (lane_id, job_id) in cancelled_jobs {
            let queue_clone = self.clone();
            tokio::spawn(async move {
                if let Err(e) = queue_clone.process_cancelled_job(&job_id).await {
                    tracing::error!(
                        job_id = job_id,
                        lane_id = lane_id,
                        error = ?e,
                        "Failed to process cancelled job"
                    );
                }
            });
        }

        Ok(jobs)
    }

    /// Process a cancelled job through the hook system with user cancellation error
    async fn process_cancelled_job(&self, job_id: &str) -> Result<(), TwmqError> {
        match self.get_job(job_id).await? {
            Some(job) => {
                let cancellation_error = H::ErrorData::user_cancelled();

                let mut pipeline = redis::pipe();
                pipeline.atomic();

                let mut tx_context = TransactionContext::borrowed(&mut pipeline, self.queue_id());

                let fail_hook_data = FailHookData {
                    error: &cancellation_error,
                };

                let borrowed_job = BorrowedJob::new(job, "cancelled".to_string());
                self.handler
                    .on_fail(&borrowed_job, fail_hook_data, &mut tx_context)
                    .await;

                pipeline.query_async::<()>(&mut self.redis.clone()).await?;

                tracing::info!(
                    job_id = job_id,
                    "Successfully processed job cancellation hooks"
                );

                Ok(())
            }
            None => {
                tracing::warn!(
                    job_id = job_id,
                    "Cancelled job not found when trying to process hooks"
                );
                Ok(())
            }
        }
    }

    // Job completion methods (same as single-lane queue but with multilane naming)
    fn add_success_operations(
        &self,
        job: &BorrowedJob<H::JobData>,
        lease_key: &str,
        meta_key: &str,
        result: &H::Output,
        pipeline: &mut Pipeline,
    ) -> Result<(), TwmqError> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();

        pipeline.del(lease_key);

        pipeline
            .lpush(&self.keys.success_list, &job.job.id)
            .hset(meta_key, "finished_at", now)
            .hdel(meta_key, "lease_token");

        let result_json = serde_json::to_string(result)?;
        pipeline.hset(&self.keys.job_result_hash, &job.job.id, result_json);

        // For "active" idempotency mode, remove from deduplication set immediately
        if self.options.idempotency_mode == crate::queue::IdempotencyMode::Active {
            pipeline.srem(&self.keys.dedupe_set, &job.job.id);
        }

        Ok(())
    }

    async fn prune_terminal_list(
        &self,
        list_key: &str,
        other_terminal_key: &str,
        max_len: usize,
        label: &str,
    ) -> Result<(), TwmqError> {
        let trimmed_count: usize = timings::measure(
            QueueType::Multilane,
            Phase::RedisPrune,
            MULTILANE_PRUNE_TERMINAL_SCRIPT
                .key(&self.queue_id)
                .key(list_key)
                .key(&self.keys.job_data_hash)
                .key(&self.keys.job_result_hash)
                .key(&self.keys.dedupe_set)
                .key(other_terminal_key)
                .key(&self.keys.pending_cancellation_set)
                .arg(max_len)
                .invoke_async(&mut self.redis.clone()),
        )
        .await?;

        if trimmed_count > 0 {
            tracing::info!("Pruned {} {} jobs", trimmed_count, label);
        }

        Ok(())
    }

    async fn post_success_completion(&self) -> Result<(), TwmqError> {
        self.prune_terminal_list(
            &self.keys.success_list,
            &self.keys.failed_list,
            self.options.max_success,
            "successful",
        )
        .await
    }

    fn add_nack_operations(
        &self,
        job: &BorrowedJob<H::JobData>,
        lease_key: &str,
        meta_key: &str,
        error: &H::ErrorData,
        delay: Option<Duration>,
        position: RequeuePosition,
        pipeline: &mut Pipeline,
    ) -> Result<(), TwmqError> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();

        pipeline.del(lease_key);
        pipeline.hdel(meta_key, "lease_token");

        let error_record = JobErrorRecord {
            attempt: job.job.attempts,
            error,
            details: JobErrorType::nack(delay, position),
            created_at: now,
        };

        let error_json = crate::diagnostics::encode_record(&error_record)?;
        crate::diagnostics::append_record(
            pipeline,
            &self.job_errors_list_name(&job.job.id),
            error_json,
        );

        Ok(())
    }

    async fn post_nack_completion(&self) -> Result<(), TwmqError> {
        Ok(())
    }

    fn add_fail_operations(
        &self,
        job: &BorrowedJob<H::JobData>,
        lease_key: &str,
        meta_key: &str,
        error: &H::ErrorData,
        pipeline: &mut Pipeline,
    ) -> Result<(), TwmqError> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();

        pipeline.del(lease_key);
        pipeline
            .lpush(&self.keys.failed_list, &job.job.id)
            .hset(meta_key, "finished_at", now)
            .hdel(meta_key, "lease_token");

        let error_record = JobErrorRecord {
            attempt: job.job.attempts,
            error,
            details: JobErrorType::fail(),
            created_at: now,
        };
        let error_json = crate::diagnostics::encode_record(&error_record)?;
        crate::diagnostics::append_record(
            pipeline,
            &self.job_errors_list_name(&job.job.id),
            error_json,
        );

        // For "active" idempotency mode, remove from deduplication set immediately
        if self.options.idempotency_mode == crate::queue::IdempotencyMode::Active {
            pipeline.srem(&self.keys.dedupe_set, &job.job.id);
        }

        Ok(())
    }

    async fn post_fail_completion(&self) -> Result<(), TwmqError> {
        self.prune_terminal_list(
            &self.keys.failed_list,
            &self.keys.success_list,
            self.options.max_failed,
            "failed",
        )
        .await
    }

    #[cfg(test)]
    async fn complete_job(
        &self,
        job: &BorrowedJob<H::JobData>,
        result: JobResult<H::Output, H::ErrorData>,
    ) -> Result<(), TwmqError> {
        let mut conn = self.redis.clone();
        let lane_id: Option<String> = conn
            .hget(self.job_meta_hash_name(&job.job.id), "lane_id")
            .await?;
        let lane_id = lane_id.ok_or_else(|| TwmqError::Runtime {
            message: format!("Job {} missing lane_id in metadata", job.job.id),
        })?;
        self.complete_job_in_lane(&lane_id, job, result).await
    }

    #[tracing::instrument(level = "debug", skip_all, fields(job_id = job.id(), queue = self.queue_id()))]
    async fn complete_job_in_lane(
        &self,
        lane_id: &str,
        job: &BorrowedJob<H::JobData>,
        result: JobResult<H::Output, H::ErrorData>,
    ) -> Result<(), TwmqError> {
        let (lease_key, meta_key) = self.borrowed_lease_and_meta(job);

        // Build pipeline with hooks and operations
        let mut hook_pipeline = redis::pipe();
        let mut tx_context = TransactionContext::borrowed(&mut hook_pipeline, self.queue_id());

        match &result {
            Ok(output) => {
                let success_hook_data = SuccessHookData { result: output };
                self.handler
                    .on_success(job, success_hook_data, &mut tx_context)
                    .await;
                self.add_success_operations(
                    job,
                    &lease_key,
                    &meta_key,
                    output,
                    &mut hook_pipeline,
                )?;
                // Remove from lane's active hash
                hook_pipeline.hdel(self.lane_active_hash_name(lane_id), &job.job.id);
            }
            Err(JobError::Nack {
                error,
                delay,
                position,
            }) => {
                let nack_hook_data = NackHookData {
                    error,
                    delay: *delay,
                    position: *position,
                };
                self.handler
                    .on_nack(job, nack_hook_data, &mut tx_context)
                    .await;
                self.add_nack_operations(
                    job,
                    &lease_key,
                    &meta_key,
                    error,
                    *delay,
                    *position,
                    &mut hook_pipeline,
                )?;

                // Remove from lane's active hash and requeue to appropriate lane queue
                hook_pipeline.hdel(self.lane_active_hash_name(lane_id), &job.job.id);

                if let Some(delay_duration) = delay {
                    let now = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap()
                        .as_secs();
                    let delay_until = now + delay_to_queue_seconds(*delay_duration);

                    hook_pipeline
                        .hset(meta_key.as_ref(), "reentry_position", position.as_str())
                        .zadd(
                            self.lane_delayed_zset_name(lane_id),
                            &job.job.id,
                            delay_until,
                        );
                } else {
                    match position {
                        RequeuePosition::First => {
                            hook_pipeline.lpush(self.lane_pending_list_name(lane_id), &job.job.id);
                        }
                        RequeuePosition::Last => {
                            hook_pipeline.rpush(self.lane_pending_list_name(lane_id), &job.job.id);
                        }
                    }
                }
            }
            Err(JobError::Fail(error)) => {
                let fail_hook_data = FailHookData { error };
                self.handler
                    .on_fail(job, fail_hook_data, &mut tx_context)
                    .await;
                self.add_fail_operations(job, &lease_key, &meta_key, error, &mut hook_pipeline)?;
                // Remove from lane's active hash
                hook_pipeline.hdel(self.lane_active_hash_name(lane_id), &job.job.id);
            }
        }

        if self
            .transaction_connections
            .commit_if_leased(QueueType::Multilane, &lease_key, hook_pipeline)
            .await?
        {
            match &result {
                Ok(_) => self.post_success_completion().await?,
                Err(JobError::Nack { .. }) => self.post_nack_completion().await?,
                Err(JobError::Fail(_)) => self.post_fail_completion().await?,
            }
        }
        Ok(())
    }

    #[cfg(test)]
    async fn complete_job_queue_error(
        &self,
        job: &Job<Option<H::JobData>>,
        lease_token: &str,
        error: &H::ErrorData,
    ) -> Result<(), TwmqError> {
        let mut conn = self.redis.clone();
        let lane_id: Option<String> = conn
            .hget(self.job_meta_hash_name(&job.id), "lane_id")
            .await?;
        let lane_id = lane_id.unwrap_or_else(|| "unknown".to_string());
        self.complete_job_queue_error_in_lane(&lane_id, job, lease_token, error)
            .await
    }

    #[tracing::instrument(level = "debug", skip_all, fields(job_id = job.id, queue = self.queue_id()))]
    async fn complete_job_queue_error_in_lane(
        &self,
        lane_id: &str,
        job: &Job<Option<H::JobData>>,
        lease_token: &str,
        error: &H::ErrorData,
    ) -> Result<(), TwmqError> {
        let mut hook_pipeline = redis::pipe();
        let mut tx_context = TransactionContext::borrowed(&mut hook_pipeline, self.queue_id());

        let twmq_error = TwmqError::Runtime {
            message: "Job processing failed with user error".to_string(),
        };
        let queue_error_hook_data = QueueInternalErrorHookData { error: &twmq_error };
        self.handler
            .on_queue_error(job, queue_error_hook_data, &mut tx_context)
            .await;

        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();

        let lease_key = self.lease_key_name(&job.id, lease_token);
        let job_meta_hash = self.job_meta_hash_name(&job.id);

        hook_pipeline.del(&lease_key);
        hook_pipeline
            .hdel(self.lane_active_hash_name(lane_id), &job.id)
            .lpush(&self.keys.failed_list, &job.id)
            .hset(&job_meta_hash, "finished_at", now)
            .hdel(&job_meta_hash, "lease_token");

        let error_record = JobErrorRecord {
            attempt: job.attempts,
            error,
            details: JobErrorType::fail(),
            created_at: now,
        };
        let error_json = crate::diagnostics::encode_record(&error_record)?;
        crate::diagnostics::append_record(
            &mut hook_pipeline,
            &self.job_errors_list_name(&job.id),
            error_json,
        );

        // For "active" idempotency mode, remove from deduplication set immediately
        if self.options.idempotency_mode == crate::queue::IdempotencyMode::Active {
            hook_pipeline.srem(&self.keys.dedupe_set, &job.id);
        }

        if self
            .transaction_connections
            .commit_if_leased(QueueType::Multilane, &lease_key, hook_pipeline)
            .await?
        {
            self.post_fail_completion().await?;
        }
        Ok(())
    }
}

impl<H: DurableExecution> MultilanePushableJob<H> {
    pub fn delay(mut self, delay: Duration) -> Self {
        self.options.delay = Some(DelayOptions {
            delay,
            position: RequeuePosition::Last,
        });
        self
    }

    pub fn delay_with_position(mut self, delay: Duration, position: RequeuePosition) -> Self {
        self.options.delay = Some(DelayOptions { delay, position });
        self
    }

    pub fn id(mut self, id: String) -> Self {
        self.options.id = id;
        self
    }

    pub async fn push(self) -> Result<Job<H::JobData>, TwmqError> {
        self.queue.push_to_lane(&self.lane_id, self.options).await
    }
}

#[cfg(test)]
#[path = "multilane_lease_tests.rs"]
mod lease_tests;

#[cfg(test)]
#[path = "multilane_diagnostic_tests.rs"]
mod diagnostic_tests;
