//! Queue admission for ordinary pushes, lanes and lease-fenced hooks.
use std::{
    sync::LazyLock,
    time::{SystemTime, UNIX_EPOCH},
};

use redis::aio::ConnectionManager;
use serde::{Serialize, de::DeserializeOwned};

use crate::{
    QueueKeys, delay_score,
    error::TwmqError,
    job::{Job, JobOptions},
};

// Keep the duplicate check ahead of *all* writes, including cancellation
// cleanup. A retry (NACK) remains the same admission and never runs this code.
// Only the multilane variant supplies the lane index and ID.
pub(crate) const PUSH: &str = r#"
    local cancel, delayed, pending, data, meta, dedup, lanes = unpack(KEYS)
    local id, payload, now, due, position, lane = unpack(ARGV)
    if redis.call('SISMEMBER', dedup, id) == 1 then return 0 end

    -- Redis does not roll back earlier writes on a command error.
    local types = {'set', 'zset', 'list', 'hash', 'hash', 'set', 'zset'}
    for i, key in ipairs(KEYS) do
        local actual = redis.call('TYPE', key).ok
        if actual ~= 'none' and actual ~= types[i] then
            return redis.error_reply('invalid enqueue key type')
        end
    end
    if redis.call('HEXISTS', meta, 'lease_token') == 1 then
        return redis.error_reply('missing dedup entry for active job')
    end

    if ARGV.check_only then return 1 end

    -- A terminal owner may have finished before the next cancel sweep.
    -- The replacement must not inherit its cancellation or timestamps.
    redis.call('SREM', cancel, id)
    redis.call('HDEL', meta, 'processed_at', 'finished_at', 'reentry_position', 'wake_on_arrival')
    redis.call('HSET', meta, 'created_at', now, 'attempts', 0)
    redis.call('HSET', data, id, payload)
    redis.call('SADD', dedup, id)
    if lane then
        redis.call('ZADD', lanes, 'NX', 0, lane)
        redis.call('HSET', meta, 'lane_id', lane)
    end
    if due ~= '' then
        redis.call('HSET', meta, 'reentry_position', position)
        redis.call('ZADD', delayed, due, id)
    else
        redis.call('RPUSH', pending, id)
    end
    return 1
"#;

static SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| redis::Script::new(PUSH));

impl QueueKeys {
    pub(crate) fn push_keys<'a>(&'a self, meta: &'a str) -> [&'a str; 6] {
        [
            &self.pending_cancellation_set,
            &self.delayed_zset,
            &self.pending_list,
            &self.job_data_hash,
            meta,
            &self.dedupe_set,
        ]
    }
}

pub(crate) struct Prepared<T: Clone> {
    job: Job<T>,
    payload: String,
    due: String,
    position: &'static str,
}

impl<T: Clone + Serialize + DeserializeOwned + Send + Sync + 'static> Prepared<T> {
    pub(crate) fn new(options: JobOptions<T>) -> Result<Self, TwmqError> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let (due, position) = match options.delay {
            Some(d) if !d.delay.is_zero() => (delay_score(now, d.delay)?, d.position.as_str()),
            _ => (String::new(), "last"),
        };
        Ok(Self {
            payload: serde_json::to_string(&options.data)?,
            job: Job {
                id: options.id,
                data: options.data,
                attempts: 0,
                created_at: now.as_secs(),
                processed_at: None,
                finished_at: None,
            },
            due,
            position,
        })
    }

    fn args(&self) -> (&str, &str, u64, &str, &str) {
        (
            &self.job.id,
            &self.payload,
            self.job.created_at,
            &self.due,
            self.position,
        )
    }

    pub(crate) async fn push(
        self,
        keys: [&str; 6],
        lane: Option<(&str, &str)>,
        conn: &mut ConnectionManager,
    ) -> Result<Job<T>, TwmqError> {
        let mut cmd = SCRIPT.key(&keys[..]);
        cmd.arg(self.args());
        if let Some((lanes, id)) = lane {
            cmd.key(lanes).arg(id);
        }
        let _: i32 = cmd.invoke_async(conn).await?;
        // As before, callers receive their submission even on a duplicate.
        Ok(self.job)
    }

    pub(crate) fn append(self, keys: [&str; 6], pipeline: &mut redis::Pipeline) {
        // EVALSHA cannot recover from NOSCRIPT inside a producer's EXEC.
        pipeline
            .cmd("EVAL")
            .arg(PUSH)
            .arg(keys.len())
            .arg(&keys[..])
            .arg(self.args());
    }
}

// Administrative deduplication changes must serialize with admission and
// completion. The whole-queue guard is constant time. Only the targeted
// maintenance operation can scan the pending list.
static RESET_DEDUP: LazyLock<redis::Script> = LazyLock::new(|| {
    redis::Script::new(
        r#"
    local pending, delayed, active, dedup = unpack(KEYS)
    local id = ARGV[1]
    if id then
        if redis.call('HEXISTS', active, id) == 1
            or redis.call('ZSCORE', delayed, id)
            or redis.call('LPOS', pending, id) then return 0 end
        redis.call('SREM', dedup, id)
    else
        if redis.call('HLEN', active) + redis.call('ZCARD', delayed)
            + redis.call('LLEN', pending) > 0 then return 0 end
        redis.call('DEL', dedup)
    end
    return 1
"#,
    )
});

impl QueueKeys {
    pub(crate) async fn reset_dedup(
        &self,
        id: Option<&str>,
        conn: &mut ConnectionManager,
    ) -> Result<(), TwmqError> {
        let mut cmd = RESET_DEDUP.key(&self.pending_list);
        cmd.key(&self.delayed_zset)
            .key(&self.active_hash)
            .key(&self.dedupe_set);
        if let Some(id) = id {
            cmd.arg(id);
        }
        if cmd.invoke_async::<bool>(conn).await? {
            Ok(())
        } else {
            Err(TwmqError::LiveJobs)
        }
    }
}
