use std::borrow::Cow;

pub use crate::transaction::{PendingRemoval, remove_pending};

use crate::{DurableExecution, enqueue::Prepared, error::TwmqError, job::PushableJob};

// A minimal transaction context that hooks can use
pub struct TransactionContext<'a> {
    // A handler may log and discard queue_job's Result. Preserve its
    // first error so the source job cannot commit without its child.
    failed: Option<TwmqError>,
    pipeline: &'a mut redis::Pipeline,
    // Queue name for context
    queue_name: Cow<'a, str>,
}

impl<'a> TransactionContext<'a> {
    pub fn new(pipeline: &'a mut redis::Pipeline, queue_name: String) -> Self {
        Self {
            failed: None,
            pipeline,
            queue_name: Cow::Owned(queue_name),
        }
    }

    pub(crate) fn borrowed(pipeline: &'a mut redis::Pipeline, queue_name: &'a str) -> Self {
        Self {
            failed: None,
            pipeline,
            queue_name: Cow::Borrowed(queue_name),
        }
    }

    /// Stage writes until lease validation. The queue accepts simple hash,
    /// list, set and counter updates, single-key DEL and the fixed scripts
    /// below. Unsupported commands are rejected before any write. Prefer
    /// queue_job for dispatch. Keep hook keys separate from queue internals.
    pub fn pipeline(&mut self) -> &mut redis::Pipeline {
        self.pipeline
    }

    pub(crate) fn check(self) -> Result<(), TwmqError> {
        self.failed.map_or(Ok(()), Err)
    }

    // Queue name accessor
    pub fn queue_name(&self) -> &str {
        &self.queue_name
    }

    /// Schedule a job under the destination queue's usual deduplication rule.
    /// The destination check runs when the source pipeline commits.
    pub fn queue_job<H: DurableExecution>(
        &mut self,
        job: PushableJob<H>,
    ) -> Result<&mut Self, TwmqError> {
        let keys = job.queue.keys();
        let meta = job.queue.job_meta_hash_name(&job.options.id);
        let prepared = Prepared::new(job.options).inspect_err(|error| {
            self.failed.get_or_insert_with(|| error.clone());
        })?;
        prepared.append(keys.push_keys(&meta), self.pipeline);
        Ok(self)
    }
}

/// Release a JSON lock only if the named owner still holds it. Optionally
/// update the deployment cache. Can also run as a standalone EVAL.
pub const RELEASE_OWNED_LOCK: &str = r#"
local value = redis.call('GET', KEYS[1])
if not value then return 0 end
local ok, data = pcall(cjson.decode, value)
if not ok or type(data) ~= 'table' or data.lock_id ~= ARGV[1] then return 0 end
if ARGV.check_only then return 1 end
redis.call('DEL', KEYS[1])
if ARGV[2] ~= '' then redis.call('SETEX', KEYS[2], 3600, ARGV[2]) end
return 1
"#;

/// Start completed-intent retention only for a matching fingerprint
/// and, when requested, an absent signed attempt.
pub const FINISH_ADMISSION: &str = r#"
if redis.call('HGET', KEYS[1], 'fingerprint') == ARGV[3]
    and (ARGV[4] == '0' or redis.call('EXISTS', KEYS[2]) == 0) then
    if ARGV.check_only then return 1 end
    redis.call('HSET', KEYS[1], 'state', ARGV[1])
    redis.call('EXPIRE', KEYS[1], ARGV[2])
end
return 1
"#;
