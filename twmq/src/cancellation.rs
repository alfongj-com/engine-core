//! Capture the cancelled generation before making its ID reusable. Never
//! reload the current job to run a hook for an earlier generation.
use crate::{
    BorrowedJob, DurableExecution, FailHookData, UserCancellable, error::TwmqError,
    hooks::TransactionContext, job::Job,
};
use redis::aio::ConnectionManager;

pub(super) type Row = (String, Vec<u8>, String, String, String, String);

/// Both immediate cancellation and the post-expiry sweep run this exact
/// transition. A terminal job never consumes a second cancellation. A
/// single reply carries the whole cancelled generation, even if a new
/// admission wins the race against the hook or retention pruning.
pub(super) fn script(body: &str) -> redis::Script {
    const COMMON: &str = r#"
    local function cancel_ready(id, pending, delayed, failed, meta, data, dedup, release, requests, now)
        local waiting = redis.call('LPOS', pending, id)
        local scheduled = redis.call('ZSCORE', delayed, id)
        if not waiting and not scheduled then
            redis.call('SREM', requests, id)
            return false
        end
        local payload = redis.call('HGET', data, id) or ''
        local info = redis.call('HMGET', meta, 'attempts', 'created_at', 'processed_at')
        -- Validate the remaining key types before removing runnable work.
        redis.call('LLEN', failed)
        redis.call('SCARD', requests)
        if release == '1' then redis.call('SCARD', dedup) end
        if waiting then redis.call('LREM', pending, 0, id) end
        if scheduled then redis.call('ZREM', delayed, id) end
        redis.call('LPUSH', failed, id)
        redis.call('HSET', meta, 'finished_at', now)
        redis.call('SREM', requests, id)
        if release == '1' then redis.call('SREM', dedup, id) end
        return {id, payload, info[1] or '0', info[2] or '0', info[3] or '', tostring(now)}
    end
    "#;
    redis::Script::new(&format!("{COMMON}\n{body}"))
}

pub(super) async fn notify<H: DurableExecution>(
    handler: &H,
    queue: &str,
    redis: &ConnectionManager,
    (id, data, attempts, created, processed, finished): Row,
) -> Result<(), TwmqError> {
    let job = Job {
        id,
        data: serde_json::from_slice(&data)?,
        attempts: attempts.parse().unwrap_or_default(),
        created_at: created.parse().unwrap_or_default(),
        processed_at: processed.parse().ok(),
        finished_at: finished.parse().ok(),
    };
    let mut pipeline = redis::pipe();
    pipeline.atomic();
    let mut context = TransactionContext::borrowed(&mut pipeline, queue);
    let error = H::ErrorData::user_cancelled();
    handler
        .on_fail(
            &BorrowedJob::new(job, "cancelled".into()),
            FailHookData { error: &error },
            &mut context,
        )
        .await;
    if !pipeline.is_empty() {
        pipeline.query_async::<()>(&mut redis.clone()).await?;
    }
    Ok(())
}
