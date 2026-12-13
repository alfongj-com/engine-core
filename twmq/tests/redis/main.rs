//! Run these integration tests with `python3 scripts/local_redis_tests.py --suite redis`.
//! Each queue has a fresh name. The script owns and tears down the Redis child.
use redis::{AsyncCommands, aio::ConnectionManager};
use std::sync::Once;

mod basic;
mod basic_hook;
mod delay;
mod fixtures;
mod idempotency_modes;
mod lease_expiry;
mod multilane_batch_pop;
mod nack;
mod prune;

fn redis_url() -> String {
    static LOGGING: Once = Once::new();
    LOGGING.call_once(|| {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .with_test_writer()
            .try_init();
    });
    std::env::var("TEST_REDIS_URL").expect("set TEST_REDIS_URL to a disposable Redis instance")
}

async fn cleanup_redis_keys(conn: &ConnectionManager, name: &str) {
    let mut conn = conn.clone();
    assert!(!name.contains(['*', '?', '[', ']', '\\']));
    let keys: Vec<String> = conn.keys(format!("twmq:{name}:*")).await.unwrap();
    if !keys.is_empty() {
        let _: usize = conn.del(keys).await.unwrap();
    }
}
