//! Every distinct one-wallet admission decision, including exact retries.
//! Seed only fields read by admission. No network or processing worker.
use super::*;
use crate::transaction_registry::TransactionRegistry;
use futures::{StreamExt, stream};
use std::collections::BTreeMap;
use twmq::{IdempotencyMode, Queue, queue::QueueOptions};

// Masks use the low three bits for the three TLA+ IDs.
type Step<'a> = (u8, u8, &'a str, u8, u8, u8, &'a str);
const FUTURE: u64 = 4_000_000_000;

fn ids(mask: u8) -> Vec<String> {
    (1..=3)
        .filter(|i| mask & (1 << (i - 1)) != 0)
        .map(|i| i.to_string())
        .collect()
}

async fn project(step: Step<'_>, physical: &str) {
    let (seen, pending, _, id, next_seen, next_pending, next_owner) = step;
    let f = Fixture::new().await;
    let mut redis = f.shared.clone();
    let store = f.store();
    let registry = TransactionRegistry::new(redis.clone(), Some(f.namespace.clone()));
    let (observed, _) = tokio::sync::mpsc::unbounded_channel();
    let queue = Queue::builder()
        .redis_connection_manager(redis.clone(), f.client.clone())
        .name(format!("{}:wallet", f.namespace))
        .options(QueueOptions {
            idempotency_mode: IdempotencyMode::Active,
            ..Default::default()
        })
        .handler(WalletDrain {
            redis: redis.clone(),
            pending: store.pending_transactions_zset_name(),
            observed,
            release: tokio::sync::Notify::new(),
            idle_wait: None,
        })
        .build()
        .await
        .unwrap();
    let wallet = format!("eoa_{}_31337", Address::ZERO);
    let meta = queue.job_meta_hash_name(&wallet);
    let lane = store.pending_transactions_zset_name();
    let ready = queue.pending_list_name();
    let active = queue.active_hash_name();
    let delayed = queue.delayed_zset_name();
    let admit = |key: &str| store.admit(serializable_request(key), &registry, &queue);

    for key in ids(seen) {
        admit(&key).await.unwrap();
    }
    for key in ids(seen & !pending) {
        let _: () = redis.zrem(&lane, &key).await.unwrap();
        let _: () = redis
            .hset(store.transaction_data_key_name(&key), "status", "confirmed")
            .await
            .unwrap();
    }
    if physical != "ready" {
        let _: () = redis.del(&ready).await.unwrap();
    }
    let deadline = match physical {
        "active" => {
            let _: () = redis.hset(&active, &wallet, "loan").await.unwrap();
            None
        }
        "idle" => {
            let _: () = redis.srem(queue.dedupe_set_name(), &wallet).await.unwrap();
            None
        }
        "armed" | "backoff" => Some(FUTURE),
        "due" | "elapsed" => Some(1),
        "ready" => None,
        _ => unreachable!(),
    };
    if let Some(score) = deadline {
        let _: () = redis.zadd(&delayed, &wallet, score).await.unwrap();
    }
    let marked = matches!(physical, "armed" | "elapsed");
    if marked {
        let _: () = redis.hset(&meta, "wake_on_arrival", 1).await.unwrap();
    }
    admit(&id.to_string()).await.unwrap();

    // Both the binding and the existing status must survive a retry.
    let routes: BTreeMap<String, String> = redis.hgetall(registry.registry_key()).await.unwrap();
    assert_eq!(
        routes,
        ids(next_seen)
            .into_iter()
            .map(|key| (key, "eoa_executor".to_owned()))
            .collect()
    );
    let mut waiting: Vec<String> = redis.zrange(&lane, 0, -1).await.unwrap();
    waiting.sort();
    assert_eq!(waiting, ids(next_pending));
    for i in 1..=3 {
        let key = i.to_string();
        let (body, status): (Option<String>, Option<String>) = redis
            .hget(
                store.transaction_data_key_name(&key),
                &["user_request", "status"][..],
            )
            .await
            .unwrap();
        let expected = if next_seen & (1 << (i - 1)) == 0 {
            None
        } else if waiting.contains(&key) {
            Some("pending")
        } else {
            Some("confirmed")
        };
        assert_eq!(status.as_deref(), expected);
        assert_eq!(
            body,
            expected.map(|_| serde_json::to_string(&serializable_request(&key)).unwrap())
        );
    }

    let owner = vec![wallet.clone()];
    let loans: BTreeMap<String, String> = redis.hgetall(&active).await.unwrap();
    let list: Vec<String> = redis.lrange(&ready, 0, -1).await.unwrap();
    let timers: Vec<(String, u64)> = redis.zrange_withscores(&delayed, 0, -1).await.unwrap();
    assert!(
        redis
            .sismember::<_, _, bool>(queue.dedupe_set_name(), &wallet)
            .await
            .unwrap()
    );
    assert!(
        redis
            .hexists::<_, _, bool>(queue.job_data_hash_name(), &wallet)
            .await
            .unwrap()
    );
    assert_eq!(
        loans,
        if next_owner == "active" {
            BTreeMap::from([(wallet.clone(), "loan".to_owned())])
        } else {
            BTreeMap::new()
        }
    );
    let fresh = seen != next_seen;
    let accelerated = marked && fresh;
    let score = if accelerated { Some(0) } else { deadline };
    assert_eq!(
        timers,
        score
            .into_iter()
            .map(|t| (wallet.clone(), t))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        redis
            .hexists::<_, _, bool>(meta, "wake_on_arrival")
            .await
            .unwrap(),
        marked && !fresh
    );
    assert_eq!(
        list,
        if next_owner == "ready" && score.is_none() {
            owner
        } else {
            Vec::new()
        }
    );
    if score.is_some() {
        assert_eq!(
            next_owner,
            if score != Some(FUTURE) {
                "ready"
            } else if marked {
                "armed"
            } else {
                "backoff"
            }
        );
    }
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn projected_admissions() {
    let cases: Vec<Step<'_>> =
        serde_json::from_str(include_str!("../../../../formal/wake-observations.json")).unwrap();
    assert_eq!(cases.len(), 258);
    let mut inputs = Vec::new();
    for step in cases {
        inputs.push((step, step.2));
        // Ready can mean in the list or due but awaiting promotion.
        // An elapsed, marked timer only occurs with an empty pending set.
        if step.2 == "ready" {
            inputs.push((step, "due"));
            if step.1 == 0 {
                inputs.push((step, "elapsed"));
            }
        }
    }
    let checks = inputs.len();
    assert_eq!(checks, 357);
    // Each case owns a fresh namespace. Let Redis group the durable writes.
    stream::iter(inputs)
        .for_each_concurrent(8, |(step, physical)| project(step, physical))
        .await;
    if let Some(dir) = std::env::var_os("ENGINE_TLC_WAKE") {
        std::fs::write(
            std::path::PathBuf::from(dir).join("wake"),
            checks.to_string(),
        )
        .unwrap();
    }
}
