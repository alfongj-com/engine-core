//! Exercise EoaPoll through the confirmation worker, its HTTP client and Redis.
use super::*;
use tokio::sync::Notify;

const THRESHOLD: usize = 512;

/// One page mixes successful and reverted receipts. A missing last receipt
/// still leaves a full threshold of qualified rows in the partial case.
async fn page(count: usize, omit_last: bool) -> (Fixture, EoaExecutorWorker<TestChain>) {
    let f = Fixture::new().await;
    let (worker, mut request) = submitted_eoa(&f).await;
    let mut receipts = std::collections::BTreeMap::new();
    let mut pipe = redis::pipe();
    for index in 0..count {
        let hash = if index == 0 {
            B256::repeat_byte(1).to_string()
        } else {
            format!("0x{index:064x}")
        };
        let mut result = receipt(index % 2 == 0);
        result["transactionHash"] = json!(hash);
        if !omit_last || index + 1 != count {
            receipts.insert(hash.clone(), result);
        }
        if index == 0 {
            continue; // submitted_eoa seeded the first request
        }
        request.transaction_id = format!("page-{index}");
        let row = SubmittedTransactionDehydrated {
            nonce: index as u64,
            transaction_hash: hash,
            transaction_id: request.transaction_id.clone(),
            submitted_at: 1,
            queued_at: 1,
        };
        let (member, nonce) = row.to_redis_string_with_nonce();
        let key = worker
            .store
            .transaction_data_key_name(&request.transaction_id);
        pipe.hset(
            &key,
            "user_request",
            serde_json::to_string(&request).unwrap(),
        )
        .hset(&key, "status", "submitted")
        .rpush(
            worker
                .store
                .transaction_attempts_list_name(&request.transaction_id),
            "retained",
        )
        .zadd(
            worker.store.submitted_transactions_zset_name(),
            member,
            nonce,
        );
    }
    let _: () = pipe
        .set(worker.store.optimistic_transaction_count_key_name(), count)
        .query_async(&mut f.redis.clone())
        .await
        .unwrap();
    {
        let mut s = f.state.lock().unwrap();
        s.head = 20;
        s.count = count;
        s.receipts = receipts;
    }
    (f, worker)
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn receipt_poll_requires_every_requested_row_and_counts_reverts() {
    for (count, missing, expect_fast) in [
        (THRESHOLD - 1, false, false),
        (THRESHOLD, false, true),
        (THRESHOLD + 1, true, false),
    ] {
        let (f, worker) = page(count, missing).await;
        let report = worker.confirm_flow().await.unwrap();
        let settled = count - usize::from(missing);
        assert_eq!(report.moved_to_success, settled.div_ceil(2));
        assert_eq!(report.moved_to_failed, settled / 2);
        assert_eq!(report.moved_to_pending, 0);
        assert_eq!(
            worker
                .store
                .get_submitted_transactions_count()
                .await
                .unwrap(),
            u64::from(missing)
        );
        let health = worker.store.get_eoa_health().await.unwrap().unwrap();
        assert_eq!(health.fast_finality_poll, expect_fast);
        let mut legacy = serde_json::to_value(health).unwrap();
        legacy.as_object_mut().unwrap().remove("fast_finality_poll");
        let loaded: crate::eoa::store::EoaHealth = serde_json::from_value(legacy).unwrap();
        assert!(!loaded.fast_finality_poll);
        f.cleanup().await;
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn receipt_poll_spends_hint_before_the_rpc_surviving_cancellation() {
    let (f, worker) = page(THRESHOLD, false).await;
    worker.confirm_flow().await.unwrap();
    let mut health = worker.store.get_eoa_health().await.unwrap().unwrap();
    assert!(health.fast_finality_poll);

    // A clock rollback must not spend the hint or query the policy nonce.
    health.last_finality_poll_at = u64::MAX;
    worker.store.update_health_data(&health).await.unwrap();
    let block = Arc::new(Notify::new());
    f.state.lock().unwrap().hold_finalized_count = Some(block.clone());
    tokio::time::timeout(std::time::Duration::from_secs(10), worker.confirm_flow())
        .await
        .expect("rolled-back clock must skip the candidate RPC")
        .unwrap();
    let after = worker.store.get_eoa_health().await.unwrap().unwrap();
    assert!(after.fast_finality_poll);
    assert_eq!(after.last_finality_poll_at, u64::MAX);

    // The provider withholds its policy nonce response. Drop the future
    // during that read, then inspect the persisted, already cleared hint.
    health.last_finality_poll_at = EoaExecutorStore::now() - 1_000;
    worker.store.update_health_data(&health).await.unwrap();
    tokio::select! {
        _ = block.notified() => (),
        result = worker.confirm_flow() => panic!("unexpected completion: {result:?}"),
        _ = tokio::time::sleep(std::time::Duration::from_secs(10)) => panic!("candidate RPC not started"),
    }
    let current = worker.store.get_eoa_health().await.unwrap().unwrap();
    assert!(!current.fast_finality_poll);
    assert!(current.last_finality_poll_at > health.last_finality_poll_at);

    let successor = EoaExecutorStore::new(
        f.redis.clone(),
        Some(f.namespace.clone()),
        Address::ZERO,
        31337,
        3600,
    )
    .acquire_eoa_lock_aggressively("successor", EoaMetrics::new(10, 60, 60), &f.client)
    .await
    .unwrap();
    assert!(worker.store.update_health_data(&health).await.is_err());
    let retained = successor.get_eoa_health().await.unwrap().unwrap();
    assert!(!retained.fast_finality_poll);
    assert_eq!(
        retained.last_finality_poll_at,
        current.last_finality_poll_at
    );
    f.cleanup().await;
}

/// Replay both the due and skipped polls from EoaPoll. Each qualifying read
/// returns an unknown receipt, so the submitted wire stays eligible throughout.
#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn projected_poll_decisions() {
    let rows: Vec<[u64; 5]> =
        serde_json::from_str(include_str!("../../formal/receipt-observations.json")).unwrap();
    assert_eq!(rows.len(), 48);
    let f = Fixture::new().await;
    f.state.lock().unwrap().receipt = None;
    let (mut worker, _) = submitted_eoa(&f).await;
    worker.confirm_flow().await.unwrap();
    let mut health = worker.store.get_eoa_health().await.unwrap().unwrap();
    let peer = EoaExecutorStore::new(
        f.redis.clone(),
        Some(f.namespace.clone()),
        Address::repeat_byte(2),
        31337,
        3600,
    )
    .acquire_eoa_lock_aggressively("peer", EoaMetrics::new(10, 60, 60), &f.client)
    .await
    .unwrap();
    for (i, &[age, fast, other, stale, due]) in rows.iter().enumerate() {
        let mut neighbor = health.clone();
        neighbor.fast_finality_poll = other != 0;
        neighbor.last_finality_poll_at = 123;
        peer.update_health_data(&neighbor).await.unwrap();
        let late = if stale == 1 {
            let next = EoaExecutorStore::new(
                f.redis.clone(),
                Some(f.namespace.clone()),
                Address::ZERO,
                31337,
                3600,
            )
            .acquire_eoa_lock_aggressively(
                &format!("new-{i}"),
                EoaMetrics::new(10, 60, 60),
                &f.client,
            )
            .await
            .unwrap();
            Some(std::mem::replace(&mut worker.store, next))
        } else {
            None
        };
        for attempt in 0..3 {
            let start = EoaExecutorStore::now();
            health.last_finality_poll_at = start - age * 1_000;
            health.fast_finality_poll = fast != 0;
            worker.store.update_health_data(&health).await.unwrap();
            if let Some(ref old) = late {
                let mut stale_result = health.clone();
                stale_result.fast_finality_poll = true;
                stale_result.last_finality_poll_at = u64::MAX;
                assert!(old.update_health_data(&stale_result).await.is_err());
            }
            f.state.lock().unwrap().calls.clear();
            worker.confirm_flow().await.unwrap();
            let end = EoaExecutorStore::now();
            // A scheduler pause could change the modeled age bucket. Retest
            // that row, never silently omit it or change the expected answer.
            if !(start..start + 1_000).contains(&end) {
                assert!(attempt < 2, "clock unstable at {:?}", rows[i]);
                continue;
            }
            let current = worker.store.get_eoa_health().await.unwrap().unwrap();
            let unchanged = peer.get_eoa_health().await.unwrap().unwrap();
            assert_eq!(unchanged.fast_finality_poll, other != 0);
            assert_eq!(unchanged.last_finality_poll_at, 123);
            assert_eq!(current.fast_finality_poll, due == 0 && fast != 0);
            if due == 0 {
                assert_eq!(current.last_finality_poll_at, health.last_finality_poll_at);
            } else {
                assert!((start..=end).contains(&current.last_finality_poll_at));
            }
            let calls = f.state.lock().unwrap().calls.clone();
            assert_eq!(
                calls
                    .iter()
                    .filter(|m| *m == "eth_getTransactionReceipt")
                    .count(),
                due as usize,
                "{:?}",
                rows[i]
            );
            break;
        }
    }
    assert_eq!(
        worker
            .store
            .get_submitted_transactions_count()
            .await
            .unwrap(),
        1
    );
    f.cleanup().await;
    if let Some(path) = std::env::var_os("ENGINE_TLC_RECEIPTS") {
        std::fs::write(
            std::path::Path::new(&path).join("receipts"),
            rows.len().to_string(),
        )
        .unwrap();
    }
}
