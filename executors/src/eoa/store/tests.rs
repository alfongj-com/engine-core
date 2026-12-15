//! Real Redis regressions. Run with an explicitly selected disposable Redis:
//! TEST_REDIS_URL=redis://127.0.0.1:16379/ cargo test -p engine-executors eoa::store::atomic::tests -- --ignored
//! No node, account credentials, or live chain is used.
use super::*;
use crate::eoa::store::BorrowedTransactionData;
use crate::{eoa::store::EoaTransactionRequest, metrics::EoaMetrics, webhook::WebhookRetryConfig};
use alloy::primitives::{Bytes, U256};
use engine_core::{chain::RpcCredentials, credentials::SigningCredential};
use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};
use thirdweb_core::auth::ThirdwebAuth;
use twmq::redis::{Client, aio::ConnectionManager};

#[path = "hydration_observations.rs"]
mod hydration_observations;
#[path = "wake_observations.rs"]
mod wake_observations;

struct Fixture {
    client: Client,
    shared: ConnectionManager,
    namespace: String,
}

impl Fixture {
    async fn new() -> Self {
        let url = std::env::var("TEST_REDIS_URL")
            .expect("set TEST_REDIS_URL to a disposable Redis instance");
        let client = Client::open(url).unwrap();
        let shared = client.get_connection_manager().await.unwrap();
        Self {
            client,
            shared,
            namespace: format!("eoa-regression:{}", uuid::Uuid::new_v4()),
        }
    }

    fn store(&self) -> EoaExecutorStore {
        EoaExecutorStore::new(
            self.shared.clone(),
            Some(self.namespace.clone()),
            Address::ZERO,
            31337,
            3600,
        )
    }

    async fn owner(&self) -> AtomicEoaExecutorStore {
        self.store()
            .acquire_eoa_lock_aggressively("owner-a", EoaMetrics::new(10, 60, 60), &self.client)
            .await
            .unwrap()
    }

    async fn webhook_queue(&self) -> Arc<twmq::Queue<WebhookJobHandler>> {
        Arc::new(
            twmq::Queue::builder()
                .redis_connection_manager(self.shared.clone(), self.client.clone())
                .name(format!("{}:webhooks", self.namespace))
                .handler(
                    WebhookJobHandler::new(
                        crate::webhook::WebhookDestinationPolicy::default(),
                        Arc::new(WebhookRetryConfig::default()),
                    )
                    .unwrap(),
                )
                .build()
                .await
                .unwrap(),
        )
    }

    async fn cleanup(self) {
        // The random namespace is owned exclusively by this fixture.
        let mut conn = self.shared;
        let mut keys: Vec<String> = twmq::redis::cmd("KEYS")
            .arg(format!("{}:*", self.namespace))
            .query_async(&mut conn)
            .await
            .unwrap();
        let webhook_keys: Vec<String> = twmq::redis::cmd("KEYS")
            .arg(format!("twmq:{}:*", self.namespace))
            .query_async(&mut conn)
            .await
            .unwrap();
        keys.extend(webhook_keys);
        if !keys.is_empty() {
            let _: usize = conn.del(keys).await.unwrap();
        }
    }
}

// Change observed state at the exact validation/EXEC boundary, without sleeps.
struct ConflictingOperation {
    state_key: String,
    observer: ConnectionManager,
    attempts: AtomicUsize,
    steal_lock: bool,
    clear_shared_watch: bool,
}

impl SafeRedisTransaction for ConflictingOperation {
    type ValidationData = u64;
    type OperationResult = u64;

    fn name(&self) -> &str {
        "regression conflict"
    }
    fn watch_keys(&self) -> Vec<String> {
        vec![self.state_key.clone()]
    }

    async fn validation(
        &self,
        conn: &mut MultiplexedConnection,
        store: &EoaExecutorStore,
    ) -> Result<u64, TransactionStoreError> {
        let observed: u64 = conn.get(&self.state_key).await?;
        if self.attempts.fetch_add(1, Ordering::SeqCst) == 0 {
            let mut observer = self.observer.clone();
            if self.steal_lock {
                let _: () = observer.set(store.eoa_lock_key_name(), "owner-b").await?;
            } else {
                let _: () = observer.set(&self.state_key, observed + 10).await?;
            }
            if self.clear_shared_watch {
                twmq::redis::cmd("UNWATCH")
                    .query_async::<()>(&mut store.redis.clone())
                    .await?;
            }
        }
        Ok(observed)
    }

    fn operation(&self, pipeline: &mut Pipeline, observed: u64) -> u64 {
        pipeline.set(&self.state_key, observed + 1);
        observed + 1
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn aborted_exec_revalidates_before_reporting_commit() {
    let fixture = Fixture::new().await;
    let owner = fixture.owner().await;
    let state_key = format!("{}:counter", fixture.namespace);
    let mut observer = fixture.client.get_connection_manager().await.unwrap();
    let _: () = observer.set(&state_key, 0).await.unwrap();
    let operation = ConflictingOperation {
        state_key: state_key.clone(),
        observer: observer.clone(),
        attempts: AtomicUsize::new(0),
        steal_lock: false,
        clear_shared_watch: false,
    };

    let committed = owner
        .execute_with_watch_and_retry(&operation)
        .await
        .unwrap();
    assert_eq!(
        committed, 11,
        "must retry against the value that invalidated EXEC"
    );
    assert_eq!(operation.attempts.load(Ordering::SeqCst), 2);
    assert_eq!(observer.get::<_, u64>(&state_key).await.unwrap(), committed);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn shared_unwatch_cannot_disable_a_stale_owner_fence() {
    let fixture = Fixture::new().await;
    let owner = fixture.owner().await;
    let state_key = format!("{}:counter", fixture.namespace);
    let mut observer = fixture.client.get_connection_manager().await.unwrap();
    let _: () = observer.set(&state_key, 0).await.unwrap();
    let operation = ConflictingOperation {
        state_key: state_key.clone(),
        observer: observer.clone(),
        attempts: AtomicUsize::new(0),
        steal_lock: true,
        clear_shared_watch: true,
    };

    assert!(matches!(
        owner.execute_with_watch_and_retry(&operation).await,
        Err(TransactionStoreError::LockLost { .. })
    ));
    assert_eq!(observer.get::<_, u64>(&state_key).await.unwrap(), 0);
    assert_eq!(
        observer
            .get::<_, String>(owner.eoa_lock_key_name())
            .await
            .unwrap(),
        "owner-b"
    );
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn simple_lock_checked_write_rejects_takeover_before_exec() {
    let fixture = Fixture::new().await;
    let owner = fixture.owner().await;
    let key = format!("{}:result", fixture.namespace);
    // A separate synchronous connection pins takeover between GET and EXEC.
    let observer = std::sync::Mutex::new(fixture.client.get_connection().unwrap());
    let result: Result<(), TransactionStoreError> = owner
        .with_lock_check(|pipeline| {
            twmq::redis::cmd("SET")
                .arg(owner.eoa_lock_key_name())
                .arg("owner-b")
                .query::<()>(&mut *observer.lock().unwrap())
                .unwrap();
            pipeline.set(&key, "stale-write");
        })
        .await;
    assert!(matches!(
        result,
        Err(TransactionStoreError::LockLost { .. })
    ));
    assert!(
        !fixture
            .shared
            .clone()
            .exists::<_, bool>(&key)
            .await
            .unwrap()
    );
    fixture.cleanup().await;
}

fn pending(id: &str) -> PendingTransaction {
    PendingTransaction {
        transaction_id: id.to_owned(),
        queued_at: 1,
        user_request: EoaTransactionRequest {
            transaction_id: id.to_owned(),
            chain_id: 31337,
            from: Address::ZERO,
            to: Some(Address::ZERO),
            value: U256::ZERO,
            data: Bytes::new(),
            gas_limit: None,
            webhook_options: vec![],
            signing_credential: SigningCredential::random_local(),
            rpc_credentials: RpcCredentials::Thirdweb(ThirdwebAuth::SecretKey(
                "unused-test-fixture".into(),
            )),
            transaction_type_data: None,
        },
    }
}

async fn assert_failure_fenced(batch: bool) {
    let fixture = Fixture::new().await;
    let owner = fixture.owner().await;
    let request = pending("intent");
    let mut observer = fixture.client.get_connection_manager().await.unwrap();
    let data_key = owner.transaction_data_key_name("intent");
    let borrowed_key = owner.borrowed_transactions_hashmap_name();
    let _: () = observer
        .hset(&data_key, "status", "submitted")
        .await
        .unwrap();
    let _: () = observer
        .hset(&borrowed_key, "intent", "new-owner-signed-bytes")
        .await
        .unwrap();
    let _: () = observer
        .set(owner.eoa_lock_key_name(), "owner-b")
        .await
        .unwrap();
    let webhook_queue = fixture.webhook_queue().await;
    let error = EoaExecutorWorkerError::TransactionBuildFailed {
        message: "old result".into(),
    };
    let result = if batch {
        owner
            .fail_pending_transactions_batch(vec![(&request, error)], webhook_queue)
            .await
    } else {
        owner
            .fail_pending_transaction(&request, error, webhook_queue)
            .await
    };
    assert!(matches!(
        result,
        Err(TransactionStoreError::LockLost { .. })
    ));
    assert_eq!(
        observer
            .hget::<_, _, String>(&data_key, "status")
            .await
            .unwrap(),
        "submitted"
    );
    assert_eq!(
        observer
            .hget::<_, _, String>(&borrowed_key, "intent")
            .await
            .unwrap(),
        "new-owner-signed-bytes"
    );
    assert_eq!(
        observer.ttl::<_, i64>(&data_key).await.unwrap(),
        -1,
        "stale failure cannot expire live data"
    );
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn stale_owner_cannot_fail_single_pending_request() {
    assert_failure_fenced(false).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn stale_owner_cannot_fail_pending_batch() {
    assert_failure_fenced(true).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn pending_failure_requires_current_pending_membership() {
    let fixture = Fixture::new().await;
    let owner = fixture.owner().await;
    let request = pending("already-borrowed");
    let mut observer = fixture.shared.clone();
    let data_key = owner.transaction_data_key_name(&request.transaction_id);
    let _: () = observer
        .hset(&data_key, "status", "submitted")
        .await
        .unwrap();
    let result = owner
        .fail_pending_transaction(
            &request,
            EoaExecutorWorkerError::UserCancelled,
            fixture.webhook_queue().await,
        )
        .await;
    assert!(matches!(
        result,
        Err(TransactionStoreError::TransactionNotInPendingQueue { .. })
    ));
    assert_eq!(
        observer
            .hget::<_, _, String>(&data_key, "status")
            .await
            .unwrap(),
        "submitted"
    );
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn pending_failure_commits_status_removal_and_retention() {
    let fixture = Fixture::new().await;
    let owner = fixture.owner().await;
    let request = pending("pending");
    let mut observer = fixture.shared.clone();
    let data_key = owner.transaction_data_key_name(&request.transaction_id);
    let _: () = observer
        .zadd(
            owner.pending_transactions_zset_name(),
            &request.transaction_id,
            1,
        )
        .await
        .unwrap();
    owner
        .fail_pending_transaction(
            &request,
            EoaExecutorWorkerError::UserCancelled,
            fixture.webhook_queue().await,
        )
        .await
        .unwrap();
    assert_eq!(owner.get_pending_transactions_count().await.unwrap(), 0);
    assert_eq!(
        observer
            .hget::<_, _, String>(&data_key, "status")
            .await
            .unwrap(),
        "failed"
    );
    assert!(observer.ttl::<_, i64>(&data_key).await.unwrap() > 0);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn pending_cleanup_rejects_any_borrow_or_bad_destination_before_removing_a_prefix() {
    let fixture = Fixture::new().await;
    let owner = fixture.owner().await;
    let mut requests = [pending("first"), pending("second")];
    requests[0]
        .user_request
        .webhook_options
        .push(engine_core::execution_options::WebhookOptions {
            url: "https://example.invalid/ignored".into(),
            secret: None,
            user_metadata: None,
        });
    let pending = owner.pending_transactions_zset_name();
    let borrowed = owner.borrowed_transactions_hashmap_name();
    let first = owner.transaction_data_key_name("first");
    let second = owner.transaction_data_key_name("second");
    let mut redis = fixture.shared.clone();
    let _: () = redis
        .zadd_multiple(&pending, &[(1, "first"), (2, "second")])
        .await
        .unwrap();
    let _: () = redis.hset(&borrowed, "second", "signed").await.unwrap();
    let queue = fixture.webhook_queue().await;
    let run = || {
        owner.fail_pending_transactions_batch(
            requests
                .iter()
                .map(|r| (r, EoaExecutorWorkerError::UserCancelled))
                .collect(),
            queue.clone(),
        )
    };
    assert!(matches!(
        run().await,
        Err(TransactionStoreError::TransactionConflict { .. })
    ));
    assert_eq!(redis.zcard::<_, usize>(&pending).await.unwrap(), 2);
    assert!(!redis.exists::<_, bool>(&first).await.unwrap());

    let _: () = redis.del(&borrowed).await.unwrap();
    let _: () = redis.set(&second, "wrong type").await.unwrap();
    assert!(run().await.is_err());
    assert_eq!(redis.zcard::<_, usize>(&pending).await.unwrap(), 2);
    assert!(!redis.exists::<_, bool>(&first).await.unwrap());
    assert_eq!(redis.ttl::<_, i64>(&second).await.unwrap(), -1);

    let _: () = redis.del(&second).await.unwrap();
    let webhooks = queue.pending_list_name();
    let _: () = redis.set(&webhooks, "wrong type").await.unwrap();
    assert!(run().await.is_err());
    assert_eq!(redis.zcard::<_, usize>(&pending).await.unwrap(), 2);
    assert!(!redis.exists::<_, bool>(&first).await.unwrap());
    let _: () = redis.del(&webhooks).await.unwrap();

    let _: () = redis
        .set(owner.eoa_lock_key_name(), "owner-b")
        .await
        .unwrap();
    assert!(matches!(
        owner
            .commit_pending_cleanup(&["first"], &twmq::redis::pipe())
            .await,
        Err(TransactionStoreError::LockLost { .. })
    ));
    let _: () = redis
        .set(owner.eoa_lock_key_name(), "owner-a")
        .await
        .unwrap();
    for members in [&["first", "first"], &["first", "absent"]] {
        assert!(
            owner
                .commit_pending_cleanup(members, &twmq::redis::pipe())
                .await
                .is_err()
        );
    }
    for ttl in [0, -1, i64::MAX] {
        let mut pipeline = twmq::redis::pipe();
        pipeline
            .hset(&first, "status", "failed")
            .expire(&first, ttl);
        assert!(
            owner
                .commit_pending_cleanup(&["first"], &pipeline)
                .await
                .is_err()
        );
    }
    assert!(!redis.exists::<_, bool>(&first).await.unwrap());
    assert_eq!(redis.zcard::<_, usize>(&pending).await.unwrap(), 2);
    let _: () = redis.zadd(&pending, "unrelated", 3).await.unwrap();
    assert_eq!(run().await.unwrap().published, 2);
    assert_eq!(redis.llen::<_, usize>(&webhooks).await.unwrap(), 1);
    assert_eq!(
        redis
            .zrange::<_, Vec<String>>(&pending, 0, -1)
            .await
            .unwrap(),
        ["unrelated"]
    );
    assert!(matches!(
        run().await,
        Err(TransactionStoreError::TransactionNotInPendingQueue { .. })
    ));
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn command_errors_are_not_retried_as_watch_conflicts() {
    let fixture = Fixture::new().await;
    let owner = fixture.owner().await;
    let key = format!("{}:wrong-type", fixture.namespace);
    let _: () = fixture.shared.clone().set(&key, "string").await.unwrap();
    let calls = AtomicUsize::new(0);
    let result: Result<(), TransactionStoreError> = tokio::time::timeout(
        Duration::from_secs(2),
        owner.with_lock_check(|pipeline| {
            calls.fetch_add(1, Ordering::SeqCst);
            pipeline.hset(&key, "field", "value");
        }),
    )
    .await
    .unwrap();
    assert!(result.is_err());
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "server errors cannot be replayed blindly"
    );
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn trailing_recycled_nonce_resets_to_chain_count_including_zero() {
    for chain_count in [0u64, 1, 37] {
        let fixture = Fixture::new().await;
        let owner = fixture.owner().await;
        let mut observer = fixture.shared.clone();
        let _: () = observer
            .set(owner.last_transaction_count_key_name(), chain_count)
            .await
            .unwrap();
        let _: () = observer
            .set(
                owner.optimistic_transaction_count_key_name(),
                chain_count + 1,
            )
            .await
            .unwrap();
        let _: () = observer
            .zadd(owner.recycled_nonces_zset_name(), chain_count, chain_count)
            .await
            .unwrap();
        assert!(
            owner
                .clean_and_get_recycled_nonces()
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            owner.get_optimistic_transaction_count().await.unwrap(),
            chain_count,
            "failed trailing allocation must be reusable, including a fresh account's nonce zero"
        );
        assert_eq!(owner.get_recycled_nonces_count().await.unwrap(), 0);
        fixture.cleanup().await;
    }
}

fn borrowed(id: &str, nonce: u64) -> BorrowedTransactionData {
    use alloy::{
        consensus::{SignableTransaction, TxLegacy},
        signers::{SignerSync, local::PrivateKeySigner},
    };
    let signer = PrivateKeySigner::random();
    let transaction = TypedTransaction::Legacy(TxLegacy {
        chain_id: Some(31337),
        nonce,
        ..Default::default()
    });
    let signature = signer
        .sign_hash_sync(&transaction.signature_hash())
        .unwrap();
    let signed_transaction = transaction.into_signed(signature);
    BorrowedTransactionData {
        transaction_id: id.to_owned(),
        hash: signed_transaction.hash().to_string(),
        signed_transaction,
        queued_at: 1,
        borrowed_at: 2,
    }
}

async fn seed_pending(owner: &AtomicEoaExecutorStore, ids: &[&str], next_nonce: u64) {
    let mut observer = owner.redis.clone();
    let _: () = observer
        .set(owner.optimistic_transaction_count_key_name(), next_nonce)
        .await
        .unwrap();
    for id in ids {
        let _: () = observer
            .zadd(owner.pending_transactions_zset_name(), id, 1)
            .await
            .unwrap();
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn incremented_batch_order_does_not_move_nonce_backward() {
    let fixture = Fixture::new().await;
    let owner = fixture.owner().await;
    seed_pending(&owner, &["one", "zero"], 0).await;
    let transactions = [borrowed("one", 1), borrowed("zero", 0)];
    assert_eq!(
        owner
            .atomic_move_pending_to_borrowed_with_incremented_nonces(&transactions)
            .await
            .unwrap(),
        2
    );
    assert_eq!(owner.get_optimistic_transaction_count().await.unwrap(), 2);
    let stored = owner.peek_borrowed_transactions().await.unwrap();
    for transaction in transactions {
        assert!(
            stored
                .iter()
                .any(|entry| entry.transaction_id == transaction.transaction_id
                    && entry.hash == transaction.hash)
        );
    }
    assert_eq!(owner.get_pending_transactions_count().await.unwrap(), 0);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn duplicate_intent_cannot_reserve_two_incremented_nonces() {
    let fixture = Fixture::new().await;
    let owner = fixture.owner().await;
    seed_pending(&owner, &["same"], 0).await;
    assert!(
        owner
            .atomic_move_pending_to_borrowed_with_incremented_nonces(&[
                borrowed("same", 0),
                borrowed("same", 1)
            ])
            .await
            .is_err()
    );
    assert_eq!(owner.get_optimistic_transaction_count().await.unwrap(), 0);
    assert_eq!(owner.get_borrowed_transactions_count().await.unwrap(), 0);
    assert_eq!(owner.get_pending_transactions_count().await.unwrap(), 1);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn recycled_nonce_cannot_be_reserved_by_two_intents() {
    let fixture = Fixture::new().await;
    let owner = fixture.owner().await;
    seed_pending(&owner, &["first", "second"], 1).await;
    let _: () = fixture
        .shared
        .clone()
        .zadd(owner.recycled_nonces_zset_name(), 0, 0)
        .await
        .unwrap();
    assert!(
        owner
            .atomic_move_pending_to_borrowed_with_recycled_nonces(&[
                borrowed("first", 0),
                borrowed("second", 0)
            ])
            .await
            .is_err()
    );
    assert_eq!(owner.get_borrowed_transactions_count().await.unwrap(), 0);
    assert_eq!(owner.get_recycled_nonces().await.unwrap(), vec![0]);
    assert_eq!(owner.get_pending_transactions_count().await.unwrap(), 2);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn removed_pending_request_cannot_be_borrowed_from_a_stale_read() {
    let fixture = Fixture::new().await;
    let owner = fixture.owner().await;
    seed_pending(&owner, &["cancelled"], 0).await;
    let transactions = [borrowed("cancelled", 0)];
    // A removal may race preparation. The script must check again in its
    // own turn, before it increments the cursor or stores the signed wire.
    let removed: usize = fixture
        .shared
        .clone()
        .zrem(owner.pending_transactions_zset_name(), "cancelled")
        .await
        .unwrap();
    assert_eq!(removed, 1);
    assert!(matches!(
        owner
            .atomic_move_pending_to_borrowed_with_incremented_nonces(&transactions)
            .await,
        Err(TransactionStoreError::TransactionNotInPendingQueue { .. })
    ));
    assert_eq!(owner.get_borrowed_transactions_count().await.unwrap(), 0);
    assert_eq!(owner.get_optimistic_transaction_count().await.unwrap(), 0);
    fixture.cleanup().await;
}

async fn snapshot_claim(conn: &mut ConnectionManager, keys: &[String]) -> Vec<Option<Vec<u8>>> {
    let mut pipe = twmq::redis::pipe();
    for key in keys {
        pipe.cmd("DUMP").arg(key);
    }
    pipe.query_async(conn).await.unwrap()
}

async fn reserve_pair(
    owner: &AtomicEoaExecutorStore,
    records: &[BorrowedTransactionData],
    fresh: bool,
) -> Result<usize, TransactionStoreError> {
    if fresh {
        owner
            .atomic_move_pending_to_borrowed_with_incremented_nonces(records)
            .await
    } else {
        owner
            .atomic_move_pending_to_borrowed_with_recycled_nonces(records)
            .await
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn every_claim_precondition_and_lost_reply_preserves_unrelated_work() {
    // The 384 starting states of EoaClaim. The third request arrives
    // before the claim, between it and its retry, or never.
    // Run each through the production script twice. DUMP covers wrong-wire
    // overwrites, membership, scores and every cursor, including absent keys.
    let fixture = Fixture::new().await;
    let owner = fixture.owner().await;
    let mut conn = fixture.shared.clone();
    let keys = [
        owner.eoa_lock_key_name(),
        owner.pending_transactions_zset_name(),
        owner.borrowed_transactions_hashmap_name(),
        owner.optimistic_transaction_count_key_name(),
        owner.recycled_nonces_zset_name(),
    ];
    let [lock, pending, busy, cursor, holes] = &keys;
    let mut cases = 0;
    let mut grants = 0;
    for (fresh, arrival) in [true, false]
        .into_iter()
        .flat_map(|fresh| [Some(1), Some(2), None].map(|arrival| (fresh, arrival)))
    {
        let first = if fresh { 2 } else { 0 };
        let records = [borrowed("a", first), borrowed("b", first + 1)];
        let variants = if fresh { 3 } else { 9 };
        for state in 0..(32 * variants) {
            let membership = state % 4;
            let existing = (state / 4) % 4;
            let current = (state / 16) % 2 == 1;
            let source = state / 32;
            let mut seed = twmq::redis::pipe();
            seed.atomic().del(&keys[..]).set(
                lock,
                if current {
                    owner.worker_id()
                } else {
                    "new-owner"
                },
            );
            if arrival == Some(1) {
                seed.zadd(pending, "peer", 3);
            }
            if !fresh {
                seed.set(cursor, 6);
            } else if source != 0 {
                seed.set(cursor, source);
            }
            for (i, tx) in records.iter().enumerate() {
                let id = &tx.transaction_id;
                if membership & (1 << i) != 0 {
                    seed.zadd(pending, id, i);
                }
                if existing & (1 << i) != 0 {
                    seed.hset(busy, id, "original-wire");
                }
                if !fresh {
                    // 0 missing, 1 present with a mismatched score, 2 valid.
                    let slot = if i == 0 { source % 3 } else { source / 3 };
                    if slot != 0 {
                        seed.zadd(holes, i, if slot == 1 { i + 10 } else { i });
                    }
                }
            }
            seed.query_async::<()>(&mut conn).await.unwrap();
            let before = snapshot_claim(&mut conn, &keys).await;
            let reserved = reserve_pair(&owner, &records, fresh).await;
            let valid = current && membership == 3 && existing == 0 && source == variants - 1;
            let after = snapshot_claim(&mut conn, &keys).await;
            if valid {
                assert_eq!(reserved.unwrap(), 2);
                let (remaining, next, wires, gaps): (Vec<String>, u64, Vec<String>, usize) =
                    twmq::redis::pipe()
                        .zrange(pending, 0, -1)
                        .get(cursor)
                        .cmd("HMGET")
                        .arg(busy)
                        .arg("a")
                        .arg("b")
                        .zcard(holes)
                        .query_async(&mut conn)
                        .await
                        .unwrap();
                if arrival == Some(1) {
                    assert_eq!(remaining, ["peer"]);
                } else {
                    assert!(remaining.is_empty());
                }
                assert_eq!(next, if fresh { 4 } else { 6 });
                assert_eq!(gaps, 0);
                for (wire, tx) in wires.iter().zip(&records) {
                    assert_eq!(wire, &serde_json::to_string(tx).unwrap());
                }
                assert_eq!(wires.len(), records.len());
                grants += 1;
            } else {
                assert!(reserved.is_err(), "fresh={fresh} state={state}");
                assert_eq!(before, after, "fresh={fresh} state={state}");
            }
            let before_retry = if arrival == Some(2) {
                let added: usize = conn.zadd(pending, "peer", 3).await.unwrap();
                assert_eq!(added, 1);
                snapshot_claim(&mut conn, &keys).await
            } else {
                after
            };
            assert!(reserve_pair(&owner, &records, fresh).await.is_err());
            assert_eq!(snapshot_claim(&mut conn, &keys).await, before_retry);
            cases += 1;
        }
    }
    assert_eq!((cases, grants), (3 * 384, 3 * 2));
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn invalid_claim_key_types_cannot_leave_partial_reservations() {
    let fixture = Fixture::new().await;
    let owner = fixture.owner().await;
    let mut conn = fixture.shared.clone();
    let records = [borrowed("a", 0), borrowed("b", 1)];
    for fresh in [true, false] {
        let keys = [
            owner.eoa_lock_key_name(),
            owner.pending_transactions_zset_name(),
            owner.borrowed_transactions_hashmap_name(),
            if fresh {
                owner.optimistic_transaction_count_key_name()
            } else {
                owner.recycled_nonces_zset_name()
            },
        ];
        for corrupt in &keys {
            let mut seed = twmq::redis::pipe();
            seed.atomic()
                .del(&keys[..])
                .set(&keys[0], owner.worker_id())
                .zadd(&keys[1], "a", 1)
                .zadd(&keys[1], "b", 2);
            if fresh {
                seed.set(&keys[3], 0);
            } else {
                seed.zadd(&keys[3], 0, 0).zadd(&keys[3], 1, 1);
            }
            seed.del(corrupt).rpush(corrupt, "wrong-type");
            seed.query_async::<()>(&mut conn).await.unwrap();
            let before = snapshot_claim(&mut conn, &keys).await;
            assert!(matches!(
                reserve_pair(&owner, &records, fresh).await,
                Err(TransactionStoreError::RedisError { .. })
            ));
            assert_eq!(snapshot_claim(&mut conn, &keys).await, before);
        }
    }
    fixture.cleanup().await;
}

fn serializable_request(id: &str) -> EoaTransactionRequest {
    let mut request = pending(id).user_request;
    request.signing_credential = SigningCredential::Environment {
        address: Address::ZERO,
    };
    request
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn full_pending_queue_rejects_new_work_but_preserves_identical_retry() {
    let fixture = Fixture::new().await;
    let store = fixture.store();
    let original = serializable_request("existing");
    store.add_transaction(original.clone()).await.unwrap();
    let mut fill = twmq::redis::pipe();
    for index in 1..crate::eoa::store::MAX_PENDING_TRANSACTIONS {
        fill.zadd(
            store.pending_transactions_zset_name(),
            format!("fill-{index}"),
            index,
        );
    }
    let _: () = fill.query_async(&mut fixture.shared.clone()).await.unwrap();
    assert!(matches!(
        store.check_admission_capacity("new").await,
        Err(TransactionStoreError::CapacityExceeded)
    ));
    // Race the actual atomic enqueue independently of the advisory precheck.
    for result in futures::future::join_all(
        (0..16).map(|n| store.add_transaction(serializable_request(&format!("new-{n}")))),
    )
    .await
    {
        assert!(matches!(
            result,
            Err(TransactionStoreError::CapacityExceeded)
        ));
    }
    store.check_admission_capacity("existing").await.unwrap();
    store.add_transaction(original).await.unwrap();
    assert_eq!(
        store.get_pending_transactions_count().await.unwrap(),
        crate::eoa::store::MAX_PENDING_TRANSACTIONS
    );
    assert!(store.get_transaction_data("new-0").await.unwrap().is_none());
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn repeated_admission_preserves_pending_inflight_and_completed_state() {
    for status in ["pending", "borrowed", "submitted", "confirmed", "failed"] {
        let fixture = Fixture::new().await;
        let store = fixture.store();
        let request = serializable_request("idempotent");
        store.add_transaction(request.clone()).await.unwrap();
        let mut observer = fixture.shared.clone();
        let data_key = store.transaction_data_key_name("idempotent");
        let created_at: u64 = observer.hget(&data_key, "created_at").await.unwrap();
        if status != "pending" {
            let _: () = observer
                .zrem(store.pending_transactions_zset_name(), "idempotent")
                .await
                .unwrap();
            let _: () = observer.hset(&data_key, "status", status).await.unwrap();
        }
        let _: () = observer.expire(&data_key, 3600).await.unwrap();
        for result in
            futures::future::join_all((0..16).map(|_| store.add_transaction(request.clone()))).await
        {
            result.unwrap();
        }
        assert_eq!(
            observer
                .hget::<_, _, String>(&data_key, "status")
                .await
                .unwrap(),
            status
        );
        assert_eq!(
            observer
                .hget::<_, _, u64>(&data_key, "created_at")
                .await
                .unwrap(),
            created_at
        );
        assert_eq!(
            store.get_pending_transactions_count().await.unwrap(),
            u64::from(status == "pending")
        );
        assert!(
            observer.ttl::<_, i64>(&data_key).await.unwrap() > 0,
            "retry must preserve retention"
        );
        fixture.cleanup().await;
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn conflicting_admission_cannot_overwrite_a_live_intent() {
    let fixture = Fixture::new().await;
    let store = fixture.store();
    let original = serializable_request("same-id");
    store.add_transaction(original.clone()).await.unwrap();
    let data_key = store.transaction_data_key_name("same-id");
    let mut observer = fixture.shared.clone();
    let original_json: String = observer.hget(&data_key, "user_request").await.unwrap();
    let mut conflicting = original;
    conflicting.value = U256::from(1);
    assert!(matches!(
        store.add_transaction(conflicting).await,
        Err(TransactionStoreError::TransactionConflict { .. })
    ));
    assert_eq!(
        observer
            .hget::<_, _, String>(&data_key, "user_request")
            .await
            .unwrap(),
        original_json
    );
    assert_eq!(store.get_pending_transactions_count().await.unwrap(), 1);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn concurrent_conflicting_admissions_choose_one_immutable_request() {
    let fixture = Fixture::new().await;
    let store = fixture.store();
    let first = serializable_request("race");
    let mut second = first.clone();
    second.value = U256::from(1);
    let (first_result, second_result) =
        tokio::join!(store.add_transaction(first), store.add_transaction(second));
    assert_ne!(
        first_result.is_ok(),
        second_result.is_ok(),
        "exactly one conflicting intent is admitted"
    );
    let rejected = if first_result.is_err() {
        first_result
    } else {
        second_result
    };
    assert!(matches!(
        rejected,
        Err(TransactionStoreError::TransactionConflict { .. })
    ));
    assert_eq!(store.get_pending_transactions_count().await.unwrap(), 1);
    fixture.cleanup().await;
}

async fn mined_receipt_is_terminal(succeeded: bool) {
    use crate::eoa::store::{SubmissionResultType, SubmittedTransaction};
    use engine_core::execution_options::WebhookOptions;
    use serde_json::{Value, json};

    let fixture = Fixture::new().await;
    let owner = fixture.owner().await;
    let webhooks = fixture.webhook_queue().await;
    let id = "mined-intent";
    let mut request = serializable_request(id);
    request.webhook_options.push(WebhookOptions {
        // Enqueue only: no webhook worker or external HTTP connection is started.
        url: "https://example.com/test-webhook".into(),
        secret: None,
        user_metadata: Some("retained metadata".into()),
    });
    owner.add_transaction(request.clone()).await.unwrap();
    let mut observer = fixture.shared.clone();
    let _: () = observer
        .set(owner.optimistic_transaction_count_key_name(), 0)
        .await
        .unwrap();
    let original = borrowed(id, 0);
    assert_eq!(
        owner
            .atomic_move_pending_to_borrowed_with_incremented_nonces(std::slice::from_ref(
                &original
            ))
            .await
            .unwrap(),
        1
    );
    let submitted = SubmittedTransaction {
        data: original.clone().into(),
        user_request: request.clone(),
    };
    owner
        .process_borrowed_transactions(
            vec![SubmissionResult {
                transaction: submitted.clone(),
                result: SubmissionResultType::Success,
            }],
            webhooks.clone(),
        )
        .await
        .unwrap();
    // Keep a competing signed attempt at the same nonce. The older hash wins,
    // and both attempts must leave submitted state without retrying the intent.
    let bump = borrowed(id, 0);
    owner
        .add_gas_bump_attempt(&bump.clone().into(), bump.signed_transaction.clone())
        .await
        .unwrap();
    assert_eq!(owner.get_submitted_transactions_count().await.unwrap(), 2);
    let attempts_before = owner.get_transaction_attempts(id).await.unwrap();
    assert_eq!(attempts_before.len(), 1);

    let receipt_json = json!({
        "transactionHash": original.hash,
        "transactionIndex": "0x0",
        "blockNumber": "0xa",
        "blockHash": alloy::primitives::B256::repeat_byte(9),
        "from": Address::ZERO,
        "to": Address::ZERO,
        "cumulativeGasUsed": "0x5208",
        "gasUsed": "0x5208",
        "effectiveGasPrice": "0x1",
        "contractAddress": null,
        "logs": [],
        "logsBloom": format!("0x{}", "00".repeat(256)),
        "status": if succeeded { "0x1" } else { "0x0" },
        "type": "0x2"
    });
    let confirmed = ConfirmedTransaction {
        nonce: 0,
        transaction_id: id.into(),
        transaction_hash: original.hash.clone(),
        receipt: serde_json::from_value(receipt_json.clone()).unwrap(),
        receipt_serialized: receipt_json.to_string(),
        finality: fixture_finality(),
    };
    let counts = crate::TransactionCounts {
        latest: 1,
        preconfirmed: 1,
    };
    let report = owner
        .clean_submitted_transactions(
            std::slice::from_ref(&confirmed),
            counts.clone(),
            webhooks.clone(),
        )
        .await
        .unwrap();
    assert_eq!(report.moved_to_success, usize::from(succeeded));
    assert_eq!(report.moved_to_failed, usize::from(!succeeded));
    assert_eq!(report.moved_to_pending, 0);
    assert_eq!(report.unique_transaction_ids, 1);

    let data_key = owner.transaction_data_key_name(id);
    let terminal_state: std::collections::HashMap<String, String> =
        observer.hgetall(&data_key).await.unwrap();
    assert_eq!(
        terminal_state["status"],
        if succeeded { "confirmed" } else { "failed" }
    );
    if !succeeded {
        assert_eq!(
            terminal_state["failure_reason"],
            "Transaction reverted on-chain"
        );
    }
    assert!(terminal_state["completed_at"].parse::<u64>().unwrap() > 0);
    assert_eq!(
        serde_json::from_str::<Value>(&terminal_state["receipt"]).unwrap(),
        receipt_json
    );
    assert!(observer.ttl::<_, i64>(&data_key).await.unwrap() > 0);
    assert!(
        observer
            .ttl::<_, i64>(owner.transaction_attempts_list_name(id))
            .await
            .unwrap()
            > 0
    );

    let webhook_ids: Vec<String> = observer
        .lrange(webhooks.pending_list_name(), 0, -1)
        .await
        .unwrap();
    assert_eq!(webhook_ids.len(), 2, "one send and one terminal event");
    let mut confirmation_events = Vec::new();
    for job_id in &webhook_ids {
        let job = webhooks.get_job(job_id).await.unwrap().unwrap();
        let envelope: Value = serde_json::from_str(&job.data.body).unwrap();
        if envelope["stageName"] == "confirm" {
            confirmation_events.push(envelope);
        }
    }
    assert_eq!(confirmation_events.len(), 1);
    let envelope = &confirmation_events[0];
    assert_eq!(envelope["executorName"], "eoa");
    assert_eq!(envelope["transactionId"], id);
    assert_eq!(envelope["userMetadata"], "retained metadata");
    let result = if succeeded {
        assert_eq!(envelope["eventType"], "SUCCESS");
        &envelope["payload"]["result"]
    } else {
        assert_eq!(envelope["eventType"], "FAILURE");
        assert_eq!(
            envelope["payload"]["error"]["errorCode"],
            "TRANSACTION_REVERTED"
        );
        assert!(envelope["payload"].get("result").is_none());
        &envelope["payload"]["error"]
    };
    assert_eq!(result["transactionHash"], original.hash);
    assert_eq!(result["transactionId"], id);
    assert_eq!(result["eoaAddress"], json!(Address::ZERO));
    assert_eq!(result["receipt"]["status"], receipt_json["status"]);
    assert_eq!(result["receipt"]["blockHash"], receipt_json["blockHash"]);

    // A replay of the receipt or the original API intent cannot emit another
    // webhook, alter history, or expose another signed attempt to a send worker.
    let repeat = owner
        .clean_submitted_transactions(&[confirmed], counts, webhooks.clone())
        .await
        .unwrap();
    assert_eq!(
        repeat.moved_to_success + repeat.moved_to_failed + repeat.moved_to_pending,
        0
    );
    for admitted in
        futures::future::join_all((0..8).map(|_| owner.add_transaction(request.clone()))).await
    {
        admitted.unwrap();
    }
    let mut conflicting = request;
    conflicting.value = U256::from(1);
    assert!(matches!(
        owner.add_transaction(conflicting).await,
        Err(TransactionStoreError::TransactionConflict { .. })
    ));
    assert_eq!(
        observer
            .hgetall::<_, std::collections::HashMap<String, String>>(&data_key)
            .await
            .unwrap(),
        terminal_state
    );
    assert_eq!(
        observer
            .lrange::<_, Vec<String>>(webhooks.pending_list_name(), 0, -1)
            .await
            .unwrap(),
        webhook_ids
    );
    let retained = owner.get_transaction_data(id).await.unwrap().unwrap();
    assert_eq!(
        serde_json::to_value(&retained.attempts).unwrap(),
        serde_json::to_value(attempts_before).unwrap()
    );
    assert_eq!(
        retained.receipt.unwrap().transaction_hash,
        original.signed_transaction.hash().to_owned()
    );
    assert_eq!(owner.get_pending_transactions_count().await.unwrap(), 0);
    assert_eq!(owner.get_borrowed_transactions_count().await.unwrap(), 0);
    assert_eq!(owner.get_submitted_transactions_count().await.unwrap(), 0);
    assert_eq!(owner.get_recycled_nonces_count().await.unwrap(), 0);
    assert_eq!(owner.get_optimistic_transaction_count().await.unwrap(), 1);
    // Even a stale previously-read intent cannot be borrowed for nonce 1.
    assert!(matches!(
        owner
            .atomic_move_pending_to_borrowed_with_incremented_nonces(&[borrowed(id, 1)])
            .await,
        Err(TransactionStoreError::TransactionNotInPendingQueue { .. })
    ));
    assert_eq!(owner.get_optimistic_transaction_count().await.unwrap(), 1);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn reverted_receipt_fails_once_without_retrying_or_recycling_nonce() {
    mined_receipt_is_terminal(false).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn replacement_limit_and_cooldown_are_fenced_by_owner_and_hash() {
    let fixture = Fixture::new().await;
    let owner = fixture.owner().await;
    let id = "bound:member";
    let mut conn = fixture.shared.clone();
    let original: SubmittedTransactionDehydrated = borrowed(id, 7).into();
    let _: () = conn
        .zadd(
            owner.submitted_transactions_zset_name(),
            original.to_redis_string_with_nonce().0,
            7,
        )
        .await
        .unwrap();
    assert!(owner.claim_replacement(7, 60_000).await.unwrap());
    assert!(!owner.claim_replacement(7, 60_000).await.unwrap());
    let bound = engine_core::recovery::MAX_REBUILD_ATTEMPTS;
    for n in 1..bound {
        let replacement = borrowed(id, 7);
        let mut tx: SubmittedTransactionDehydrated = (&replacement).into();
        assert!(
            owner
                .add_gas_bump_attempt(&tx, replacement.signed_transaction.clone())
                .await
                .unwrap()
        );
        tx.submitted_at += 1;
        assert!(
            !owner
                .add_gas_bump_attempt(&tx, replacement.signed_transaction)
                .await
                .unwrap()
        );
        assert_eq!(
            owner.get_submitted_transactions_count().await.unwrap() as usize,
            n + 1
        );
    }
    let extra = borrowed(id, 7);
    let tx: SubmittedTransactionDehydrated = (&extra).into();
    assert!(matches!(
        owner
            .add_gas_bump_attempt(&tx, extra.signed_transaction.clone())
            .await,
        Err(TransactionStoreError::CapacityExceeded)
    ));
    assert_eq!(
        owner.get_transaction_attempts_count(id).await.unwrap() as usize,
        bound - 1
    );
    assert!(
        owner
            .get_transaction_id_for_hash(&extra.hash)
            .await
            .unwrap()
            .is_none()
    );
    let _: () = conn
        .set(owner.eoa_lock_key_name(), "replacement-owner")
        .await
        .unwrap();
    assert!(matches!(
        owner.claim_replacement(8, 60_000).await,
        Err(TransactionStoreError::LockLost { .. })
    ));
    assert!(matches!(
        owner
            .add_gas_bump_attempt(&tx, extra.signed_transaction)
            .await,
        Err(TransactionStoreError::LockLost { .. })
    ));
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn successful_receipt_still_confirms_once_and_retains_history() {
    mined_receipt_is_terminal(true).await;
}

fn fixture_finality() -> engine_core::finality::FinalityEvidence {
    engine_core::finality::FinalityEvidence {
        block_number: 10,
        block_hash: alloy::primitives::B256::repeat_byte(9),
        checkpoint_number: 12,
        checkpoint_hash: alloy::primitives::B256::repeat_byte(12),
        policy: engine_core::finality::FinalityPolicy::Finalized,
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn manual_reset_and_recycled_cleanup_preserve_unresolved_nonce_reservations() {
    let fixture = Fixture::new().await;
    let owner = fixture.owner().await;
    let reservation = borrowed("signed-before-crash", 12);
    let _: () = twmq::redis::pipe()
        .hset(
            owner.borrowed_transactions_hashmap_name(),
            &reservation.transaction_id,
            serde_json::to_string(&reservation).unwrap(),
        )
        .set(owner.optimistic_transaction_count_key_name(), 13)
        .set(owner.last_transaction_count_key_name(), 0)
        .set(owner.manual_reset_key_name(), 1)
        .query_async(&mut fixture.shared.clone())
        .await
        .unwrap();
    assert!(matches!(
        owner.reset_nonces(0).await,
        Err(TransactionStoreError::UnresolvedNonceReservations)
    ));
    owner.clean_and_get_recycled_nonces().await.unwrap();
    assert_eq!(owner.get_optimistic_transaction_count().await.unwrap(), 13);
    assert_eq!(owner.get_borrowed_transactions_count().await.unwrap(), 1);
    assert!(owner.is_manual_reset_scheduled().await.unwrap());
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn retained_finality_backlog_is_bounded_independently_of_mempool_capacity() {
    let fixture = Fixture::new().await;
    let owner = fixture.owner().await;
    let cap = crate::eoa::store::MAX_UNFINALIZED_ATTEMPTS;
    let _: () = twmq::redis::pipe()
        .set(owner.optimistic_transaction_count_key_name(), cap)
        .set(owner.last_transaction_count_key_name(), cap)
        .query_async(&mut fixture.shared.clone())
        .await
        .unwrap();
    // Seed the same full production cap without a single 100k-command write.
    // Linux CI stopped at this fixture. Bounded batches avoid large simultaneous
    // request/response buffers and identify a stalled setup instead of hanging.
    for start in (0..cap).step_by(1000) {
        let mut pipeline = twmq::redis::pipe();
        for n in start..(start + 1000).min(cap) {
            pipeline
                .zadd(
                    owner.submitted_transactions_zset_name(),
                    format!("hash-{n}:intent-{n}:1:1"),
                    n,
                )
                .ignore();
        }
        tokio::time::timeout(
            Duration::from_secs(10),
            pipeline.query_async::<()>(&mut fixture.shared.clone()),
        )
        .await
        .unwrap_or_else(|_| panic!("backlog fixture seed timed out at offset {start}"))
        .unwrap();
    }
    assert_eq!(owner.get_submitted_transactions_count().await.unwrap(), cap);
    assert_eq!(owner.get_inflight_budget(50).await.unwrap(), 0);
    let _: () = fixture
        .shared
        .clone()
        .zrem(
            owner.submitted_transactions_zset_name(),
            "hash-0:intent-0:1:1",
        )
        .await
        .unwrap();
    assert_eq!(owner.get_inflight_budget(50).await.unwrap(), 1);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn oversized_finality_page_makes_progress_in_whole_nonce_groups() {
    let fixture = Fixture::new().await;
    let owner = fixture.owner().await;
    let mut conn = fixture.shared.clone();
    let hooks = fixture.webhook_queue().await;
    let mut confirmed = vec![];
    let mut members = Vec::new();
    // 65 groups of 64 sibling hashes would previously wedge a cleanup
    // request forever after exceeding the 4096-member validation budget.
    for nonce in 0..65u64 {
        let id = format!("group-{nonce}");
        let request = serializable_request(&id);
        owner.add_transaction(request).await.unwrap();
        let mut hash = String::new();
        for index in 0..64 {
            hash = alloy::primitives::keccak256((nonce * 64 + index).to_be_bytes()).to_string();
            let tx = SubmittedTransactionDehydrated {
                nonce,
                transaction_hash: hash.clone(),
                transaction_id: id.clone(),
                queued_at: 1,
                submitted_at: 2,
            };
            members.push((nonce, tx.to_redis_string_with_nonce().0));
        }
        let receipt = serde_json::json!({"transactionHash":hash,"transactionIndex":"0x0","blockNumber":"0xa","blockHash":alloy::primitives::B256::repeat_byte(9),
            "from":Address::ZERO,"to":Address::ZERO,"cumulativeGasUsed":"0x5208","gasUsed":"0x5208","effectiveGasPrice":"0x1","contractAddress":null,"logs":[],
            "logsBloom":format!("0x{}","00".repeat(256)),"status":"0x1","type":"0x2"});
        confirmed.push(ConfirmedTransaction {
            nonce,
            transaction_hash: hash,
            transaction_id: id,
            receipt: serde_json::from_value(receipt.clone()).unwrap(),
            receipt_serialized: receipt.to_string(),
            finality: fixture_finality(),
        });
    }
    let _: () = twmq::redis::pipe()
        .del(owner.pending_transactions_zset_name())
        .zadd_multiple(owner.submitted_transactions_zset_name(), &members)
        .query_async(&mut conn)
        .await
        .unwrap();
    for (settled, left) in [(64, 64), (1, 0)] {
        let report = owner
            .clean_submitted_transactions(
                &confirmed,
                crate::TransactionCounts {
                    latest: 65,
                    preconfirmed: 65,
                },
                hooks.clone(),
            )
            .await
            .unwrap();
        assert_eq!(report.moved_to_success, settled);
        assert_eq!(
            owner.get_submitted_transactions_count().await.unwrap(),
            left
        );
    }
    assert_eq!(owner.get_cached_transaction_count().await.unwrap(), 65);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn noop_cleanup_requires_final_receipt_for_each_nonce_not_shared_noop_id() {
    let fixture = Fixture::new().await;
    let owner = fixture.owner().await;
    let webhooks = fixture.webhook_queue().await;
    let first = crate::eoa::store::SubmittedNoopTransaction {
        nonce: 0,
        transaction_hash: alloy::primitives::B256::repeat_byte(1).to_string(),
    };
    let second = crate::eoa::store::SubmittedNoopTransaction {
        nonce: 1,
        transaction_hash: alloy::primitives::B256::repeat_byte(2).to_string(),
    };
    let mut pipeline = twmq::redis::pipe();
    for tx in [&first, &second] {
        let (member, nonce) = tx.to_redis_string_with_nonce();
        pipeline.zadd(owner.submitted_transactions_zset_name(), member, nonce);
    }
    let _: () = pipeline
        .query_async(&mut fixture.shared.clone())
        .await
        .unwrap();
    let counts = crate::TransactionCounts {
        latest: 2,
        preconfirmed: 2,
    };
    owner
        .clean_submitted_transactions(&[], counts.clone(), webhooks.clone())
        .await
        .unwrap();
    assert_eq!(owner.get_submitted_transactions_count().await.unwrap(), 2);
    let receipt = serde_json::json!({"transactionHash":first.transaction_hash,"transactionIndex":"0x0","blockNumber":"0xa","blockHash":alloy::primitives::B256::repeat_byte(9),
        "from":Address::ZERO,"to":Address::ZERO,"cumulativeGasUsed":"0x5208","gasUsed":"0x5208","effectiveGasPrice":"0x1","contractAddress":null,"logs":[],
        "logsBloom":format!("0x{}","00".repeat(256)),"status":"0x1","type":"0x2"});
    owner
        .clean_submitted_transactions(
            &[ConfirmedTransaction {
                nonce: 0,
                transaction_hash: first.transaction_hash,
                transaction_id: crate::eoa::store::NO_OP_TRANSACTION_ID.into(),
                receipt: serde_json::from_value(receipt.clone()).unwrap(),
                receipt_serialized: receipt.to_string(),
                finality: fixture_finality(),
            }],
            counts,
            webhooks,
        )
        .await
        .unwrap();
    let remaining = owner.get_all_submitted_transactions().await.unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].nonce, 1);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn cleanup_reclaims_only_an_explicit_contiguous_suffix() {
    let fixture = Fixture::new().await;
    let owner = fixture.owner().await;
    let mut conn = fixture.shared.clone();
    let _: () = twmq::redis::pipe()
        .set(owner.last_transaction_count_key_name(), 12)
        .set(owner.optimistic_transaction_count_key_name(), 15)
        .query_async(&mut conn)
        .await
        .unwrap();
    assert!(
        owner
            .clean_and_get_recycled_nonces()
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(owner.get_optimistic_transaction_count().await.unwrap(), 15);
    let _: () = conn
        .zadd_multiple(owner.recycled_nonces_zset_name(), &[(12, 12), (14, 14)])
        .await
        .unwrap();
    assert_eq!(
        owner.clean_and_get_recycled_nonces().await.unwrap(),
        vec![12]
    );
    assert_eq!(owner.get_optimistic_transaction_count().await.unwrap(), 14);
    assert_eq!(owner.get_recycled_nonces().await.unwrap(), vec![12]);
    assert!(owner.reset_nonces(11).await.is_err());
    assert_eq!(owner.get_cached_transaction_count().await.unwrap(), 12);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn retained_old_receipts_never_rewind_below_observed_chain_count() {
    let fixture = Fixture::new().await;
    let owner = fixture.owner().await;
    let old = crate::eoa::store::SubmittedNoopTransaction {
        nonce: 250,
        transaction_hash: alloy::primitives::B256::repeat_byte(1).to_string(),
    };
    let (member, nonce) = old.to_redis_string_with_nonce();
    let _: () = twmq::redis::pipe()
        .zadd(owner.submitted_transactions_zset_name(), member, nonce)
        .set(owner.last_transaction_count_key_name(), 313)
        .set(owner.optimistic_transaction_count_key_name(), 313)
        .query_async(&mut fixture.shared.clone())
        .await
        .unwrap();
    owner.clean_and_get_recycled_nonces().await.unwrap();
    assert_eq!(
        owner.get_optimistic_transaction_count().await.unwrap(),
        313,
        "retaining an old unfinalized receipt must not reuse a consumed nonce"
    );
    assert_eq!(owner.get_submitted_transactions_count().await.unwrap(), 1);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn finality_page_bounds_large_backlog_and_rotates_after_deletion() {
    use crate::eoa::store::SubmittedNoopTransaction;
    let fixture = Fixture::new().await;
    let store = fixture.store();
    let eligible = 20_003u64;
    for start in (0..eligible + 20).step_by(1000) {
        let mut pipe = twmq::redis::pipe();
        for nonce in start..(start + 1000).min(eligible + 20) {
            let tx = SubmittedNoopTransaction {
                nonce,
                transaction_hash: format!("0x{nonce:064x}"),
            };
            let (member, score) = tx.to_redis_string_with_nonce();
            pipe.zadd(store.submitted_transactions_zset_name(), member, score);
        }
        pipe.query_async::<()>(&mut fixture.shared.clone())
            .await
            .unwrap();
    }
    let mut cursor = 0;
    let mut seen = std::collections::HashSet::new();
    for _ in 0..eligible.div_ceil(1024) {
        let (page, next) = store
            .get_submitted_transaction_page(eligible, cursor, 1024)
            .await
            .unwrap();
        assert_eq!(page.len(), 1024);
        assert!(page.iter().all(|tx| tx.nonce < eligible));
        seen.extend(page.into_iter().map(|tx| tx.nonce));
        cursor = next;
    }
    assert_eq!(seen.len(), eligible as usize);
    assert!(
        store
            .get_submitted_transaction_page(0, cursor, 1024)
            .await
            .unwrap()
            .0
            .is_empty()
    );
    // Rank cursors are advisory; deletions shift them. A full subsequent sweep
    // must still reach every survivor and newly eligible nonce, without loss.
    fixture
        .shared
        .clone()
        .zrembyscore::<_, _, _, ()>(store.submitted_transactions_zset_name(), 0, 9000)
        .await
        .unwrap();
    let count = eligible + 20;
    seen.clear();
    for _ in 0..(count - 9001).div_ceil(1024) + 1 {
        let (page, next) = store
            .get_submitted_transaction_page(count, cursor, 1024)
            .await
            .unwrap();
        assert_eq!(page.len(), 1024);
        seen.extend(page.into_iter().map(|tx| tx.nonce));
        cursor = next;
    }
    assert_eq!(seen.len(), (count - 9001) as usize);
    assert!(seen.contains(&(count - 1)));
    let (page, _) = store
        .get_submitted_transaction_page(9002, usize::MAX, usize::MAX)
        .await
        .unwrap();
    assert_eq!(
        page.len(),
        1,
        "a wrapped small set must not duplicate its only member"
    );
    assert_eq!(page[0].nonce, 9001);
    let (page, _) = store
        .get_submitted_transaction_page(count, 0, usize::MAX)
        .await
        .unwrap();
    assert_eq!(
        page.len(),
        4096,
        "store enforces an absolute response bound"
    );
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn cleanup_reads_only_proven_nonce_groups_and_requires_exact_membership() {
    use crate::eoa::store::SubmittedTransactionDehydrated;
    use serde_json::json;
    let fixture = Fixture::new().await;
    let owner = fixture.owner().await;
    let webhooks = fixture.webhook_queue().await;
    let mut conn = fixture.shared.clone();
    // Unrelated old unresolved records intentionally lack request payloads. A
    // full-history hydration would fail; their presence cannot block a separate
    // finalized nonce or cause them to be dropped/requeued.
    for start in (0..10_000).step_by(1000) {
        let mut pipe = twmq::redis::pipe();
        for nonce in start..start + 1000 {
            pipe.zadd(
                owner.submitted_transactions_zset_name(),
                format!("0x{nonce:064x}:unrelated-{nonce}:1:1"),
                nonce,
            );
        }
        pipe.query_async::<()>(&mut conn).await.unwrap();
    }
    let winning_hash = alloy::primitives::B256::repeat_byte(4).to_string();
    for (id, hash) in [
        ("winner", winning_hash.clone()),
        (
            "competitor",
            alloy::primitives::B256::repeat_byte(5).to_string(),
        ),
    ] {
        let request = serializable_request(id);
        let tx = SubmittedTransactionDehydrated {
            nonce: 10_000,
            transaction_hash: hash,
            transaction_id: id.into(),
            submitted_at: 1,
            queued_at: 1,
        };
        let (member, nonce) = tx.to_redis_string_with_nonce();
        twmq::redis::pipe()
            .hset(
                owner.transaction_data_key_name(id),
                "user_request",
                serde_json::to_string(&request).unwrap(),
            )
            .hset(owner.transaction_data_key_name(id), "status", "submitted")
            .zadd(owner.submitted_transactions_zset_name(), member, nonce)
            .query_async::<()>(&mut conn)
            .await
            .unwrap();
    }
    let receipt = json!({"transactionHash":winning_hash,"transactionIndex":"0x0","blockNumber":"0xa","blockHash":alloy::primitives::B256::repeat_byte(9),
        "from":Address::ZERO,"to":Address::ZERO,"cumulativeGasUsed":"0x5208","gasUsed":"0x5208","effectiveGasPrice":"0x1","contractAddress":null,"logs":[],
        "logsBloom":format!("0x{}","00".repeat(256)),"status":"0x1","type":"0x2"});
    let mut confirmed = ConfirmedTransaction {
        nonce: 10_000,
        transaction_id: "competitor".into(),
        transaction_hash: winning_hash,
        receipt: serde_json::from_value(receipt.clone()).unwrap(),
        receipt_serialized: receipt.to_string(),
        finality: fixture_finality(),
    };
    let counts = crate::TransactionCounts {
        latest: 10_001,
        preconfirmed: 10_001,
    };
    let report = owner
        .clean_submitted_transactions(&[confirmed.clone()], counts.clone(), webhooks.clone())
        .await
        .unwrap();
    assert_eq!(
        report.moved_to_success + report.moved_to_pending,
        0,
        "a receipt cannot be attributed to another retained ID"
    );
    assert_eq!(
        owner.get_submitted_transactions_count().await.unwrap(),
        10_002
    );
    confirmed.transaction_id = "winner".into();
    let report = owner
        .clean_submitted_transactions(&[confirmed], counts, webhooks)
        .await
        .unwrap();
    assert_eq!(
        report.total_hashes_processed, 2,
        "only the proven nonce group may be hydrated"
    );
    assert_eq!(report.moved_to_success, 1);
    assert_eq!(report.moved_to_pending, 1);
    assert_eq!(
        owner.get_submitted_transactions_count().await.unwrap(),
        10_000
    );
    assert_eq!(owner.get_pending_transactions_count().await.unwrap(), 1);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn timing_separates_local_connection_wait_from_redis_conflict_and_commit() {
    const TEST: &str = "eoa::store::atomic::tests::timing_separates_local_connection_wait_from_redis_conflict_and_commit";
    const CHILD: &str = "ENGINE_EOA_TIMING_TEST_CHILD";
    if std::env::var(CHILD).as_deref() != Ok(TEST) {
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", TEST, "--ignored", "--nocapture"])
            .env(CHILD, TEST)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{} {}",
            String::from_utf8_lossy(&result.stdout),
            String::from_utf8_lossy(&result.stderr)
        );
        return;
    }
    let fixture = Fixture::new().await;
    let owner = fixture.owner().await;
    let key = format!("{}:timing-counter", fixture.namespace);
    let guard = owner.transaction_connection.lock().await;
    let mut blocked = std::pin::pin!(owner.with_lock_check::<_, (), _>(|pipeline| {
        pipeline.set(&key, 0);
    }));
    assert!(futures::poll!(blocked.as_mut()).is_pending());
    // Deliberately held client-side mutex; Redis is never asked to sleep.
    tokio::time::sleep(Duration::from_millis(20)).await;
    drop(guard);
    blocked.await.unwrap();
    let operation = ConflictingOperation {
        state_key: key.clone(),
        observer: fixture.shared.clone(),
        attempts: AtomicUsize::new(0),
        steal_lock: false,
        clear_shared_watch: false,
    };
    assert_eq!(
        owner
            .execute_with_watch_and_retry(&operation)
            .await
            .unwrap(),
        11
    );
    assert_eq!(operation.attempts.load(Ordering::SeqCst), 2);
    let text = crate::metrics::export_default_metrics().unwrap();
    let sample = |suffix: &str, phase: &str, outcome: &str| -> f64 {
        let prefix = format!("tw_engine_executor_operation_duration_seconds_{suffix}{{");
        let line = text
            .lines()
            .find(|line| {
                line.starts_with(&prefix)
                    && line.contains("chain_id=\"31337\"")
                    && line.contains(&format!("phase=\"{phase}\""))
                    && line.contains(&format!("outcome=\"{outcome}\""))
            })
            .unwrap();
        line.rsplit_once(' ').unwrap().1.parse().unwrap()
    };
    assert!(sample("sum", "redis_connection_wait", "success") >= 0.020);
    assert_eq!(sample("count", "redis_commit", "success"), 2.0);
    assert_eq!(sample("count", "redis_commit", "conflict"), 1.0);
    assert_eq!(sample("count", "redis_backoff", "success"), 1.0);
    assert!(!text.contains(&fixture.namespace));
    fixture.cleanup().await;
}

/// Park after the final empty read, exactly where the old completion protocol
/// lost a concurrent wakeup. All queue actions use the production Redis paths.
struct WalletDrain {
    redis: ConnectionManager,
    pending: String,
    observed: tokio::sync::mpsc::UnboundedSender<Vec<String>>,
    release: tokio::sync::Notify,
    idle_wait: Option<bool>,
}

impl twmq::DurableExecution for WalletDrain {
    type Output = ();
    type ErrorData = crate::eoa::worker::error::EoaExecutorWorkerError;
    type JobData = crate::eoa::worker::EoaExecutorWorkerJobData;
    fn drain_zset(&self, _: &Self::JobData) -> Option<String> {
        Some(self.pending.clone())
    }

    fn interruptible(&self, _: &Self::ErrorData, _: Duration) -> bool {
        self.idle_wait == Some(true)
    }

    async fn process(
        &self,
        _: &twmq::BorrowedJob<Self::JobData>,
    ) -> twmq::job::JobResult<(), Self::ErrorData> {
        let (ids,): (Vec<String>,) = twmq::redis::pipe()
            .atomic()
            .zrange(&self.pending, 0, -1)
            .del(&self.pending)
            .ignore()
            .query_async(&mut self.redis.clone())
            .await
            .unwrap();
        let defer = self.idle_wait.is_some() && ids == ["first"];
        self.observed.send(ids).unwrap();
        self.release.notified().await;
        if defer {
            return Err(twmq::job::JobError::Nack {
                delay: Some(Duration::from_secs(3600)),
                error: Self::ErrorData::InternalError {
                    message: "test delay".into(),
                },
                position: twmq::job::RequeuePosition::Last,
            });
        }
        Ok(())
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn atomic_admission_and_drain_cover_both_sides_of_the_final_empty_read() {
    use crate::transaction_registry::TransactionRegistry;
    use twmq::{IdempotencyMode, job::JobStatus, queue::QueueOptions};
    let fixture = Fixture::new().await;
    let mut redis = fixture.shared.clone();
    let store = fixture.store();
    let registry = TransactionRegistry::new(redis.clone(), Some(fixture.namespace.clone()));
    let (observed, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    let queue = Arc::new(
        twmq::Queue::new(
            &std::env::var("TEST_REDIS_URL").unwrap(),
            &format!("{}:wallet", fixture.namespace),
            Some(QueueOptions {
                idempotency_mode: IdempotencyMode::Active,
                local_concurrency: 1,
                polling_interval: Duration::from_millis(10),
                ..Default::default()
            }),
            WalletDrain {
                redis: redis.clone(),
                pending: store.pending_transactions_zset_name(),
                observed,
                release: tokio::sync::Notify::new(),
                idle_wait: None,
            },
        )
        .await
        .unwrap(),
    );

    // A malformed *last* key may not leave earlier writes behind.
    let _: () = redis
        .set(queue.pending_cancellation_set_name(), 1)
        .await
        .unwrap();
    assert!(
        store
            .admit(serializable_request("first"), &registry, &queue)
            .await
            .is_err()
    );
    assert_eq!(store.get_pending_transactions_count().await.unwrap(), 0);
    assert!(
        registry
            .get_transaction_queue("first")
            .await
            .unwrap()
            .is_none()
    );
    assert!(store.get_transaction_data("first").await.unwrap().is_none());
    let _: () = redis
        .del(queue.pending_cancellation_set_name())
        .await
        .unwrap();
    let admit = |id: &str| store.admit(serializable_request(id), &registry, &queue);
    admit("first").await.unwrap();
    let worker = queue.work();
    let id = format!("eoa_{}_31337", Address::ZERO);
    let bounded = Duration::from_secs(5);
    assert_eq!(
        tokio::time::timeout(bounded, receiver.recv())
            .await
            .unwrap()
            .unwrap(),
        ["first"]
    );
    for result in futures::future::join_all((0..16).map(|_| admit("during"))).await {
        result.unwrap();
    }
    assert_eq!(store.get_pending_transactions_count().await.unwrap(), 1);
    assert_eq!(
        registry
            .get_transaction_queue("during")
            .await
            .unwrap()
            .as_deref(),
        Some("eoa_executor")
    );
    assert_eq!(queue.count(JobStatus::Pending).await.unwrap(), 0);
    queue.handler.release.notify_one();
    assert_eq!(
        tokio::time::timeout(bounded, receiver.recv())
            .await
            .unwrap()
            .unwrap(),
        ["during"]
    );
    assert_eq!(queue.count(JobStatus::Success).await.unwrap(), 0);
    queue.handler.release.notify_one();
    tokio::time::timeout(bounded, async {
        while queue.count(JobStatus::Success).await.unwrap() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(
        !redis
            .sismember::<_, _, bool>(queue.dedupe_set_name(), &id)
            .await
            .unwrap()
    );
    admit("after").await.unwrap();
    assert_eq!(
        tokio::time::timeout(bounded, receiver.recv())
            .await
            .unwrap()
            .unwrap(),
        ["after"]
    );
    assert!(
        queue
            .get_job(&id)
            .await
            .unwrap()
            .unwrap()
            .finished_at
            .is_none()
    );
    queue.handler.release.notify_one();
    tokio::time::timeout(bounded, worker.shutdown())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(queue.count(JobStatus::Pending).await.unwrap(), 0);
    assert_eq!(queue.count(JobStatus::Active).await.unwrap(), 0);
    assert_eq!(store.get_pending_transactions_count().await.unwrap(), 0);
    assert!(receiver.try_recv().is_err());
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn fresh_admission_interrupts_only_the_idle_wait_on_either_side_of_its_commit() {
    use crate::transaction_registry::TransactionRegistry;
    use twmq::{IdempotencyMode, job::JobStatus, queue::QueueOptions};
    let bounded = Duration::from_secs(4);
    for (idle, before) in [(true, true), (true, false), (false, true), (false, false)] {
        let f = Fixture::new().await;
        let mut redis = f.shared.clone();
        let store = f.store();
        let registry = TransactionRegistry::new(redis.clone(), Some(f.namespace.clone()));
        let (observed, mut read) = tokio::sync::mpsc::unbounded_channel();
        let queue = Arc::new(
            twmq::Queue::new(
                &std::env::var("TEST_REDIS_URL").unwrap(),
                &format!("{}:wallet", f.namespace),
                Some(QueueOptions {
                    idempotency_mode: IdempotencyMode::Active,
                    local_concurrency: 1,
                    polling_interval: Duration::from_millis(10),
                    ..Default::default()
                }),
                WalletDrain {
                    redis: redis.clone(),
                    pending: store.pending_transactions_zset_name(),
                    observed,
                    release: tokio::sync::Notify::new(),
                    idle_wait: Some(idle),
                },
            )
            .await
            .unwrap(),
        );
        let admit = |id: &str| store.admit(serializable_request(id), &registry, &queue);
        let wallet = format!("eoa_{}_31337", Address::ZERO);
        let meta = queue.job_meta_hash_name(&wallet);
        let delayed = queue.delayed_zset_name();
        admit("first").await.unwrap();
        let worker = queue.work();
        assert_eq!(
            tokio::time::timeout(bounded, read.recv())
                .await
                .unwrap()
                .unwrap(),
            ["first"]
        );

        // A 1h test deadline lets us observe the scheduling decision without
        // relying on subsecond wall time. Production selects ordinary 1s waits.
        let mut deadline = None;
        if !before {
            queue.handler.release.notify_one();
            tokio::time::timeout(bounded, async {
                while queue.count(JobStatus::Delayed).await.unwrap() != 1 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            deadline = redis
                .zscore::<_, _, Option<f64>>(&delayed, &wallet)
                .await
                .unwrap();
            assert!(deadline.is_some_and(|d| d > 0.0));
            assert_eq!(
                redis
                    .hexists::<_, _, bool>(&meta, "wake_on_arrival")
                    .await
                    .unwrap(),
                idle
            );
            admit("first").await.unwrap();
            assert_eq!(
                redis
                    .zscore::<_, _, Option<f64>>(&delayed, &wallet)
                    .await
                    .unwrap(),
                deadline
            );
        }
        for result in futures::future::join_all((0..16).map(|_| admit("second"))).await {
            result.unwrap();
        }
        if before {
            queue.handler.release.notify_one();
        }
        if !idle {
            // Backoff is never shortened, even by a genuinely new request.
            tokio::time::timeout(bounded, async {
                while queue.count(JobStatus::Delayed).await.unwrap() != 1 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            let actual: f64 = redis.zscore(&delayed, &wallet).await.unwrap();
            assert!(actual > 0.0 && deadline.is_none_or(|d| d == actual));
            assert_eq!(queue.count(JobStatus::Pending).await.unwrap(), 0);
            let _: () = redis.zadd(&delayed, &wallet, 0).await.unwrap();
        }
        assert_eq!(
            tokio::time::timeout(bounded, read.recv())
                .await
                .unwrap()
                .unwrap(),
            ["second"]
        );
        assert!(
            !redis
                .hexists::<_, _, bool>(&meta, "wake_on_arrival")
                .await
                .unwrap()
        );
        queue.handler.release.notify_one();
        tokio::time::timeout(bounded, worker.shutdown())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(queue.count(JobStatus::Success).await.unwrap(), 1);
        for status in [JobStatus::Delayed, JobStatus::Pending, JobStatus::Active] {
            assert_eq!(queue.count(status).await.unwrap(), 0);
        }
        assert_eq!(store.get_pending_transactions_count().await.unwrap(), 0);
        assert!(read.try_recv().is_err());
        f.cleanup().await;
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn nonce_cursor_stays_exact_across_fresh_and_recycled_reservations() {
    use crate::eoa::nonce::MAX_CURSOR;
    let fixture = Fixture::new().await;
    let owner = fixture.owner().await;
    let mut observer = fixture.shared.clone();
    seed_pending(&owner, &["last", "oversize"], MAX_CURSOR - 1).await;
    let _: () = observer
        .set(owner.last_transaction_count_key_name(), MAX_CURSOR - 1)
        .await
        .unwrap();
    assert_eq!(owner.get_inflight_budget(50).await.unwrap(), 1);
    let last = borrowed("last", MAX_CURSOR - 1);
    let bad = borrowed("oversize", MAX_CURSOR);
    assert!(
        owner
            .atomic_move_pending_to_borrowed_with_incremented_nonces(&[last.clone(), bad.clone()])
            .await
            .is_err()
    );
    assert_eq!(owner.get_pending_transactions_count().await.unwrap(), 2);
    assert_eq!(
        owner.get_optimistic_transaction_count().await.unwrap(),
        MAX_CURSOR - 1
    );
    owner
        .atomic_move_pending_to_borrowed_with_incremented_nonces(&[last])
        .await
        .unwrap();
    assert_eq!(
        owner.get_optimistic_transaction_count().await.unwrap(),
        MAX_CURSOR
    );
    assert_eq!(owner.get_inflight_budget(50).await.unwrap(), 0);
    let _: () = observer
        .zadd(owner.recycled_nonces_zset_name(), MAX_CURSOR, MAX_CURSOR)
        .await
        .unwrap();
    assert!(
        owner
            .atomic_move_pending_to_borrowed_with_recycled_nonces(&[bad])
            .await
            .is_err()
    );
    assert_eq!(owner.get_pending_transactions_count().await.unwrap(), 1);
    assert_eq!(owner.get_borrowed_transactions_count().await.unwrap(), 1);
    assert_eq!(owner.get_recycled_nonces().await.unwrap(), vec![MAX_CURSOR]);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn cleanup_only_returns_unconsumed_holes_and_advances_a_stale_cursor() {
    let fixture = Fixture::new().await;
    let owner = fixture.owner().await;
    let mut conn = fixture.shared.clone();
    let pending = borrowed("last", 12);
    let _: () = twmq::redis::pipe()
        .hset(
            owner.borrowed_transactions_hashmap_name(),
            "last",
            serde_json::to_string(&pending).unwrap(),
        )
        .set(owner.last_transaction_count_key_name(), 10)
        .set(owner.optimistic_transaction_count_key_name(), 11)
        .zadd_multiple(
            owner.recycled_nonces_zset_name(),
            &[(8, 8), (9, 9), (10, 10), (11, 11), (13, 13)],
        )
        .query_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        owner.clean_and_get_recycled_nonces().await.unwrap(),
        vec![10, 11]
    );
    assert_eq!(owner.get_recycled_nonces().await.unwrap(), vec![10, 11]);
    assert_eq!(owner.get_optimistic_transaction_count().await.unwrap(), 13);
    assert_eq!(owner.get_inflight_budget(8).await.unwrap(), 5);
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn conflicting_recycled_projection_fails_before_cleanup_mutates_evidence() {
    for conflict in ["borrowed", "submitted", "score"] {
        let fixture = Fixture::new().await;
        let owner = fixture.owner().await;
        let mut conn = fixture.shared.clone();
        let mut seed = twmq::redis::pipe();
        seed.hset(
            owner.borrowed_transactions_hashmap_name(),
            "top",
            serde_json::to_string(&borrowed("top", 9)).unwrap(),
        )
        .set(owner.last_transaction_count_key_name(), 3)
        .set(owner.optimistic_transaction_count_key_name(), 12)
        .zadd(
            owner.recycled_nonces_zset_name(),
            5,
            if conflict == "score" { 4 } else { 5 },
        )
        .zadd(owner.recycled_nonces_zset_name(), 11, 11);
        match conflict {
            "borrowed" => {
                seed.hset(
                    owner.borrowed_transactions_hashmap_name(),
                    "collision",
                    serde_json::to_string(&borrowed("collision", 5)).unwrap(),
                );
            }
            "submitted" => {
                let active = crate::eoa::store::SubmittedNoopTransaction {
                    nonce: 5,
                    transaction_hash: alloy::primitives::B256::repeat_byte(33).to_string(),
                };
                let (member, nonce) = active.to_redis_string_with_nonce();
                seed.zadd(owner.submitted_transactions_zset_name(), member, nonce);
            }
            _ => {}
        }
        let _: () = seed.query_async(&mut conn).await.unwrap();
        assert!(
            owner.clean_and_get_recycled_nonces().await.is_err(),
            "{conflict}"
        );
        assert_eq!(owner.get_recycled_nonces().await.unwrap(), vec![5, 11]);
        assert_eq!(owner.get_optimistic_transaction_count().await.unwrap(), 12);
        fixture.cleanup().await;
    }
}
