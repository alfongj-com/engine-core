//! Fault tests use real Redis and a loopback HTTP JSON-RPC boundary. They never
//! contact a chain, spend fees, or read the operator's signing key.
use super::*;
use crate::webhook::{WebhookDestinationPolicy, WebhookRetryConfig};
use engine_core::execution_options::solana::{
    CommitmentLevel as ExecutionCommitment, SolanaChainId, SolanaExecutionOptions,
};
use serde_json::Value;
use solana_hash::Hash;
use solana_keypair::Keypair;
use solana_message::VersionedMessage;
use solana_message::v0;
use solana_signer::Signer;
use solana_transaction::versioned::VersionedTransaction;
use std::{collections::VecDeque, sync::Mutex};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use twmq::{
    job::Job,
    redis::{self, AsyncCommands},
};

// Fault tests can keep one manual lock across several reconciliation
// passes. The queue captures this read in its lease-acquisition script.
impl SolanaExecutorJobHandler {
    async fn execute_transaction(
        &self,
        rpc_client: &RpcClient,
        job_data: &SolanaExecutorJobData,
        lock: &TransactionLock,
        attempt_number: u32,
    ) -> JobResult<SolanaExecutorResult, SolanaExecutorError> {
        let id = &job_data.transaction_id;
        let stored = self
            .storage
            .get_attempt(id, lock)
            .await
            .map_err(|e| self.handle_redis_error(e, id))?;
        let action = Self::check_claim(job_data, stored).await?;
        self.execute_claim(rpc_client, job_data, lock, attempt_number, action)
            .await
    }
}

struct Fixture {
    handler: SolanaExecutorJobHandler,
    redis: redis::aio::ConnectionManager,
    namespace: String,
    data: SolanaExecutorJobData,
    attempt: SolanaTransactionAttempt,
}

impl Fixture {
    async fn new() -> Self {
        Self::with_key(Keypair::new()).await
    }

    async fn with_key(key: Keypair) -> Self {
        let client =
            redis::Client::open(std::env::var("TEST_REDIS_URL").expect("select disposable Redis"))
                .unwrap();
        let redis = client.get_connection_manager().await.unwrap();
        let namespace = format!("solana-recovery:{}", uuid::Uuid::new_v4());
        let hash = Hash::new_unique();
        let message =
            VersionedMessage::V0(v0::Message::try_compile(&key.pubkey(), &[], &[], hash).unwrap());
        let signed = VersionedTransaction {
            signatures: vec![key.sign_message(&message.serialize())],
            message,
        };
        let wire = base64::engine::general_purpose::STANDARD
            .encode(encode_transaction_wire(&signed).unwrap());
        let attempt = SolanaTransactionAttempt::new(signed.signatures[0], hash, Some(100), 1, wire);
        let webhooks = Arc::new(
            Queue::builder()
                .redis_connection_manager(redis.clone(), client)
                .name(format!("{namespace}:webhooks"))
                .handler(
                    WebhookJobHandler::new(
                        WebhookDestinationPolicy::default(),
                        Arc::new(WebhookRetryConfig::default()),
                    )
                    .unwrap(),
                )
                .build()
                .await
                .unwrap(),
        );
        let handler = SolanaExecutorJobHandler {
            confirmation_poll_interval: Duration::from_secs(1),
            solana_signer: Arc::new(SolanaSigner::new()),
            rpc_cache: Arc::new(SolanaRpcCache::new(
                crate::solana_executor::rpc_cache::SolanaRpcUrls {
                    devnet: "http://127.0.0.1:1".into(),
                    mainnet: "http://127.0.0.1:1".into(),
                    local: "http://127.0.0.1:1".into(),
                },
            )),
            storage: Arc::new(SolanaTransactionStorage::new(
                redis.clone(),
                Some(namespace.clone()),
            )),
            webhook_queue: webhooks,
            transaction_registry: Arc::new(TransactionRegistry::new(
                redis.clone(),
                Some(namespace.clone()),
            )),
        };
        let data = SolanaExecutorJobData {
            transaction_id: "intent".into(),
            transaction: SolanaTransactionOptions {
                input: SolanaTransactionInput::new_with_instructions(vec![]),
                execution_options: SolanaExecutionOptions {
                    signer_address: key.pubkey(),
                    chain_id: SolanaChainId::SolanaLocal,
                    max_blockhash_retries: 0,
                    commitment: ExecutionCommitment::Finalized,
                    priority_fee: None,
                    compute_unit_limit: None,
                },
            },
            // Deliberately unusable for Solana. Recovery must never invoke signing.
            signing_credential: SigningCredential::Environment {
                address: alloy::primitives::Address::ZERO,
            },
            webhook_options: vec![],
        };
        Self {
            handler,
            redis,
            namespace,
            data,
            attempt,
        }
    }
    // Adjust only this isolated test fixture to simulate elapsed wall time.
    // A real worker must never be able to rewind the persisted send clock.
    async fn age_last_send(&self, mut attempt: SolanaTransactionAttempt) {
        attempt.last_broadcast_at = attempt.last_broadcast_at.checked_sub(2_000).unwrap();
        let _: () = self
            .redis
            .clone()
            .set(
                self.handler.storage.attempt_key(&self.data.transaction_id),
                serde_json::to_string(&attempt).unwrap(),
            )
            .await
            .unwrap();
    }

    async fn seed(&self) -> TransactionLock {
        let lock = self
            .handler
            .storage
            .try_acquire_lock(&self.data.transaction_id)
            .await
            .unwrap();
        assert!(
            self.handler
                .storage
                .store_attempt_if_not_exists(&self.data.transaction_id, &self.attempt, &lock)
                .await
                .unwrap()
        );
        lock
    }
    async fn stored(&self, lock: &TransactionLock) -> SolanaTransactionAttempt {
        self.handler
            .storage
            .get_attempt(&self.data.transaction_id, lock)
            .await
            .unwrap()
            .unwrap()
    }
    fn job(&self) -> BorrowedJob<SolanaExecutorJobData> {
        BorrowedJob::new(
            Job {
                id: self.data.transaction_id.clone(),
                data: self.data.clone(),
                attempts: 1,
                created_at: 0,
                processed_at: None,
                finished_at: None,
            },
            "lease".into(),
        )
    }
    async fn cleanup(&self) {
        let mut keys: Vec<String> = self
            .redis
            .clone()
            .keys(format!("{}:*", self.namespace))
            .await
            .unwrap();
        let queue_keys: Vec<String> = self
            .redis
            .clone()
            .keys(format!("twmq:{}:*", self.namespace))
            .await
            .unwrap();
        keys.extend(queue_keys);
        if !keys.is_empty() {
            let _: () = self.redis.clone().del(keys).await.unwrap();
        }
    }
}

/// None closes the socket after reading the request: acceptance without a response.
struct Reply {
    method: &'static str,
    body: Option<Value>,
}
fn reply(method: &'static str, result: Value) -> Reply {
    Reply {
        method,
        body: Some(json!({"result": result})),
    }
}
fn status(value: Value) -> Reply {
    reply(
        "getSignatureStatuses",
        json!({"context":{"slot":150}, "value":[value]}),
    )
}
fn finalized() -> Value {
    json!({"slot":90,"confirmations":null,"err":null,"status":{"Ok":null},"confirmationStatus":"finalized"})
}
fn details(attempt: &SolanaTransactionAttempt) -> Reply {
    reply(
        "getTransaction",
        json!({"slot":90,"blockTime":123,
        "transaction":{"signatures":[attempt.signature.to_string()],"message":{
            "accountKeys":[],"header":{"numRequiredSignatures":1,"numReadonlySignedAccounts":0,"numReadonlyUnsignedAccounts":0},
            "recentBlockhash":attempt.blockhash.to_string(),"instructions":[]}},
        "meta":{"err":null,"status":{"Ok":null},"fee":5000,"preBalances":[],"postBalances":[]},"version":0}),
    )
}

async fn rpc(
    replies: Vec<Reply>,
) -> (
    RpcClient,
    Arc<Mutex<Vec<Value>>>,
    tokio::task::JoinHandle<()>,
) {
    rpc_with_timeout(replies, Duration::from_secs(2)).await
}

async fn rpc_with_timeout(
    replies: Vec<Reply>,
    timeout: Duration,
) -> (
    RpcClient,
    Arc<Mutex<Vec<Value>>>,
    tokio::task::JoinHandle<()>,
) {
    rpc_script(replies, timeout, None).await
}

#[path = "delivery_tests.rs"]
mod delivery_tests;
#[path = "projection_tests.rs"]
mod projection_tests;

#[path = "observations.rs"]
mod observations;

async fn rpc_script(
    replies: Vec<Reply>,
    timeout: Duration,
    probe: Option<Arc<observations::Probe>>,
) -> (
    RpcClient,
    Arc<Mutex<Vec<Value>>>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "http://{}/secret-path?apiKey=RPC_SECRET_SENTINEL",
        listener.local_addr().unwrap()
    );
    let seen = Arc::new(Mutex::new(Vec::new()));
    let requests = seen.clone();
    let server = tokio::spawn(async move {
        let mut replies = VecDeque::from(replies);
        while let Some(reply) = replies.pop_front() {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut bytes = vec![];
            let (start, len) = loop {
                let mut buffer = [0; 4096];
                let n = stream.read(&mut buffer).await.unwrap();
                assert!(n > 0);
                bytes.extend_from_slice(&buffer[..n]);
                if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                    let headers = String::from_utf8_lossy(&bytes[..end]);
                    let len = headers
                        .lines()
                        .find_map(|line| {
                            let (key, value) = line.split_once(':')?;
                            key.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().unwrap())
                        })
                        .unwrap();
                    break (end + 4, len);
                }
            };
            while bytes.len() < start + len {
                let mut buffer = [0; 4096];
                let n = stream.read(&mut buffer).await.unwrap();
                assert!(n > 0);
                bytes.extend_from_slice(&buffer[..n]);
            }
            let request: Value = serde_json::from_slice(&bytes[start..start + len]).unwrap();
            assert_eq!(request["method"], reply.method);
            if reply.method == "getSignatureStatuses" {
                assert_eq!(request["params"][1]["searchTransactionHistory"], true);
            }
            if let Some(probe) = &probe {
                probe.verify(&request).await;
            }
            requests.lock().unwrap().push(request.clone());
            if let Some(mut body) = reply.body {
                if body.get("__stall").is_some() {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    continue;
                }
                body["id"] = request["id"].clone();
                body["jsonrpc"] = json!("2.0");
                let body = body.to_string();
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                stream.write_all(response.as_bytes()).await.unwrap();
            }
        }
    });
    (
        RpcClient::new_sender(
            super::super::rpc_cache::BoundedRpcSender::new_with_timeout(url, timeout),
            solana_rpc_client::rpc_client::RpcClientConfig::default(),
        ),
        seen,
        server,
    )
}
async fn finish(server: tokio::task::JoinHandle<()>) {
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap();
}
fn assert_nack<T>(result: JobResult<T, SolanaExecutorError>) -> SolanaExecutorError {
    match result {
        Err(JobError::Nack { error, .. }) => error,
        Err(JobError::Fail(e)) => panic!("unexpected permanent failure: {e}"),
        Ok(_) => panic!("unexpected success"),
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn redis_lock_command_failure_requeues_without_rpc_or_losing_attempt() {
    let f = Fixture::new().await;
    let lock = f.seed().await;
    lock.release().await.unwrap();
    let attempt_key = format!("{}:solana_tx_attempt:intent", f.namespace);
    let before: String = f.redis.clone().get(&attempt_key).await.unwrap();
    // SET ... GET rejects a non-string lock key. Inject a real Redis command
    // error without disturbing other workers or simulating a chain failure.
    let _: () = f
        .redis
        .clone()
        .rpush(
            format!("{}:solana_tx_lock:intent", f.namespace),
            "corrupt lock",
        )
        .await
        .unwrap();
    let result = f.handler.process(&f.job()).await;
    match result {
        Err(JobError::Nack {
            error: SolanaExecutorError::InternalError { .. },
            delay,
            ..
        }) => {
            assert_eq!(delay, Some(NETWORK_ERROR_RETRY_DELAY));
        }
        _ => panic!("Redis command failure must requeue"),
    }
    assert_eq!(f.handler.rpc_cache.len(), 0);
    let after: String = f.redis.clone().get(&attempt_key).await.unwrap();
    assert_eq!(after, before);
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn persisted_before_send_crash_recovers_identical_bytes_without_signing() {
    let f = Fixture::new().await;
    let old_lock = f.seed().await;
    let key = format!("{}:solana_tx_attempt:intent", f.namespace);
    let ttl: i64 = f.redis.clone().ttl(&key).await.unwrap();
    assert_eq!(ttl, -1);
    old_lock.release().await.unwrap(); // equivalent durable state to death before first send
    let lock = f.handler.storage.try_acquire_lock("intent").await.unwrap();
    let (rpc, seen, server) = rpc(vec![
        status(Value::Null),
        reply("getBlockHeight", json!(100)),
        reply("sendTransaction", json!(f.attempt.signature.to_string())),
    ])
    .await;
    assert!(matches!(
        assert_nack(f.handler.execute_transaction(&rpc, &f.data, &lock, 1).await),
        SolanaExecutorError::TransactionSent { .. }
    ));
    finish(server).await;
    {
        let seen = seen.lock().unwrap();
        assert_eq!(
            seen[2]["params"][0],
            f.attempt.signed_transaction.as_ref().unwrap().as_str()
        );
        assert_eq!(seen[2]["params"][1]["maxRetries"], 0);
    }
    let stored = f.stored(&lock).await;
    assert_eq!(stored.signature, f.attempt.signature);
    assert_eq!(stored.broadcast_attempts, 1);
    assert_eq!(stored.signed_transaction, f.attempt.signed_transaction);
    lock.release().await.unwrap();
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL; generated signer isolated in subprocess"]
async fn serialized_hash_admission_and_rebroadcast_are_independent_of_finality() {
    const CHILD: &str = "ENGINE_TEST_SOLANA_ADMISSION_CHILD";
    if std::env::var_os(CHILD).is_none() {
        // Never change the running test process's environment or use an operator key.
        let directory =
            std::env::temp_dir().join(format!("solana-admission-test-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&directory).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let path = directory.join("keypair.json");
        std::fs::write(
            &path,
            serde_json::to_vec(&Keypair::new().to_bytes().to_vec()).unwrap(),
        )
        .unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "solana_executor::worker::recovery_tests::serialized_hash_admission_and_rebroadcast_are_independent_of_finality", "--ignored", "--nocapture"])
            .env(CHILD, "1")
            .env("ENGINE_SOLANA_KEYPAIR_FILE", &path)
            .output().unwrap();
        std::fs::remove_dir_all(directory).unwrap();
        assert!(
            output.status.success(),
            "child failed: {} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    let credential = SigningCredential::solana_environment().unwrap();
    let mut f = Fixture::with_key(credential.solana_keypair().unwrap()).await;
    f.data.signing_credential = credential;
    f.data.transaction.input =
        SolanaTransactionInput::new_with_serialized(f.attempt.signed_transaction.clone().unwrap());
    let lock = f.handler.storage.try_acquire_lock("intent").await.unwrap();
    let mut confirmed = finalized();
    confirmed["confirmationStatus"] = json!("confirmed");
    confirmed["confirmations"] = json!(1);
    let (rpc, seen, server) = rpc(vec![
        reply(
            "isBlockhashValid",
            json!({"context":{"slot":150},"value":true}),
        ),
        reply("sendTransaction", json!(f.attempt.signature.to_string())),
        status(confirmed),
        status(Value::Null),
        reply(
            "isBlockhashValid",
            json!({"context":{"slot":150},"value":true}),
        ),
        reply("sendTransaction", json!(f.attempt.signature.to_string())),
        status(finalized()),
        details(&f.attempt),
    ])
    .await;
    assert!(matches!(
        assert_nack(f.handler.execute_transaction(&rpc, &f.data, &lock, 1).await),
        SolanaExecutorError::TransactionSent { .. }
    ));
    assert!(matches!(
        assert_nack(f.handler.execute_transaction(&rpc, &f.data, &lock, 2).await),
        SolanaExecutorError::NotYetConfirmed { .. }
    ));
    let stored = f.stored(&lock).await;
    assert_eq!(stored.blockhash, f.attempt.blockhash);
    assert_eq!(stored.blockhash_last_valid_height, None);
    f.age_last_send(stored).await;
    assert!(matches!(
        assert_nack(f.handler.execute_transaction(&rpc, &f.data, &lock, 3).await),
        SolanaExecutorError::TransactionSent { .. }
    ));
    let result = f.handler.execute_transaction(&rpc, &f.data, &lock, 4).await;
    assert_eq!(
        result.ok().unwrap().signature,
        f.attempt.signature.to_string()
    );
    finish(server).await;
    {
        let requests = seen.lock().unwrap();
        for index in [0, 4] {
            assert_eq!(
                requests[index]["params"][0],
                f.attempt.blockhash.to_string()
            );
            assert_eq!(requests[index]["params"][1]["commitment"], "processed");
        }
        for index in [1, 5] {
            assert_eq!(
                requests[index]["params"][0],
                f.attempt.signed_transaction.as_ref().unwrap().as_str()
            );
            assert_eq!(
                requests[index]["params"][1]["preflightCommitment"],
                "processed"
            );
        }
        assert_eq!(requests[7]["params"][1]["commitment"], "finalized");
    }
    let stored = f.stored(&lock).await;
    assert_eq!(stored.broadcast_attempts, 2);
    assert_eq!(stored.signed_transaction, f.attempt.signed_transaction);
    lock.release().await.unwrap();
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn serialized_hash_not_visible_is_retried_before_signing() {
    let mut f = Fixture::new().await;
    f.data.transaction.input =
        SolanaTransactionInput::new_with_serialized(f.attempt.signed_transaction.clone().unwrap());
    let lock = f.handler.storage.try_acquire_lock("intent").await.unwrap();
    let (rpc, seen, server) = rpc(vec![reply(
        "isBlockhashValid",
        json!({"context":{"slot":1},"value":false}),
    )])
    .await;
    assert!(matches!(
        assert_nack(f.handler.execute_transaction(&rpc, &f.data, &lock, 1).await),
        SolanaExecutorError::BlockhashNotVisible
    ));
    assert!(!f.handler.storage.has_attempt("intent").await.unwrap());
    // The same input eventually exhausts only the unsigned-job retry budget.
    assert!(matches!(
        f.handler
            .execute_transaction(
                &rpc,
                &f.data,
                &lock,
                MAX_SEND_ATTEMPTS_WITHOUT_TRANSACTION + 1
            )
            .await,
        Err(JobError::Fail(
            SolanaExecutorError::MaxRetriesExceeded { .. }
        ))
    ));
    finish(server).await;
    {
        let requests = seen.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0]["params"][1]["commitment"], "processed");
    }
    lock.release().await.unwrap();
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn first_broadcast_preflight_failure_can_reconcile_without_resigning() {
    let mut f = Fixture::new().await;
    // The caller can submit a fully signed serialized input before Engine's first
    // send. This RPC error therefore cannot authorize a terminal failure/cleanup.
    f.data.transaction.input =
        SolanaTransactionInput::new_with_serialized(f.attempt.signed_transaction.clone().unwrap());
    f.attempt.blockhash_last_valid_height = None;
    let lock = f.seed().await;
    let (rpc, seen, server) = rpc(vec![
        Reply {
            method: "sendTransaction",
            body: Some(json!({"error":{
                "code":-32002,"message":"Transaction simulation failed: RPC_SECRET_SENTINEL",
                "data":{"err":{"InstructionError":[0,"InvalidArgument"]},"logs":null}
            }})),
        },
        status(finalized()),
        details(&f.attempt),
    ])
    .await;
    let error = assert_nack(
        f.handler
            .broadcast_attempt(
                &rpc,
                &f.data,
                f.attempt.clone(),
                &lock,
                CommitmentLevel::Processed,
            )
            .await,
    );
    assert!(matches!(error, SolanaExecutorError::SendFailed { .. }));
    assert!(
        !serde_json::to_string(&error)
            .unwrap()
            .contains("RPC_SECRET_SENTINEL")
    );
    let stored = f.stored(&lock).await;
    assert_eq!(stored.broadcast_attempts, 1);
    assert_eq!(stored.signed_transaction, f.attempt.signed_transaction);
    let result = f.handler.execute_transaction(&rpc, &f.data, &lock, 2).await;
    assert_eq!(
        result.ok().unwrap().signature,
        f.attempt.signature.to_string()
    );
    finish(server).await;
    assert_eq!(seen.lock().unwrap().len(), 3);
    assert!(
        f.handler.storage.has_attempt("intent").await.unwrap(),
        "cleanup must wait for the finalized queue commit"
    );
    lock.release().await.unwrap();
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn recovery_required_webhook_commits_atomically_and_retains_unresolved_identity() {
    let mut f = Fixture::new().await;
    f.data
        .webhook_options
        .push(engine_core::execution_options::WebhookOptions {
            url: "https://recovery-notification.invalid/events".into(),
            secret: None,
            user_metadata: None,
        });
    f.attempt.reconciliation_checks = MAX_RECONCILIATION_CHECKS;
    let lock = f.seed().await;
    let admission = f.handler.storage.admission_key("intent");
    let fingerprint =
        crate::solana_executor::storage::solana_admission_fingerprint(&f.data).unwrap();
    let _: () = f
        .redis
        .clone()
        .hset_multiple(
            &admission,
            &[("fingerprint", fingerprint.as_str()), ("state", "active")],
        )
        .await
        .unwrap();
    f.handler
        .transaction_registry
        .set_transaction_queue("intent", "solana-test")
        .await
        .unwrap();
    let (rpc, seen, server) = rpc(vec![]).await;
    let (error, delay, position) =
        match f.handler.execute_transaction(&rpc, &f.data, &lock, 1).await {
            Err(JobError::Nack {
                error,
                delay,
                position,
            }) => (error, delay, position),
            _ => panic!("exhausted reconciliation budget must park without a terminal outcome"),
        };
    let reason = match &error {
        SolanaExecutorError::RecoveryRequired { signature, reason } => {
            assert_eq!(signature, &f.attempt.signature.to_string());
            reason.clone()
        }
        _ => panic!("expected explicit operator-recovery requirement"),
    };
    assert_eq!(delay, Some(RECOVERY_PARK_DELAY));
    let job_data_key = f.handler.webhook_queue.job_data_hash_name();
    let mut aborted = redis::pipe();
    aborted.atomic();
    f.handler
        .on_nack(
            &f.job(),
            NackHookData {
                error: &error,
                delay,
                position,
            },
            &mut TransactionContext::new(&mut aborted, "solana-test".into()),
        )
        .await;
    assert_eq!(
        f.redis
            .clone()
            .hlen::<_, usize>(&job_data_key)
            .await
            .unwrap(),
        0,
        "hook enqueue must not escape the queue's atomic completion transaction"
    );
    // Exercise the same WATCH-abort boundary that prevents a stale queue lease
    // from committing its NACK and hooks. No webhook is published on abort.
    let client = redis::Client::open(std::env::var("TEST_REDIS_URL").unwrap()).unwrap();
    let mut connection = client.get_multiplexed_async_connection().await.unwrap();
    let guard = format!("{}:completion-guard", f.namespace);
    let _: () = redis::cmd("WATCH")
        .arg(&guard)
        .query_async(&mut connection)
        .await
        .unwrap();
    let _: () = f.redis.clone().set(&guard, "new-owner").await.unwrap();
    let committed: Option<Vec<redis::Value>> = aborted.query_async(&mut connection).await.unwrap();
    assert!(committed.is_none());
    assert_eq!(
        f.redis
            .clone()
            .hlen::<_, usize>(&job_data_key)
            .await
            .unwrap(),
        0
    );

    // Two successful park hooks can yield two notifications; this deliberately
    // does not promise a new deduplication policy for repeated hourly wakeups.
    for expected_notifications in 1..=2 {
        let mut pipeline = redis::pipe();
        pipeline.atomic();
        f.handler
            .on_nack(
                &f.job(),
                NackHookData {
                    error: &error,
                    delay,
                    position,
                },
                &mut TransactionContext::new(&mut pipeline, "solana-test".into()),
            )
            .await;
        let _: () = pipeline.query_async(&mut f.redis.clone()).await.unwrap();
        assert_eq!(
            f.redis
                .clone()
                .hlen::<_, usize>(&job_data_key)
                .await
                .unwrap(),
            expected_notifications
        );
        assert_eq!(
            f.redis
                .clone()
                .hget::<_, _, String>(&admission, "state")
                .await
                .unwrap(),
            "active"
        );
        assert_eq!(f.redis.clone().ttl::<_, i64>(&admission).await.unwrap(), -1);
        assert_eq!(
            f.stored(&lock).await.signed_transaction,
            f.attempt.signed_transaction
        );
        assert_eq!(
            f.redis
                .clone()
                .ttl::<_, i64>(f.handler.storage.attempt_key("intent"))
                .await
                .unwrap(),
            -1
        );
        assert_eq!(
            f.handler
                .transaction_registry
                .get_transaction_queue("intent")
                .await
                .unwrap()
                .as_deref(),
            Some("solana-test")
        );
    }
    let notifications: Vec<String> = f.redis.clone().hvals(&job_data_key).await.unwrap();
    for notification in notifications {
        let payload: crate::webhook::WebhookJobPayload =
            serde_json::from_str(&notification).unwrap();
        let envelope: Value = serde_json::from_str(&payload.body).unwrap();
        assert_eq!(envelope["eventType"], "NACK");
        assert_eq!(envelope["transactionId"], "intent");
        assert_eq!(
            envelope["payload"]["error"]["errorCode"],
            "RECOVERY_REQUIRED"
        );
        assert_eq!(
            envelope["payload"]["error"]["signature"],
            f.attempt.signature.to_string()
        );
        assert_eq!(envelope["payload"]["error"]["reason"], reason);
        assert_eq!(envelope["payload"]["delayMs"], 3_600_000);
    }
    finish(server).await;
    assert!(
        seen.lock().unwrap().is_empty(),
        "parked budget must not consume RPC calls"
    );
    lock.release().await.unwrap();
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn lost_response_and_already_processed_reconcile_one_signature() {
    let f = Fixture::new().await;
    let lock = f.seed().await;
    let (rpc, seen, server) = rpc(vec![
        Reply {method:"sendTransaction",body:None},
        status(Value::Null), reply("getBlockHeight",json!(90)),
        Reply {method:"sendTransaction",body:Some(json!({"error":{"code":-32002,"message":"AlreadyProcessed RPC_SECRET_SENTINEL","data":null}}))},
        status(finalized()), details(&f.attempt),
    ]).await;
    let error = assert_nack(
        f.handler
            .broadcast_attempt(
                &rpc,
                &f.data,
                f.attempt.clone(),
                &lock,
                CommitmentLevel::Finalized,
            )
            .await,
    );
    assert!(matches!(error, SolanaExecutorError::SendFailed { .. }));
    assert!(
        !serde_json::to_string(&error)
            .unwrap()
            .contains("RPC_SECRET_SENTINEL")
    );
    assert!(!format!("{error:?}").contains("RPC_SECRET_SENTINEL"));
    let stored = f.stored(&lock).await;
    f.age_last_send(stored).await;
    let error = assert_nack(f.handler.execute_transaction(&rpc, &f.data, &lock, 2).await);
    assert!(matches!(error, SolanaExecutorError::SendFailed { .. }));
    assert!(
        !serde_json::to_string(&error)
            .unwrap()
            .contains("RPC_SECRET_SENTINEL")
    );
    let result = f.handler.execute_transaction(&rpc, &f.data, &lock, 3).await;
    assert!(result.is_ok());
    assert_eq!(
        result.ok().unwrap().signature,
        f.attempt.signature.to_string()
    );
    finish(server).await;
    {
        let seen = seen.lock().unwrap();
        assert_eq!(seen[0]["params"][0], seen[3]["params"][0]);
        assert_eq!(
            seen.iter()
                .filter(|r| r["method"] == "sendTransaction")
                .count(),
            2
        );
    }
    assert_eq!(f.stored(&lock).await.broadcast_attempts, 2);
    lock.release().await.unwrap();
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn landing_between_first_status_and_finalized_expiry_never_rebuilds() {
    let f = Fixture::new().await;
    let lock = f.seed().await;
    let (rpc, seen, server) = rpc(vec![
        status(Value::Null),
        reply("getBlockHeight", json!(101)),
        status(finalized()),
        details(&f.attempt),
    ])
    .await;
    assert!(
        f.handler
            .execute_transaction(&rpc, &f.data, &lock, 2)
            .await
            .is_ok()
    );
    finish(server).await;
    assert!(
        seen.lock()
            .unwrap()
            .iter()
            .all(|r| r["method"] != "sendTransaction" && r["method"] != "getLatestBlockhash")
    );
    assert_eq!(f.stored(&lock).await.signature, f.attempt.signature);
    lock.release().await.unwrap();
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn expiry_boundary_rebroadcasts_then_parks_without_re_signing() {
    let mut f = Fixture::new().await;
    f.attempt.broadcast_attempts = MAX_BROADCASTS_PER_ATTEMPT;
    let lock = f.seed().await;
    let (rpc, seen, server) = rpc(vec![
        status(Value::Null),
        reply("getBlockHeight", json!(100)),
        status(Value::Null),
        reply("getBlockHeight", json!(101)),
        status(Value::Null),
    ])
    .await;
    assert!(matches!(
        assert_nack(f.handler.execute_transaction(&rpc, &f.data, &lock, 1).await),
        SolanaExecutorError::NotYetConfirmed { .. }
    ));
    assert!(matches!(
        f.handler.execute_transaction(&rpc, &f.data, &lock, 2).await,
        Err(JobError::Nack {
            error: SolanaExecutorError::RecoveryRequired { .. },
            ..
        })
    ));
    finish(server).await;
    assert_eq!(
        seen.lock().unwrap()[1]["params"][0]["commitment"],
        "finalized"
    );
    assert!(
        f.handler.storage.has_attempt("intent").await.unwrap(),
        "processing cannot delete recovery evidence before terminal commit"
    );
    lock.release().await.unwrap();
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn visible_unfinalized_status_and_history_errors_cannot_trigger_replacement() {
    let mut f = Fixture::new().await;
    f.data.transaction.execution_options.max_blockhash_retries = 10;
    let lock = f.seed().await;
    let mut pending = finalized();
    pending["confirmations"] = json!(0);
    pending["confirmationStatus"] = json!("processed");
    let (rpc, seen, server) = rpc(vec![
        status(pending),
        status(Value::Null),
        reply("getBlockHeight", json!(101)),
        Reply {
            method: "getSignatureStatuses",
            body: Some(
                json!({"error":{"code":-32000,"message":"history temporarily unavailable"}}),
            ),
        },
    ])
    .await;
    assert!(matches!(
        assert_nack(f.handler.execute_transaction(&rpc, &f.data, &lock, 1).await),
        SolanaExecutorError::NotYetConfirmed { .. }
    ));
    assert!(matches!(
        assert_nack(f.handler.execute_transaction(&rpc, &f.data, &lock, 2).await),
        SolanaExecutorError::RpcError { .. }
    ));
    finish(server).await;
    assert_eq!(seen.lock().unwrap().len(), 4);
    assert_eq!(f.stored(&lock).await.signature, f.attempt.signature);
    lock.release().await.unwrap();
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn serialized_attempt_checks_its_own_hash_and_parks_unknown_expiry() {
    let mut f = Fixture::new().await;
    f.data.transaction.input =
        SolanaTransactionInput::new_with_serialized(f.attempt.signed_transaction.clone().unwrap());
    f.attempt.blockhash_last_valid_height = None;
    let lock = f.seed().await;
    let (rpc, seen, server) = rpc(vec![
        status(Value::Null),
        reply(
            "isBlockhashValid",
            json!({"context":{"slot":150},"value":false}),
        ),
        status(Value::Null),
    ])
    .await;
    assert!(matches!(
        assert_nack(f.handler.execute_transaction(&rpc, &f.data, &lock, 1).await),
        SolanaExecutorError::RecoveryRequired { .. }
    ));
    finish(server).await;
    assert_eq!(
        seen.lock().unwrap()[1]["params"][0],
        f.attempt.blockhash.to_string()
    );
    assert_eq!(f.stored(&lock).await.signature, f.attempt.signature);
    lock.release().await.unwrap();
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn reconciliation_budget_parks_without_rpc_and_explicit_resume_preserves_identity() {
    let mut f = Fixture::new().await;
    f.attempt.reconciliation_checks = MAX_RECONCILIATION_CHECKS;
    f.attempt.broadcast_attempts = MAX_BROADCASTS_PER_ATTEMPT;
    let lock = f.seed().await;
    let (rpc, seen, server) = rpc(vec![status(finalized()), details(&f.attempt)]).await;
    assert!(matches!(
        assert_nack(f.handler.execute_transaction(&rpc, &f.data, &lock, 1).await),
        SolanaExecutorError::RecoveryRequired { .. }
    ));
    assert!(seen.lock().unwrap().is_empty());
    assert!(
        f.handler
            .storage
            .resume_reconciliation("intent", &lock)
            .await
            .unwrap()
    );
    let stored = f.stored(&lock).await;
    assert_eq!(stored.reconciliation_checks, 0);
    assert_eq!(stored.broadcast_attempts, MAX_BROADCASTS_PER_ATTEMPT);
    assert_eq!(stored.signed_transaction, f.attempt.signed_transaction);
    assert!(
        f.handler
            .execute_transaction(&rpc, &f.data, &lock, 2)
            .await
            .is_ok()
    );
    finish(server).await;
    lock.release().await.unwrap();
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn legacy_attempt_is_made_persistent_and_never_rebuilt() {
    let mut f = Fixture::new().await;
    f.attempt.signed_transaction = None;
    let lock = f.seed().await;
    let key = format!("{}:solana_tx_attempt:intent", f.namespace);
    let _: () = f.redis.clone().expire(&key, 600).await.unwrap();
    let (rpc, _, server) = rpc(vec![status(Value::Null)]).await;
    assert!(matches!(
        assert_nack(f.handler.execute_transaction(&rpc, &f.data, &lock, 1).await),
        SolanaExecutorError::RecoveryRequired { .. }
    ));
    finish(server).await;
    let ttl: i64 = f.redis.clone().ttl(&key).await.unwrap();
    assert_eq!(ttl, -1);
    lock.release().await.unwrap();
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn terminal_cleanup_waits_for_commit_and_cancellation_retains_unknown_attempt() {
    let f = Fixture::new().await;
    let lock = f.seed().await;
    let admission = f.handler.storage.admission_key("intent");
    let fingerprint =
        crate::solana_executor::storage::solana_admission_fingerprint(&f.data).unwrap();
    let _: () = f
        .redis
        .clone()
        .hset_multiple(
            &admission,
            &[("fingerprint", fingerprint.as_str()), ("state", "active")],
        )
        .await
        .unwrap();
    let failure = SolanaExecutorError::TransactionFailed {
        reason: "finalized instruction error".into(),
    };
    let mut aborted = redis::pipe();
    aborted.atomic();
    f.handler
        .on_fail(
            &f.job(),
            FailHookData { error: &failure },
            &mut TransactionContext::new(&mut aborted, "test".into()),
        )
        .await;
    assert!(f.handler.storage.has_attempt("intent").await.unwrap());
    // Redis WATCH abort: terminal cleanup must not escape the aborted commit.
    let client = redis::Client::open(std::env::var("TEST_REDIS_URL").unwrap()).unwrap();
    let mut connection = client.get_multiplexed_async_connection().await.unwrap();
    let guard = format!("{}:completion-guard", f.namespace);
    let _: () = redis::cmd("WATCH")
        .arg(&guard)
        .query_async(&mut connection)
        .await
        .unwrap();
    let _: () = f.redis.clone().set(&guard, "new-owner").await.unwrap();
    let committed: Option<Vec<redis::Value>> = aborted.query_async(&mut connection).await.unwrap();
    assert!(committed.is_none());
    assert!(f.handler.storage.has_attempt("intent").await.unwrap());
    assert_eq!(
        f.redis
            .clone()
            .hget::<_, _, String>(&admission, "state")
            .await
            .unwrap(),
        "active"
    );
    assert_eq!(f.redis.clone().ttl::<_, i64>(&admission).await.unwrap(), -1);
    let mut cancelled = redis::pipe();
    cancelled.atomic();
    f.handler
        .on_fail(
            &f.job(),
            FailHookData {
                error: &SolanaExecutorError::UserCancelled,
            },
            &mut TransactionContext::new(&mut cancelled, "test".into()),
        )
        .await;
    let _: () = cancelled.query_async(&mut f.redis.clone()).await.unwrap();
    assert!(f.handler.storage.has_attempt("intent").await.unwrap());
    assert_eq!(
        f.redis
            .clone()
            .hget::<_, _, String>(&admission, "state")
            .await
            .unwrap(),
        "active"
    );
    assert_eq!(f.redis.clone().ttl::<_, i64>(&admission).await.unwrap(), -1);
    let mut terminal = redis::pipe();
    terminal.atomic();
    f.handler
        .on_fail(
            &f.job(),
            FailHookData { error: &failure },
            &mut TransactionContext::new(&mut terminal, "test".into()),
        )
        .await;
    let _: () = terminal.query_async(&mut f.redis.clone()).await.unwrap();
    assert!(!f.handler.storage.has_attempt("intent").await.unwrap());
    assert_eq!(
        f.redis
            .clone()
            .hget::<_, _, String>(&admission, "state")
            .await
            .unwrap(),
        "failed"
    );
    assert!((1..=86_400).contains(&f.redis.clone().ttl::<_, i64>(&admission).await.unwrap()));
    lock.release().await.unwrap();
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn lost_storage_lock_cannot_replace_or_resume_attempt() {
    let f = Fixture::new().await;
    let old = f.seed().await;
    let lock_key = format!("{}:solana_tx_lock:intent", f.namespace);
    let _: () = f.redis.clone().del(&lock_key).await.unwrap();
    let new = f.handler.storage.try_acquire_lock("intent").await.unwrap();
    let mut changed = f.attempt.clone();
    changed.signed_transaction = Some("corrupt".into());
    assert!(
        f.handler
            .storage
            .update_attempt("intent", &changed, &old)
            .await
            .is_err()
    );
    assert!(
        f.handler
            .storage
            .resume_reconciliation("intent", &old)
            .await
            .is_err()
    );
    old.release().await.unwrap();
    assert!(new.still_held().await.unwrap());
    assert_eq!(
        f.stored(&new).await.signed_transaction,
        f.attempt.signed_transaction
    );
    new.release().await.unwrap();
    f.cleanup().await;
}

#[test]
fn cache_key_debug_redacts_path_query_and_userinfo() {
    let key = crate::solana_executor::rpc_cache::RpcCacheKey {
        chain_id: SolanaChainId::SolanaDevnet,
        rpc_url: "https://user:SECRET@example.invalid/SECRET?apiKey=SECRET".into(),
    };
    assert!(!format!("{key:?}").contains("SECRET"));
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn response_timeout_retains_the_exact_attempt_for_recovery() {
    let f = Fixture::new().await;
    let lock = f.seed().await;
    let (client, seen, server) = rpc_with_timeout(
        vec![Reply {
            method: "sendTransaction",
            body: Some(json!({"__stall":true})),
        }],
        Duration::from_millis(50),
    )
    .await;
    let error = assert_nack(
        f.handler
            .broadcast_attempt(
                &client,
                &f.data,
                f.attempt.clone(),
                &lock,
                CommitmentLevel::Finalized,
            )
            .await,
    );
    assert!(matches!(error, SolanaExecutorError::SendFailed { .. }));
    assert!(
        !serde_json::to_string(&error)
            .unwrap()
            .contains("RPC_SECRET_SENTINEL")
    );
    let stored = f.stored(&lock).await;
    assert_eq!(stored.signature, f.attempt.signature);
    assert_eq!(stored.signed_transaction, f.attempt.signed_transaction);
    assert_eq!(stored.broadcast_attempts, 1);
    finish(server).await;
    assert_eq!(seen.lock().unwrap().len(), 1);
    lock.release().await.unwrap();
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn contradictory_finalized_receipts_cannot_erase_or_rebuild_an_attempt() {
    let f = Fixture::new().await;
    let lock = f.seed().await;
    let mut replies = Vec::new();
    for field in [
        "signature",
        "slot",
        "missingMeta",
        "legacyError",
        "differentFailures",
    ] {
        let mut observed = finalized();
        let mut wrong = details(&f.attempt);
        let tx = &mut wrong.body.as_mut().unwrap()["result"];
        match field {
            "signature" => {
                tx["transaction"]["signatures"][0] =
                    json!(solana_signature::Signature::default().to_string())
            }
            "slot" => tx["slot"] = json!(91),
            "missingMeta" => tx["meta"] = Value::Null,
            "legacyError" => tx["meta"]["status"] = json!({"Err":"AccountNotFound"}),
            "differentFailures" => {
                observed["err"] = json!("AccountNotFound");
                observed["status"] = json!({"Err":"AccountNotFound"});
                tx["meta"]["err"] = json!("AccountNotFound");
                tx["meta"]["status"] = json!({"Err":"AccountInUse"});
            }
            _ => unreachable!(),
        }
        replies.extend([status(observed), wrong]);
    }
    // An eventual consistent observation can settle the original signature.
    replies.extend([status(finalized()), details(&f.attempt)]);
    let (rpc, seen, server) = rpc(replies).await;
    for n in 1..=5 {
        assert!(matches!(
            assert_nack(f.handler.execute_transaction(&rpc, &f.data, &lock, n).await),
            SolanaExecutorError::InternalError { .. }
        ));
        let stored = f.stored(&lock).await;
        assert_eq!(stored.signed_transaction, f.attempt.signed_transaction);
        assert_eq!(stored.signature, f.attempt.signature);
        assert_eq!(stored.broadcast_attempts, f.attempt.broadcast_attempts);
    }
    let Ok(final_result) = f.handler.execute_transaction(&rpc, &f.data, &lock, 6).await else {
        panic!("A matching finalized receipt must reconcile the original attempt");
    };
    assert_eq!(final_result.signature, f.attempt.signature.to_string());
    finish(server).await;
    assert_eq!(seen.lock().unwrap().len(), 12);
    lock.release().await.unwrap();
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn previously_visible_then_stale_absence_never_re_signs_or_erases_evidence() {
    let mut f = Fixture::new().await;
    f.data.transaction.execution_options.max_blockhash_retries = 10; // legacy queued policy
    let lock = f.seed().await;
    let mut pending = finalized();
    pending["confirmations"] = json!(0);
    pending["confirmationStatus"] = json!("processed");
    let mut stale = status(Value::Null);
    stale.body.as_mut().unwrap()["result"]["context"]["slot"] = json!(1);
    let (rpc, seen, server) = rpc(vec![
        status(pending),
        status(Value::Null),
        reply("getBlockHeight", json!(101)),
        stale,
    ])
    .await;
    assert!(matches!(
        assert_nack(f.handler.execute_transaction(&rpc, &f.data, &lock, 1).await),
        SolanaExecutorError::NotYetConfirmed { .. }
    ));
    assert!(matches!(
        assert_nack(f.handler.execute_transaction(&rpc, &f.data, &lock, 2).await),
        SolanaExecutorError::RecoveryRequired { .. }
    ));
    finish(server).await;
    assert_eq!(seen.lock().unwrap().len(), 4);
    assert_eq!(
        f.stored(&lock).await.signed_transaction,
        f.attempt.signed_transaction
    );
    lock.release().await.unwrap();
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn malformed_status_count_and_disagreeing_error_fields_do_not_succeed() {
    let f = Fixture::new().await;
    let lock = f.seed().await;
    let extra = reply(
        "getSignatureStatuses",
        json!({"context":{"slot":150},"value":[finalized(),null]}),
    );
    let mut inconsistent = finalized();
    inconsistent["err"] = json!("AccountNotFound");
    let (rpc, _, server) = rpc(vec![extra, status(inconsistent)]).await;
    for n in 1..=2 {
        assert!(matches!(
            assert_nack(f.handler.execute_transaction(&rpc, &f.data, &lock, n).await),
            SolanaExecutorError::InternalError { .. }
        ));
    }
    finish(server).await;
    assert!(f.handler.storage.has_attempt("intent").await.unwrap());
    lock.release().await.unwrap();
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn confirmed_revert_then_reorg_cannot_terminate_or_resign_a_legacy_confirmed_job() {
    let mut f = Fixture::new().await;
    f.data.transaction.execution_options.commitment = ExecutionCommitment::Confirmed;
    let lock = f.seed().await;
    let mut provisional_revert = finalized();
    provisional_revert["confirmations"] = json!(1);
    provisional_revert["confirmationStatus"] = json!("confirmed");
    provisional_revert["err"] = json!("AccountNotFound");
    provisional_revert["status"] = json!({"Err":"AccountNotFound"});
    let (rpc, seen, server) = rpc(vec![
        status(provisional_revert),
        status(Value::Null),
        reply("getBlockHeight", json!(101)),
        status(Value::Null),
        status(finalized()),
        details(&f.attempt),
    ])
    .await;
    assert!(matches!(
        assert_nack(f.handler.execute_transaction(&rpc, &f.data, &lock, 1).await),
        SolanaExecutorError::NotYetConfirmed { .. }
    ));
    assert!(matches!(
        assert_nack(f.handler.execute_transaction(&rpc, &f.data, &lock, 2).await),
        SolanaExecutorError::RecoveryRequired { .. }
    ));
    let outcome = f.handler.execute_transaction(&rpc, &f.data, &lock, 3).await;
    assert!(
        outcome.is_ok(),
        "finalized matching success should reconcile the original attempt"
    );
    finish(server).await;
    {
        let requests = seen.lock().unwrap();
        assert_eq!(requests.len(), 6);
        assert_eq!(requests[5]["params"][1]["commitment"], "finalized");
        assert!(
            !requests
                .iter()
                .any(|request| request["method"] == "sendTransaction")
        );
    }
    assert_eq!(
        f.stored(&lock).await.signed_transaction,
        f.attempt.signed_transaction
    );
    lock.release().await.unwrap();
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn finalized_error_requires_matching_receipt_and_nonstale_context() {
    let f = Fixture::new().await;
    let lock = f.seed().await;
    let mut failure = finalized();
    failure["err"] = json!("AccountNotFound");
    failure["status"] = json!({"Err":"AccountNotFound"});
    let mut stale = status(failure.clone());
    stale.body.as_mut().unwrap()["result"]["context"]["slot"] = json!(1);
    let mut failed_details = details(&f.attempt);
    failed_details.body.as_mut().unwrap()["result"]["meta"]["err"] = json!("AccountNotFound");
    failed_details.body.as_mut().unwrap()["result"]["meta"]["status"] =
        json!({"Err":"AccountNotFound"});
    let (rpc, seen, server) = rpc(vec![
        stale,
        status(failure.clone()),
        details(&f.attempt),
        status(failure),
        failed_details,
    ])
    .await;
    for n in 1..=2 {
        assert!(matches!(
            assert_nack(f.handler.execute_transaction(&rpc, &f.data, &lock, n).await),
            SolanaExecutorError::InternalError { .. }
        ));
    }
    assert!(matches!(
        f.handler.execute_transaction(&rpc, &f.data, &lock, 3).await,
        Err(JobError::Fail(
            SolanaExecutorError::TransactionFailed { .. }
        ))
    ));
    finish(server).await;
    assert_eq!(seen.lock().unwrap().len(), 5);
    assert!(
        f.handler.storage.has_attempt("intent").await.unwrap(),
        "cleanup still waits for queue commit"
    );
    lock.release().await.unwrap();
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL; journal isolated in subprocess"]
async fn terminal_journal_resumes_cleanup_and_missing_projection_never_signs() {
    const CHILD: &str = "ENGINE_TEST_SOLANA_TERMINAL_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "solana_executor::worker::recovery_tests::terminal_journal_resumes_cleanup_and_missing_projection_never_signs", "--ignored", "--nocapture"])
            .env(CHILD, "1").output().unwrap();
        assert!(
            output.status.success(),
            "child failed: {} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    use engine_core::recovery::{self, RecoveryJournal};
    let mut f = Fixture::new().await;
    f.attempt.reconciliation_checks = MAX_RECONCILIATION_CHECKS;
    let lock = f.seed().await;
    let directory =
        std::env::temp_dir().join(format!("solana-finality-journal-{}", uuid::Uuid::new_v4()));
    let path = directory.join("ledger.sqlite");
    let journal_namespace = format!("{}_journal", f.namespace.replace(':', "_"));
    let namespace = Some(journal_namespace.clone());
    let url = std::env::var("TEST_REDIS_URL").unwrap();
    RecoveryJournal::initialize(&path, &url, namespace.clone())
        .await
        .unwrap();
    let journal = RecoveryJournal::open(&path, &url, namespace).await.unwrap();
    let payload = serde_json::to_value(&f.data).unwrap();
    let fingerprint = recovery::admission_fingerprint("solana", &payload).unwrap();
    journal
        .reserve_admission("solana", "intent", &fingerprint, payload.clone())
        .await
        .unwrap();
    let key = format!(
        "solana:{}:{}",
        f.data.transaction.execution_options.chain_id.as_str(),
        f.attempt.signature
    );
    journal
        .before_broadcast(
            "solana",
            "intent",
            &key,
            SolanaExecutorJobHandler::durable_attempt_payload(&f.data, &f.attempt),
        )
        .await
        .unwrap();
    journal.record_terminal("solana", "intent", json!({"chainId":f.data.transaction.execution_options.chain_id.as_str(),
        "signature":f.attempt.signature.to_string(),"slot":90,"commitment":"finalized","outcome":"success"})).await.unwrap();
    crate::finality::validate_reconciliation_payload(&journal, "solana", "intent", &payload)
        .await
        .unwrap();
    recovery::install(journal.clone()).unwrap();
    let (rpc, seen, server) = rpc(vec![
        status(finalized()),
        details(&f.attempt),
        status(finalized()),
        details(&f.attempt),
    ])
    .await;
    assert!(
        f.handler
            .execute_transaction(&rpc, &f.data, &lock, 1000)
            .await
            .is_ok(),
        "terminal proof must not block projection cleanup even after old polling budget"
    );
    // Simulate partial Redis loss with the current external journal marker.
    let _: () = f
        .redis
        .clone()
        .del(format!("{}:solana_tx_attempt:intent", f.namespace))
        .await
        .unwrap();
    assert!(
        f.handler
            .execute_transaction(&rpc, &f.data, &lock, 1)
            .await
            .is_ok()
    );
    finish(server).await;
    let restored = f.stored(&lock).await;
    assert!(restored.restored_from_journal);
    assert_eq!(restored.signed_transaction, f.attempt.signed_transaction);
    assert_eq!(restored.broadcast_attempts, 0);
    assert_eq!(
        seen.lock().unwrap().len(),
        4,
        "terminal restoration only reads finality evidence; no build/sign/send"
    );
    assert_eq!(RecoveryJournal::status(&path).unwrap().attempts, 1);
    lock.release().await.unwrap();
    let _: () = f
        .redis
        .clone()
        .del(format!("{journal_namespace}:recovery:checkpoint"))
        .await
        .unwrap();
    f.cleanup().await;
    // The process owns the installed journal until exit; unlink only its disposable files.
    std::fs::remove_dir_all(directory).unwrap();
}

/// The queue claim may have acquired a temporary processing lock. It must
/// release it without consulting a provider, signing or advancing any counter.
async fn assert_claim_parked(f: &Fixture, job: &BorrowedJob<SolanaExecutorJobData>) {
    let mut redis = f.redis.clone();
    let attempt = f.handler.storage.attempt_key("intent");
    let lock = format!("{}:solana_tx_lock:intent", f.namespace);
    let before: Option<String> = redis.get(&attempt).await.unwrap();
    assert!(matches!(
        f.handler.process(job).await,
        Err(JobError::Nack {
            delay: Some(RECOVERY_PARK_DELAY),
            position: RequeuePosition::Last,
            ..
        })
    ));
    assert!(f.handler.rpc_cache.is_empty());
    assert!(!redis.exists::<_, bool>(&lock).await.unwrap());
    assert_eq!(
        redis.get::<_, Option<String>>(&attempt).await.unwrap(),
        before
    );
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn sql_attempt_precedes_redis_and_unbound_substitution_never_broadcasts() {
    const CHILD: &str = "ENGINE_TEST_SOLANA_FIRST_ATTEMPT_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output=std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact","solana_executor::worker::recovery_tests::sql_attempt_precedes_redis_and_unbound_substitution_never_broadcasts","--ignored","--nocapture"])
            .env(CHILD,"1").output().unwrap();
        assert!(
            output.status.success(),
            "{} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    use engine_core::recovery::{self, RecoveryJournal};
    let f = Fixture::new().await;
    let directory =
        std::env::temp_dir().join(format!("solana-first-attempt-{}", uuid::Uuid::new_v4()));
    let path = directory.join("ledger.sqlite");
    let namespace = format!("{}_journal", f.namespace.replace(':', "_"));
    let url = std::env::var("TEST_REDIS_URL").unwrap();
    RecoveryJournal::initialize(&path, &url, Some(namespace.clone()))
        .await
        .unwrap();
    let journal = RecoveryJournal::open(&path, &url, Some(namespace.clone()))
        .await
        .unwrap();
    recovery::install(journal.clone()).unwrap();
    // The absence of a durable admission cannot enable the embedded path.
    assert_claim_parked(&f, &f.job()).await;
    assert!(
        journal
            .admission("solana", "intent")
            .await
            .unwrap()
            .is_none()
    );
    let payload = serde_json::to_value(&f.data).unwrap();
    journal
        .reserve_admission(
            "solana",
            "intent",
            &recovery::admission_fingerprint("solana", &payload).unwrap(),
            payload,
        )
        .await
        .unwrap();
    let mut changed = f.job();
    changed
        .job
        .data
        .transaction
        .execution_options
        .compute_unit_limit = Some(50_000);
    assert_claim_parked(&f, &changed).await;
    // The owner must not adopt a valid wire that appeared only in Redis.
    f.seed().await.release().await.unwrap();
    assert_claim_parked(&f, &f.job()).await;
    let lock = f.handler.storage.try_acquire_lock("intent").await.unwrap();
    let (rpc, seen, server) = rpc(vec![
        Reply {
            method: "getSignatureStatuses",
            body: Some(json!({"__stall":true})),
        },
        status(Value::Null),
        reply("getBlockHeight", json!(90)),
        Reply {
            method: "sendTransaction",
            body: None,
        },
        status(Value::Null),
        reply("getBlockHeight", json!(90)),
        status(Value::Null),
        reply("getBlockHeight", json!(90)),
        reply("sendTransaction", json!(f.attempt.signature.to_string())),
        status(Value::Null),
        reply("getBlockHeight", json!(101)),
        status(Value::Null),
        status(finalized()),
        details(&f.attempt),
    ])
    .await;
    assert_nack(f.handler.execute_transaction(&rpc, &f.data, &lock, 1).await);
    assert!(seen.lock().unwrap().is_empty());
    assert!(
        journal
            .admission("solana", "intent")
            .await
            .unwrap()
            .unwrap()
            .replay_key
            .is_none()
    );
    let attempt_key = format!("{}:solana_tx_attempt:intent", f.namespace);
    let _: () = f.redis.clone().del(&attempt_key).await.unwrap();

    // This is the production boundary immediately after signing, before Redis.
    f.handler
        .authorize_attempt(&f.data, &f.attempt)
        .await
        .unwrap_or_else(|_| panic!("generated attempt must be durably reserved"));
    assert!(
        journal
            .admission("solana", "intent")
            .await
            .unwrap()
            .unwrap()
            .replay_key
            .is_some()
    );
    assert!(
        f.handler
            .storage
            .get_attempt("intent", &lock)
            .await
            .unwrap()
            .is_none()
    );
    // Mutable Redis counters do not change the independently retained wire.
    let mut retried = f.attempt.clone();
    retried.broadcast_attempts = 3;
    retried.last_broadcast_at = 123456;
    retried.reconciliation_checks = 9;
    f.handler
        .authorize_attempt(&f.data, &retried)
        .await
        .unwrap_or_else(|_| panic!("same original wire remains authorized"));

    // Cancellation after SET NX but before status returns retains exact bytes
    // without granting a send. The next owner can continue with that projection.
    {
        let execution = f.handler.execute_transaction(&rpc, &f.data, &lock, 1);
        tokio::pin!(execution);
        tokio::select! {
            _ = &mut execution => panic!("execution returned before the cancellation boundary"),
            _ = async {
                tokio::time::timeout(Duration::from_secs(5), async {
                    while seen.lock().unwrap().is_empty() {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                }).await.expect("restoration must reach status before cancellation");
            } => {}
        }
    }
    let cancelled = f.stored(&lock).await;
    assert!(cancelled.restored_from_journal);
    assert_eq!(cancelled.broadcast_attempts, 0);
    assert_eq!(cancelled.signed_transaction, f.attempt.signed_transaction);
    let _: () = f.redis.clone().del(&attempt_key).await.unwrap();

    // Simulate process death after durable reservation and before the first
    // Redis write. The deliberately unusable signing credential proves recovery
    // does not rebuild/re-sign; the RPC accepts the wire but drops its reply.
    assert!(matches!(
        assert_nack(f.handler.execute_transaction(&rpc, &f.data, &lock, 1).await),
        SolanaExecutorError::SendFailed { .. }
    ));
    let first = f.stored(&lock).await;
    assert!(first.restored_from_journal);
    assert_eq!(first.broadcast_attempts, 1);
    assert_eq!(first.signed_transaction, f.attempt.signed_transaction);
    assert_eq!(
        seen.lock().unwrap()[3]["params"][0],
        f.attempt.signed_transaction.as_ref().unwrap().as_str()
    );

    // Another projection loss must preserve the consumed grant and pacing.
    let _: () = f.redis.clone().del(&attempt_key).await.unwrap();
    assert!(matches!(
        assert_nack(f.handler.execute_transaction(&rpc, &f.data, &lock, 2).await),
        SolanaExecutorError::NotYetConfirmed { .. }
    ));
    let restored = f.stored(&lock).await;
    assert_eq!(restored.broadcast_attempts, 1);
    assert_eq!(restored.last_broadcast_at, first.last_broadcast_at);
    assert_eq!(
        seen.lock().unwrap().len(),
        6,
        "lost Redis cannot bypass durable spacing"
    );

    // Neither clearing the Redis mode nor changing an immutable job field can
    // regain the original allowance or consume a recovery grant for another job.
    assert_nack(f.handler.authorize_attempt(&f.data, &retried).await);
    let mut changed_job = f.data.clone();
    changed_job.transaction.execution_options.compute_unit_limit = Some(99);
    let mut restored_without_clock = restored.clone();
    restored_without_clock.last_broadcast_at = 0;
    restored_without_clock.broadcast_attempts = 0;
    assert_nack(
        f.handler
            .broadcast_attempt(
                &rpc,
                &changed_job,
                restored_without_clock.clone(),
                &lock,
                CommitmentLevel::Finalized,
            )
            .await,
    );
    assert_eq!(seen.lock().unwrap().len(), 6);
    // Force the core Wait branch instead of trusting the Redis timestamp.
    assert!(matches!(
        assert_nack(
            f.handler
                .broadcast_attempt(
                    &rpc,
                    &f.data,
                    restored_without_clock,
                    &lock,
                    CommitmentLevel::Finalized
                )
                .await
        ),
        SolanaExecutorError::NotYetConfirmed { .. }
    ));
    assert_eq!(seen.lock().unwrap().len(), 6);

    tokio::time::sleep(Duration::from_millis(2050)).await;
    let _: () = f.redis.clone().del(&attempt_key).await.unwrap();
    assert!(matches!(
        assert_nack(f.handler.execute_transaction(&rpc, &f.data, &lock, 3).await),
        SolanaExecutorError::TransactionSent { .. }
    ));
    let twice = f.stored(&lock).await;
    assert_eq!(twice.broadcast_attempts, 2);
    assert_eq!(twice.signature, first.signature);
    assert_eq!(twice.signed_transaction, first.signed_transaction);
    assert_eq!(
        seen.lock().unwrap()[8]["params"][0],
        f.attempt.signed_transaction.as_ref().unwrap().as_str()
    );

    // Expiry and null history cannot authorize replacement. A later finalized
    // receipt still resolves the same retained transaction.
    let _: () = f.redis.clone().del(&attempt_key).await.unwrap();
    assert!(matches!(
        assert_nack(f.handler.execute_transaction(&rpc, &f.data, &lock, 4).await),
        SolanaExecutorError::RecoveryRequired { .. }
    ));
    assert_eq!(f.stored(&lock).await.broadcast_attempts, 2);
    assert!(
        f.handler
            .execute_transaction(&rpc, &f.data, &lock, 5)
            .await
            .is_ok()
    );
    assert_eq!(
        RecoveryJournal::status(&path).unwrap().attempts,
        1,
        "restoration never creates another durable wire record"
    );
    finish(server).await;

    // Another fully valid signed transaction still cannot replace the reservation.
    let other = Fixture::new().await;
    let _: () = f.redis.clone().del(&attempt_key).await.unwrap();
    assert!(
        f.handler
            .storage
            .store_attempt_if_not_exists("intent", &other.attempt, &lock)
            .await
            .unwrap()
    );
    assert_nack(f.handler.execute_transaction(&rpc, &f.data, &lock, 1).await);
    assert_eq!(seen.lock().unwrap().len(), 14);
    assert_eq!(
        f.stored(&lock).await.signature,
        other.attempt.signature,
        "a changed Redis value is not overwritten by journal restoration"
    );
    let original = journal
        .admission("solana", "intent")
        .await
        .unwrap()
        .unwrap()
        .replay_key
        .unwrap();
    assert!(original.ends_with(&f.attempt.signature.to_string()));
    lock.release().await.unwrap();
    other.cleanup().await;
    let _: () = f
        .redis
        .clone()
        .del(format!("{namespace}:recovery:checkpoint"))
        .await
        .unwrap();
    f.cleanup().await;
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn wrong_cluster_or_unavailable_genesis_never_signs_or_sends() {
    let mut f = Fixture::new().await;
    f.data.transaction.execution_options.chain_id = SolanaChainId::SolanaDevnet;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_in = seen.clone();
    let server = tokio::spawn(async move {
        for body in [
            json!({"result":"5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d"}),
            json!({"error":{"code":-32000,"message":"temporary failure"}}),
        ] {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut bytes = vec![];
            let (start, len) = loop {
                let mut b = [0; 4096];
                let n = stream.read(&mut b).await.unwrap();
                assert!(n > 0);
                bytes.extend_from_slice(&b[..n]);
                if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                    let len = String::from_utf8_lossy(&bytes[..end])
                        .lines()
                        .find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            k.eq_ignore_ascii_case("content-length")
                                .then(|| v.trim().parse::<usize>().unwrap())
                        })
                        .unwrap();
                    break (end + 4, len);
                }
            };
            while bytes.len() < start + len {
                let mut b = [0; 4096];
                let n = stream.read(&mut b).await.unwrap();
                assert!(n > 0);
                bytes.extend_from_slice(&b[..n]);
            }
            let request: Value = serde_json::from_slice(&bytes[start..start + len]).unwrap();
            assert_eq!(request["method"], "getGenesisHash");
            seen_in.lock().unwrap().push(request["method"].clone());
            let mut body = body;
            body["jsonrpc"] = json!("2.0");
            body["id"] = request["id"].clone();
            let body = body.to_string();
            stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",body.len(),body).as_bytes()).await.unwrap();
        }
    });
    f.handler.rpc_cache = Arc::new(
        SolanaRpcCache::new(super::super::rpc_cache::SolanaRpcUrls {
            devnet: url,
            mainnet: "http://127.0.0.1:1".into(),
            local: "http://127.0.0.1:1".into(),
        })
        .with_leader_routing([SolanaChainId::SolanaDevnet]),
    );
    for _ in 0..2 {
        assert!(matches!(
            assert_nack(f.handler.process(&f.job()).await),
            SolanaExecutorError::RpcError { .. }
        ));
        let lock = f.handler.storage.try_acquire_lock("intent").await.unwrap();
        assert!(
            f.handler
                .storage
                .get_attempt("intent", &lock)
                .await
                .unwrap()
                .is_none()
        );
        lock.release().await.unwrap();
    }
    finish(server).await;
    assert_eq!(seen.lock().unwrap().len(), 2);
    assert!(
        f.handler
            .rpc_cache
            .leaders
            .get(SolanaChainId::SolanaDevnet)
            .is_none()
    );
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn confirmed_progress_only_delays_the_next_status_read() {
    let mut f = Fixture::new().await;
    f.handler.confirmation_poll_interval = Duration::from_secs(2);
    let lock = f.seed().await;
    let counts = [Some(0), Some(17), Some(27), Some(32), None];
    let mut calls: Vec<_> = counts
        .iter()
        .map(|count| {
            let mut confirmed = finalized();
            confirmed["confirmationStatus"] = json!("confirmed");
            confirmed["confirmations"] = json!(count);
            status(confirmed)
        })
        .collect();
    calls.extend([status(finalized()), details(&f.attempt)]);
    let (rpc, seen, server) = rpc(calls).await;
    for (n, millis) in [16_000, 8_500, 3_500, 2_000, 2_000].into_iter().enumerate() {
        let result = f
            .handler
            .execute_transaction(&rpc, &f.data, &lock, n as u32 + 1)
            .await;
        assert!(
            matches!(result, Err(JobError::Nack {
            error: SolanaExecutorError::NotYetConfirmed { .. }, delay: Some(delay), ..
        }) if delay == Duration::from_millis(millis)),
            "poll {n}"
        );
        assert_eq!(seen.lock().unwrap().len(), n + 1);
        let stored = f.stored(&lock).await;
        assert_eq!(stored.reconciliation_checks, n as u32 + 1);
        assert_eq!(stored.broadcast_attempts, 0);
        assert_eq!(stored.signature, f.attempt.signature);
        assert_eq!(stored.signed_transaction, f.attempt.signed_transaction);
    }
    let Ok(last) = f.handler.execute_transaction(&rpc, &f.data, &lock, 6).await else {
        panic!("matching finalized receipt did not complete the original attempt");
    };
    assert_eq!(last.signature, f.attempt.signature.to_string());
    finish(server).await;
    assert_eq!(seen.lock().unwrap().len(), 7);
    lock.release().await.unwrap();
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn configured_confirmation_polling_preserves_wire_and_requires_finalized_receipt() {
    let mut f = Fixture::new().await;
    f.handler.confirmation_poll_interval = Duration::from_secs(2);
    let lock = f.seed().await;
    let mut provisional = finalized();
    provisional["confirmations"] = json!(0);
    provisional["confirmationStatus"] = json!("processed");
    let (rpc, seen, server) = rpc(vec![
        status(provisional),
        status(Value::Null),
        reply("getBlockHeight", json!(100)),
        reply("sendTransaction", json!(f.attempt.signature.to_string())),
        status(finalized()),
        details(&f.attempt),
    ])
    .await;
    let first = f.handler.execute_transaction(&rpc, &f.data, &lock, 1).await;
    assert!(matches!(first, Err(JobError::Nack {
        error: SolanaExecutorError::NotYetConfirmed { .. }, delay: Some(delay), ..
    }) if delay == Duration::from_secs(2)));
    assert_eq!(
        seen.lock().unwrap().len(),
        1,
        "provisional inclusion must not broadcast or fetch a terminal receipt"
    );
    let second = f.handler.execute_transaction(&rpc, &f.data, &lock, 2).await;
    assert!(matches!(second, Err(JobError::Nack {
        error: SolanaExecutorError::TransactionSent { .. }, delay: Some(delay), ..
    }) if delay == Duration::from_secs(2)));
    let Ok(last) = f.handler.execute_transaction(&rpc, &f.data, &lock, 3).await else {
        panic!("matching finalized receipt did not complete the original attempt");
    };
    assert_eq!(last.signature, f.attempt.signature.to_string());
    finish(server).await;
    let stored = f.stored(&lock).await;
    assert_eq!(stored.signed_transaction, f.attempt.signed_transaction);
    assert_eq!(stored.signature, f.attempt.signature);
    assert_eq!(stored.broadcast_attempts, 1);
    assert_eq!(stored.reconciliation_checks, 3);
    let sent = seen.lock().unwrap()[3].clone();
    assert_eq!(
        sent["params"][0],
        f.attempt.signed_transaction.as_ref().unwrap().as_str()
    );
    assert_eq!(sent["params"][1]["maxRetries"], 0);
    lock.release().await.unwrap();
    f.cleanup().await;
}

#[path = "../../../test-support/redis_reply_loss.rs"]
mod redis_reply_loss;

#[test]
fn only_typed_publication_pending_shortens_the_recovery_park() {
    for (error, expected_delay) in [
        (
            engine_core::recovery::RecoveryError::PublicationPending,
            NETWORK_ERROR_RETRY_DELAY,
        ),
        (
            engine_core::recovery::RecoveryError::RecoveryRequired("Redis checkpoint mismatch"),
            RECOVERY_PARK_DELAY,
        ),
        (
            engine_core::recovery::RecoveryError::Storage,
            RECOVERY_PARK_DELAY,
        ),
    ] {
        let nack =
            SolanaExecutorJobHandler::recovery_nack(crate::recovery::from_journal_error(error));
        assert!(matches!(
            nack,
            JobError::Nack { delay: Some(delay), position: RequeuePosition::Last, .. }
                if delay == expected_delay
        ));
    }
    // An arbitrary message containing the transient state's words is not authority.
    assert!(matches!(
        SolanaExecutorJobHandler::recovery_nack(EngineError::InternalError {
            message: "Recovery publication pending".into(),
        }),
        JobError::Nack {
            delay: Some(RECOVERY_PARK_DELAY),
            ..
        }
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires disposable Redis in TEST_REDIS_URL; journal isolated in subprocess"]
async fn lost_terminal_publication_reply_retries_original_signature_without_signing() {
    const CHILD: &str = "ENGINE_TEST_SOLANA_PENDING_TERMINAL_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "solana_executor::worker::recovery_tests::lost_terminal_publication_reply_retries_original_signature_without_signing", "--ignored", "--nocapture"])
            .env(CHILD, "1").output().unwrap();
        assert!(
            output.status.success(),
            "{} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    use engine_core::recovery::{self, RecoveryError, RecoveryJournal};
    use std::sync::atomic::Ordering;
    let f = Fixture::new().await;
    let directory =
        std::env::temp_dir().join(format!("solana-pending-terminal-{}", uuid::Uuid::new_v4()));
    let path = directory.join("ledger.sqlite");
    let namespace = format!("{}_journal", f.namespace.replace(':', "_"));
    let url = std::env::var("TEST_REDIS_URL").unwrap();
    RecoveryJournal::initialize(&path, &url, Some(namespace.clone()))
        .await
        .unwrap();
    let proxy = redis_reply_loss::ReplyLossProxy::start(&url).await;
    let journal = RecoveryJournal::open(&path, &proxy.url, Some(namespace.clone()))
        .await
        .unwrap();
    let payload = serde_json::to_value(&f.data).unwrap();
    journal
        .reserve_admission(
            "solana",
            "intent",
            &recovery::admission_fingerprint("solana", &payload).unwrap(),
            payload,
        )
        .await
        .unwrap();
    recovery::install(journal.clone()).unwrap();
    f.handler
        .authorize_attempt(&f.data, &f.attempt)
        .await
        .unwrap_or_else(|_| panic!("original signed identity must be reserved"));
    let lock = f.seed().await;
    let (rpc, seen, server) = rpc(vec![
        status(finalized()),
        details(&f.attempt),
        status(finalized()),
        details(&f.attempt),
    ])
    .await;

    // Redis executes the terminal marker CAS but its successful reply disappears.
    // The exact worker path must requeue, keep Redis state, and not claim success.
    proxy.armed.store(true, Ordering::SeqCst);
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        f.handler.execute_transaction(&rpc, &f.data, &lock, 1),
    )
    .await
    .unwrap();
    assert!(matches!(
        result,
        Err(JobError::Nack {
            error: SolanaExecutorError::RpcError {
                inner_error: EngineError::RecoveryPending { .. },
            },
            delay: Some(NETWORK_ERROR_RETRY_DELAY),
            position: RequeuePosition::Last,
        })
    ));
    assert!(proxy.dropped.load(Ordering::SeqCst));
    let pending = RecoveryJournal::status(&path).unwrap();
    assert!(pending.projection_pending && !pending.halted);
    assert_eq!((pending.attempts, pending.terminal), (1, 1));
    assert_eq!(
        f.stored(&lock).await.signed_transaction,
        f.attempt.signed_transaction
    );

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match journal.ensure_healthy().await {
                Ok(()) => break,
                Err(RecoveryError::PublicationPending) => {
                    tokio::time::sleep(Duration::from_millis(10)).await
                }
                Err(error) => panic!("unexpected permanent halt: {error}"),
            }
        }
    })
    .await
    .unwrap();
    let result = f.handler.execute_transaction(&rpc, &f.data, &lock, 2).await;
    assert!(matches!(result, Ok(ref value) if value.signature == f.attempt.signature.to_string()));
    finish(server).await;
    assert!(!RecoveryJournal::status(&path).unwrap().projection_pending);
    assert_eq!(RecoveryJournal::status(&path).unwrap().attempts, 1);
    assert_eq!(
        f.stored(&lock).await.signed_transaction,
        f.attempt.signed_transaction
    );
    {
        let requests = seen.lock().unwrap();
        assert_eq!(requests.len(), 4);
        for request in requests.iter() {
            match request["method"].as_str().unwrap() {
                "getSignatureStatuses" => assert_eq!(
                    request["params"][0],
                    json!([f.attempt.signature.to_string()])
                ),
                "getTransaction" => {
                    assert_eq!(request["params"][0], f.attempt.signature.to_string());
                    assert_eq!(request["params"][1]["commitment"], "finalized");
                }
                method => {
                    panic!("recovery must not sign, fetch a blockhash, or broadcast: {method}")
                }
            }
        }
    }
    lock.release().await.unwrap();

    // A mismatched marker remains a permanent halt even after this legitimate
    // transient repair. The process gate must stop before any RPC or signing.
    let _: () = f
        .redis
        .clone()
        .set(format!("{namespace}:recovery:checkpoint"), "foreign-marker")
        .await
        .unwrap();
    assert!(matches!(
        f.handler.process(&f.job()).await,
        Err(JobError::Nack {
            error: SolanaExecutorError::RpcError {
                inner_error: EngineError::InternalError { .. }
            },
            delay: Some(RECOVERY_PARK_DELAY),
            ..
        })
    ));
    assert!(RecoveryJournal::status(&path).unwrap().halted);
    assert_eq!(RecoveryJournal::status(&path).unwrap().attempts, 1);
    let _: () = f
        .redis
        .clone()
        .del(format!("{namespace}:recovery:checkpoint"))
        .await
        .unwrap();
    f.cleanup().await;
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn restoration_is_insert_only_and_rejects_stale_or_unrelated_owner() {
    let f = Fixture::new().await;
    let lock = f.handler.storage.try_acquire_lock("intent").await.unwrap();
    let other_lock = f.handler.storage.try_acquire_lock("other").await.unwrap();
    let mut retained = f.attempt.clone();
    retained.restored_from_journal = true;
    assert!(
        f.handler
            .storage
            .restore_attempt_if_absent("intent", &retained, &other_lock)
            .await
            .is_err()
    );
    assert!(!f.handler.storage.has_attempt("intent").await.unwrap());
    let (first, second) = tokio::join!(
        f.handler
            .storage
            .restore_attempt_if_absent("intent", &retained, &lock),
        f.handler
            .storage
            .restore_attempt_if_absent("intent", &retained, &lock),
    );
    assert_ne!(
        first.unwrap(),
        second.unwrap(),
        "exactly one SET NX can win"
    );
    assert_eq!(
        f.stored(&lock).await.signed_transaction,
        retained.signed_transaction
    );
    let attempt_key = format!("{}:solana_tx_attempt:intent", f.namespace);
    // A malformed present projection is evidence requiring reconciliation, not
    // an invitation to overwrite. SET NX preserves even an unexpected Redis type.
    let _: () = f.redis.clone().del(&attempt_key).await.unwrap();
    let _: () = f
        .redis
        .clone()
        .lpush(&attempt_key, "unexpected-data")
        .await
        .unwrap();
    assert!(
        !f.handler
            .storage
            .restore_attempt_if_absent("intent", &retained, &lock)
            .await
            .unwrap()
    );
    assert_eq!(
        f.redis
            .clone()
            .lrange::<_, Vec<String>>(&attempt_key, 0, -1)
            .await
            .unwrap(),
        vec!["unexpected-data"]
    );
    let _: () = f.redis.clone().del(&attempt_key).await.unwrap();
    let _: () = f
        .redis
        .clone()
        .del(format!("{}:solana_tx_lock:intent", f.namespace))
        .await
        .unwrap();
    let replacement = f.handler.storage.try_acquire_lock("intent").await.unwrap();
    assert!(
        f.handler
            .storage
            .restore_attempt_if_absent("intent", &retained, &lock)
            .await
            .is_err()
    );
    assert!(!f.handler.storage.has_attempt("intent").await.unwrap());
    lock.release().await.unwrap();
    assert!(replacement.still_held().await.unwrap());
    assert!(
        f.handler
            .storage
            .restore_attempt_if_absent("intent", &retained, &replacement)
            .await
            .unwrap()
    );
    replacement.release().await.unwrap();
    other_lock.release().await.unwrap();
    f.cleanup().await;
}

#[test]
fn retained_wire_validation_rejects_changed_identity_crypto_and_encoding() {
    let key = Keypair::new();
    let hash = Hash::new_unique();
    let message =
        VersionedMessage::V0(v0::Message::try_compile(&key.pubkey(), &[], &[], hash).unwrap());
    let signed = VersionedTransaction {
        signatures: vec![key.sign_message(&message.serialize())],
        message,
    };
    let bytes = encode_transaction_wire(&signed).unwrap();
    let wire = base64::engine::general_purpose::STANDARD.encode(&bytes);
    let attempt = SolanaTransactionAttempt::new(signed.signatures[0], hash, Some(100), 1, wire);
    let data = SolanaExecutorJobData {
        transaction_id: "intent".into(),
        transaction: SolanaTransactionOptions {
            input: SolanaTransactionInput::new_with_instructions(vec![]),
            execution_options: SolanaExecutionOptions {
                signer_address: key.pubkey(),
                chain_id: SolanaChainId::SolanaLocal,
                max_blockhash_retries: 0,
                commitment: ExecutionCommitment::Finalized,
                priority_fee: None,
                compute_unit_limit: None,
            },
        },
        signing_credential: SigningCredential::Environment {
            address: alloy::primitives::Address::ZERO,
        },
        webhook_options: vec![],
    };
    assert!(SolanaExecutorJobHandler::validated_attempt_wire(&data, &attempt).is_ok());
    let mut cases = vec![];
    let mut bad = attempt.clone();
    bad.signed_transaction = None;
    cases.push(bad);
    let mut bad = attempt.clone();
    bad.signed_transaction = Some("!".into());
    cases.push(bad);
    let mut bad = attempt.clone();
    bad.blockhash = Hash::new_unique();
    cases.push(bad);
    let mut bad = attempt.clone();
    bad.signature = solana_signature::Signature::default();
    cases.push(bad);
    let mut bad = attempt.clone();
    let mut invalid_crypto = signed.clone();
    invalid_crypto.signatures[0] = solana_signature::Signature::default();
    bad.signature = invalid_crypto.signatures[0];
    bad.signed_transaction = Some(
        base64::engine::general_purpose::STANDARD
            .encode(encode_transaction_wire(&invalid_crypto).unwrap()),
    );
    cases.push(bad);
    let mut bad = attempt.clone();
    let mut trailing = bytes;
    trailing.push(0);
    bad.signed_transaction = Some(base64::engine::general_purpose::STANDARD.encode(trailing));
    cases.push(bad);
    for bad in cases {
        assert!(matches!(
            assert_nack(SolanaExecutorJobHandler::validated_attempt_wire(
                &data, &bad
            )),
            SolanaExecutorError::RecoveryRequired { .. }
        ));
    }
    let mut other_payer = data.clone();
    other_payer.transaction.execution_options.signer_address = Pubkey::new_unique();
    assert!(matches!(
        assert_nack(SolanaExecutorJobHandler::validated_attempt_wire(
            &other_payer,
            &attempt
        )),
        SolanaExecutorError::RecoveryRequired { .. }
    ));
    let original = serde_json::to_value(&attempt).unwrap();
    assert!(
        original.get("restored_from_journal").is_none(),
        "false flag preserves older journal bytes"
    );
    let mut restored = attempt.clone();
    restored.restored_from_journal = true;
    restored.broadcast_attempts = 7;
    restored.last_broadcast_at = 123;
    restored.reconciliation_checks = 5;
    assert_eq!(
        SolanaExecutorJobHandler::durable_attempt_payload(&data, &restored),
        SolanaExecutorJobHandler::durable_attempt_payload(&data, &attempt)
    );
}

// These records are the queue's real two-part Redis ownership contract. The
// storage Lua, not a mock, decides whether the metadata token and TTL are live.
async fn processing_queue_lease(f: &Fixture, id: &str) -> twmq::job::QueueLease {
    let token = uuid::Uuid::new_v4().to_string();
    let prefix = format!("{}:probe:job:{id}", f.namespace);
    let metadata = format!("{prefix}:meta");
    let lease = format!("{prefix}:lease:{token}");
    let _: () = f
        .redis
        .clone()
        .hset(&metadata, "lease_token", &token)
        .await
        .unwrap();
    let _: () = f.redis.clone().set_ex(&lease, 1, 120).await.unwrap();
    twmq::job::QueueLease::new(metadata, lease, token)
}

#[tokio::test]
#[ignore = "requires disposable TEST_REDIS_URL"]
async fn processing_queue_lease_expiry_fences_old_writes_and_reclaims_before_lock_ttl() {
    let f = Fixture::new().await;
    let storage = &f.handler.storage;
    let (first, second, third) = (
        processing_queue_lease(&f, "first").await,
        processing_queue_lease(&f, "second").await,
        processing_queue_lease(&f, "third").await,
    );
    let old = storage
        .try_acquire_lock_with_lease("intent", &first)
        .await
        .unwrap();
    assert!(matches!(
        storage.try_acquire_lock_with_lease("intent", &second).await,
        Err(LockError::AlreadyLocked)
    ));
    let ttl: i64 = f
        .redis
        .clone()
        .ttl(format!("{}:solana_tx_lock:intent", f.namespace))
        .await
        .unwrap();
    assert!(ttl > 100, "the processing lock has not expired");
    let _: () = f.redis.clone().del(first.lease_key()).await.unwrap();
    assert!(!old.still_held().await.unwrap());
    let error = storage
        .store_attempt_if_not_exists("intent", &f.attempt, &old)
        .await
        .unwrap_err();
    assert_eq!(
        error.kind(),
        redis::ErrorKind::IoError,
        "error={error:?}, display={error}, code={:?}, detail={:?}",
        error.code(),
        error.detail()
    );
    assert!(error.to_string().contains("Lost lock while"), "{error}");
    assert!(matches!(
        storage.try_acquire_lock_with_lease("intent", &first).await,
        Err(LockError::QueueLeaseLost)
    ));
    let next = storage
        .try_acquire_lock_with_lease("intent", &second)
        .await
        .unwrap();
    assert!(
        storage
            .store_attempt_if_not_exists("intent", &f.attempt, &next)
            .await
            .unwrap()
    );
    old.release().await.unwrap();
    assert!(
        next.still_held().await.unwrap(),
        "old release must preserve the replacement"
    );
    // A lingering TTL key is insufficient if the metadata token was replaced.
    let _: () = f
        .redis
        .clone()
        .hset(second.metadata_key(), "lease_token", "superseded")
        .await
        .unwrap();
    assert!(
        f.redis
            .clone()
            .exists::<_, bool>(second.lease_key())
            .await
            .unwrap()
    );
    assert!(!next.still_held().await.unwrap());
    let current = storage
        .try_acquire_lock_with_lease("intent", &third)
        .await
        .unwrap();
    let mut stale_update = f.attempt.clone();
    stale_update.broadcast_attempts = 19;
    let error = storage
        .update_attempt("intent", &stale_update, &next)
        .await
        .unwrap_err();
    assert_eq!(
        error.kind(),
        redis::ErrorKind::IoError,
        "error={error:?}, display={error}, code={:?}, detail={:?}",
        error.code(),
        error.detail()
    );
    assert!(error.to_string().contains("Lost lock while"), "{error}");
    let retained = f.stored(&current).await;
    assert_eq!(retained.signature, f.attempt.signature);
    assert_eq!(retained.broadcast_attempts, 0);
    next.release().await.unwrap();
    assert!(current.still_held().await.unwrap());
    current.release().await.unwrap();
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable TEST_REDIS_URL"]
async fn processing_queue_lease_competitors_cannot_steal_live_or_legacy_locks() {
    let f = Fixture::new().await;
    let storage = &f.handler.storage;
    let (first, second, third) = (
        processing_queue_lease(&f, "first").await,
        processing_queue_lease(&f, "second").await,
        processing_queue_lease(&f, "third").await,
    );
    let old = storage
        .try_acquire_lock_with_lease("intent", &first)
        .await
        .unwrap();
    let _: () = f.redis.clone().del(first.lease_key()).await.unwrap();
    let (a, b) = tokio::join!(
        storage.try_acquire_lock_with_lease("intent", &second),
        storage.try_acquire_lock_with_lease("intent", &third)
    );
    let winner = match (a, b) {
        (Ok(lock), Err(LockError::AlreadyLocked)) | (Err(LockError::AlreadyLocked), Ok(lock)) => {
            lock
        }
        _ => panic!("one live queue owner must win the processing lock CAS"),
    };
    assert!(winner.still_held().await.unwrap());
    old.release().await.unwrap();
    assert!(winner.still_held().await.unwrap());
    let legacy = storage.try_acquire_lock("legacy").await.unwrap();
    assert!(matches!(
        storage.try_acquire_lock_with_lease("legacy", &second).await,
        Err(LockError::AlreadyLocked)
    ));
    assert!(legacy.still_held().await.unwrap());
    let wrong_key = twmq::job::QueueLease::new(
        third.metadata_key().into(),
        second.lease_key().into(),
        third.token().into(),
    );
    assert!(matches!(
        storage
            .try_acquire_lock_with_lease("other", &wrong_key)
            .await,
        Err(LockError::QueueLeaseLost)
    ));
    legacy.release().await.unwrap();
    winner.release().await.unwrap();
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL; journal isolated in subprocess"]
async fn permanent_unsigned_job_result_requires_a_live_owner_and_persists_before_cleanup() {
    const CHILD: &str = "ENGINE_TEST_SOLANA_UNSIGNED_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "solana_executor::worker::recovery_tests::permanent_unsigned_job_result_requires_a_live_owner_and_persists_before_cleanup", "--ignored", "--nocapture"])
            .env(CHILD, "1").output().unwrap();
        assert!(
            output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
            "child failed: {} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    use engine_core::recovery;
    let f = Fixture::new().await;
    let directory = std::env::temp_dir().join(format!("solana-refusal-{}", uuid::Uuid::new_v4()));
    let path = directory.join("ledger.sqlite");
    let namespace = format!("{}_journal", f.namespace.replace(':', "_"));
    let url = std::env::var("TEST_REDIS_URL").unwrap();
    RecoveryJournal::initialize(&path, &url, Some(namespace.clone()))
        .await
        .unwrap();
    let journal = RecoveryJournal::open(&path, &url, Some(namespace.clone()))
        .await
        .unwrap();
    recovery::install(journal.clone()).unwrap();
    let (rpc, seen, server) = rpc((0..3)
        .map(|_| {
            reply(
                "getLatestBlockhash",
                json!({"context":{"slot":12},"value":{
            "blockhash":f.attempt.blockhash.to_string(),"lastValidBlockHeight":321}}),
            )
        })
        .collect())
    .await;
    for (id, expected) in [
        ("durable-nonce", "TRANSACTION_BUILD_FAILED"),
        ("too-large", "TRANSACTION_BUILD_FAILED"),
        ("exhausted", "MAX_RETRIES_EXCEEDED"),
        ("build", "TRANSACTION_BUILD_FAILED"),
        ("sign", "SIGNING_FAILED"),
    ] {
        let mut data = f.data.clone();
        data.transaction_id = id.into();
        if id == "build" {
            data.transaction.input = SolanaTransactionInput::new_with_serialized("!".into());
        } else if matches!(id, "too-large" | "durable-nonce") {
            let bytes = if id == "too-large" {
                vec![9; 17000]
            } else {
                4u32.to_le_bytes().to_vec()
            };
            data.transaction.input =
                SolanaTransactionInput::new_with_instructions(vec![SolanaInstructionData {
                    program_id: Pubkey::default(),
                    accounts: vec![],
                    data: base64::engine::general_purpose::STANDARD.encode(bytes),
                    encoding: InstructionDataEncoding::Base64,
                }]);
        }
        let payload = serde_json::to_value(&data).unwrap();
        let fingerprint = recovery::admission_fingerprint("solana", &payload).unwrap();
        journal
            .reserve_admission("solana", id, &fingerprint, payload.clone())
            .await
            .unwrap();
        let old = f.handler.storage.try_acquire_lock(id).await.unwrap();
        let _: () = f
            .redis
            .clone()
            .del(format!("{}:solana_tx_lock:{id}", f.namespace))
            .await
            .unwrap();
        let lock = f.handler.storage.try_acquire_lock(id).await.unwrap();
        assert!(matches!(
            assert_nack(
                f.handler
                    .preparation_result(
                        &journal,
                        &data,
                        &old,
                        Some(SolanaExecutorError::MaxRetriesExceeded { max_retries: 1 })
                    )
                    .await
            ),
            SolanaExecutorError::LockLost
        ));
        old.release().await.unwrap();
        assert_eq!(
            journal.admission_state("solana", id).await.unwrap(),
            Some(AdmissionState::Admitted)
        );

        let count = if id == "exhausted" {
            MAX_SEND_ATTEMPTS_WITHOUT_TRANSACTION + 1
        } else {
            1
        };
        let Err(JobError::Fail(first)) = f
            .handler
            .execute_transaction(&rpc, &data, &lock, count)
            .await
        else {
            panic!("missing durable rejection for {id}");
        };
        lock.release().await.unwrap();
        let first = serde_json::to_value(first).unwrap();
        assert_eq!(first["errorCode"], expected);
        let proof = journal
            .terminal_evidence("solana", id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(proof["error"], first);
        assert!(recovery::is_preparation_failure("solana", &proof));
        let checkpoint = RecoveryJournal::status(&path).unwrap().checkpoint;
        // Simulate a crash before the fail hook. A restarted worker
        // must project the refusal without looking up the RPC endpoint.
        let mut job = f.job();
        job.job.id = id.into();
        job.job.data = data.clone();
        let Err(JobError::Fail(replayed)) = f.handler.process(&job).await else {
            panic!("retry must recover the original failure for {id}");
        };
        assert_eq!(serde_json::to_value(replayed).unwrap(), first);
        assert_eq!(
            checkpoint,
            RecoveryJournal::status(&path).unwrap().checkpoint
        );
        assert!(!f.handler.storage.has_attempt(id).await.unwrap());
        assert!(journal.rebuild_page(None).await.unwrap().is_empty());
        assert!(f.handler.rpc_cache.is_empty());
    }
    finish(server).await;
    assert_eq!(
        seen.lock().unwrap().len(),
        3,
        "one blockhash read per instruction job, no send or rebuild"
    );
    assert_eq!(RecoveryJournal::status(&path).unwrap().attempts, 0);
    let _: () = f
        .redis
        .clone()
        .del(format!("{namespace}:recovery:checkpoint"))
        .await
        .unwrap();
    f.cleanup().await;
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
#[ignore = "requires disposable TEST_REDIS_URL"]
async fn leased_claim_keeps_exact_attempt_and_rejects_cross_id_and_stale_writes() {
    let f = Fixture::new().await;
    let storage = &f.handler.storage;
    let old_owner = processing_queue_lease(&f, "old").await;
    let new_owner = processing_queue_lease(&f, "new").await;
    let (old, missing) = storage
        .claim_attempt("intent", Some(&old_owner))
        .await
        .unwrap();
    assert!(missing.is_none());
    assert!(
        storage
            .store_attempt_if_not_exists("foreign", &f.attempt, &old)
            .await
            .is_err()
    );
    assert!(!storage.has_attempt("foreign").await.unwrap());
    assert!(
        storage
            .store_attempt_if_not_exists("intent", &f.attempt, &old)
            .await
            .unwrap()
    );
    let key = storage.attempt_key("intent");
    let mut redis = f.redis.clone();
    let _: () = redis.expire(&key, 600).await.unwrap();
    let before: String = redis.get(&key).await.unwrap();
    assert!(matches!(
        storage.claim_attempt("intent", Some(&new_owner)).await,
        Err(LockError::AlreadyLocked)
    ));
    assert!(redis.ttl::<_, i64>(&key).await.unwrap() > 0);
    let _: () = redis.del(old_owner.lease_key()).await.unwrap();
    let (new, claimed) = storage
        .claim_attempt("intent", Some(&new_owner))
        .await
        .unwrap();
    assert_eq!(serde_json::to_string(&claimed.unwrap()).unwrap(), before);
    assert_eq!(redis.ttl::<_, i64>(&key).await.unwrap(), -1);
    assert!(storage.get_attempt("intent", &old).await.is_err());
    assert!(
        storage
            .update_attempt("intent", &f.attempt, &old)
            .await
            .is_err()
    );
    old.release().await.unwrap();
    let foreign = storage.try_acquire_lock("foreign").await.unwrap();
    assert!(storage.get_attempt("intent", &foreign).await.is_err());
    assert!(
        storage
            .update_attempt("intent", &f.attempt, &foreign)
            .await
            .is_err()
    );
    assert!(
        storage
            .resume_reconciliation("intent", &foreign)
            .await
            .is_err()
    );
    let mut changed = f.attempt.clone();
    changed.signed_transaction = Some("substitution".to_owned());
    assert!(
        storage
            .update_attempt("intent", &changed, &new)
            .await
            .is_err()
    );
    changed = f.attempt.clone();
    changed.restored_from_journal = true;
    assert!(
        storage
            .update_attempt("intent", &changed, &new)
            .await
            .is_err()
    );
    assert_eq!(redis.get::<_, String>(&key).await.unwrap(), before);
    let mut debited = f.attempt.clone();
    debited.broadcast_attempts = 1;
    debited.last_broadcast_at = 2_000;
    storage
        .update_attempt("intent", &debited, &new)
        .await
        .unwrap();
    assert!(
        storage
            .update_attempt("intent", &f.attempt, &new)
            .await
            .is_err()
    );
    let _: () = redis.del(&key).await.unwrap();
    assert!(
        storage
            .update_attempt("intent", &debited, &new)
            .await
            .is_err()
    );
    assert!(!storage.has_attempt("intent").await.unwrap());
    foreign.release().await.unwrap();
    new.release().await.unwrap();
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable TEST_REDIS_URL"]
async fn lease_claim_does_not_install_a_lock_on_a_wrong_type_attempt_or_mismatched_job() {
    let f = Fixture::new().await;
    let storage = &f.handler.storage;
    let owner = processing_queue_lease(&f, "owner").await;
    let key = storage.attempt_key("intent");
    let mut redis = f.redis.clone();
    let _: () = redis.lpush(&key, "corrupt").await.unwrap();
    assert!(matches!(
        storage.claim_attempt("intent", Some(&owner)).await,
        Err(LockError::RedisError(_))
    ));
    let lock_key = format!("{}:solana_tx_lock:intent", f.namespace);
    assert!(!redis.exists::<_, bool>(&lock_key).await.unwrap());
    let mut job = f.job();
    job.job.id = "foreign".to_owned();
    assert!(matches!(assert_nack(f.handler.process(&job).await),
        SolanaExecutorError::InternalError{message} if message.contains("Queue ID")));
    assert!(!redis.exists::<_, bool>(&lock_key).await.unwrap());
    assert_eq!(f.handler.rpc_cache.len(), 0);
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL; isolated journal and key file"]
async fn unavailable_pinned_payer_parks_and_restores_without_spending_unsigned_identity() {
    use engine_core::recovery;
    const CHILD: &str = "ENGINE_TEST_TEMPORARY_SOLANA_KEY";
    let Some(directory) = std::env::var_os(CHILD) else {
        let dir = std::env::temp_dir().join(format!("solana-key-{}", uuid::Uuid::new_v4()));
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(&dir).unwrap();
        let output=std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact","solana_executor::worker::recovery_tests::unavailable_pinned_payer_parks_and_restores_without_spending_unsigned_identity","--ignored","--nocapture"])
            .env(CHILD,&dir).env("ENGINE_SOLANA_KEYPAIR_FILE",dir.join("payer.json"))
            .output().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
        assert!(
            output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
            "{} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    };
    let dir = std::path::PathBuf::from(directory);
    let path = dir.join("payer.json");
    let payer = Keypair::new();
    let mut f = Fixture::with_key(payer.insecure_clone()).await;
    f.data.signing_credential = SigningCredential::SolanaEnvironment {
        public_key: payer.pubkey(),
    };
    let b64 = base64::engine::general_purpose::STANDARD;
    let mut unsigned = decode_transaction_wire(
        &b64.decode(f.attempt.signed_transaction.as_ref().unwrap())
            .unwrap(),
    )
    .unwrap();
    unsigned.signatures[0] = Default::default();
    f.data.transaction.input = SolanaTransactionInput::new_with_serialized(
        b64.encode(encode_transaction_wire(&unsigned).unwrap()),
    );
    let ledger = dir.join("ledger.sqlite");
    let url = std::env::var("TEST_REDIS_URL").unwrap();
    let namespace = format!("{}_journal", f.namespace.replace(':', "_"));
    RecoveryJournal::initialize(&ledger, &url, Some(namespace.clone()))
        .await
        .unwrap();
    let journal = RecoveryJournal::open(&ledger, &url, Some(namespace.clone()))
        .await
        .unwrap();
    recovery::install(journal.clone()).unwrap();
    let payload = serde_json::to_value(&f.data).unwrap();
    journal
        .reserve_admission(
            "solana",
            "intent",
            &recovery::admission_fingerprint("solana", &payload).unwrap(),
            payload,
        )
        .await
        .unwrap();
    let pools = engine_core::pools::SignerPools::default();
    let lock = f.handler.storage.try_acquire_lock("intent").await.unwrap();
    let valid = || {
        reply(
            "isBlockhashValid",
            json!({"context":{"slot":150},"value":true}),
        )
    };
    let (rpc, seen, server) = rpc(vec![
        valid(),
        valid(),
        valid(),
        reply("sendTransaction", json!(f.attempt.signature.to_string())),
    ])
    .await;
    let checkpoint = RecoveryJournal::status(&ledger).unwrap().checkpoint;
    for count in [1, MAX_SEND_ATTEMPTS_WITHOUT_TRANSACTION + 1] {
        assert!(
            journal
                .check_execution_config(&pools, Default::default())
                .await
                .is_err()
        );
        assert!(matches!(
            f.handler
                .execute_transaction(&rpc, &f.data, &lock, count)
                .await,
            Err(JobError::Nack {
                error: SolanaExecutorError::SigningFailed { .. },
                delay: Some(RECOVERY_PARK_DELAY),
                ..
            })
        ));
        assert_eq!(
            journal.admission_state("solana", "intent").await.unwrap(),
            Some(AdmissionState::Admitted)
        );
        assert_eq!(
            RecoveryJournal::status(&ledger).unwrap().checkpoint,
            checkpoint
        );
        assert!(!f.handler.storage.has_attempt("intent").await.unwrap());
        std::fs::write(
            &path,
            serde_json::to_vec(&Keypair::new().to_bytes().to_vec()).unwrap(),
        )
        .unwrap();
    }
    std::fs::write(
        &path,
        serde_json::to_vec(&payer.to_bytes().to_vec()).unwrap(),
    )
    .unwrap();
    journal
        .check_execution_config(&pools, Default::default())
        .await
        .unwrap();
    let sent = f
        .handler
        .execute_transaction(
            &rpc,
            &f.data,
            &lock,
            MAX_SEND_ATTEMPTS_WITHOUT_TRANSACTION + 2,
        )
        .await;
    assert!(matches!(assert_nack(sent),
        SolanaExecutorError::TransactionSent { signature, .. } if signature == f.attempt.signature.to_string()
    ));
    assert_eq!(RecoveryJournal::status(&ledger).unwrap().attempts, 1);
    assert_eq!(
        f.stored(&lock).await.signed_transaction,
        f.attempt.signed_transaction
    );
    finish(server).await;
    assert_eq!(seen.lock().unwrap().len(), 4);
    lock.release().await.unwrap();
    let _: () = f
        .redis
        .clone()
        .del(format!("{namespace}:recovery:checkpoint"))
        .await
        .unwrap();
    f.cleanup().await;
}
