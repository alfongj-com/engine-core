//! Deterministic overlap/failure cuts backed by a real FULL journal, Redis, and
//! a loopback HTTP receiver. The gates hold actual I/O; no timing speed claim.
use super::*;
use crate::{
    eoa::{
        EoaTransactionRequest,
        store::{BorrowedTransactionData, SubmissionResultType},
    },
    metrics::EoaMetrics,
    webhook::{WebhookDestinationPolicy, WebhookJobHandler, WebhookRetryConfig},
};
use alloy::{
    consensus::{SignableTransaction, Transaction, TxEnvelope, TxLegacy, TypedTransaction},
    eips::eip2718::{Decodable2718, Encodable2718},
    primitives::{Address, Bytes, TxKind, U256},
    providers::ProviderBuilder,
    signers::{SignerSync, local::PrivateKeySigner},
};
use engine_core::{
    chain::{RpcCredentials, ThirdwebChain, ThirdwebChainConfig},
    credentials::SigningCredential,
    execution_options::WebhookOptions,
    recovery::{self, RecoveryJournal},
    signer::EoaSigner,
    transaction::{TransactionLegacyData, TransactionTypeData},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::{Semaphore, mpsc},
};
use twmq::redis::AsyncCommands;

const KEY: &str = "1111111111111111111111111111111111111111111111111111111111111111";
const LIMIT: Duration = Duration::from_secs(15);

#[path = "dispatch_observations.rs"]
mod dispatch_observations;

#[path = "send_preparation_failure_tests.rs"]
mod preparation_failure_tests;

#[path = "send_failure_progress_tests.rs"]
mod failure_progress_tests;

#[path = "send_kms_service_tests.rs"]
mod kms_service_tests;

fn child(test: &str) -> bool {
    const FLAG: &str = "ENGINE_EOA_DISPATCH_TEST_CHILD";
    if std::env::var(FLAG).as_deref() == Ok(test) {
        return true;
    }
    let exact = format!("eoa::worker::send::dispatch_tests::{test}");
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &exact, "--ignored", "--nocapture"])
        .env(FLAG, test)
        .env("ENGINE_PRIVATE_KEY", KEY)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    false
}

async fn read_request(stream: &mut tokio::net::TcpStream) -> Value {
    let mut bytes = Vec::new();
    let (start, length) = loop {
        let mut part = [0; 4096];
        let n = stream.read(&mut part).await.unwrap();
        assert!(n > 0);
        bytes.extend_from_slice(&part[..n]);
        if let Some(end) = bytes.windows(4).position(|x| x == b"\r\n\r\n") {
            let length = String::from_utf8_lossy(&bytes[..end])
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().unwrap())
                })
                .unwrap();
            break (end + 4, length);
        }
    };
    while bytes.len() < start + length {
        let mut part = [0; 4096];
        let n = stream.read(&mut part).await.unwrap();
        assert!(n > 0);
        bytes.extend_from_slice(&part[..n]);
    }
    serde_json::from_slice(&bytes[start..start + length]).unwrap()
}

fn receipt(hash: &str) -> Value {
    json!({"transactionHash":hash,"transactionIndex":"0x0","blockNumber":"0xa",
        "blockHash":alloy::primitives::B256::repeat_byte(9),"from":Address::ZERO,"to":Address::ZERO,
        "cumulativeGasUsed":"0x5208","gasUsed":"0x5208","effectiveGasPrice":"0x1",
        "contractAddress":null,"logs":[],"logsBloom":format!("0x{}","00".repeat(256)),"status":"0x1","type":"0x0"})
}

#[derive(Default)]
struct Observed {
    wires: Vec<(usize, String)>,
    response_order: Vec<usize>,
    active: usize,
    peak: usize,
    reject: BTreeSet<usize>,
    acknowledgements: BTreeMap<usize, String>,
    receipt_pause: Option<(Arc<Semaphore>, Arc<Semaphore>)>,
    pause_estimates: Option<(Arc<Semaphore>, Arc<Semaphore>)>,
    estimated_gas: Option<u64>,
    preparation_methods: Vec<String>,
    rpc_methods: Vec<String>,
    receipts: std::collections::BTreeMap<String, Value>,
    latest_nonce: u64,
    preparation_http: BTreeMap<usize, u16>,
    estimate_calls: BTreeMap<usize, usize>,
}

struct Fixture {
    worker: EoaExecutorWorker<ThirdwebChain>,
    journal: Arc<RecoveryJournal>,
    directory: PathBuf,
    namespace: String,
    prepared: Vec<BorrowedTransaction>,
    replies: Vec<Arc<Semaphore>>,
    accepted: Option<mpsc::UnboundedReceiver<usize>>,
    response_done: Vec<Arc<Semaphore>>,
    state: Arc<Mutex<Observed>>,
    server: tokio::task::JoinHandle<()>,
}

impl Fixture {
    async fn new(count: usize, concurrency: usize) -> Self {
        Self::with_gas(count, concurrency, true).await
    }

    async fn with_gas(count: usize, concurrency: usize, supplied_gas: bool) -> Self {
        let url =
            std::env::var("TEST_REDIS_URL").expect("set TEST_REDIS_URL to a disposable Redis");
        let client = twmq::redis::Client::open(url.clone()).unwrap();
        let redis = client.get_connection_manager().await.unwrap();
        let namespace = format!("dispatch_{}", uuid::Uuid::new_v4().simple());
        let directory = std::env::temp_dir().join(&namespace);
        let ledger = directory.join("journal.sqlite");
        RecoveryJournal::initialize(&ledger, &url, Some(namespace.clone()))
            .await
            .unwrap();
        let journal = RecoveryJournal::open(&ledger, &url, Some(namespace.clone()))
            .await
            .unwrap();
        recovery::install(journal.clone()).unwrap();
        let signer: PrivateKeySigner = KEY.parse().unwrap();
        let sender = signer.address();
        let store =
            EoaExecutorStore::new(redis.clone(), Some(namespace.clone()), sender, 31337, 3600)
                .acquire_eoa_lock_aggressively("owner", EoaMetrics::new(10, 60, 60), &client)
                .await
                .unwrap();
        let webhooks = Arc::new(
            twmq::Queue::builder()
                .redis_connection_manager(redis.clone(), client.clone())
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
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let provider = ProviderBuilder::new()
            .disable_recommended_fillers()
            .connect_http(
                format!("http://{}", listener.local_addr().unwrap())
                    .parse()
                    .unwrap(),
            );
        let mut chain = ThirdwebChainConfig {
            secret_key: "unused",
            client_id: "unused",
            chain_id: 31337,
            rpc_base_url: "invalid",
            bundler_base_url: "invalid",
            paymaster_base_url: "invalid",
        }
        .to_chain()
        .unwrap();
        chain.provider = provider;
        let worker = EoaExecutorWorker {
            store,
            chain,
            eoa: sender,
            chain_id: 31337,
            noop_signing_credential: SigningCredential::Environment { address: sender },
            max_inflight: count as u64,
            broadcast_concurrency: concurrency,
            preparation_concurrency: 32,
            max_recycled_nonces: count as u64,
            webhook_queue: webhooks,
            signer: Arc::new(EoaSigner::new(
                thirdweb_core::iaw::IAWClient::new("http://127.0.0.1:1").unwrap(),
            )),
            kms_client_cache: moka::future::Cache::new(1),
        };
        let mut conn = redis.clone();
        let _: () = conn
            .set(worker.store.optimistic_transaction_count_key_name(), 0)
            .await
            .unwrap();
        let _: () = conn
            .set(worker.store.last_transaction_count_key_name(), 0)
            .await
            .unwrap();
        let mut prepared = Vec::new();
        for index in 0..count {
            let request = EoaTransactionRequest {
                transaction_id: format!("intent-{index:02}"),
                chain_id: 31337,
                from: sender,
                to: Some(Address::repeat_byte(7)),
                value: U256::from(index + 1),
                data: Bytes::new(),
                gas_limit: supplied_gas.then_some(21000),
                webhook_options: vec![WebhookOptions {
                    url: "https://example.com/dispatch".into(),
                    secret: None,
                    user_metadata: None,
                }],
                signing_credential: SigningCredential::Environment { address: sender },
                rpc_credentials: RpcCredentials::Configured,
                transaction_type_data: Some(TransactionTypeData::Legacy(TransactionLegacyData {
                    gas_price: Some(1),
                })),
            };
            let payload = serde_json::to_value(&request).unwrap();
            journal
                .reserve_admission(
                    "eoa",
                    &request.transaction_id,
                    &recovery::admission_fingerprint("eoa", &payload).unwrap(),
                    payload,
                )
                .await
                .unwrap();
            worker.store.add_transaction(request.clone()).await.unwrap();
            let transaction: TypedTransaction = TxLegacy {
                chain_id: Some(31337),
                nonce: index as u64,
                gas_price: 1,
                gas_limit: 21000,
                to: TxKind::Call(Address::repeat_byte(7)),
                value: request.value,
                input: Bytes::new(),
            }
            .into();
            let signature = signer
                .sign_hash_sync(&transaction.signature_hash())
                .unwrap();
            let signed_transaction = transaction.into_signed(signature);
            prepared.push(BorrowedTransaction {
                data: BorrowedTransactionData {
                    transaction_id: request.transaction_id.clone(),
                    hash: signed_transaction.hash().to_string(),
                    signed_transaction,
                    queued_at: EoaExecutorStore::now(),
                    borrowed_at: EoaExecutorStore::now(),
                },
                user_request: request,
            });
        }
        let state = Arc::new(Mutex::new(Observed::default()));
        let replies: Vec<_> = (0..count).map(|_| Arc::new(Semaphore::new(0))).collect();
        let (accepted_tx, accepted) = mpsc::unbounded_channel();
        let response_done: Vec<_> = (0..count).map(|_| Arc::new(Semaphore::new(0))).collect();
        let server_done = response_done.clone();
        let server_state = state.clone();
        let server_replies = replies.clone();
        let server_journal = journal.clone();
        let borrowed_key = worker.store.borrowed_transactions_hashmap_name();
        let server = tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let state = server_state.clone();
                let replies = server_replies.clone();
                let done = server_done.clone();
                let journal = server_journal.clone();
                let mut redis = redis.clone();
                let borrowed_key = borrowed_key.clone();
                let accepted = accepted_tx.clone();
                tokio::spawn(async move {
                    let request = read_request(&mut socket).await;
                    state
                        .lock()
                        .unwrap()
                        .rpc_methods
                        .push(request["method"].as_str().unwrap().to_owned());
                    let mut response = json!({"jsonrpc":"2.0", "id": request["id"]});
                    let mut sent_nonce = None;
                    let mut http_status = 200;
                    match request["method"].as_str().unwrap() {
                        "eth_sendRawTransaction" => {
                            let wire = request["params"][0].as_str().unwrap();
                            let bytes = hex::decode(wire.strip_prefix("0x").unwrap()).unwrap();
                            let envelope = TxEnvelope::decode_2718(&mut bytes.as_slice()).unwrap();
                            let nonce = envelope.nonce() as usize;
                            let id = format!("intent-{nonce:02}");
                            let replay = format!("evm:31337:{sender:#x}:{nonce}");
                            // Independent receiver checks actual authority/projection before
                            // acknowledging a real wire. Missing/mismatched evidence fails.
                            let attempt = journal
                                .latest_eoa_attempt(&id, &replay)
                                .await
                                .unwrap()
                                .unwrap();
                            assert_eq!(attempt["signedTransaction"].as_str(), Some(wire));
                            assert_eq!(
                                attempt["transactionHash"],
                                json!(alloy::primitives::keccak256(&bytes))
                            );
                            let borrowed: String = redis.hget(&borrowed_key, &id).await.unwrap();
                            let borrowed: BorrowedTransactionData =
                                serde_json::from_str(&borrowed).unwrap();
                            assert_eq!(
                                *borrowed.signed_transaction.hash(),
                                alloy::primitives::keccak256(&bytes)
                            );
                            {
                                let mut seen = state.lock().unwrap();
                                seen.wires.push((nonce, wire.to_owned()));
                                seen.active += 1;
                                seen.peak = seen.peak.max(seen.active);
                            }
                            accepted.send(nonce).unwrap();
                            replies[nonce].acquire().await.unwrap().forget();
                            let reject = state.lock().unwrap().reject.contains(&nonce);
                            if reject {
                                response["error"] =
                                    json!({"code": -32000, "message": "fixture outcome uncertain"});
                            } else {
                                let reply =
                                    state.lock().unwrap().acknowledgements.get(&nonce).cloned();
                                response["result"] = reply
                                    .map(Value::String)
                                    .unwrap_or_else(|| json!(alloy::primitives::keccak256(&bytes)));
                            }
                            sent_nonce = Some(nonce);
                        }
                        "eth_getTransactionReceipt" => {
                            let pause = state.lock().unwrap().receipt_pause.clone();
                            if let Some((entered, reply)) = pause {
                                entered.add_permits(1);
                                reply.acquire().await.unwrap().forget();
                            }
                            response["result"] = state
                                .lock()
                                .unwrap()
                                .receipts
                                .get(request["params"][0].as_str().unwrap())
                                .cloned()
                                .unwrap_or(Value::Null);
                        }
                        "eth_getTransactionCount" => {
                            response["result"] =
                                json!(format!("0x{:x}", state.lock().unwrap().latest_nonce));
                        }
                        "eth_getBlockByNumber" => {
                            assert!(matches!(
                                request["params"][0].as_str(),
                                Some("0xa" | "finalized" | "latest")
                            ));
                            let mut block: alloy::rpc::types::Block = Default::default();
                            block.header.number = 10;
                            block.header.hash = alloy::primitives::B256::repeat_byte(9);
                            response["result"] = serde_json::to_value(block).unwrap();
                        }
                        "eth_estimateGas" => {
                            let nonce = request["params"][0]["nonce"]
                                .as_str()
                                .map(|n| {
                                    usize::from_str_radix(n.trim_start_matches("0x"), 16).unwrap()
                                })
                                .unwrap_or(usize::MAX);
                            let pause = state.lock().unwrap().pause_estimates.clone();
                            if let Some((started, release)) = pause {
                                started.add_permits(1);
                                release.acquire().await.unwrap().forget();
                            }
                            let mut seen = state.lock().unwrap();
                            *seen.estimate_calls.entry(nonce).or_default() += 1;
                            if let Some(status) = seen.preparation_http.get(&nonce) {
                                http_status = *status;
                                response["error"] =
                                    json!({"code":-32000,"message":"fixture HTTP failure"});
                            } else {
                                let gas = seen.estimated_gas.unwrap_or(21000);
                                response["result"] = json!(format!("0x{gas:x}"));
                            }
                        }
                        "eth_gasPrice" => {
                            state
                                .lock()
                                .unwrap()
                                .preparation_methods
                                .push("eth_gasPrice".into());
                            response["result"] = json!("0x1");
                        }
                        "eth_feeHistory" => {
                            state
                                .lock()
                                .unwrap()
                                .preparation_methods
                                .push("eth_feeHistory".into());
                            response["error"] =
                                json!({"code": -32601, "message": "unsupported fixture method"})
                        }
                        method => panic!("unexpected RPC method {method}"),
                    }
                    let body = response.to_string();
                    let bytes = format!(
                        "HTTP/1.1 {http_status} Fixture\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    // A caller-cancelled response can fail to write; the accepted
                    // wire remains recorded and must be reconciled byte-for-byte.
                    let _ = socket.write_all(bytes.as_bytes()).await;
                    if let Some(nonce) = sent_nonce {
                        let mut seen = state.lock().unwrap();
                        seen.active -= 1;
                        seen.response_order.push(nonce);
                        done[nonce].add_permits(1);
                    }
                });
            }
        });
        Self {
            worker,
            journal,
            directory,
            namespace,
            prepared,
            replies,
            accepted: Some(accepted),
            response_done,
            state,
            server,
        }
    }

    async fn reserve_all(&self) {
        self.worker
            .store
            .atomic_move_pending_to_borrowed_with_incremented_nonces(
                &self
                    .prepared
                    .iter()
                    .map(|item| item.data.clone())
                    .collect::<Vec<_>>(),
            )
            .await
            .unwrap();
    }

    async fn retained(&self, attempts: u64) {
        let mut borrowed = self
            .worker
            .store
            .peek_borrowed_transactions()
            .await
            .unwrap();
        borrowed.sort_by_key(|row| row.signed_transaction.tx().nonce());
        assert_eq!(
            serde_json::to_value(&borrowed).unwrap(),
            serde_json::to_value(
                self.prepared
                    .iter()
                    .map(|item| &item.data)
                    .collect::<Vec<_>>()
            )
            .unwrap()
        );
        assert_eq!(
            RecoveryJournal::status(self.directory.join("journal.sqlite"))
                .unwrap()
                .attempts,
            attempts
        );
        assert_eq!(
            self.worker
                .store
                .get_submitted_transactions_count()
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            self.worker
                .store
                .get_pending_transactions_count()
                .await
                .unwrap(),
            0
        );
        assert!(
            self.worker
                .store
                .clean_and_get_recycled_nonces()
                .await
                .unwrap()
                .is_empty()
        );
        let mut conn = self.worker.store.redis.clone();
        let next: u64 = conn
            .get(self.worker.store.optimistic_transaction_count_key_name())
            .await
            .unwrap();
        assert_eq!(next, self.prepared.len() as u64);
        let count: usize = conn
            .llen(self.worker.webhook_queue.pending_list_name())
            .await
            .unwrap();
        assert_eq!(
            count, 0,
            "authorization failure cannot announce success or failure"
        );
    }

    fn release_all(&self) {
        for reply in &self.replies {
            reply.add_permits(16);
        }
    }

    async fn cleanup(self) {
        self.server.abort();
        let mut conn = self.worker.store.redis.clone();
        let mut keys: Vec<String> = conn.keys(format!("{}:*", self.namespace)).await.unwrap();
        keys.extend(
            conn.keys::<_, Vec<String>>(format!("twmq:{}:*", self.namespace))
                .await
                .unwrap(),
        );
        if !keys.is_empty() {
            let _: () = conn.del(keys).await.unwrap();
        }
        std::fs::remove_dir_all(&self.directory).unwrap();
    }
}

#[tokio::test]
#[ignore = "requires disposable TEST_REDIS_URL; real HTTP statuses and unsigned retry boundaries"]
async fn http_preparation_failures_keep_retryable_intents_unsigned_and_bounded() {
    const CASE: &str = "ENGINE_EOA_HTTP_PREPARATION_CASE";
    let Ok(case) = std::env::var(CASE) else {
        for status in [408, 429, 503, 400, 401, 402, 403, 404] {
            for supplied in [true, false] {
                let output = std::process::Command::new(std::env::current_exe().unwrap())
                    .args(["--exact", "eoa::worker::send::dispatch_tests::http_preparation_failures_keep_retryable_intents_unsigned_and_bounded", "--ignored", "--nocapture"])
                    .env(CASE, format!("{status}:{supplied}"))
                    .env("ENGINE_PRIVATE_KEY", KEY).output().unwrap();
                assert!(
                    output.status.success(),
                    "{status}/{supplied}: {} {}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
            }
        }
        return;
    };
    tokio::time::timeout(LIMIT, async {
        let (status, supplied) = case.split_once(':').unwrap();
        let status: u16 = status.parse().unwrap();
        let retryable = matches!(status, 408 | 429 | 503);
        let fixture = Fixture::with_gas(1, 1, supplied == "true").await;
        fixture
            .state
            .lock()
            .unwrap()
            .preparation_http
            .insert(0, status);
        assert_eq!(fixture.worker.process_new_transactions(1).await.unwrap(), 0);
        let calls = *fixture
            .state
            .lock()
            .unwrap()
            .estimate_calls
            .get(&0)
            .unwrap();
        if retryable {
            assert!(
                (4..=16).contains(&calls),
                "one bounded preparation budget, not ten refill rounds: {calls}"
            );
        } else {
            assert_eq!(
                calls, 1,
                "permanent HTTP failures must not consume a retry budget"
            );
        }
        assert_eq!(
            fixture
                .worker
                .store
                .get_pending_transactions_count()
                .await
                .unwrap(),
            u64::from(retryable)
        );
        assert_eq!(
            fixture
                .worker
                .store
                .get_optimistic_transaction_count()
                .await
                .unwrap(),
            0
        );
        assert!(
            fixture
                .worker
                .store
                .peek_borrowed_transactions()
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            fixture
                .journal
                .admission("eoa", "intent-00")
                .await
                .unwrap()
                .unwrap()
                .replay_key
                .is_none()
        );
        assert_eq!(
            RecoveryJournal::status(fixture.directory.join("journal.sqlite"))
                .unwrap()
                .attempts,
            0
        );
        assert!(fixture.state.lock().unwrap().wires.is_empty());
        let mut conn = fixture.worker.store.redis.clone();
        let status: String = conn
            .hget(
                fixture.worker.store.transaction_data_key_name("intent-00"),
                "status",
            )
            .await
            .unwrap();
        assert_eq!(status, if retryable { "pending" } else { "failed" });
        if retryable {
            let notifications: usize = conn
                .llen(fixture.worker.webhook_queue.pending_list_name())
                .await
                .unwrap();
            assert_eq!(
                notifications, 0,
                "a transient failure must not announce terminal failure"
            );
            fixture.state.lock().unwrap().preparation_http.clear();
            fixture.release_all();
            assert_eq!(fixture.worker.process_new_transactions(1).await.unwrap(), 1);
            assert_eq!(
                fixture
                    .worker
                    .store
                    .get_submitted_transactions_count()
                    .await
                    .unwrap(),
                1
            );
            assert_eq!(
                fixture
                    .state
                    .lock()
                    .unwrap()
                    .wires
                    .iter()
                    .map(|(n, _)| *n)
                    .collect::<Vec<_>>(),
                [0]
            );
            assert_eq!(
                RecoveryJournal::status(fixture.directory.join("journal.sqlite"))
                    .unwrap()
                    .attempts,
                1
            );
        }
        fixture.cleanup().await;
    })
    .await
    .expect("HTTP preparation must remain bounded");
}

#[tokio::test]
#[ignore = "requires disposable TEST_REDIS_URL; partial preparation progress and nonce continuity"]
async fn throttled_suffix_yields_after_valid_prefix_without_skipping_a_nonce() {
    if !child("throttled_suffix_yields_after_valid_prefix_without_skipping_a_nonce") {
        return;
    }
    tokio::time::timeout(LIMIT, async {
        let fixture = Fixture::new(3, 3).await;
        fixture
            .state
            .lock()
            .unwrap()
            .preparation_http
            .insert(1, 429);
        fixture.release_all();
        assert_eq!(fixture.worker.process_new_transactions(3).await.unwrap(), 1);
        assert_eq!(
            fixture
                .state
                .lock()
                .unwrap()
                .wires
                .iter()
                .map(|(n, _)| *n)
                .collect::<Vec<_>>(),
            [0]
        );
        assert_eq!(
            fixture
                .worker
                .store
                .get_pending_transactions_count()
                .await
                .unwrap(),
            2
        );
        assert_eq!(
            fixture
                .worker
                .store
                .get_optimistic_transaction_count()
                .await
                .unwrap(),
            1
        );
        assert!(
            fixture
                .journal
                .admission("eoa", "intent-02")
                .await
                .unwrap()
                .unwrap()
                .replay_key
                .is_none()
        );
        let calls = *fixture
            .state
            .lock()
            .unwrap()
            .estimate_calls
            .get(&1)
            .unwrap();
        assert!((4..=16).contains(&calls));
        fixture.state.lock().unwrap().preparation_http.clear();
        assert_eq!(fixture.worker.process_new_transactions(2).await.unwrap(), 2);
        let nonces: BTreeSet<_> = fixture
            .state
            .lock()
            .unwrap()
            .wires
            .iter()
            .map(|(n, _)| *n)
            .collect();
        assert_eq!(nonces, BTreeSet::from([0, 1, 2]));
        assert_eq!(fixture.state.lock().unwrap().wires.len(), 3);
        assert_eq!(
            fixture
                .worker
                .store
                .get_optimistic_transaction_count()
                .await
                .unwrap(),
            3
        );
        assert_eq!(
            RecoveryJournal::status(fixture.directory.join("journal.sqlite"))
                .unwrap()
                .attempts,
            3
        );
        fixture.cleanup().await;
    })
    .await
    .expect("partial preparation progress must yield");
}

#[tokio::test]
#[ignore = "requires disposable TEST_REDIS_URL; recycled nonce retry and NOOP boundary"]
async fn throttled_recycled_nonce_is_retained_without_retries_or_noop_refill() {
    if !child("throttled_recycled_nonce_is_retained_without_retries_or_noop_refill") {
        return;
    }
    tokio::time::timeout(LIMIT, async {
        let fixture = Fixture::new(1, 1).await;
        let mut conn = fixture.worker.store.redis.clone();
        // A higher submitted nonce keeps zero in the recycled set. Two holes
        // and one pending intent also exercise the otherwise-empty NOOP suffix.
        let higher = crate::eoa::store::SubmittedTransactionDehydrated {
            nonce: 2,
            transaction_hash: format!("0x{}", "ab".repeat(32)),
            transaction_id: "higher-submitted".into(),
            queued_at: 1,
            submitted_at: 1,
        };
        let (member, nonce) = higher.to_redis_string_with_nonce();
        let _: () = twmq::redis::pipe()
            .zadd(
                fixture.worker.store.submitted_transactions_zset_name(),
                member,
                nonce,
            )
            .zadd_multiple(
                fixture.worker.store.recycled_nonces_zset_name(),
                &[(0, 0), (1, 1)],
            )
            .set(
                fixture.worker.store.optimistic_transaction_count_key_name(),
                3,
            )
            .query_async(&mut conn)
            .await
            .unwrap();
        fixture
            .state
            .lock()
            .unwrap()
            .preparation_http
            .insert(0, 429);
        assert_eq!(fixture.worker.process_recycled_nonces().await.unwrap(), 0);
        let calls = fixture.state.lock().unwrap().estimate_calls[&0];
        assert!((4..=16).contains(&calls), "one preparation budget: {calls}");
        assert_eq!(
            fixture
                .worker
                .store
                .get_pending_transactions_count()
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            fixture.worker.store.get_recycled_nonces().await.unwrap(),
            [0, 1]
        );
        assert_eq!(
            fixture
                .worker
                .store
                .get_submitted_transactions_count()
                .await
                .unwrap(),
            1
        );
        assert!(fixture.state.lock().unwrap().wires.is_empty());
        assert!(
            fixture
                .worker
                .store
                .peek_borrowed_transactions()
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            RecoveryJournal::status(fixture.directory.join("journal.sqlite"))
                .unwrap()
                .attempts,
            0
        );
        fixture.cleanup().await;
    })
    .await
    .expect("recycled preparation must yield before NOOP refill");
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL; isolated journal/signing subprocess"]
async fn creation_preserves_envelope_and_legacy_estimation_never_probes_dynamic_fees() {
    if !child("creation_preserves_envelope_and_legacy_estimation_never_probes_dynamic_fees") {
        return;
    }
    let fixture = Fixture::new(1, 1).await;
    let mut request = fixture.prepared[0].user_request.clone();
    request.transaction_id = "creation-envelope".into();
    request.to = None;
    request.data = hex::decode("600160005260206000f3").unwrap().into();
    request.gas_limit = None;
    request.transaction_type_data = Some(TransactionTypeData::Legacy(TransactionLegacyData {
        gas_price: None,
    }));
    let payload = serde_json::to_value(&request).unwrap();
    fixture
        .journal
        .reserve_admission(
            "eoa",
            &request.transaction_id,
            &recovery::admission_fingerprint("eoa", &payload).unwrap(),
            payload,
        )
        .await
        .unwrap();
    let transaction = fixture
        .worker
        .build_typed_transaction(&request, 7)
        .await
        .unwrap();
    assert!(matches!(transaction, TypedTransaction::Legacy(_)));
    assert_eq!(transaction.kind(), TxKind::Create);
    assert_eq!(transaction.nonce(), 7);
    assert_eq!(transaction.chain_id(), Some(31337));
    assert_eq!(transaction.value(), request.value);
    assert_eq!(transaction.input(), &request.data);
    assert_eq!(
        fixture.state.lock().unwrap().preparation_methods,
        ["eth_gasPrice"]
    );
    let signed = fixture
        .worker
        .sign_transaction(transaction, &request.signing_credential)
        .await
        .unwrap();
    let envelope: TxEnvelope = signed.into();
    let wire = envelope.encoded_2718();
    let decoded = TxEnvelope::decode_2718(&mut wire.as_slice()).unwrap();
    assert_eq!(decoded.kind(), TxKind::Create);
    assert_eq!(
        decoded
            .signature()
            .recover_address_from_prehash(&decoded.signature_hash())
            .unwrap(),
        request.from
    );
    assert_eq!(decoded.input(), &request.data);
    assert_eq!(
        RecoveryJournal::status(fixture.directory.join("journal.sqlite"))
            .unwrap()
            .attempts,
        0
    );
    fixture.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL; isolated journal/signing subprocess"]
async fn oversized_rpc_gas_estimate_is_rejected_without_nonce_or_wire_reservation() {
    if !child("oversized_rpc_gas_estimate_is_rejected_without_nonce_or_wire_reservation") {
        return;
    }
    let fixture = Fixture::new(1, 1).await;
    let mut request = fixture.prepared[0].user_request.clone();
    request.transaction_id = "gas-overflow".into();
    request.gas_limit = None;
    let payload = serde_json::to_value(&request).unwrap();
    fixture
        .journal
        .reserve_admission(
            "eoa",
            &request.transaction_id,
            &recovery::admission_fingerprint("eoa", &payload).unwrap(),
            payload,
        )
        .await
        .unwrap();
    fixture.state.lock().unwrap().estimated_gas = Some(u64::MAX);
    let error = fixture
        .worker
        .build_typed_transaction(&request, 0)
        .await
        .unwrap_err();
    assert!(
        matches!(error, EoaExecutorWorkerError::TransactionBuildFailed { .. }),
        "unexpected preparation error: {error}"
    );
    assert!(fixture.state.lock().unwrap().wires.is_empty());
    assert!(
        fixture
            .worker
            .store
            .peek_borrowed_transactions()
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        RecoveryJournal::status(fixture.directory.join("journal.sqlite"))
            .unwrap()
            .attempts,
        0
    );
    fixture.cleanup().await;
}

async fn actual_send(fixture: &Fixture, borrowed: &BorrowedTransaction) -> SubmissionResult {
    let sent = fixture
        .worker
        .broadcast_signed(borrowed.signed_transaction.clone())
        .await;
    SubmissionResult::from_send_result(
        borrowed,
        sent,
        SendContext::InitialBroadcast,
        &fixture.worker.chain,
    )
}

#[tokio::test]
#[ignore = "requires disposable TEST_REDIS_URL; real journal and loopback HTTP"]
async fn authorization_overlaps_http_and_preserves_order_and_uncertain_results() {
    if !child("authorization_overlaps_http_and_preserves_order_and_uncertain_results") {
        return;
    }
    tokio::time::timeout(LIMIT, async {
        let mut fixture = Fixture::new(3, 2).await;
        let mut accepted = fixture.accepted.take().unwrap();
        fixture.reserve_all().await;
        fixture.state.lock().unwrap().reject.insert(1);
        let gate = Semaphore::new(0);
        let calls = Mutex::new(Vec::new());
        let mut run = Box::pin(authorize_then_dispatch(3, 2,
            |index| { let fixture = &fixture; let gate = &gate; let calls = &calls; async move {
                calls.lock().unwrap().push(index);
                if index == 1 { gate.acquire().await.unwrap().forget(); }
                let row = &fixture.prepared[index];
                fixture.worker.authorize_while_owned(crate::recovery::before_eoa(&row.user_request, &row.signed_transaction)).await
            }},
            |index, ()| actual_send(&fixture, &fixture.prepared[index])));
        // The first real HTTP request must begin while authorization two is
        // blocked. The old whole-batch authorization barrier times out here.
        let first = tokio::select! { value = accepted.recv() => value.unwrap(), _ = &mut run => panic!("dispatch completed while authorization was held") };
        assert_eq!(first, 0);
        assert_eq!(RecoveryJournal::status(fixture.directory.join("journal.sqlite")).unwrap().attempts, 1);
        gate.add_permits(1);
        let second = tokio::select! { value = accepted.recv() => value.unwrap(), _ = &mut run => panic!("responses are held") };
        assert_eq!(second, 1);
        // Return nonce one first, including an ambiguous RPC error; nonce zero
        // still blocks ordered delivery. This must not stop authorization three.
        fixture.replies[1].add_permits(1);
        tokio::select! {
            permit = fixture.response_done[1].acquire() => permit.unwrap().forget(),
            _ = &mut run => panic!("nonce zero response is still held"),
        }
        assert_eq!(fixture.state.lock().unwrap().response_order, vec![1]);
        fixture.replies[0].add_permits(1);
        let third = tokio::select! { value = accepted.recv() => value.unwrap(), _ = &mut run => panic!("third response is held") };
        assert_eq!(third, 2);
        fixture.replies[2].add_permits(1);
        let results = run.await.unwrap();
        assert_eq!(*calls.lock().unwrap(), vec![0, 1, 2]);
        assert_eq!(results.iter().map(|r| r.transaction.nonce).collect::<Vec<_>>(), vec![0, 1, 2]);
        assert!(matches!(results[0].result, SubmissionResultType::Success));
        assert!(matches!(results[1].result, SubmissionResultType::Uncertain));
        assert!(matches!(results[2].result, SubmissionResultType::Success));
        assert_eq!(fixture.state.lock().unwrap().peak, 2);
        fixture.worker.store.process_borrowed_transactions(results, fixture.worker.webhook_queue.clone()).await.unwrap();
        let retained = fixture.worker.store.peek_borrowed_transactions().await.unwrap();
        assert_eq!(retained.len(), 1); assert_eq!(retained[0].transaction_id, "intent-01");
        assert_eq!(fixture.worker.store.get_submitted_transactions_count().await.unwrap(), 2);
        fixture.cleanup().await;
    }).await.expect("controlled dispatch gates must finish");
}

#[tokio::test]
#[ignore = "requires disposable TEST_REDIS_URL; real journal and loopback HTTP"]
async fn failed_authorization_drains_prefix_and_retains_whole_batch_for_exact_recovery() {
    if !child("failed_authorization_drains_prefix_and_retains_whole_batch_for_exact_recovery") {
        return;
    }
    tokio::time::timeout(LIMIT, async {
        let mut fixture = Fixture::new(3, 2).await;
        let mut accepted = fixture.accepted.take().unwrap();
        fixture.reserve_all().await;
        let mut tampered = fixture.prepared.clone(); tampered[1].user_request.value += U256::from(1);
        let gate = Semaphore::new(0); let failed = Semaphore::new(0); let calls = Mutex::new(Vec::new());
        let mut run = Box::pin(authorize_then_dispatch(3, 2,
            |index| { let fixture = &fixture; let row = &tampered[index]; let gate = &gate; let failed = &failed; let calls = &calls; async move {
                calls.lock().unwrap().push(index);
                if index == 1 { gate.acquire().await.unwrap().forget(); }
                let result = fixture.worker.authorize_while_owned(crate::recovery::before_eoa(&row.user_request, &row.signed_transaction)).await;
                if result.is_err() { failed.add_permits(1); }
                result
            }}, |index, ()| actual_send(&fixture, &tampered[index])));
        let first = tokio::select! { value = accepted.recv() => value.unwrap(), _ = &mut run => panic!("prefix must reach HTTP before failed suffix authorization") };
        assert_eq!(first, 0); gate.add_permits(1);
        tokio::select! { permit = failed.acquire() => permit.unwrap().forget(), _ = &mut run => panic!("accepted prefix response is still held") }
        assert_eq!(*calls.lock().unwrap(), vec![0, 1]);
        assert_eq!(fixture.state.lock().unwrap().wires.len(), 1);
        // Returning the auth error before this response would cancel, not drain,
        // the already-created send. Retention remains conservative either way.
        fixture.replies[0].add_permits(1);
        assert!(run.await.is_err());
        assert_eq!(*calls.lock().unwrap(), vec![0, 1], "the suffix must never be authorized, including while prefix responses drain");
        fixture.retained(1).await;
        fixture.release_all();
        assert_eq!(fixture.worker.recover_borrowed_state().await.unwrap(), 3);
        assert_eq!(RecoveryJournal::status(fixture.directory.join("journal.sqlite")).unwrap().attempts, 3);
        {
            let seen = fixture.state.lock().unwrap();
            assert_eq!(seen.wires.len(), 4);
            let prefix: Vec<_> = seen.wires.iter().filter(|(nonce, _)| *nonce == 0).map(|(_, wire)| wire).collect();
            assert_eq!(prefix.len(), 2); assert_eq!(prefix[0], prefix[1]);
            assert_eq!(seen.wires.iter().map(|(nonce, _)| *nonce).collect::<BTreeSet<_>>(), [0, 1, 2].into_iter().collect());
        }
        assert_eq!(fixture.worker.store.get_submitted_transactions_count().await.unwrap(), 3);
        assert!(fixture.worker.store.peek_borrowed_transactions().await.unwrap().is_empty());
        fixture.cleanup().await;
    }).await.expect("controlled prefix failure and recovery must finish");
}

#[tokio::test]
#[ignore = "requires disposable TEST_REDIS_URL; real journal and Redis owner fence"]
async fn owner_changes_before_or_during_authorization_stop_dispatch_without_recycling() {
    if !child("owner_changes_before_or_during_authorization_stop_dispatch_without_recycling") {
        return;
    }
    tokio::time::timeout(LIMIT, async {
        let fixture = Fixture::new(2, 2).await;
        fixture.reserve_all().await;
        let mut conn = fixture.worker.store.redis.clone();
        let _: () = conn
            .set(fixture.worker.store.eoa_lock_key_name(), "other")
            .await
            .unwrap();
        assert!(
            fixture
                .worker
                .dispatch_reserved_transactions(&fixture.prepared, SendContext::InitialBroadcast)
                .await
                .is_err()
        );
        let _: () = conn
            .set(fixture.worker.store.eoa_lock_key_name(), "owner")
            .await
            .unwrap();
        fixture.retained(0).await;
        let calls = Mutex::new(Vec::new());
        let result = authorize_then_dispatch(
            2,
            2,
            |index| {
                let fixture = &fixture;
                let calls = &calls;
                async move {
                    calls.lock().unwrap().push(index);
                    fixture
                        .worker
                        .authorize_while_owned(async {
                            let row = &fixture.prepared[index];
                            crate::recovery::before_eoa(&row.user_request, &row.signed_transaction)
                                .await?;
                            // Takeover after an actual durable commit but before this
                            // authorization returns exercises the second ownership fence.
                            let _: () = fixture
                                .worker
                                .store
                                .redis
                                .clone()
                                .set(fixture.worker.store.eoa_lock_key_name(), "other")
                                .await
                                .unwrap();
                            Ok(())
                        })
                        .await
                }
            },
            |index, ()| actual_send(&fixture, &fixture.prepared[index]),
        )
        .await;
        assert!(result.is_err());
        assert_eq!(*calls.lock().unwrap(), vec![0]);
        assert!(fixture.state.lock().unwrap().wires.is_empty());
        // restore only the fixture owner so read/cleanup assertions can run;
        // production does not reacquire or repair ownership inside this helper.
        let _: () = conn
            .set(fixture.worker.store.eoa_lock_key_name(), "owner")
            .await
            .unwrap();
        fixture.retained(1).await;
        assert!(
            fixture
                .journal
                .admission("eoa", "intent-01")
                .await
                .unwrap()
                .unwrap()
                .replay_key
                .is_none()
        );
        fixture.cleanup().await;
    })
    .await
    .expect("owner fences must finish");
}

#[tokio::test]
#[ignore = "requires disposable TEST_REDIS_URL; real new/recycled send paths and loopback HTTP"]
async fn new_and_recycled_paths_preserve_actual_wire_identity_with_bounded_dispatch() {
    if !child("new_and_recycled_paths_preserve_actual_wire_identity_with_bounded_dispatch") {
        return;
    }
    tokio::time::timeout(LIMIT, async {
        let fixture = Fixture::new(5, 2).await;
        fixture.release_all();
        assert_eq!(fixture.worker.process_new_transactions(2).await.unwrap(), 2);
        let mut conn = fixture.worker.store.redis.clone();
        let _: () = conn
            .set(
                fixture.worker.store.optimistic_transaction_count_key_name(),
                4,
            )
            .await
            .unwrap();
        // Model two earlier preparation gaps below a real higher reservation.
        // With only submitted nonces 0/1, cleanup correctly discards 2/3 as
        // future fresh nonces; those are not a recycled-nonce fixture.
        let higher = fixture.prepared[4].clone();
        assert_eq!(
            fixture
                .worker
                .store
                .atomic_move_pending_to_borrowed_with_incremented_nonces(std::slice::from_ref(
                    &higher.data
                ))
                .await
                .unwrap(),
            1
        );
        let higher_results = fixture
            .worker
            .dispatch_reserved_transactions(&[higher], SendContext::InitialBroadcast)
            .await
            .unwrap();
        let higher_report = fixture
            .worker
            .store
            .process_borrowed_transactions(higher_results, fixture.worker.webhook_queue.clone())
            .await
            .unwrap();
        assert_eq!(higher_report.moved_to_submitted, 1);
        assert_eq!(
            RecoveryJournal::status(fixture.directory.join("journal.sqlite"))
                .unwrap()
                .attempts,
            3,
            "the higher nonce must have a real durable wire, not a fabricated Redis score"
        );
        for nonce in [2u64, 3] {
            let _: () = conn
                .zadd(
                    fixture.worker.store.recycled_nonces_zset_name(),
                    nonce,
                    nonce,
                )
                .await
                .unwrap();
        }
        assert_eq!(
            fixture
                .worker
                .store
                .clean_and_get_recycled_nonces()
                .await
                .unwrap(),
            vec![2, 3],
            "both holes must survive cleanup below the submitted nonce 4"
        );
        assert_eq!(fixture.worker.process_recycled_nonces().await.unwrap(), 2);
        assert_eq!(
            RecoveryJournal::status(fixture.directory.join("journal.sqlite"))
                .unwrap()
                .attempts,
            5
        );
        assert_eq!(
            fixture
                .worker
                .store
                .get_submitted_transactions_count()
                .await
                .unwrap(),
            5
        );
        assert_eq!(
            fixture
                .worker
                .store
                .get_pending_transactions_count()
                .await
                .unwrap(),
            0
        );
        assert!(
            fixture
                .worker
                .store
                .peek_borrowed_transactions()
                .await
                .unwrap()
                .is_empty()
        );
        {
            let seen = fixture.state.lock().unwrap();
            assert_eq!(seen.wires.len(), 5);
            assert!(seen.peak <= 2);
            assert_eq!(
                seen.wires
                    .iter()
                    .map(|(nonce, _)| *nonce)
                    .collect::<BTreeSet<_>>(),
                [0, 1, 2, 3, 4].into_iter().collect()
            );
        }
        fixture.cleanup().await;
    })
    .await
    .expect("both actual send paths must finish");
}

#[tokio::test]
#[ignore = "requires disposable TEST_REDIS_URL; accepted-response cancellation and exact recovery"]
async fn cancelled_dispatch_keeps_accepted_wire_and_reserved_suffix_for_recovery() {
    if !child("cancelled_dispatch_keeps_accepted_wire_and_reserved_suffix_for_recovery") {
        return;
    }
    tokio::time::timeout(LIMIT, async {
        let mut fixture = Fixture::new(2, 2).await;
        let mut accepted = fixture.accepted.take().unwrap();
        fixture.reserve_all().await;
        let hold_second = Semaphore::new(0);
        let mut run = Box::pin(authorize_then_dispatch(
            2,
            2,
            |index| {
                let fixture = &fixture;
                let hold = &hold_second;
                async move {
                    if index == 1 {
                        hold.acquire().await.unwrap().forget();
                    }
                    let row = &fixture.prepared[index];
                    fixture
                        .worker
                        .authorize_while_owned(crate::recovery::before_eoa(
                            &row.user_request,
                            &row.signed_transaction,
                        ))
                        .await
                }
            },
            |index, ()| actual_send(&fixture, &fixture.prepared[index]),
        ));
        let first = tokio::select! {
            value = accepted.recv() => value.unwrap(),
            _ = &mut run => panic!("accepted response is deliberately held"),
        };
        assert_eq!(first, 0);
        // Simulate cancellation after the receiver accepted the first wire. No
        // response or unsent suffix can be classified as a definitive failure.
        drop(run);
        fixture.retained(1).await;
        fixture.release_all();
        assert_eq!(fixture.worker.recover_borrowed_state().await.unwrap(), 2);
        assert_eq!(
            RecoveryJournal::status(fixture.directory.join("journal.sqlite"))
                .unwrap()
                .attempts,
            2
        );
        {
            let seen = fixture.state.lock().unwrap();
            assert_eq!(seen.wires.len(), 3);
            let prefix: Vec<_> = seen
                .wires
                .iter()
                .filter(|(nonce, _)| *nonce == 0)
                .map(|(_, wire)| wire)
                .collect();
            assert_eq!(prefix.len(), 2);
            assert_eq!(prefix[0], prefix[1]);
        }
        assert!(
            fixture
                .worker
                .store
                .peek_borrowed_transactions()
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            fixture
                .worker
                .store
                .get_submitted_transactions_count()
                .await
                .unwrap(),
            2
        );
        fixture.cleanup().await;
    })
    .await
    .expect("accepted cancellation recovery must finish");
}

#[tokio::test]
#[ignore = "requires disposable TEST_REDIS_URL; immediate-ready authorization cut with real journal/HTTP"]
async fn first_auth_error_suppresses_ready_prefix_before_network_start() {
    if !child("first_auth_error_suppresses_ready_prefix_before_network_start") {
        return;
    }
    tokio::time::timeout(LIMIT, async {
        let fixture = Fixture::new(3, 2).await;
        fixture.reserve_all().await;
        fixture.release_all();
        let first = &fixture.prepared[0];
        fixture
            .worker
            .authorize_while_owned(crate::recovery::before_eoa(
                &first.user_request,
                &first.signed_transaction,
            ))
            .await
            .unwrap();
        let mut tampered = fixture.prepared[1].clone();
        tampered.user_request.value += U256::from(1);
        let failure = fixture
            .worker
            .authorize_while_owned(crate::recovery::before_eoa(
                &tampered.user_request,
                &tampered.signed_transaction,
            ))
            .await
            .unwrap_err();
        // These are completed REAL journal/owner outcomes, returned immediately
        // to force Buffered's refill-before-first-poll scheduling cut. No fake
        // successful authorization or synthetic missing durable attempt is used.
        let outcomes = Mutex::new(std::collections::VecDeque::from([Ok(()), Err(failure)]));
        let authorized = Mutex::new(Vec::new());
        let dispatch_started = Mutex::new(Vec::new());
        let result = authorize_then_dispatch(
            3,
            2,
            |index| {
                authorized.lock().unwrap().push(index);
                futures::future::ready(
                    outcomes
                        .lock()
                        .unwrap()
                        .pop_front()
                        .expect("no suffix authorization"),
                )
            },
            |index, ()| {
                dispatch_started.lock().unwrap().push(index);
                actual_send(&fixture, &fixture.prepared[index])
            },
        )
        .await;
        assert!(result.is_err());
        assert_eq!(*authorized.lock().unwrap(), vec![0, 1]);
        assert!(
            dispatch_started.lock().unwrap().is_empty(),
            "known authorization failure must prevent even constructing network work"
        );
        assert!(fixture.state.lock().unwrap().wires.is_empty());
        fixture.retained(1).await;
        assert!(
            fixture
                .journal
                .admission("eoa", "intent-02")
                .await
                .unwrap()
                .unwrap()
                .replay_key
                .is_none()
        );
        fixture.cleanup().await;
    })
    .await
    .expect("immediately-ready failure cut must finish");
}

#[tokio::test]
#[ignore = "requires disposable TEST_REDIS_URL; real Redis takeover while HTTP replies are held"]
async fn new_owner_fences_the_next_group_while_the_current_group_drains() {
    if !child("new_owner_fences_the_next_group_while_the_current_group_drains") {
        return;
    }
    tokio::time::timeout(LIMIT, async {
        let mut fixture = Fixture::new(5, 2).await;
        fixture.reserve_all().await;
        let mut accepted = fixture.accepted.take().unwrap();
        let mut sends = Box::pin(
            fixture
                .worker
                .dispatch_reserved_transactions(&fixture.prepared, SendContext::InitialBroadcast),
        );
        let mut in_flight = Vec::new();
        for _ in 0..2 {
            tokio::select! {
                sent = accepted.recv() => in_flight.push(sent.unwrap()),
                _ = &mut sends => panic!("both responses are held"),
            }
        }
        in_flight.sort();
        assert_eq!(in_flight, [0, 1]);
        assert_eq!(fixture.state.lock().unwrap().peak, 2);
        fixture.retained(2).await;

        let mut redis = fixture.worker.store.redis.clone();
        let key = fixture.worker.store.eoa_lock_key_name();
        let _: () = redis.set(&key, "new-owner").await.unwrap();
        fixture.release_all();
        assert!(sends.await.is_err());
        assert!(accepted.try_recv().is_err());
        assert_eq!(redis.get::<_, String>(&key).await.unwrap(), "new-owner");
        // Only a test fixture can put the original identity back. Delivery
        // failed, so Redis must retain the entire borrowed five-wire batch.
        let _: () = redis.set(&key, "owner").await.unwrap();
        fixture.retained(2).await;
        fixture.cleanup().await;
    })
    .await
    .expect("group must drain after a takeover");
}

#[tokio::test]
#[ignore = "requires disposable TEST_REDIS_URL; swapped RPC replies and exact recovery"]
async fn swapped_send_hashes_cannot_announce_submission_or_change_the_reserved_wires() {
    if !child("swapped_send_hashes_cannot_announce_submission_or_change_the_reserved_wires") {
        return;
    }
    tokio::time::timeout(LIMIT, async {
        let fixture = Fixture::new(2, 2).await;
        fixture.reserve_all().await;
        fixture.release_all();
        // The node acknowledges each call with the *other* valid hash.
        for i in 0..2 {
            let other = fixture.prepared[1 - i]
                .signed_transaction
                .hash()
                .to_string();
            fixture
                .state
                .lock()
                .unwrap()
                .acknowledgements
                .insert(i, other);
        }
        let results = fixture
            .worker
            .dispatch_reserved_transactions(&fixture.prepared, SendContext::InitialBroadcast)
            .await
            .unwrap();
        assert!(
            results
                .iter()
                .all(|r| matches!(r.result, SubmissionResultType::Uncertain)),
            "a different hash is not a submission acknowledgement"
        );
        fixture
            .worker
            .store
            .process_borrowed_transactions(results, fixture.worker.webhook_queue.clone())
            .await
            .unwrap();
        fixture.retained(2).await;
        assert_eq!(fixture.worker.recover_borrowed_state().await.unwrap(), 0);
        fixture.retained(2).await;
        fixture.state.lock().unwrap().acknowledgements.clear();
        assert_eq!(fixture.worker.recover_borrowed_state().await.unwrap(), 2);
        let mut redis = fixture.worker.store.redis.clone();
        let events: usize = redis
            .llen(fixture.worker.webhook_queue.pending_list_name())
            .await
            .unwrap();
        assert_eq!(events, 2);
        let calls = fixture.state.lock().unwrap().wires.clone();
        for i in 0..2 {
            let wires: Vec<_> = calls
                .iter()
                .filter(|(nonce, _)| *nonce == i)
                .map(|(_, w)| w)
                .collect();
            assert_eq!(wires.len(), 3);
            assert!(wires.iter().all(|w| *w == wires[0]));
        }
        assert_eq!(
            RecoveryJournal::status(fixture.directory.join("journal.sqlite"))
                .unwrap()
                .attempts,
            2
        );
        fixture.cleanup().await;
    })
    .await
    .expect("reconciliation should keep both original wires");
}

#[tokio::test]
#[ignore = "requires disposable TEST_REDIS_URL; real receipt read and Redis takeover"]
async fn borrowed_recovery_rechecks_ownership_after_the_receipt_probe() {
    if !child("borrowed_recovery_rechecks_ownership_after_the_receipt_probe") {
        return;
    }
    tokio::time::timeout(LIMIT, async {
        let fixture = Fixture::new(5, 2).await;
        fixture.reserve_all().await;
        fixture.release_all();
        let entered = Arc::new(Semaphore::new(0));
        let reply = Arc::new(Semaphore::new(0));
        fixture.state.lock().unwrap().receipt_pause = Some((entered.clone(), reply.clone()));
        let mut run = Box::pin(fixture.worker.recover_borrowed_state());
        tokio::select! {
            permit=entered.acquire()=>permit.unwrap().forget(),
            _=&mut run=>panic!("receipt response is held")
        }
        let mut redis = fixture.worker.store.redis.clone();
        let key = fixture.worker.store.eoa_lock_key_name();
        let _: () = redis.set(&key, "new-owner").await.unwrap();
        reply.add_permits(5);
        assert!(run.await.is_err());
        assert!(
            fixture.state.lock().unwrap().wires.is_empty(),
            "a worker that lost ownership while reading receipts dispatched a wire"
        );
        assert_eq!(redis.get::<_, String>(&key).await.unwrap(), "new-owner");
        let _: () = redis.set(&key, "owner").await.unwrap();
        fixture.retained(0).await;
        fixture.cleanup().await;
    })
    .await
    .expect("receipt probe must stop before dispatch");
}

#[tokio::test]
#[ignore = "requires disposable TEST_REDIS_URL; count real journal commits for recovered wires"]
async fn borrowed_recovery_keeps_32_wire_grants_at_a_higher_send_limit() {
    if !child("borrowed_recovery_keeps_32_wire_grants_at_a_higher_send_limit") {
        return;
    }
    tokio::time::timeout(LIMIT, async {
        let fixture = Fixture::new(65, 64).await;
        fixture.reserve_all().await;
        fixture.release_all();
        let file = fixture.directory.join("journal.sqlite");
        let before = RecoveryJournal::status(&file).unwrap();
        assert_eq!(before.attempts, 0);
        assert_eq!(fixture.worker.recover_borrowed_state().await.unwrap(), 65);
        let after = RecoveryJournal::status(&file).unwrap();
        assert_eq!(after.attempts, 65);
        assert_eq!(
            after.checkpoint - before.checkpoint,
            3,
            "32 + 32 + 1 signed wires"
        );
        assert_eq!(fixture.state.lock().unwrap().wires.len(), 65);
        assert!(
            fixture
                .worker
                .store
                .peek_borrowed_transactions()
                .await
                .unwrap()
                .is_empty()
        );
        fixture.cleanup().await;
    })
    .await
    .expect("recovery should process the whole range");
}

#[tokio::test]
#[ignore = "requires disposable TEST_REDIS_URL; mixed receipt evidence at recovery"]
async fn only_an_exact_mined_receipt_skips_rebroadcast_and_never_announces_a_send() {
    if !child("only_an_exact_mined_receipt_skips_rebroadcast_and_never_announces_a_send") {
        return;
    }
    tokio::time::timeout(LIMIT, async {
        let fixture = Fixture::new(6, 3).await;
        fixture.reserve_all().await;
        fixture.release_all();
        let hashes: Vec<_> = fixture
            .prepared
            .iter()
            .map(|tx| tx.data.hash.clone())
            .collect();
        {
            let mut observed = fixture.state.lock().unwrap();
            for i in [0, 1, 2, 3, 5] {
                let mut evidence = receipt(&hashes[i]);
                match i {
                    1 => evidence["transactionHash"] = json!(&hashes[0]),
                    2 => evidence["blockHash"] = Value::Null,
                    3 => evidence["blockNumber"] = Value::Null,
                    // A mined revert still skips a send. Finality is handled separately.
                    5 => evidence["status"] = json!("0x0"),
                    _ => {}
                }
                observed.receipts.insert(hashes[i].clone(), evidence);
            }
        }
        assert_eq!(fixture.worker.recover_borrowed_state().await.unwrap(), 6);
        let mut sent: Vec<_> = fixture
            .state
            .lock()
            .unwrap()
            .wires
            .iter()
            .map(|(n, _)| *n)
            .collect();
        sent.sort_unstable();
        assert_eq!(sent, [1, 2, 3, 4]);
        let mut redis = fixture.worker.store.redis.clone();
        let events: usize = redis
            .llen(fixture.worker.webhook_queue.pending_list_name())
            .await
            .unwrap();
        assert_eq!(events, 4);
        assert!(
            fixture
                .worker
                .store
                .peek_borrowed_transactions()
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            fixture
                .worker
                .store
                .get_submitted_transactions_count()
                .await
                .unwrap(),
            6
        );
        let status = RecoveryJournal::status(fixture.directory.join("journal.sqlite")).unwrap();
        assert_eq!((status.attempts, status.terminal), (6, 0));
        fixture.cleanup().await;
    })
    .await
    .expect("mixed receipts should be judged independently");
}

#[tokio::test]
#[ignore = "requires disposable TEST_REDIS_URL; signed replacement with excess price"]
async fn borrowed_recovery_refuses_overpriced_wire_even_with_matching_receipt() {
    if !child("borrowed_recovery_refuses_overpriced_wire_even_with_matching_receipt") {
        return;
    }
    tokio::time::timeout(LIMIT, async {
        let mut fixture = Fixture::new(2, 2).await;
        let signer: PrivateKeySigner = KEY.parse().unwrap();
        let record = &mut fixture.prepared[1].data;
        let mut wire = record.signed_transaction.tx().clone();
        let TypedTransaction::Legacy(legacy) = &mut wire else {
            panic!("expected legacy pricing")
        };
        legacy.gas_price += 1;
        let signature = signer.sign_hash_sync(&wire.signature_hash()).unwrap();
        record.signed_transaction = wire.into_signed(signature);
        record.hash = record.signed_transaction.hash().to_string();
        fixture
            .state
            .lock()
            .unwrap()
            .receipts
            .insert(record.hash.clone(), receipt(&record.hash));
        fixture.reserve_all().await;
        fixture.release_all();
        let result = fixture.worker.recover_borrowed_state().await;
        assert!(
            result.is_err(),
            "an owned signature cannot raise an admitted fee cap"
        );
        fixture.retained(0).await;
        assert!(fixture.state.lock().unwrap().wires.is_empty());
        fixture.cleanup().await;
    })
    .await
    .expect("a conflicting price should stop the whole authorization group");
}

// Each initial grant admits up to 64 already-reserved wires. The HTTP
// fixture checks every wire against both the journal and the Redis loan.
#[tokio::test]
#[ignore = "requires disposable TEST_REDIS_URL, real HTTP and journal"]
async fn fresh_grants_group_64_and_preserve_order_at_128_sends() {
    if !child("fresh_grants_group_64_and_preserve_order_at_128_sends") {
        return;
    }
    tokio::time::timeout(Duration::from_secs(45), async {
        let fixture = Fixture::new(129, 128).await;
        fixture.reserve_all().await;
        let file = fixture.directory.join("journal.sqlite");
        let before = RecoveryJournal::status(&file).unwrap();
        fixture.state.lock().unwrap().reject.extend([63, 64, 128]);
        fixture.release_all();
        let outcomes = fixture
            .worker
            .dispatch_reserved_transactions(&fixture.prepared, SendContext::InitialBroadcast)
            .await
            .unwrap();
        assert_eq!(outcomes.len(), 129);
        for (index, item) in outcomes.iter().enumerate() {
            assert_eq!(item.transaction.nonce, index as u64);
            if matches!(index, 63 | 64 | 128) {
                assert!(matches!(item.result, SubmissionResultType::Uncertain));
            } else {
                assert!(matches!(item.result, SubmissionResultType::Success));
            }
        }
        let after = RecoveryJournal::status(&file).unwrap();
        assert_eq!(after.checkpoint - before.checkpoint, 3, "64 + 64 + 1");
        assert_eq!(fixture.state.lock().unwrap().wires.len(), 129);
        fixture.retained(129).await;
        fixture.cleanup().await;
    })
    .await
    .expect("dispatch stalled at a grant boundary");
}

#[tokio::test]
#[ignore = "requires disposable TEST_REDIS_URL, real HTTP and journal"]
async fn takeover_during_a_full_fresh_grant_fences_the_suffix() {
    if !child("takeover_during_a_full_fresh_grant_fences_the_suffix") {
        return;
    }
    tokio::time::timeout(Duration::from_secs(45), async {
        let mut fixture = Fixture::new(65, 64).await;
        fixture.reserve_all().await;
        let mut accepted = fixture.accepted.take().unwrap();
        let mut run = Box::pin(
            fixture
                .worker
                .dispatch_reserved_transactions(&fixture.prepared, SendContext::InitialBroadcast),
        );
        let mut started = Vec::new();
        for _ in 0..64 {
            tokio::select! {
                n=accepted.recv()=>started.push(n.unwrap()),
                _=&mut run=>panic!("dispatch finished with replies withheld"),
            }
        }
        started.sort_unstable();
        assert_eq!(started, (0..64).collect::<Vec<_>>());
        assert_eq!(fixture.state.lock().unwrap().peak, 64);
        fixture.retained(64).await;
        let mut redis = fixture.worker.store.redis.clone();
        let key = fixture.worker.store.eoa_lock_key_name();
        let _: () = redis.set(&key, "successor").await.unwrap();
        fixture.release_all();
        assert!(run.await.is_err());
        assert!(accepted.try_recv().is_err());
        assert_eq!(redis.get::<_, String>(&key).await.unwrap(), "successor");
        let _: () = redis.set(&key, "owner").await.unwrap();
        fixture.retained(64).await;
        fixture.cleanup().await;
    })
    .await
    .expect("lost-owner dispatch stalled");
}

#[tokio::test]
#[ignore = "requires disposable TEST_REDIS_URL, real HTTP and journal"]
async fn gas_preparation_obeys_its_own_window_and_held_reads_authorize_nothing() {
    if !child("gas_preparation_obeys_its_own_window_and_held_reads_authorize_nothing") {
        return;
    }
    tokio::time::timeout(LIMIT, async {
        let mut fixture = Fixture::new(11, 1).await;
        fixture.worker.preparation_concurrency = 7;
        fixture.release_all();
        let started = Arc::new(Semaphore::new(0));
        let resume = Arc::new(Semaphore::new(0));
        fixture.state.lock().unwrap().pause_estimates = Some((started.clone(), resume.clone()));
        let mut sending = Box::pin(fixture.worker.process_new_transactions(11));
        let file = fixture.directory.join("journal.sqlite");
        tokio::select! {
            grant=started.acquire_many(7)=>grant.unwrap().forget(),
            _=&mut sending=>panic!("finished with gas checks held"),
        }
        assert_eq!(RecoveryJournal::status(&file).unwrap().attempts, 0);
        assert!(fixture.state.lock().unwrap().wires.is_empty());
        tokio::select! {
            _=started.acquire()=>panic!("an eighth preparation started"),
            _=&mut sending=>panic!("dispatched before the first gas lookup completed"),
            _=tokio::time::sleep(Duration::from_millis(80))=>{},
        }
        resume.add_permits(11);
        assert_eq!(sending.await.unwrap(), 11);
        assert_eq!(started.available_permits(), 4);
        assert_eq!(fixture.state.lock().unwrap().peak, 1);
        assert_eq!(RecoveryJournal::status(&file).unwrap().attempts, 11);
        fixture.cleanup().await;
    })
    .await
    .expect("preparation did not resume");
}
