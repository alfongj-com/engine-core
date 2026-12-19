//! Real Redis + HTTP regressions across preparation, reservation and recovery.
use super::*;
use crate::{
    eoa::{EoaTransactionRequest, store::EoaHealth},
    metrics::{EoaMetrics, current_timestamp_ms},
    webhook::{WebhookDestinationPolicy, WebhookJobHandler, WebhookRetryConfig},
};
use alloy::{
    consensus::Transaction,
    primitives::{Address, Bytes, U256},
    providers::ProviderBuilder,
    signers::local::PrivateKeySigner,
};
use engine_core::{
    chain::{ConfiguredChain, RpcCredentials},
    credentials::SigningCredential,
    execution_options::WebhookOptions,
    recovery::{self, RecoveryJournal},
    signer::EoaSigner,
    transaction::{TransactionLegacyData, TransactionTypeData},
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use twmq::redis::AsyncCommands;

#[derive(Default)]
struct RpcState {
    wires: Vec<String>,
    included_hash: Option<String>,
    acknowledge: bool,
    preparation_error: Option<String>,
    estimated_gas: Option<u64>,
}

async fn request(stream: &mut tokio::net::TcpStream) -> Value {
    let mut data = Vec::new();
    let (start, len) = loop {
        let mut buf = [0; 4096];
        let n = stream.read(&mut buf).await.unwrap();
        assert!(n > 0);
        data.extend_from_slice(&buf[..n]);
        if let Some(end) = data.windows(4).position(|w| w == b"\r\n\r\n") {
            let headers = String::from_utf8_lossy(&data[..end]);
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
    while data.len() < start + len {
        let mut buf = [0; 4096];
        let n = stream.read(&mut buf).await.unwrap();
        assert!(n > 0);
        data.extend_from_slice(&buf[..n]);
    }
    serde_json::from_slice(&data[start..start + len]).unwrap()
}

fn receipt(hash: &str) -> Value {
    json!({"transactionHash":hash,"transactionIndex":"0x0","blockNumber":"0xa",
        "blockHash":alloy::primitives::B256::repeat_byte(9),"from":Address::ZERO,"to":Address::ZERO,
        "cumulativeGasUsed":"0x5208","gasUsed":"0x5208","effectiveGasPrice":"0x1",
        "contractAddress":null,"logs":[],"logsBloom":format!("0x{}","00".repeat(256)),"status":"0x1","type":"0x0"})
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL; isolated journal and test signer subprocess"]
async fn rpc_rejection_keeps_original_nonce_wire_and_unknown_webhook_state() {
    const CHILD: &str = "ENGINE_TEST_EOA_UNCERTAIN_CHILD";
    const KEY: &str = "1111111111111111111111111111111111111111111111111111111111111111";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "eoa::worker::send::tests::rpc_rejection_keeps_original_nonce_wire_and_unknown_webhook_state", "--ignored", "--nocapture"])
            .env(CHILD,"1").env("ENGINE_PRIVATE_KEY",KEY).output().unwrap();
        assert!(
            output.status.success(),
            "{} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    let url = std::env::var("TEST_REDIS_URL").unwrap();
    let client = twmq::redis::Client::open(url.clone()).unwrap();
    let redis = client.get_connection_manager().await.unwrap();
    let namespace = format!("uncertain_eoa_{}", uuid::Uuid::new_v4().simple());
    let dir = std::env::temp_dir().join(&namespace);
    let ledger = dir.join("ledger.sqlite");
    RecoveryJournal::initialize(&ledger, &url, Some(namespace.clone()))
        .await
        .unwrap();
    let journal = RecoveryJournal::open(&ledger, &url, Some(namespace.clone()))
        .await
        .unwrap();
    recovery::install(journal.clone()).unwrap();
    let eoa = KEY.parse::<PrivateKeySigner>().unwrap().address();
    let store = EoaExecutorStore::new(redis.clone(), Some(namespace.clone()), eoa, 31337, 3600)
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
    let state = Arc::new(Mutex::new(RpcState::default()));
    let observed = state.clone();
    let server = tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let observed = observed.clone();
            tokio::spawn(async move {
                let req = request(&mut socket).await;
                let response = {
                    let mut state = observed.lock().unwrap();
                    let mut response = json!({"jsonrpc":"2.0","id":req["id"]});
                    match req["method"].as_str().unwrap() {
                        "eth_sendRawTransaction" => {
                            let wire = req["params"][0].as_str().unwrap().to_owned();
                            let hash = alloy::primitives::keccak256(
                                hex::decode(wire.strip_prefix("0x").unwrap()).unwrap(),
                            );
                            state.wires.push(wire);
                            if state.acknowledge {
                                response["result"] = json!(hash);
                            } else {
                                // The fixture has recorded the accepted wire before returning
                                // each apparently deterministic error; client text cannot undo it.
                                let errors = [
                                    "nonce too high",
                                    "insufficient funds",
                                    "invalid signature",
                                    "intrinsic gas too low",
                                    "malformed transaction",
                                    "oversized",
                                    "already known",
                                    "nonce too low",
                                ];
                                response["error"] = json!({"code":-32000,"message":errors[(state.wires.len()-1)%errors.len()]});
                            }
                        }
                        "eth_estimateGas" => {
                            if let Some(error) = &state.preparation_error {
                                response["error"] = json!({"code":-32000,"message":error});
                            } else {
                                response["result"] =
                                    json!(format!("0x{:x}", state.estimated_gas.unwrap_or(21000)));
                            }
                        }
                        "eth_feeHistory" => {
                            response["error"] = json!({"code":-32601,"message":"method not found"});
                        }
                        "eth_gasPrice" => {
                            response["result"] = json!("0x1");
                        }
                        "eth_getTransactionReceipt" => {
                            let hash = req["params"][0].as_str().unwrap();
                            response["result"] = if state.included_hash.as_deref() == Some(hash) {
                                receipt(hash)
                            } else {
                                Value::Null
                            };
                        }
                        method => panic!("unexpected RPC method {method}"),
                    }
                    response.to_string()
                };
                let bytes = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}",
                    response.len()
                );
                socket.write_all(bytes.as_bytes()).await.unwrap();
            });
        }
    });
    let mut chain = ConfiguredChain::local_anvil().unwrap();
    chain.provider = provider;
    let worker = EoaExecutorWorker {
        store,
        chain,
        eoa,
        chain_id: 31337,
        noop_signing_credential: SigningCredential::Environment { address: eoa },
        max_inflight: 2,
        broadcast_concurrency: 32,
        preparation_concurrency: 32,
        max_recycled_nonces: 2,
        webhook_queue: webhooks.clone(),
        signer: Arc::new(EoaSigner::new()),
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
    worker
        .store
        .update_health_data(&EoaHealth {
            balance: U256::from(1000000000),
            balance_threshold: U256::ZERO,
            balance_fetched_at: current_timestamp_ms(),
            last_confirmation_at: current_timestamp_ms(),
            last_nonce_movement_at: current_timestamp_ms(),
            nonce_resets: vec![],
            last_finality_poll_at: 0,
            finality_scan_offset: 0,
            fast_finality_poll: false,
            eip7702_barrier_nonce: None,
        })
        .await
        .unwrap();
    let make_request = |id: &str| EoaTransactionRequest {
        transaction_id: id.into(),
        chain_id: 31337,
        from: eoa,
        to: Some(Address::repeat_byte(7)),
        value: U256::from(1),
        data: Bytes::new(),
        gas_limit: Some(21000),
        webhook_options: vec![WebhookOptions {
            url: "https://example.com/test".into(),
            secret: None,
            user_metadata: None,
        }],
        signing_credential: SigningCredential::Environment { address: eoa },
        rpc_credentials: RpcCredentials::Configured,
        transaction_type_data: Some(TransactionTypeData::Legacy(TransactionLegacyData {
            gas_price: Some(1),
        })),
    };
    // Invalid envelopes fail while still unsigned; they cannot consume nonce 0
    // or block the valid requests below. These errors remain uncertain if they
    // are returned by eth_sendRawTransaction instead, as checked later.
    for (index, reason) in [
        "intrinsic gas too low",
        "exceeds block gas limit",
        "unsupported transaction type",
        "oversized transaction",
        "max initcode size exceeded",
        "estimate exceeds supplied gas",
    ]
    .into_iter()
    .enumerate()
    {
        let id = format!("invalid-{index}");
        let mut tx = make_request(&id);
        tx.webhook_options.clear();
        let payload = serde_json::to_value(&tx).unwrap();
        journal
            .reserve_admission(
                "eoa",
                &id,
                &recovery::admission_fingerprint("eoa", &payload).unwrap(),
                payload,
            )
            .await
            .unwrap();
        worker.store.add_transaction(tx).await.unwrap();
        {
            let mut rpc = state.lock().unwrap();
            rpc.preparation_error = (index != 5).then(|| reason.to_owned());
            rpc.estimated_gas = Some(21001);
        }
        assert_eq!(worker.process_new_transactions(1).await.unwrap(), 0);
        assert_eq!(
            worker.store.get_pending_transactions_count().await.unwrap(),
            0
        );
        assert!(
            worker
                .store
                .peek_borrowed_transactions()
                .await
                .unwrap()
                .is_empty()
        );
        assert!(state.lock().unwrap().wires.is_empty());
        assert_eq!(RecoveryJournal::status(&ledger).unwrap().attempts, 0);
        let status: String = conn
            .hget(worker.store.transaction_data_key_name(&id), "status")
            .await
            .unwrap();
        assert_eq!(status, "failed", "{reason}");
    }
    state.lock().unwrap().estimated_gas = None;
    state.lock().unwrap().preparation_error = None;
    for id in ["first", "second"] {
        let tx = make_request(id);
        let payload = serde_json::to_value(&tx).unwrap();
        journal
            .reserve_admission(
                "eoa",
                id,
                &recovery::admission_fingerprint("eoa", &payload).unwrap(),
                payload,
            )
            .await
            .unwrap();
        worker.store.add_transaction(tx).await.unwrap();
        if id == "first" {
            state.lock().unwrap().preparation_error = Some("temporary provider unavailable".into());
            let pending = worker
                .store
                .peek_pending_transactions(1)
                .await
                .unwrap()
                .remove(0);
            let error = worker
                .build_and_sign_single_transaction(&pending, 0)
                .await
                .unwrap_err();
            assert!(is_retryable_preparation_error(&error));
            assert_eq!(
                worker.store.get_pending_transactions_count().await.unwrap(),
                1
            );
            assert!(state.lock().unwrap().wires.is_empty());
            assert_eq!(RecoveryJournal::status(&ledger).unwrap().attempts, 0);
            state.lock().unwrap().preparation_error = None;
        } else {
            // Caller-supplied gas intentionally allows a valid transaction whose
            // program reverts; it must still retain its nonce after dispatch.
            state.lock().unwrap().preparation_error = Some("execution reverted".into());
        }
        // Use the actual preparation/reservation/dispatch pipeline. Each uncertain
        // reservation debits its budget, so the next intent must get a new nonce.
        assert_eq!(worker.process_new_transactions(1).await.unwrap(), 0);
    }
    state.lock().unwrap().preparation_error = None;
    let mut before = worker.store.peek_borrowed_transactions().await.unwrap();
    before.sort_by_key(|tx| tx.transaction_id.clone());
    assert_eq!(before.len(), 2);
    assert!(
        before
            .iter()
            .all(|tx| tx.signed_transaction.gas_limit() == 21000),
        "preflight must preserve caller gas"
    );
    assert_eq!(
        before
            .iter()
            .map(|tx| tx.signed_transaction.nonce())
            .collect::<std::collections::BTreeSet<_>>(),
        [0, 1].into_iter().collect()
    );
    assert!(
        worker
            .store
            .clean_and_get_recycled_nonces()
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        worker.store.get_pending_transactions_count().await.unwrap(),
        0
    );
    assert_eq!(
        worker
            .store
            .get_submitted_transactions_count()
            .await
            .unwrap(),
        0
    );
    // Repeated provider rejections all retain the same bytes and durable identity.
    for _ in 0..3 {
        assert_eq!(worker.recover_borrowed_state().await.unwrap(), 0);
    }
    assert_eq!(RecoveryJournal::status(&ledger).unwrap().attempts, 2);
    let mut after = worker.store.peek_borrowed_transactions().await.unwrap();
    after.sort_by_key(|tx| tx.transaction_id.clone());
    assert_eq!(
        serde_json::to_value(&before).unwrap(),
        serde_json::to_value(&after).unwrap()
    );
    assert_eq!(
        conn.llen::<_, usize>(webhooks.pending_list_name())
            .await
            .unwrap(),
        0
    );
    for id in ["first", "second"] {
        let binding = journal
            .admission("eoa", id)
            .await
            .unwrap()
            .unwrap()
            .replay_key
            .unwrap();
        assert!(binding.ends_with(if id == "first" { ":0" } else { ":1" }));
        let status: String = conn
            .hget(worker.store.transaction_data_key_name(id), "status")
            .await
            .unwrap();
        assert_eq!(
            status, "pending",
            "unknown dispatch must not announce submission or failure"
        );
    }
    let first = before
        .iter()
        .find(|tx| tx.transaction_id == "first")
        .unwrap();
    {
        let mut state = state.lock().unwrap();
        state.included_hash = Some(first.signed_transaction.hash().to_string());
        state.acknowledge = true;
    }
    // Already included: reconcile without resending/webhook. Still unknown:
    // rebroadcast byte-for-byte, then acknowledge one send webhook.
    assert_eq!(worker.recover_borrowed_state().await.unwrap(), 2);
    assert!(
        worker
            .store
            .peek_borrowed_transactions()
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        worker
            .store
            .get_submitted_transactions_count()
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        conn.llen::<_, usize>(webhooks.pending_list_name())
            .await
            .unwrap(),
        1
    );
    let wires = state.lock().unwrap().wires.clone();
    assert_eq!(wires.len(), 9);
    assert_eq!(
        wires
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        2
    );
    for wire in &wires {
        assert!(wire == &wires[0] || wire == &wires[1]);
    }
    assert!(
        worker
            .store
            .clean_and_get_recycled_nonces()
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(RecoveryJournal::status(&ledger).unwrap().attempts, 2);
    // A rejected NOOP cannot leave its durably bound nonce available to a user
    // intent. It is retained for receipt reconciliation, with no success webhook.
    state.lock().unwrap().acknowledge = false;
    let _: () = conn
        .zadd(worker.store.recycled_nonces_zset_name(), 2, 2)
        .await
        .unwrap();
    assert!(worker.send_noop_transaction(2).await.is_err());
    assert!(
        worker
            .store
            .clean_and_get_recycled_nonces()
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        worker
            .store
            .get_submitted_transactions_count()
            .await
            .unwrap(),
        3
    );
    assert_eq!(RecoveryJournal::status(&ledger).unwrap().attempts, 3);
    assert_eq!(
        conn.llen::<_, usize>(webhooks.pending_list_name())
            .await
            .unwrap(),
        1
    );
    server.abort();
    let mut keys: Vec<String> = conn.keys(format!("{namespace}:*")).await.unwrap();
    keys.extend(
        conn.keys::<_, Vec<String>>(format!("twmq:{namespace}:*"))
            .await
            .unwrap(),
    );
    if !keys.is_empty() {
        let _: () = conn.del(keys).await.unwrap();
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL; isolated journal and test signer subprocess"]
async fn eip7702_pending_head_does_not_deadlock_recycled_nonce_gap_recovery() {
    const CHILD: &str = "ENGINE_TEST_EOA_7702_GAP_CHILD";
    const KEY: &str = "1111111111111111111111111111111111111111111111111111111111111111";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "eoa::worker::send::tests::eip7702_pending_head_does_not_deadlock_recycled_nonce_gap_recovery",
                "--ignored",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .env("ENGINE_PRIVATE_KEY", KEY)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    use crate::eoa::store::SubmittedTransactionDehydrated;
    use alloy::{
        consensus::TxEnvelope,
        eips::{eip2718::Decodable2718, eip7702::Authorization},
        signers::SignerSync,
    };
    use engine_core::transaction::Transaction7702Data;

    #[derive(Default)]
    struct GapRpcState {
        wires: Vec<String>,
        canonical_nonce: u64,
    }

    let url = std::env::var("TEST_REDIS_URL").unwrap();
    let client = twmq::redis::Client::open(url.clone()).unwrap();
    let redis = client.get_connection_manager().await.unwrap();
    let namespace = format!("eip7702_gap_{}", uuid::Uuid::new_v4().simple());
    let dir = std::env::temp_dir().join(&namespace);
    let ledger = dir.join("ledger.sqlite");
    RecoveryJournal::initialize(&ledger, &url, Some(namespace.clone()))
        .await
        .unwrap();
    let journal = RecoveryJournal::open(&ledger, &url, Some(namespace.clone()))
        .await
        .unwrap();
    recovery::install(journal.clone()).unwrap();

    let eoa = KEY.parse::<PrivateKeySigner>().unwrap().address();
    let store = EoaExecutorStore::new(redis.clone(), Some(namespace.clone()), eoa, 31337, 3600)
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
    let state = Arc::new(Mutex::new(GapRpcState {
        wires: Vec::new(),
        canonical_nonce: 12,
    }));
    let observed = state.clone();
    let server = tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let observed = observed.clone();
            tokio::spawn(async move {
                let req = request(&mut socket).await;
                let response = {
                    let mut state = observed.lock().unwrap();
                    let mut response = json!({"jsonrpc":"2.0","id":req["id"]});
                    match req["method"].as_str().unwrap() {
                        "eth_sendRawTransaction" => {
                            let wire = req["params"][0].as_str().unwrap().to_owned();
                            let hash = alloy::primitives::keccak256(
                                hex::decode(wire.strip_prefix("0x").unwrap()).unwrap(),
                            );
                            state.wires.push(wire);
                            response["result"] = json!(hash);
                        }
                        "eth_estimateGas" => {
                            response["result"] = json!("0x186a0");
                        }
                        "eth_feeHistory" => {
                            response["error"] = json!({"code":-32601,"message":"method not found"});
                        }
                        "eth_gasPrice" => {
                            response["result"] = json!("0x1");
                        }
                        "eth_getTransactionCount" => {
                            response["result"] = json!(format!("0x{:x}", state.canonical_nonce));
                        }
                        "eth_getCode" => {
                            response["result"] = json!("0x");
                        }
                        method => panic!("unexpected RPC method {method}"),
                    }
                    response.to_string()
                };
                let bytes = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}",
                    response.len()
                );
                socket.write_all(bytes.as_bytes()).await.unwrap();
            });
        }
    });

    let mut chain = ConfiguredChain::local_anvil().unwrap();
    chain.provider = provider;
    let worker = EoaExecutorWorker {
        store,
        chain,
        eoa,
        chain_id: 31337,
        noop_signing_credential: SigningCredential::Environment { address: eoa },
        max_inflight: 10,
        broadcast_concurrency: 32,
        preparation_concurrency: 32,
        max_recycled_nonces: 4,
        webhook_queue: webhooks.clone(),
        signer: Arc::new(EoaSigner::new()),
        kms_client_cache: moka::future::Cache::new(1),
    };

    // Set up exact bug reproducer: canonical nonce 12, optimistic nonce 14,
    // recycled nonce 12, submitted nonce 13, and pending [type-4 tx, regular tx].
    let mut conn = redis.clone();
    let _: () = conn
        .set(worker.store.last_transaction_count_key_name(), 12)
        .await
        .unwrap();
    let _: () = conn
        .set(worker.store.optimistic_transaction_count_key_name(), 14)
        .await
        .unwrap();
    let _: () = conn
        .zadd(worker.store.recycled_nonces_zset_name(), 12, 12)
        .await
        .unwrap();
    let submitted_13 = SubmittedTransactionDehydrated {
        transaction_id: "tx-13".into(),
        transaction_hash: format!("{:#x}", alloy::primitives::B256::repeat_byte(0x13)),
        nonce: 13,
        submitted_at: current_timestamp_ms(),
        queued_at: current_timestamp_ms(),
    };
    let _: () = conn
        .zadd(
            worker.store.submitted_transactions_zset_name(),
            submitted_13.to_redis_string_with_nonce().0,
            13,
        )
        .await
        .unwrap();
    assert_eq!(
        worker
            .store
            .get_submitted_transactions_for_nonce(13)
            .await
            .unwrap()
            .len(),
        1,
        "submitted nonce 13 fixture must decode cleanly before Cycle 1"
    );
    worker
        .store
        .update_health_data(&EoaHealth {
            balance: U256::from(1_000_000_000),
            balance_threshold: U256::ZERO,
            balance_fetched_at: current_timestamp_ms(),
            last_confirmation_at: current_timestamp_ms(),
            last_nonce_movement_at: current_timestamp_ms(),
            nonce_resets: vec![],
            last_finality_poll_at: 0,
            finality_scan_offset: 0,
            fast_finality_poll: false,
            eip7702_barrier_nonce: None,
        })
        .await
        .unwrap();

    // Create a valid direct EIP-7702 type-4 request with a third-party authority.
    let foreign_authority = PrivateKeySigner::random();
    let auth = Authorization {
        chain_id: U256::from(31337),
        address: Address::repeat_byte(0x42),
        nonce: 0,
    };
    let auth_sig = foreign_authority
        .sign_hash_sync(&auth.signature_hash())
        .unwrap();
    let type4_req = EoaTransactionRequest {
        transaction_id: "type4-head".into(),
        chain_id: 31337,
        from: eoa,
        to: Some(Address::repeat_byte(0x42)),
        value: U256::ZERO,
        data: Bytes::new(),
        gas_limit: Some(100_000),
        webhook_options: vec![],
        signing_credential: SigningCredential::Environment { address: eoa },
        rpc_credentials: RpcCredentials::Configured,
        transaction_type_data: Some(TransactionTypeData::Eip7702(Transaction7702Data {
            authorization_list: Some(vec![auth.into_signed(auth_sig)]),
            max_fee_per_gas: Some(10),
            max_priority_fee_per_gas: Some(1),
        })),
    };
    let regular_req = EoaTransactionRequest {
        transaction_id: "followup-regular".into(),
        chain_id: 31337,
        from: eoa,
        to: Some(Address::repeat_byte(7)),
        value: U256::from(1),
        data: Bytes::new(),
        gas_limit: Some(100_000),
        webhook_options: vec![],
        signing_credential: SigningCredential::Environment { address: eoa },
        rpc_credentials: RpcCredentials::Configured,
        transaction_type_data: Some(TransactionTypeData::Legacy(TransactionLegacyData {
            gas_price: Some(1),
        })),
    };

    for req in [type4_req, regular_req] {
        let payload = serde_json::to_value(&req).unwrap();
        let fp = recovery::admission_fingerprint("eoa", &payload).unwrap();
        journal
            .reserve_admission("eoa", &req.transaction_id, &fp, payload)
            .await
            .unwrap();
        worker.store.add_transaction(req).await.unwrap();
    }

    // Cycle 1: must immediately NOOP-fill recycled nonce 12 (never deadlocking,
    // never putting type-4 into recycled slot 12, never reordering followup ahead
    // of type-4), then send type-4 at nonce 14 and activate the barrier at 14.
    let sent_cycle_1 = worker.send_flow().await.unwrap();
    assert_eq!(
        sent_cycle_1, 2,
        "cycle 1 must fill gap 12 with NOOP and send type-4 at 14"
    );

    let decoded_cycle_1: Vec<TxEnvelope> = state
        .lock()
        .unwrap()
        .wires
        .iter()
        .map(|wire| {
            let raw = hex::decode(wire.strip_prefix("0x").unwrap()).unwrap();
            TxEnvelope::decode_2718(&mut raw.as_slice()).unwrap()
        })
        .collect();
    assert_eq!(decoded_cycle_1.len(), 2);
    assert_eq!(
        decoded_cycle_1[0].nonce(),
        12,
        "first broadcast must fill recycled gap 12"
    );
    assert!(
        !decoded_cycle_1[0].is_eip7702(),
        "recycled gap 12 must be filled by NOOP, not type-4"
    );
    assert_eq!(
        decoded_cycle_1[0].to(),
        Some(eoa),
        "gap 12 must be self-transfer NOOP"
    );
    assert_eq!(decoded_cycle_1[0].value(), U256::ZERO);
    assert_eq!(
        decoded_cycle_1[1].nonce(),
        14,
        "type-4 must use fresh sequential nonce 14"
    );
    assert!(
        decoded_cycle_1[1].is_eip7702(),
        "nonce 14 must be the type-4 transaction"
    );

    assert!(
        worker
            .store
            .clean_and_get_recycled_nonces()
            .await
            .unwrap()
            .is_empty(),
        "recycled gap 12 must be cleared"
    );
    let health = worker.store.get_eoa_health().await.unwrap().unwrap();
    assert_eq!(
        health.eip7702_barrier_nonce,
        Some(14),
        "barrier must remain active at nonce 14"
    );
    let pending = worker.store.peek_pending_transactions(10).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(
        pending[0].transaction_id, "followup-regular",
        "followup transaction must remain blocked behind barrier 14"
    );

    // Cycle 2: even while barrier 14 is active, any recycled gap strictly below 14
    // (e.g. nonce 11) must still be NOOP-filled without dispatching followup at 15.
    let _: () = conn
        .set(worker.store.last_transaction_count_key_name(), 11)
        .await
        .unwrap();
    let _: () = conn
        .zadd(worker.store.recycled_nonces_zset_name(), 11, 11)
        .await
        .unwrap();
    let sent_cycle_2 = worker.send_flow().await.unwrap();
    assert_eq!(
        sent_cycle_2, 1,
        "active barrier must still NOOP-fill lower gap 11"
    );
    {
        let wires = &state.lock().unwrap().wires;
        assert_eq!(wires.len(), 3);
        let raw = hex::decode(wires[2].strip_prefix("0x").unwrap()).unwrap();
        let tx = TxEnvelope::decode_2718(&mut raw.as_slice()).unwrap();
        assert_eq!(tx.nonce(), 11);
        assert!(!tx.is_eip7702());
        assert_eq!(tx.to(), Some(eoa));
    }
    assert_eq!(
        worker
            .store
            .peek_pending_transactions(10)
            .await
            .unwrap()
            .len(),
        1,
        "barrier at 14 must continue blocking followup-regular"
    );

    // An unrelated backlog must not change the cost of checking the barrier.
    let command_count = |info: &str, name: &str| -> u64 {
        let prefix = format!("cmdstat_{name}:calls=");
        info.lines()
            .find_map(|line| {
                let rest = line.strip_prefix(&prefix)?;
                rest.split(',').next()?.parse::<u64>().ok()
            })
            .unwrap_or(0)
    };
    for i in 0..128u64 {
        // Put 128 valid submitted entries at older nonces (scores 0..10, multiple
        // replacements per nonce — all strictly < barrier nonce 14).
        let score = i % 10;
        let older = SubmittedTransactionDehydrated {
            transaction_id: format!("older-tx-{i}"),
            transaction_hash: format!("{:#x}", alloy::primitives::B256::with_last_byte(i as u8)),
            nonce: score,
            submitted_at: current_timestamp_ms(),
            queued_at: current_timestamp_ms(),
        };
        let _: () = conn
            .zadd(
                worker.store.submitted_transactions_zset_name(),
                older.to_redis_string_with_nonce().0,
                score,
            )
            .await
            .unwrap();
    }
    let stats_before: String = twmq::redis::cmd("INFO")
        .arg("commandstats")
        .query_async(&mut conn)
        .await
        .unwrap();
    let sent_blocked = worker.send_flow().await.unwrap();
    assert_eq!(
        sent_blocked, 0,
        "blocked barrier cycle with no gaps sends 0"
    );
    let stats_after: String = twmq::redis::cmd("INFO")
        .arg("commandstats")
        .query_async(&mut conn)
        .await
        .unwrap();
    let hgetall_delta =
        command_count(&stats_after, "hgetall") - command_count(&stats_before, "hgetall");
    let lrange_delta =
        command_count(&stats_after, "lrange") - command_count(&stats_before, "lrange");
    let hget_delta = command_count(&stats_after, "hget") - command_count(&stats_before, "hget");
    assert!(
        hgetall_delta <= 4,
        "barrier check must not HGETALL older submitted rows (got {hgetall_delta})"
    );
    assert!(
        lrange_delta <= 4,
        "barrier check must not LRANGE older attempt lists (got {lrange_delta})"
    );
    assert!(
        hget_delta <= 8,
        "barrier check must not scan user requests (got {hget_delta} HGETs)"
    );

    // Inclusion advances the allocator before finality. A lost request field
    // must not make a still-submitted type-4 transaction look settled.
    worker
        .store
        .update_cached_transaction_count(15)
        .await
        .unwrap();
    state.lock().unwrap().canonical_nonce = 15;
    let type4_key = worker.store.transaction_data_key_name("type4-head");
    let request: String = conn.hget(&type4_key, "user_request").await.unwrap();
    let _: () = conn.hdel(&type4_key, "user_request").await.unwrap();
    assert_eq!(
        worker.send_flow().await.unwrap(),
        0,
        "missing metadata released the barrier"
    );
    assert_eq!(
        worker.get_eoa_health().await.unwrap().eip7702_barrier_nonce,
        Some(14)
    );
    let _: () = conn
        .hset(&type4_key, "user_request", request)
        .await
        .unwrap();

    // After cleanup, a lagging endpoint can disagree with an earlier high
    // water mark. Keep the allocator floor and wait for a fresh latest read.
    let _: () = conn
        .del(worker.store.submitted_transactions_zset_name())
        .await
        .unwrap();
    state.lock().unwrap().canonical_nonce = 14;
    assert_eq!(
        worker.send_flow().await.unwrap(),
        0,
        "stale high water mark released the barrier"
    );
    assert_eq!(
        worker.store.get_cached_transaction_count().await.unwrap(),
        15
    );
    assert_eq!(
        worker.get_eoa_health().await.unwrap().eip7702_barrier_nonce,
        Some(14)
    );
    assert_eq!(state.lock().unwrap().wires.len(), 3);

    // The authority may have consumed another nonce. Respect the new floor
    // before releasing the queued transfer, even when it exceeds the cursor.
    state.lock().unwrap().canonical_nonce = 16;
    let sent_cycle_3 = worker.send_flow().await.unwrap();
    assert_eq!(
        sent_cycle_3, 1,
        "followup transaction must send once barrier 14 settles"
    );
    {
        let wires = &state.lock().unwrap().wires;
        assert_eq!(wires.len(), 4);
        let raw = hex::decode(wires[3].strip_prefix("0x").unwrap()).unwrap();
        let tx = TxEnvelope::decode_2718(&mut raw.as_slice()).unwrap();
        assert_eq!(tx.nonce(), 16);
        assert!(!tx.is_eip7702());
        assert_eq!(tx.to(), Some(Address::repeat_byte(7)));
    }
    let health = worker.store.get_eoa_health().await.unwrap().unwrap();
    assert_eq!(health.eip7702_barrier_nonce, None);
    assert_eq!(
        worker.store.get_cached_transaction_count().await.unwrap(),
        16
    );

    server.abort();
    let mut keys: Vec<String> = conn.keys(format!("{namespace}:*")).await.unwrap();
    keys.extend(
        conn.keys::<_, Vec<String>>(format!("twmq:{namespace}:*"))
            .await
            .unwrap(),
    );
    if !keys.is_empty() {
        let _: () = conn.del(keys).await.unwrap();
    }
    std::fs::remove_dir_all(dir).unwrap();
}
