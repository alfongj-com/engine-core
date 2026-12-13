//! Operator observations use signed journal rows and the production HTTP
//! handlers. Only the validator replies are scripted.
use super::*;
use axum::{Json, Router, routing::post};
use base64::{Engine, engine::general_purpose::STANDARD};
use engine_core::{
    execution_options::solana::{
        CommitmentLevel, SolanaChainId, SolanaExecutionOptions, SolanaTransactionOptions,
    },
    recovery::{self, RecoveryJournal, admission_fingerprint},
};
use engine_executors::solana_executor::{
    SolanaExecutorJobData, SolanaTransactionAttempt, worker::instruction_transaction,
};
use engine_solana_core::transaction::{SolanaTransactionInput, encode_transaction_wire};
use serde_json::Value;
use solana_keypair::Keypair;
use solana_signer::Signer;
use std::{
    collections::VecDeque,
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::Notify;

const TOKEN: &str = "test-local-only-at-least-32-bytes-long";
const CHILD: &str = "ENGINE_RECEIPT_PROBE_TEST";
const HEADER: &str = "x-engine-signing-token";

async fn seed(journal: &Arc<RecoveryJournal>, id: &str) -> SolanaTransactionAttempt {
    let key = Keypair::new();
    let payer = if id == "bad-wire" {
        Keypair::new().pubkey()
    } else {
        key.pubkey()
    };
    let request = SolanaExecutorJobData {
        transaction_id: id.into(),
        transaction: SolanaTransactionOptions {
            input: SolanaTransactionInput::new_with_instructions(vec![]),
            execution_options: SolanaExecutionOptions {
                signer_address: payer,
                chain_id: SolanaChainId::SolanaLocal,
                max_blockhash_retries: 0,
                commitment: CommitmentLevel::Finalized,
                priority_fee: None,
                compute_unit_limit: None,
            },
        },
        signing_credential: SigningCredential::SolanaPool {
            pool: "pay".into(),
            public_key: payer,
        },
        webhook_options: vec![],
    };
    let body = serde_json::to_value(request).unwrap();
    let hash = admission_fingerprint("solana", &body).unwrap();
    journal
        .reserve_admission("solana", id, &hash, body)
        .await
        .unwrap();
    let blockhash = solana_hash::Hash::new_unique();
    let mut tx = instruction_transaction(&[], id, None, None)
        .to_versioned_transaction(key.pubkey(), blockhash)
        .unwrap();
    tx.signatures[0] = key.sign_message(&tx.message.serialize());
    let signature = tx.signatures[0];
    let wire = STANDARD.encode(encode_transaction_wire(&tx).unwrap());
    let attempt = SolanaTransactionAttempt::new(signature, blockhash, Some(100), 1, wire);
    journal
        .before_broadcast(
            "solana",
            id,
            &format!("solana:solana:local:{signature}"),
            json!({"chainId":"solana:local", "signature": signature.to_string(),"attempt":attempt}),
        )
        .await
        .unwrap();
    attempt
}

#[derive(Default)]
struct Rpc {
    replies: Mutex<VecDeque<(&'static str, String, Value)>>,
    unexpected: AtomicBool,
    pause: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    waiting: Notify,
}

impl Rpc {
    fn hold_receipt(&self) -> tokio::sync::oneshot::Sender<()> {
        let (resume, wait) = tokio::sync::oneshot::channel();
        assert!(self.pause.lock().unwrap().replace(wait).is_none());
        resume
    }

    async fn until_receipt(&self) {
        tokio::time::timeout(Duration::from_secs(5), self.waiting.notified())
            .await
            .unwrap();
    }

    fn expect(&self, sig: &str, view: &str) {
        let (err, result) = if view == "reverted" {
            (json!("AccountNotFound"), json!({"Err":"AccountNotFound"}))
        } else {
            (Value::Null, json!({"Ok":null}))
        };
        let mut value = json!({"slot":90,"confirmations":null,"err":err,"status":result,"confirmationStatus":"finalized"});
        if view == "absent" {
            value = Value::Null;
        }
        if view == "confirmed" {
            value["confirmationStatus"] = json!("confirmed");
            value["confirmations"] = json!(3);
        }
        let mut q = self.replies.lock().unwrap();
        q.push_back((
            "getSignatureStatuses",
            sig.to_owned(),
            json!({"context":{"slot":150},"value":[value]}),
        ));
        if !matches!(view, "absent" | "confirmed") {
            let slot = if view == "wrong-slot" { 89 } else { 90 };
            let actual = if view == "wrong-signature" {
                "different"
            } else {
                sig
            };
            let meta = if view == "missing-meta" {
                Value::Null
            } else {
                json!({"err":err,"status":result,"fee":5000,"preBalances":[],"postBalances":[]})
            };
            q.push_back(("getTransaction",sig.to_owned(),json!({
                "slot":slot,"blockTime":123,"transaction":{"signatures":[actual],"message":{
                    "accountKeys":[],"header":{"numRequiredSignatures":1,"numReadonlySignedAccounts":0,
                    "numReadonlyUnsignedAccounts":0},"recentBlockhash":solana_hash::Hash::default().to_string(),"instructions":[]}},
                "meta":meta, "version":0})));
        }
    }

    fn checked(&self) {
        assert!(
            !self.unexpected.load(Ordering::SeqCst),
            "unexpected RPC method, identity or commitment"
        );
        assert!(self.replies.lock().unwrap().is_empty());
    }

    async fn serve(self: Arc<Self>, body: Value) -> Json<Value> {
        let next = self.replies.lock().unwrap().pop_front();
        if let Some((method, sig, result)) = next {
            let params = &body["params"];
            let detail = method == "getTransaction";
            let correct = if detail {
                params[0] == sig && params[1]["commitment"] == "finalized"
            } else {
                params[0] == json!([sig]) && params[1]["searchTransactionHistory"] == true
            };
            if body["method"] == method && correct {
                let wait = if detail {
                    self.pause.lock().unwrap().take()
                } else {
                    None
                };
                if let Some(held) = wait {
                    self.waiting.notify_one();
                    held.await.unwrap();
                }
                return Json(json!({"jsonrpc":"2.0","id":body["id"],"result":result}));
            }
        }
        self.unexpected.store(true, Ordering::SeqCst);
        Json(
            json!({"jsonrpc":"2.0","id":body["id"],"error":{"code":-32000,"message":"private-provider-data"}}),
        )
    }
}

async fn probe(base: &str, pool: &str, id: &str, sig: &str, token: &str, expected: u16) -> Value {
    let result = reqwest::Client::new()
        .post(format!(
            "{base}/v1/pools/{pool}/transactions/{id}/reconcile-solana"
        ))
        .timeout(Duration::from_secs(10))
        .header(HEADER, token)
        .json(&json!({"signature":sig}))
        .send()
        .await
        .unwrap();
    let code = result.status().as_u16();
    let text = result.text().await.unwrap();
    assert_eq!(code, expected, "{id}: {text}");
    assert!(
        !text.contains("private-provider-data")
            && !text.contains("signed_transaction")
            && !text.contains("signingCredential")
            && !text.contains(TOKEN)
    );
    serde_json::from_str::<Value>(&text).unwrap()["result"].clone()
}

#[tokio::test]
#[ignore = "requires redis-server; starts its own isolated Redis and mock RPC"]
async fn operator_observation() {
    if std::env::var_os(CHILD).is_none() {
        let dir = std::env::temp_dir().join(format!("probe-{}", rand::random::<u128>()));
        let out = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "receipt_probe::operator_observation",
                "--ignored",
                "--nocapture",
            ])
            .env(CHILD, &dir)
            .env("ENGINE_SIGNING_TOKEN", TOKEN)
            .output()
            .unwrap();
        if dir.exists() {
            std::fs::remove_dir_all(dir).unwrap();
        }
        assert!(
            out.status.success() && String::from_utf8_lossy(&out.stdout).contains("1 passed"),
            "{} {}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        return;
    }
    let (_redis, client) = start_redis().await;
    let redis_url = match &client.get_connection_info().addr {
        twmq::redis::ConnectionAddr::Tcp(host, port) => format!("redis://{host}:{port}/"),
        _ => unreachable!(),
    };
    let dir = std::path::PathBuf::from(std::env::var_os(CHILD).unwrap());
    let path = dir.join("journal.sqlite");
    RecoveryJournal::initialize(&path, &redis_url, Some("before".into()))
        .await
        .unwrap();
    let old = RecoveryJournal::open(&path, &redis_url, Some("before".into()))
        .await
        .unwrap();
    let held = seed(&old, "held").await.signature.to_string();
    old.close_and_drain().await;
    drop(old);
    RecoveryJournal::recover(&path, &redis_url, Some("api_safety".into()))
        .await
        .unwrap();
    let journal = RecoveryJournal::open(&path, &redis_url, Some("api_safety".into()))
        .await
        .unwrap();
    recovery::install(journal.clone()).unwrap();

    let rpc = Arc::new(Rpc::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let plan = rpc.clone();
    let app = Router::new().route(
        "/",
        post(move |Json(body): Json<Value>| plan.clone().serve(body)),
    );
    let stub = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let state = state_with_solana_endpoint(
        client,
        thirdweb_engine::EvmRpcConfig::default(),
        "invalid",
        &endpoint,
    )
    .await;
    let storage = state
        .queue_manager
        .solana_executor_queue
        .handler
        .storage
        .clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let mut server = EngineServer::new(state).await;
    server.start(listener).unwrap();

    let mut spent = seed(&journal, "spent").await;
    spent.reconciliation_checks = 500;
    spent.broadcast_attempts = 20;
    spent.last_broadcast_at = 1;
    let lock = storage.try_acquire_lock("spent").await.unwrap();
    assert!(
        storage
            .store_attempt_if_not_exists("spent", &spent, &lock)
            .await
            .unwrap()
    );
    let sig = spent.signature.to_string();
    let bad = seed(&journal, "bad-wire").await.signature.to_string();
    probe(&base, "pay", "spent", &sig, "wrong", 400).await;
    probe(&base, "other", "spent", &sig, TOKEN, 404).await;
    probe(&base, "pay", "spent", &held, TOKEN, 400).await;
    probe(&base, "pay", "held", &held, TOKEN, 400).await;
    probe(&base, "pay", "bad-wire", &bad, TOKEN, 503).await;
    rpc.checked();
    for view in [
        "absent",
        "confirmed",
        "wrong-signature",
        "wrong-slot",
        "missing-meta",
        "success",
    ] {
        rpc.expect(&sig, view);
        let code = if matches!(view, "absent" | "confirmed" | "success") {
            200
        } else {
            503
        };
        let result = probe(&base, "pay", "spent", &sig, TOKEN, code).await;
        rpc.checked();
        if view == "success" {
            assert_eq!(result["outcome"], "success");
            assert_eq!(result["slot"], 90);
        } else {
            if code == 200 {
                assert_eq!(result["state"], "attempted");
            }
            assert!(
                journal
                    .terminal_evidence("solana", "spent")
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        assert_eq!(
            storage.get_attempt("spent", &lock).await.unwrap(),
            Some(spent.clone())
        );
    }
    assert_eq!(
        probe(&base, "pay", "spent", &sig, TOKEN, 200).await["outcome"],
        "success"
    );
    lock.release().await.unwrap();

    // A signed row is sufficient even when no attempt is projected in Redis.
    let sig = seed(&journal, "failed").await.signature.to_string();
    rpc.expect(&sig, "reverted");
    assert_eq!(
        probe(&base, "pay", "failed", &sig, TOKEN, 200).await["outcome"],
        "reverted"
    );
    assert!(!storage.has_attempt("failed").await.unwrap());
    rpc.checked();

    // Disconnect one HTTP client while its RPC is waiting. The four
    // independent checks own all slots until the actual reads complete.
    let mut stalled = vec![];
    for n in 0..4 {
        let id = format!("stalled-{n}");
        let sig = seed(&journal, &id).await.signature.to_string();
        rpc.expect(&sig, "success");
        let resume = rpc.hold_receipt();
        let url = base.clone();
        let task = tokio::spawn(async move { probe(&url, "pay", &id, &sig, TOKEN, 200).await });
        rpc.until_receipt().await;
        if n == 0 {
            task.abort();
        }
        stalled.push((task, resume));
    }
    probe(&base, "pay", "failed", &sig, TOKEN, 429).await;
    for (n, (client, resume)) in stalled.into_iter().enumerate() {
        resume.send(()).unwrap();
        if n == 0 {
            assert!(client.await.unwrap_err().is_cancelled());
        } else {
            assert_eq!(client.await.unwrap()["outcome"], "success");
        }
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        while journal
            .terminal_evidence("solana", "stalled-0")
            .await
            .unwrap()
            .is_none()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        probe(&base, "pay", "failed", &sig, TOKEN, 200).await["outcome"],
        "reverted"
    );
    rpc.checked();

    // Interleave the ordinary terminal write just before the RPC returns.
    for (id, outcome, code) in [("match", "success", 200), ("conflict", "reverted", 503)] {
        let sig = seed(&journal, id).await.signature.to_string();
        rpc.expect(&sig, "success");
        let resume = rpc.hold_receipt();
        let (url, key) = (base.clone(), sig.clone());
        let task = tokio::spawn(async move { probe(&url, "pay", id, &key, TOKEN, code).await });
        rpc.until_receipt().await;
        let winner = json!({"chainId":"solana:local","signature":sig,"slot":90,"commitment":"finalized","outcome":outcome});
        journal
            .record_terminal("solana", id, winner.clone())
            .await
            .unwrap();
        resume.send(()).unwrap();
        task.await.unwrap();
        assert_eq!(
            journal.terminal_evidence("solana", id).await.unwrap(),
            Some(winner)
        );
        assert_eq!(journal.ensure_healthy().await.is_err(), code == 503);
        rpc.checked();
    }
    server.shutdown().await.unwrap();
    stub.abort();
    journal.close_and_drain().await;
}
