//! Reconstruct every visible PoolRetry decision across two real owners.
//! The first admits over HTTP. The second recovers into an empty Redis,
//! drains one key and removes another. Neither process runs send workers.
use super::*;
use alloy::primitives::B256;
use axum::{Json, Router, routing::post};
use engine_core::{
    execution_options::solana::SolanaChainId,
    finality::FinalityPolicy,
    pools::{self, MemberChange, PoolAddresses, SignerPools},
    recovery::{self, RecoveryJournal},
};
use engine_executors::eoa::{EoaExecutorStore, store::MAX_PENDING_TRANSACTIONS};
use serde_json::Value;
use solana_signature::Signature;
use std::{collections::BTreeMap, path::PathBuf};

const TOKEN: &str = "retry-test-only-operator-never-used-elsewhere";
const CHILD: &str = "ENGINE_TEST_RETRY_OWNER";
const ROWS: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../formal/retry-observations.json"
));

#[derive(serde::Deserialize, Debug)]
struct Case<'a> {
    family: &'a str,
    phase: &'a str,
    mode: &'a str,
    request: &'a str,
    full: u8,
    answer: &'a str,
}
struct Intent {
    id: String,
    pin: String,
    n: u8,
}
impl<'a> Case<'a> {
    fn key(&self) -> (&'a str, &'a str, &'a str) {
        (self.family, self.phase, self.mode)
    }

    fn intent(&self, old: &SignerPools, n: u8) -> Intent {
        let members = old.addresses_for("pay").unwrap();
        let index = match self.mode {
            "eligible" => 0,
            "draining" => 1,
            "absent" => 2,
            _ => unreachable!(),
        };
        let evm = self.family == "evm";
        let target = if evm {
            &members.evm[index]
        } else {
            &members.solana[index]
        };
        // Exercise the real hash partition without depending on random file order.
        for suffix in 0..500 {
            let id = format!("invoice-{n}-{suffix}");
            let pin = if evm {
                old.select_evm("pay", 31337, &id, None).unwrap().to_string()
            } else {
                old.select_solana("pay", SolanaChainId::SolanaLocal, &id, None)
                    .unwrap()
                    .to_string()
            };
            if &pin == target {
                return Intent { id, pin, n };
            }
        }
        panic!("could not place fixture");
    }

    async fn submit(&self, http: &reqwest::Client, base: &str, t: &Intent, fresh: bool) {
        let req = if fresh { "same" } else { self.request };
        let pool = if req == "otherPool" { "refund" } else { "pay" };
        let evm = (self.family == "evm") != (req == "otherFamily");
        let family = if evm { "evm" } else { "solana" };
        let body = if evm {
            let amount = if req == "changed" { "0x2" } else { "0x1" };
            json!({"chainId":31337,"idempotencyKey":t.id,
                "transaction":{"to":"0x1111111111111111111111111111111111111111","gasLimit":21000,"value":amount}})
        } else {
            let amount = if req == "changed" { 2 } else { 1 };
            json!({"chainId":"solana:local","idempotencyKey":t.id,
                "transfer":{"to":solana_pubkey::Pubkey::new_from_array([7;32]).to_string(),"lamports":amount}})
        };
        let response = http
            .post(format!("{base}/v1/pools/{pool}/{family}"))
            .header("x-engine-signing-token", TOKEN)
            .json(&body)
            .send()
            .await
            .unwrap();
        let code = response.status().as_u16();
        let body = response.text().await.unwrap();
        assert!(
            !body.contains(TOKEN)
                && !body.contains("signedTransaction")
                && !body.contains("signingCredential")
        );
        let data: Value = serde_json::from_str(&body).unwrap();
        let expected = if fresh { "resume" } else { self.answer };
        let (wanted, error) = match expected {
            "archived" | "resume" => (202, None),
            "conflict" => (400, Some("VALIDATION_ERROR")),
            "held" => (503, Some("RECOVERY_REQUIRED")),
            "pending" => (503, Some("ADMISSION_PENDING")),
            _ => unreachable!(),
        };
        assert_eq!(code, wanted, "{self:?} fresh={fresh}: {data}");
        if let Some(kind) = error {
            assert_eq!(data["error"]["details"]["type"], kind, "{self:?} {data}");
        } else {
            let chain = if evm { "evm:31337" } else { "solana:local" };
            assert_eq!(
                data["result"],
                json!({"pool":"pay","transactionId":t.id,"chainId":chain,"signerAddress":t.pin})
            );
        }
    }

    /// Active attempts are authorized after recovery. Older nonterminal
    /// attempts are deliberately quarantined by recovery itself.
    async fn advance(&self, j: &Arc<RecoveryJournal>, t: &Intent, first: bool) {
        let active = matches!(self.phase, "sent" | "replaced");
        if self.phase == "ready" || first == active {
            return;
        }
        let id = &t.id;
        let n = t.n;
        let evm = self.family == "evm";
        let kind = if evm { "eoa" } else { "solana" };
        if self.phase == "rejected" {
            let payload = j.admission(kind, id).await.unwrap().unwrap().payload;
            let failure = json!({"message":"permanent"});
            let result = if evm {
                j.record_eoa_preparation_failure(id, &payload, failure)
                    .await
            } else {
                j.record_solana_preparation_failure(id, &payload, failure)
                    .await
            };
            assert!(result.unwrap().is_some());
            return;
        }
        let hash = |wire: u8| B256::repeat_byte(2 * n + wire);
        let sig = Signature::from([n; 64]).to_string();
        if evm {
            let replay = format!("evm:31337:{}:{n}", t.pin.to_lowercase());
            let twice = matches!(
                self.phase,
                "replaced" | "heldAgain" | "original" | "replacement"
            );
            for w in 1..=if twice { 2 } else { 1 } {
                j.before_broadcast(
                    kind,
                    id,
                    &replay,
                    json!({"transactionHash":hash(w),"signedTransaction":"fixture"}),
                )
                .await
                .unwrap();
            }
        } else {
            j.before_broadcast(kind,id,&format!("solana:solana:local:{sig}"),
                json!({"chainId":"solana:local","signature":sig,"attempt":{"signature":sig,"signed_transaction":"fixture"}}))
                .await.unwrap();
        }
        if active || matches!(self.phase, "held" | "heldAgain") {
            return;
        }
        let evidence = if evm {
            let winner = if self.phase == "replacement" { 2 } else { 1 };
            json!({"chainId":31337,"transactionHash":hash(winner),"outcome":"success",
                "finality":{"policy":{"mode":"finalized"},"blockNumber":100,"blockHash":B256::repeat_byte(5),
                "checkpointNumber":111,"checkpointHash":B256::repeat_byte(6)}})
        } else {
            json!({"chainId":"solana:local","outcome":"success","slot":123,"commitment":"finalized","signature":sig})
        };
        j.record_terminal(kind, id, evidence).await.unwrap();
    }
}

fn change_roster(dir: &std::path::Path, old: &PoolAddresses) {
    let retire = [old.evm[2].clone(), old.solana[2].clone()];
    let drain = [
        old.evm[1].clone(),
        old.solana[1].clone(),
        retire[0].clone(),
        retire[1].clone(),
    ];
    SignerPools::change_members(
        &dir.join("paused"),
        "pay",
        &dir.join("old"),
        MemberChange::Drain,
        &drain,
    )
    .unwrap();
    SignerPools::change_members(
        &dir.join("next"),
        "pay",
        &dir.join("paused"),
        MemberChange::Retire,
        &retire,
    )
    .unwrap();
}

async fn serve(
    chain: Option<&str>,
    client: twmq::redis::Client,
    namespace: &str,
) -> (EngineServerState, String, EngineServer) {
    let config = thirdweb_engine::EvmRpcConfig {
        endpoints: chain
            .into_iter()
            .map(|url| {
                (
                    "31337".into(),
                    engine_core::chain::RpcEndpointConfig {
                        url: url.into(),
                        ..Default::default()
                    },
                )
            })
            .collect(),
        ..Default::default()
    };
    let state = state_with_config(
        client,
        config,
        "invalid",
        "http://127.0.0.1:1",
        QueueConfig {
            execution_namespace: Some(namespace.into()),
            ..queue_config()
        },
    )
    .await;
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", socket.local_addr().unwrap());
    let mut server = EngineServer::new(state.clone()).await;
    server.start(socket).unwrap();
    (state, base, server)
}

#[tokio::test]
#[ignore = "requires redis-server, private loopback Redis and network identity fixture"]
async fn projected_retries() {
    let Some(child) = std::env::var_os(CHILD) else {
        let dir = std::env::temp_dir().join(format!("retry-{}", rand::random::<u128>()));
        for role in ["initial", "replacement"] {
            let out = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "pool_retries::projected_retries",
                    "--ignored",
                    "--nocapture",
                ])
                .env(CHILD, &dir)
                .env("ENGINE_TEST_RETRY_ROLE", role)
                .env("ENGINE_SIGNING_TOKEN", TOKEN)
                .output()
                .unwrap();
            let ok =
                out.status.success() && String::from_utf8_lossy(&out.stdout).contains("1 passed");
            if (!ok || role == "replacement") && dir.exists() {
                std::fs::remove_dir_all(&dir).unwrap();
            }
            assert!(
                ok,
                "{} {}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
        }
        return;
    };
    let dir = PathBuf::from(child);
    let first = std::env::var("ENGINE_TEST_RETRY_ROLE").unwrap() == "initial";
    let path = dir.join("journal.sqlite");
    let (_redis, client) = start_redis().await;
    let url = match &client.get_connection_info().addr {
        twmq::redis::ConnectionAddr::Tcp(host, port) => format!("redis://{host}:{port}/"),
        _ => unreachable!(),
    };
    let namespace = if first { "initial" } else { "replacement" };
    if first {
        RecoveryJournal::initialize(&path, &url, Some(namespace.into()))
            .await
            .unwrap();
        let members = SignerPools::generate(&dir.join("old"), "pay", 3, 3, None).unwrap();
        change_roster(&dir, &members[0]);
    } else {
        let changed = RecoveryJournal::recover(&path, &url, Some(namespace.into()))
            .await
            .unwrap();
        assert_eq!(changed.quarantined, 9);
    }
    let j = RecoveryJournal::open(&path, &url, Some(namespace.into()))
        .await
        .unwrap();
    let current = SignerPools::read(&dir.join(if first { "old" } else { "next" })).unwrap();
    j.check_execution_config(&current, [(31337, FinalityPolicy::Finalized)].into())
        .await
        .unwrap();
    pools::install(current).unwrap();
    recovery::install(j.clone()).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let chain = format!("http://{}", listener.local_addr().unwrap());
    let routes = Router::new().route(
        "/",
        post(|Json(q): Json<Value>| async move {
            assert_eq!(q["method"], "eth_chainId");
            Json(json!({"jsonrpc":"2.0","id":q["id"],"result":"0x7a69"}))
        }),
    );
    let rpc = tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() });
    let mut redis = client.get_connection_manager().await.unwrap();
    let (state, base, mut server) = serve(Some(&chain), client.clone(), namespace).await;
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    // Inspect physical IDs on the disposable fixture. Concurrent workers
    // share handles without sharing any WATCH or MULTI state.
    let queues = &state.queue_manager;
    let mut sockets = Vec::new();
    for manager in [
        &queues.webhook_queue.redis,
        &queues.eip7702_send_queue.redis,
        &queues.eip7702_confirm_queue.redis,
        &queues.external_bundler_send_queue.redis,
        &queues.userop_confirm_queue.redis,
        &queues.eoa_executor_queue.redis,
        &queues.eoa_executor_queue.handler.redis,
        &queues.solana_executor_queue.redis,
    ] {
        let socket: i64 = twmq::redis::cmd("CLIENT")
            .arg("ID")
            .query_async(&mut manager.clone())
            .await
            .unwrap();
        sockets.push(socket);
    }
    assert_eq!(sockets[..5], [sockets[0]; 5]);
    assert_eq!(sockets[5], sockets[6]);
    sockets.sort_unstable();
    sockets.dedup();
    assert_eq!(sockets.len(), 3);
    let cases: Vec<Case> = serde_json::from_str(ROWS).unwrap();
    let old = SignerPools::read(&dir.join("old")).unwrap();
    let mut intents = BTreeMap::new();
    for case in &cases {
        if intents.contains_key(&case.key()) {
            continue;
        }
        let t = case.intent(&old, 1 + intents.len() as u8);
        if first {
            case.submit(&http, &base, &t, true).await;
        }
        case.advance(&j, &t, first).await;
        intents.insert(case.key(), t);
    }
    assert_eq!(intents.len(), 37);
    assert_eq!(cases.len(), 244);
    if !first {
        let before = RecoveryJournal::status(&path).unwrap();
        assert_eq!(before.admissions, 37);
        let stores = redis.clone();
        let store = |address: &str| {
            EoaExecutorStore::new(
                stores.clone(),
                Some(namespace.into()),
                address.parse().unwrap(),
                31337,
                3600,
            )
        };
        let keys = old
            .addresses_for("pay")
            .unwrap()
            .evm
            .iter()
            .map(|a| store(a).pending_transactions_zset_name())
            .collect::<Vec<_>>();
        // Force the full path first. No Redis job may appear from those retries.
        for key in &keys {
            let _:()=twmq::redis::Script::new(
                "for i=1,tonumber(ARGV[1]) do redis.call('ZADD',KEYS[1],i,'queued-'..i) end return nil")
                .key(key).arg(MAX_PENDING_TRANSACTIONS).invoke_async(&mut redis).await.unwrap();
        }
        let mut count = 0;
        for full in [1, 0] {
            for case in cases.iter().filter(|c| c.full == full) {
                let t = &intents[&case.key()];
                case.submit(&http, &base, t, false).await;
                count += 1;
            }
            if full == 1 {
                for key in &keys {
                    assert_eq!(
                        redis.zcard::<_, u64>(key).await.unwrap(),
                        MAX_PENDING_TRANSACTIONS
                    );
                    assert_eq!(redis.del::<_, u64>(key).await.unwrap(), 1);
                }
            }
            for (&(family, phase, _), t) in &intents {
                let projected = if family == "evm" {
                    redis
                        .exists::<_, bool>(store(&t.pin).transaction_data_key_name(&t.id))
                        .await
                        .unwrap()
                } else {
                    state
                        .queue_manager
                        .solana_executor_queue
                        .get_job(&t.id)
                        .await
                        .unwrap()
                        .is_some()
                };
                assert_eq!(
                    projected,
                    full == 0 && matches!(phase, "ready" | "sent" | "replaced"),
                    "{} {phase}",
                    t.id
                );
            }
        }
        // Retiring the endpoint cannot make an archived ID new, or
        // permit a changed request. Exercise the actual HTTP router.
        let (_, retired_url, mut retired) = serve(None, client, namespace).await;
        let mut retired_count = 0;
        for case in cases
            .iter()
            .filter(|c| c.family == "evm" && c.full == 0 && matches!(c.answer, "archived" | "held"))
        {
            let t = &intents[&case.key()];
            case.submit(&http, &retired_url, t, false).await;
            Case {
                request: "changed",
                answer: "conflict",
                ..*case
            }
            .submit(&http, &retired_url, t, false)
            .await;
            retired_count += 1;
        }
        assert!(retired_count > 0);
        retired.shutdown().await.unwrap();

        let after = RecoveryJournal::status(&path).unwrap();
        assert_eq!(before.checkpoint, after.checkpoint);
        assert_eq!(count, cases.len());
        // A wrong-type capacity key plus a lost checkpoint used to
        // surface as a generic 500 before the reservation health gate.
        let _: () = redis
            .del(format!("{namespace}:recovery:checkpoint"))
            .await
            .unwrap();
        for key in &keys {
            let _: () = redis.set(key, "unavailable").await.unwrap();
        }
        let case = cases
            .iter()
            .find(|c| c.family == "evm" && c.answer == "resume")
            .unwrap();
        Case {
            answer: "held",
            ..*case
        }
        .submit(&http, &base, &intents[&case.key()], false)
        .await;
        assert_eq!(
            RecoveryJournal::status(&path).unwrap().admissions,
            before.admissions
        );
        if let Some(out) = std::env::var_os("ENGINE_TLC_RETRY_RESULTS") {
            std::fs::write(
                PathBuf::from(out).join("retries"),
                format!("{} {count}", intents.len()),
            )
            .unwrap();
        }
    }
    server.shutdown().await.unwrap();
    rpc.abort();
    j.close_and_drain().await;
}
