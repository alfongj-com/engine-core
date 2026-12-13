//! Replay every distinct public reply from the finite PoolStatus model.
//! Exercise the production journal, pool authorization and Axum handler.
//! Wires and receipts are representative inputs, not calls to a chain RPC.
use super::*;
use alloy::primitives::Address;
use axum::{
    Router,
    body::{Body, to_bytes},
    http::Request,
    routing::get,
};
use serde_json::{Value, json};
use tower::ServiceExt;
use twmq::redis::{AsyncCommands, Client};

#[path = "page_observations.rs"]
mod pages;

const TOKEN: &str = "test-only-status-operator-never-used-externally";
const HEADER: &str = "x-engine-signing-token";
const ROWS: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../formal/pool-status-observations.json"
));

// Field order is the tuple emitted by PoolStatusObservations.tla.
#[derive(Debug, Deserialize)]
struct Reply {
    family: String,
    row: String,
    receipt: String,
    own: u8,
    answer: String,
    outcome: String,
    wire: u8,
}

fn hash(n: u8, wire: u8) -> B256 {
    B256::repeat_byte(n * 2 + wire)
}

impl Reply {
    fn held(&self) -> bool {
        matches!(self.row.as_str(), "held" | "heldAgain")
    }

    /// Construct input from the captured row, never from the model's answer.
    async fn seed(&self, journal: &Arc<RecoveryJournal>, n: u8, members: &PoolAddresses) {
        self.seed_sized(journal, n, members, [0; 3]).await;
    }

    async fn seed_sized(
        &self,
        journal: &Arc<RecoveryJournal>,
        n: u8,
        members: &PoolAddresses,
        [padding, attempt_bytes, witness_bytes]: [usize; 3],
    ) {
        if self.row == "missing" {
            return;
        }
        let id = format!("invoice-{n}");
        let evm = self.family == "evm";
        let kind = if evm { "eoa" } else { "solana" };
        let address: Address = members.evm[0].parse().unwrap();
        let signature = Signature::from([n + 1; 64]).to_string();
        let credential = if evm {
            SigningCredential::EvmPool {
                pool: members.name.clone(),
                address,
                finality: FinalityPolicy::Depth { confirmations: 2 },
            }
        } else {
            assert_eq!(self.family, "solana");
            SigningCredential::SolanaPool {
                pool: members.name.clone(),
                public_key: members.solana[0].parse().unwrap(),
            }
        };
        let wire_data = if attempt_bytes == 0 {
            "private".to_owned()
        } else {
            "x".repeat(attempt_bytes)
        };
        let mut payload = json!({
            "transactionId":id, "signingCredential":credential, "chainId":1, "from":address,
            "transaction":{"executionOptions":{"chainId":"solana:local"}},
            "webhookOptions":[{"secret":"private"}],"data":"private"
        });
        if padding > 0 {
            payload["padding"] = json!("x".repeat(padding));
        }
        let fingerprint = recovery::admission_fingerprint(kind, &payload).unwrap();
        journal
            .reserve_admission(kind, &id, &fingerprint, payload.clone())
            .await
            .unwrap();
        if self.row == "ready" {
            return;
        }
        if self.row == "rejected" {
            let reason = json!({"reason":"private"});
            let stored = if evm {
                journal
                    .record_eoa_preparation_failure(&id, &payload, reason)
                    .await
            } else {
                journal
                    .record_solana_preparation_failure(&id, &payload, reason)
                    .await
            };
            assert!(stored.unwrap().is_some());
            return;
        }
        if evm {
            let key = format!("evm:1:{address:#x}:{n}");
            let replaced = matches!(
                self.row.as_str(),
                "replaced" | "original" | "replacement" | "heldAgain"
            );
            for wire in 1..=if replaced { 2 } else { 1 } {
                journal
                    .before_broadcast(
                        kind,
                        &id,
                        &key,
                        json!({
                            "transactionHash":hash(n,wire),"signedTransaction":wire_data
                        }),
                    )
                    .await
                    .unwrap();
            }
        } else {
            let key = format!("solana:solana:local:{signature}");
            journal
                .before_broadcast(
                    kind,
                    &id,
                    &key,
                    json!({
                        "chainId":"solana:local","signature":signature,
                        "attempt":{"signature":signature,"signed_transaction":wire_data}
                    }),
                )
                .await
                .unwrap();
        }
        let won = match self.row.as_str() {
            "sent" | "replaced" | "held" | "heldAgain" => return,
            "first" | "original" => 1,
            "replacement" => 2,
            _ => panic!("unknown row {}", self.row),
        };
        let mut evidence = if evm {
            json!({"chainId":1,"outcome":self.receipt,"transactionHash":hash(n,won),
                "finality":{"policy":{"mode":"depth","confirmations":2},"blockNumber":121,
                   "blockHash":B256::repeat_byte(10),"checkpointNumber":122,"checkpointHash":B256::repeat_byte(11)}})
        } else {
            json!({"chainId":"solana:local","outcome":self.receipt,"slot":123,
                    "signature":signature,"commitment":"finalized"})
        };
        if witness_bytes > 0 {
            evidence["padding"] = json!("x".repeat(witness_bytes));
        }
        journal.record_terminal(kind, &id, evidence).await.unwrap();
    }

    /// Compare the complete public JSON so unmodeled private fields cannot leak.
    fn expected(&self, n: u8, members: &PoolAddresses) -> (StatusCode, Value) {
        if self.answer == "missing" {
            assert_eq!(self.outcome, "unknown");
            assert_eq!(self.wire, 0);
            return (
                StatusCode::NOT_FOUND,
                json!({"error":{"message":"Unknown pool transaction"}}),
            );
        }
        let evm = self.family == "evm";
        let mut result = json!({
            "transactionId":format!("invoice-{n}"),"pool":"pay",
            "chainId":if evm {"evm:1"} else {"solana:local"},
            "signerAddress":if evm {&members.evm[0]} else {&members.solana[0]},
            "state":self.answer,
        });
        if self.outcome != "unknown" {
            result["outcome"] = json!(self.outcome);
        }
        if self.wire != 0 {
            if evm {
                result["transactionHash"] = json!(hash(n, self.wire));
                result["nonce"] = json!(n);
                if self.answer == "terminal" {
                    result["blockNumber"] = json!(121);
                    result["depth"] = json!(2);
                }
            } else {
                assert_eq!(self.wire, 1);
                result["signature"] = json!(Signature::from([n + 1; 64]).to_string());
                if self.answer == "terminal" {
                    result["slot"] = json!(123);
                }
            }
        }
        (StatusCode::OK, json!({"result":result}))
    }
}

async fn request(
    app: &Router,
    pool: &str,
    n: u8,
    credentials: &[(&str, &str)],
) -> (StatusCode, Value) {
    get_json(
        app,
        &format!("/v1/pools/{pool}/transactions/invoice-{n}"),
        credentials,
    )
    .await
}

async fn get_json(app: &Router, path: &str, credentials: &[(&str, &str)]) -> (StatusCode, Value) {
    let mut request = Request::builder().uri(path);
    for (header, token) in credentials {
        request = request.header(*header, *token);
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let code = response.status();
    let body = to_bytes(response.into_body(), 16_384).await.unwrap();
    (code, serde_json::from_slice(&body).unwrap())
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn projected_replies() {
    // Isolate the process-wide journal and test token from concurrent tests.
    const CHILD: &str = "ENGINE_TEST_POOL_REPLIES";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "http::routes::pools::status::observations::projected_replies",
                "--ignored",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .env("ENGINE_SIGNING_TOKEN", TOKEN)
            .output()
            .unwrap();
        assert!(
            output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
            "{} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    let rows: Vec<Reply> = serde_json::from_str(ROWS).unwrap();
    assert_eq!(rows.len(), 64);
    let cases = || {
        rows.iter()
            .enumerate()
            .map(|(i, row)| (u8::try_from(i).unwrap(), row))
    };
    let url = std::env::var("TEST_REDIS_URL").unwrap();
    let first = format!("model_{}", rand::random::<u128>());
    let second = format!("{first}_new");
    let directory = std::env::temp_dir().join(&first);
    let file = directory.join("journal.sqlite");
    RecoveryJournal::initialize(&file, &url, Some(first.clone()))
        .await
        .unwrap();
    let journal = RecoveryJournal::open(&file, &url, Some(first.clone()))
        .await
        .unwrap();
    use pools::{MemberChange, SignerPools};
    let pay = directory.join("pay.json");
    let both = directory.join("both.json");
    let active = directory.join("active.json");
    let mut roster = SignerPools::generate(&pay, "pay", 1, 1, None).unwrap();
    let members = roster.pop().unwrap();
    let other = SignerPools::add(&both, "other", 1, 1, &pay)
        .unwrap()
        .into_iter()
        .find(|p| p.name == "other")
        .unwrap();
    SignerPools::change_members(&active, "pay", &both, MemberChange::Drain, &members.solana)
        .unwrap();
    pools::install(SignerPools::read(&active).unwrap()).unwrap();

    // Recover into an empty namespace to produce real fenced rows.
    for (n, row) in cases().filter(|(_, row)| row.held()) {
        row.seed(&journal, n, &members).await;
    }
    for (family, padding, ids) in pages::SIZED {
        pages::sized_row(&rows, family, "held")
            .seed_sized(&journal, ids[3], &members, [padding, 0, 0])
            .await;
    }
    journal.close_and_drain().await;
    drop(journal);
    let recovered = RecoveryJournal::recover(&file, &url, Some(second.clone()))
        .await
        .unwrap();
    assert_eq!(
        recovered.quarantined,
        cases().filter(|(_, row)| row.held()).count() as u64 + pages::SIZED.len() as u64
    );
    let journal = RecoveryJournal::open(&file, &url, Some(second.clone()))
        .await
        .unwrap();
    // Quarantined assignments retained under the original pool name must
    // remain visible in aggregate after the corresponding keys are retired.
    let absent = journal
        .pool_activity(PoolAddresses {
            name: members.name.clone(),
            evm: vec![],
            solana: vec![],
            draining: vec![],
        })
        .await
        .unwrap();
    assert_eq!(absent.uninstalled_quarantined, recovered.quarantined);
    assert!(absent.evm.is_empty() && absent.solana.is_empty());
    for (n, row) in cases().filter(|(_, row)| !row.held()) {
        row.seed(&journal, n, &members).await;
    }
    recovery::install(journal.clone()).unwrap();
    let app = Router::new()
        .route(
            "/v1/pools/{pool}/activity",
            get(super::super::pool_activity),
        )
        .route(
            "/v1/pools/{pool}/transactions/{id}",
            get(super::super::pool_status),
        )
        .route(
            "/v1/pools/{pool}/statuses",
            axum::routing::post(super::super::pool_statuses),
        );
    let valid = (HEADER, TOKEN);
    for (n, row) in cases() {
        let pool = if row.own == 1 { "pay" } else { "other" };
        assert_eq!(
            request(&app, pool, n, &[valid]).await,
            row.expected(n, &members),
            "{row:?}"
        );
        let id = format!("invoice-{n}");
        let expected = row.expected(n, &members).1["result"].clone();
        let body = json!({"transactionIds":[id,"not-in-journal",id]});
        assert_eq!(
            pages::post(&app, pool, &[valid], body).await,
            (StatusCode::OK, json!({"result":[expected,null,expected]})),
            "{row:?}"
        );
        let candidate = load(&journal, pool, &id).await.unwrap();
        if let Some(current) = candidate {
            let actual = current
                .needs_check(&Signature::from([n + 1; 64]).to_string())
                .ok();
            let eligible = match (row.family.as_str(), row.answer.as_str(), row.wire) {
                ("solana", "attempted", 1) => Some(true),
                ("solana", "terminal", 1) => Some(false),
                _ => None,
            };
            assert_eq!(actual, eligible, "{row:?}");
            assert!(current.needs_check("wrong").is_err());
        } else {
            assert_eq!(row.answer, "missing");
        }
        for denied in [
            &[][..],
            &[(HEADER, "wrong")],
            &[valid, valid],
            &[valid, ("x-wallet-access-token", "mixed")],
        ] {
            let (code, body) = request(&app, pool, n, denied).await;
            assert_eq!(code, StatusCode::BAD_REQUEST, "{row:?}");
            assert!(body.get("result").is_none());
        }
    }
    // Count every ID according to the model's answer for its owner.
    // A hidden observation belongs to pay too. A replacement is one ID.
    let counts = |family: &str, draining: bool| {
        let count = |state: &str| {
            rows.iter()
                .filter(|r| r.family == family && r.own == 1 && r.answer == state)
                .count()
                * 2
                + usize::from(
                    state == "quarantined" && pages::SIZED.iter().any(|(f, _, _)| *f == family),
                )
        };
        json!({"draining":draining,"admitted":count("admitted"),"attempted":count("attempted"),
            "quarantined":count("quarantined")})
    };
    for row in rows.iter().filter(|r| r.own == 0) {
        assert_eq!(
            rows.iter()
                .filter(|r| r.own == 1
                    && r.row == row.row
                    && r.receipt == row.receipt
                    && r.family == row.family)
                .count(),
            1
        );
    }
    let route = "/v1/pools/pay/activity";
    for denied in [
        &[][..],
        &[(HEADER, "wrong")],
        &[valid, valid],
        &[valid, ("x-wallet-access-token", "mixed")],
    ] {
        let (status, body) = get_json(&app, route, denied).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body.get("result").is_none());
    }
    assert_eq!(
        get_json(&app, route, &[valid]).await,
        (
            StatusCode::OK,
            json!({"result":{"name":"pay","evm":{(members.evm[0].clone()):counts("evm",false)},
              "solana":{(members.solana[0].clone()):counts("solana",true)},"uninstalledQuarantined":0}})
        )
    );
    assert_eq!(
        get_json(&app, "/v1/pools/other/activity", &[valid]).await,
        (
            StatusCode::OK,
            json!({"result":{"name":"other","evm":{(other.evm[0].clone()):counts("none",false)},
              "solana":{(other.solana[0].clone()):counts("none",false)},"uninstalledQuarantined":0}})
        )
    );
    assert_eq!(
        get_json(&app, "/v1/pools/unknown/activity", &[valid])
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
    let (views, pairs) = pages::execution_views(&app, &rows, &members).await;
    let pages = pages::pages(&app, &journal, &rows, &members, &other).await;
    // Even an authentic read of a settled intent must fail closed when the
    // authority no longer agrees with its published checkpoint.
    let mut redis = Client::open(url)
        .unwrap()
        .get_connection_manager()
        .await
        .unwrap();
    let _: () = redis
        .del(&[
            format!("{first}:recovery:checkpoint"),
            format!("{second}:recovery:checkpoint"),
        ])
        .await
        .unwrap();
    let (n, _) = cases()
        .find(|(_, r)| r.answer == "terminal" && r.outcome == "success")
        .unwrap();
    assert_eq!(
        request(&app, "pay", n, &[valid]).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        get_json(&app, route, &[valid]).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    let (code, body) = pages::post(
        &app,
        "pay",
        &[valid],
        json!({"transactionIds":[format!("invoice-{n}"),"missing"]}),
    )
    .await;
    assert_eq!(code, StatusCode::SERVICE_UNAVAILABLE);
    assert!(body.get("result").is_none());
    journal.close_and_drain().await;
    std::fs::remove_dir_all(directory).unwrap();
    if let Some(dir) = std::env::var_os("ENGINE_TLC_STATUS_RESULTS") {
        std::fs::write(
            std::path::PathBuf::from(dir).join("replies"),
            format!("{} {pages} {views} {pairs}", rows.len()),
        )
        .unwrap();
    }
}
