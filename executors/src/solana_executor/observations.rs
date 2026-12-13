//! Replay the stable-owner projection from SolanaRecoveryRounds.cfg at
//! the last two production credits. Each row drives actual HTTP/Redis I/O.
//! The independent journal and queue completion have separate replay tests.
use super::*;

#[derive(Debug, Deserialize)]
struct Round(u32, u32, String, String, String, u32, u32);

const CHECK_BASE: u32 = MAX_RECONCILIATION_CHECKS - 2;
const SEND_BASE: u32 = MAX_BROADCASTS_PER_ATTEMPT - 2;

/// Check the stored reservation on the RPC server *before* sending its
/// response. Looking at the final stored counter alone would miss a worker
/// that waited to persist it until after a successful RPC.
pub(super) struct Probe {
    db: redis::aio::ConnectionManager,
    key: String,
    expected: SolanaTransactionAttempt,
}

impl Probe {
    pub(super) async fn verify(&self, request: &Value) {
        let raw: String = self.db.clone().get(&self.key).await.unwrap();
        let stored: SolanaTransactionAttempt = serde_json::from_str(&raw).unwrap();
        let id = self.expected.signature.to_string();
        let params = &request["params"];
        match request["method"].as_str().unwrap() {
            "getSignatureStatuses" => assert_eq!(params[0], json!([id])),
            "getTransaction" => {
                assert_eq!(params[0], id);
                assert_eq!(params[1]["commitment"], "finalized");
            }
            "getBlockHeight" => assert_eq!(params[0]["commitment"], "finalized"),
            "sendTransaction" => {
                assert_eq!(params[0], json!(self.expected.signed_transaction));
                assert_eq!(params[1]["maxRetries"], 0);
            }
            method => panic!("unexpected {method}"),
        }
        self.check(&stored, u32::from(request["method"] == "sendTransaction"));
    }

    fn check(&self, stored: &SolanaTransactionAttempt, sent: u32) {
        let mut expected = self.expected.clone();
        expected.broadcast_attempts += sent;
        if sent != 0 {
            assert!(stored.last_broadcast_at >= expected.last_broadcast_at + 2_000);
            expected.last_broadcast_at = stored.last_broadcast_at;
        }
        assert_eq!(
            serde_json::to_value(stored).unwrap(),
            serde_json::to_value(expected).unwrap()
        );
    }
}

fn history(answer: &str, attempt: &SolanaTransactionAttempt) -> Vec<Reply> {
    match answer {
        "None" => vec![],
        "Absent" => vec![status(Value::Null)],
        "Error" => vec![Reply {
            method: "getSignatureStatuses",
            body: Some(json!({"error":{"code":-32000, "message":"history unavailable"}})),
        }],
        "Visible" => {
            let mut pending = finalized();
            pending["confirmations"] = json!(1);
            pending["confirmationStatus"] = json!("confirmed");
            vec![status(pending)]
        }
        "Success" => vec![status(finalized()), details(attempt)],
        "Failure" => {
            let mut failed = finalized();
            let mut receipt = details(attempt);
            let meta = &mut receipt.body.as_mut().unwrap()["result"]["meta"];
            for record in [&mut failed, meta] {
                record["err"] = json!("AccountNotFound");
                record["status"] = json!({"Err":"AccountNotFound"});
            }
            vec![status(failed), receipt]
        }
        _ => panic!("unknown answer {answer}"),
    }
}

async fn run(round: &Round) {
    let Round(checks, sent, first, second, expected, next_checks, next_sent) = round;
    let mut f = Fixture::new().await;
    f.attempt.reconciliation_checks = CHECK_BASE + checks;
    f.attempt.broadcast_attempts = SEND_BASE + sent;
    f.attempt.last_broadcast_at = 1; // Previous grant well outside the minimum spacing.
    let lock = f.seed().await;
    let probe = Arc::new(Probe {
        db: f.redis.clone(),
        key: f.handler.storage.attempt_key(&f.data.transaction_id),
        expected: SolanaTransactionAttempt {
            reconciliation_checks: CHECK_BASE + next_checks,
            ..f.attempt.clone()
        },
    });

    let mut replies = history(first, &f.attempt);
    if first == "Absent" {
        replies.push(reply(
            "getBlockHeight",
            json!(if second == "Live" { 100 } else { 101 }),
        ));
        if second == "Live" {
            if expected == "Send" {
                replies.push(reply(
                    "sendTransaction",
                    json!(f.attempt.signature.to_string()),
                ));
            }
        } else {
            replies.extend(history(second, &f.attempt));
        }
    }
    let count = replies.len();
    let (client, seen, server) =
        rpc_script(replies, Duration::from_secs(2), Some(probe.clone())).await;
    let outcome = f
        .handler
        .execute_transaction(&client, &f.data, &lock, 2)
        .await;
    finish(server).await;
    assert_eq!(seen.lock().unwrap().len(), count);
    let observation = if first == "Absent" { second } else { first };
    let phase = match outcome {
        Ok(result) => {
            assert_eq!(observation, "Success");
            assert_eq!(result.signature, f.attempt.signature.to_string());
            assert_eq!(result.slot, 90);
            "Proof"
        }
        Err(JobError::Fail(SolanaExecutorError::TransactionFailed { .. })) => {
            assert_eq!(observation, "Failure");
            "Proof"
        }
        Err(JobError::Nack { error, .. }) => match error {
            SolanaExecutorError::TransactionSent { signature, .. } => {
                assert_eq!(signature, f.attempt.signature.to_string());
                "Send"
            }
            SolanaExecutorError::RecoveryRequired { .. } => "Park",
            SolanaExecutorError::NotYetConfirmed { .. } if observation != "Error" => "Retry",
            SolanaExecutorError::RpcError { .. } if observation == "Error" => "Retry",
            error => panic!("unexpected retry for {round:?}: {error:?}"),
        },
        Err(JobError::Fail(other)) => panic!("unexpected failure for {round:?}: {other:?}"),
    };
    assert_eq!(phase, expected, "{round:?}");
    let stored = f.stored(&lock).await;
    probe.check(&stored, u32::from(phase == "Send"));
    assert_eq!(stored.broadcast_attempts, SEND_BASE + next_sent);
    lock.release().await.unwrap();
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn projected_rounds() {
    assert!(engine_core::recovery::global().is_none());
    let rows: Vec<Round> =
        serde_json::from_str(include_str!("../../../formal/solana-observations.json")).unwrap();
    for row in &rows {
        run(row).await;
    }
    if let Some(directory) = std::env::var_os("ENGINE_TLC_ROUND_RESULTS") {
        let path = std::path::PathBuf::from(directory).join("rounds");
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .and_then(|mut file| {
                std::io::Write::write_all(&mut file, rows.len().to_string().as_bytes())
            })
            .unwrap();
    }
}
