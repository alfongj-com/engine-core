//! Exercise the public journal API at each reachable phase/operation pair.
//! Use the same independent table Kani checks, not Phase::decide as the oracle.
//! These are representative *identities*. They do not test wire cryptography.
use super::{
    state_table::{EXPECTED, INPUTS, STATES},
    tests::{Fixture, admit, request},
    *,
};
use Action::*;
use Phase::*;
use alloy::primitives::B256;
use serde_json::json;

const ID: &str = "matrix";

struct Intent {
    kind: &'static str,
    payload: Value,
    key: String,
    attempt: Value,
    evidence: Value,
}

fn examples() -> [Intent; 3] {
    let signature = solana_signature::Signature::from([7u8; 64]).to_string();
    [
        Intent {
            kind: "eoa",
            payload: request(ID),
            key: tests::key(1),
            attempt: json!({"transactionHash":B256::repeat_byte(1), "signedTransaction":"retained"}),
            evidence: tests::terminal("success", 20),
        },
        Intent {
            kind: "solana",
            payload: request(ID),
            key: format!("solana:devnet:{signature}"),
            attempt: json!({"chainId":"devnet","signature":signature,"attempt":{
                "signature":signature,"signed_transaction":"retained"}}),
            evidence: json!({"chainId":"devnet","signature":signature,
                             "slot":9,"commitment":"finalized","outcome":"success"}),
        },
        {
            let (payload, key, attempt, evidence) = tests::userop_fixture(ID);
            Intent {
                kind: "erc4337",
                payload,
                key,
                attempt,
                evidence,
            }
        },
    ]
}

fn has_attempt(phase: Phase) -> bool {
    matches!(phase, Bound | Settled | Quarantined)
}

// Reach the source vertex via ordinary calls, including the offline
// recover operation. Never manufacture a phase by editing SQLite.
async fn setup(f: &Fixture, case: &Intent, phase: Phase, namespace: &str) -> Arc<RecoveryJournal> {
    f.initialize().await;
    let j = f.open().await;
    if phase != Missing {
        admit(&j, case.kind, ID, case.payload.clone()).await;
    }
    if has_attempt(phase) {
        j.before_broadcast(case.kind, ID, &case.key, case.attempt.clone())
            .await
            .unwrap();
    }
    match phase {
        Rejected => assert!(execute(&j, case, Reject { attempted: false }).await),
        Cancelled => assert!(j.cancel_unbroadcast(ID).await.unwrap()),
        Settled => j
            .record_terminal(case.kind, ID, case.evidence.clone())
            .await
            .unwrap(),
        Quarantined => {
            drop(j);
            let ns = Some(namespace.to_owned());
            RecoveryJournal::recover(&f.path, &f.url, ns.clone())
                .await
                .unwrap();
            return RecoveryJournal::open(&f.path, &f.url, ns).await.unwrap();
        }
        _ => {}
    }
    j
}

async fn execute(j: &Arc<RecoveryJournal>, case: &Intent, action: Action) -> bool {
    let Intent {
        kind,
        payload,
        key,
        attempt,
        evidence,
    } = case;
    match action {
        Reserve => {
            let fingerprint = admission_fingerprint(kind, payload).unwrap();
            j.reserve_admission(kind, ID, &fingerprint, payload.clone())
                .await
                .is_ok_and(|r| r.payload == *payload)
        }
        Prepare => {
            let valid = j.validate_payload(kind, ID, payload).await.is_ok();
            assert_eq!(
                j.validate_replay_binding(kind, ID, key).await.is_ok(),
                valid
            );
            valid
        }
        Authorize { known, .. } => {
            let mut candidate = attempt.clone();
            if !known {
                candidate["revision"] = json!(2);
            }
            let request = Broadcast::new(kind, ID, key, payload, candidate).unwrap();
            j.before_broadcast_batch(vec![request]).await.is_ok()
        }
        Reject { .. } => {
            let error = json!({"reason":"rejected"});
            let result = if *kind == "solana" {
                j.record_solana_preparation_failure(ID, payload, error.clone())
                    .await
            } else {
                j.record_eoa_preparation_failure(ID, payload, error.clone())
                    .await
            };
            result.is_ok_and(|saved| saved == Some(error))
        }
        Cancel { .. } => j.cancel_unbroadcast(ID).await.unwrap(),
        Settle { agrees } => {
            let mut proof = evidence.clone();
            if !agrees {
                proof["outcome"] = json!("reverted");
            }
            j.record_terminal(kind, ID, proof).await.is_ok()
        }
        RecoverySend => {
            let _ = j.prepare_solana_restore(ID, payload).await;
            matches!(
                j.before_solana_recovery_broadcast(ID, payload, attempt)
                    .await,
                Ok(SolanaRecoveryBroadcast::Granted { broadcasts: 1, .. })
            )
        }
    }
}

// Observe the actual on-disk representation independently of the Rust parser.
fn check_disk(f: &Fixture, case: &Intent, phase: Phase, attempts: i64, halted: bool) {
    let conn = connection(&f.path, true).unwrap();
    let expected = match phase {
        Missing => None,
        Ready | Bound => Some("admitted"),
        Rejected | Settled => Some("terminal"),
        Cancelled | Quarantined => Some("quarantined"),
    };
    let stored: Option<(String, Option<String>, String)> = conn
        .query_row(
            "SELECT state,replay_key,payload FROM admissions WHERE id=?",
            [ID],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .unwrap();
    assert_eq!(stored.as_ref().map(|r| r.0.as_str()), expected);
    if let Some((_, key, payload)) = stored {
        assert_eq!(key.as_ref(), has_attempt(phase).then_some(&case.key));
        assert_eq!(
            serde_json::from_str::<Value>(&payload).unwrap(),
            case.payload
        );
    }
    if attempts > 0 {
        let row: (String, String) = conn
            .query_row(
                "SELECT replay_key,payload FROM attempts WHERE id=? ORDER BY sequence LIMIT 1",
                [ID],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(row.0, case.key);
        let mut original: Value = serde_json::from_str(&row.1).unwrap();
        // A fresh authorization creates the candidate directly. On a
        // replacement, the first stored wire must remain byte-identical.
        if original.get("revision").is_some() {
            assert_eq!(attempts, 1);
            assert_eq!(phase, Bound);
            assert_eq!(
                original.as_object_mut().unwrap().remove("revision"),
                Some(json!(2))
            );
        }
        assert_eq!(original, case.attempt);
    }
    if halted {
        let first: String = conn
            .query_row(
                "SELECT evidence FROM terminal_evidence WHERE id=? ORDER BY sequence LIMIT 1",
                [ID],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&first).unwrap(),
            case.evidence
        );
    }
    let counts: (i64, i64, bool, i64) = conn
        .query_row(
            "SELECT (SELECT COUNT(*) FROM attempts),(SELECT COUNT(*) FROM terminal_evidence),
                halted,(SELECT COUNT(*) FROM projection_pending) FROM control",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap();
    let proofs = i64::from(matches!(phase, Rejected | Settled)) + i64::from(halted);
    assert_eq!(counts, (attempts, proofs, halted, 0));
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn every_reachable_journal_state_matches_the_reference_table() {
    let mut covered = [false; STATES.len()];
    for case in examples() {
        let mut checked = 0;
        let aa = case.kind == "erc4337";
        let sol = case.kind == "solana";
        for (row, &phase) in STATES.iter().enumerate() {
            // Cancellation is specific to ERC-4337. Unsigned terminal
            // rejection is supported only by the EOA and Solana executors.
            if (phase == Cancelled && !aa) || (phase == Rejected && aa) {
                continue;
            }
            let attempted = has_attempt(phase);
            for (col, &action) in INPUTS.iter().enumerate() {
                let applicable = match action {
                    Authorize { known, replaceable } => (!known || attempted) && replaceable != sol,
                    Reject { attempted: flag } => !aa && flag == attempted,
                    Cancel { attempted: flag } => aa && flag == attempted,
                    Settle { agrees } => !agrees || phase == Settled,
                    RecoverySend => sol,
                    _ => true,
                };
                if !applicable {
                    continue;
                }
                checked += 1;
                covered[row] = true;
                let expected = EXPECTED[row][col];
                let f = Fixture::fresh();
                let ns = format!("new_{}", uuid::Uuid::new_v4().simple());
                let j = setup(&f, &case, phase, &ns).await;
                check_disk(&f, &case, phase, i64::from(attempted), false);
                let granted = execute(&j, &case, action).await;
                assert_eq!(
                    granted,
                    matches!(expected, Decision::Reuse | Decision::Write(_)),
                    "{} {phase:?} {action:?}",
                    case.kind
                );
                let after = if let Decision::Write(next) = expected {
                    next
                } else {
                    phase
                };
                let count = i64::from(attempted) + i64::from(expected == Decision::Write(Bound));
                if expected != Decision::Halt {
                    j.ensure_healthy().await.unwrap();
                }
                drop(j);
                check_disk(&f, &case, after, count, expected == Decision::Halt);
                f.cleanup(&[&ns]).await;
            }
        }
        assert_eq!(checked, if sol { 40 } else { 34 });
    }
    assert!(covered.into_iter().all(|seen| seen));
}
