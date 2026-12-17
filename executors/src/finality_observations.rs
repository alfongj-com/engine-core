//! Replay the observations emitted by the finalized and depth TLC observers.
//! The real confirm_flow must agree in both stores, including after a reorg.
use super::*;
use engine_core::recovery::{AdmissionState, RecoveryJournal};
use std::collections::VecDeque;

use engine_core::finality::FinalityPolicy;

#[derive(Clone, Copy, Debug, serde::Deserialize)]
struct Depth {
    outcome: &'static str,
    first: &'static str,
    tip: &'static str,
    boundary: &'static str,
    second: &'static str,
    anchor: &'static str,
    last: &'static str,
    decision: &'static str,
    saved: u64,
}

#[derive(Clone, Copy, Debug)]
enum Poll {
    Finalized([&'static str; 6]),
    Depth(Depth),
}

pub(super) type Replies = VecDeque<(&'static str, Option<(u64, B256)>)>;

struct Observation {
    receipt: Option<Value>,
    reads: Replies,
    outcome: &'static str,
    block: B256,
    checkpoint: (u64, B256),
}

fn scripted_block(reads: &mut Replies, kind: &str, height: u64, hash: B256) {
    let tag = match height {
        10 => "0xa",
        11 => "0xb",
        12 => "0xc",
        13 => "0xd",
        _ => panic!("unexpected read at {height}"),
    };
    let reply = match kind {
        "skip" => return,
        "ok" => Some((height, hash)),
        "different" => Some((height, B256::repeat_byte(0xf0))),
        "wrongHeight" => Some((height + 1, hash)),
        "missing" => None,
        _ => panic!("unexpected reply {kind}"),
    };
    reads.push_back((tag, reply));
}

fn depth(d: Depth) -> Observation {
    let mut reads = Replies::new();
    let included = if d.outcome == "success" {
        hash("A")
    } else {
        hash("B")
    };
    let receipt = match d.outcome {
        "success" | "revert" => {
            let mut value = receipt(d.outcome == "success");
            value["blockHash"] = json!(included);
            Some(value)
        }
        "missing" => None,
        _ => panic!("unexpected receipt"),
    };
    scripted_block(&mut reads, d.first, 10, included);
    let tip = match d.tip {
        "skip" | "missing" | "short" => 11,
        "exact" => 12,
        "beyond" => 13,
        _ => panic!("unexpected tip"),
    };
    let tip_hash = B256::repeat_byte(0x40 + tip as u8);
    if d.tip != "skip" {
        reads.push_back(("latest", (d.tip != "missing").then_some((tip, tip_hash))));
    }
    let boundary = tip - 2;
    let ordinary = if boundary == 10 {
        included
    } else {
        B256::repeat_byte(0x32)
    };
    let checkpoint = if d.boundary == "different" {
        B256::repeat_byte(0xe0)
    } else {
        ordinary
    };
    if d.boundary != "skip" {
        let read = if d.boundary == "different" {
            "ok"
        } else {
            d.boundary
        };
        scripted_block(&mut reads, read, boundary, checkpoint);
        scripted_block(&mut reads, d.second, 10, included);
        scripted_block(&mut reads, d.anchor, boundary, checkpoint);
        scripted_block(&mut reads, d.last, tip, tip_hash);
    }
    Observation {
        receipt,
        reads,
        outcome: if d.decision == "skip" {
            "none"
        } else {
            d.decision
        },
        block: included,
        checkpoint: (d.saved, checkpoint),
    }
}

fn hash(block: &str) -> B256 {
    B256::repeat_byte(match block {
        "A" => 10,
        "B" => 11,
        "empty" => 12, // a different block at the same height without the transfer
        _ => panic!("unexpected block {block}"),
    })
}

fn finalized(
    [included, first, head, second, checkpoint, outcome]: [&'static str; 6],
) -> Observation {
    let mut reads = VecDeque::new();
    let observed = if included == "none" {
        None
    } else {
        let mut value = receipt(included == "A");
        value["blockHash"] = json!(hash(included));
        reads.push_back(("0xa", Some((10, hash(first)))));
        if first == included {
            if head == "none" {
                reads.push_back(("finalized", Some((9, B256::repeat_byte(9)))));
            } else {
                reads.push_back(("finalized", Some((10, hash(head)))));
                reads.push_back(("0xa", Some((10, hash(second)))));
                if second == included {
                    reads.push_back(("0xa", Some((10, hash(checkpoint)))));
                }
            }
        }
        Some(value)
    };
    let evidence = |name: &str| {
        if name == "none" {
            B256::ZERO
        } else {
            hash(name)
        }
    };
    Observation {
        receipt: observed,
        reads,
        outcome,
        block: evidence(included),
        checkpoint: (10, evidence(checkpoint)),
    }
}

async fn poll(
    f: &Fixture,
    worker: &EoaExecutorWorker<TestChain>,
    journal: &Arc<RecoveryJournal>,
    sample: Poll,
) {
    let Observation {
        receipt,
        reads,
        outcome,
        block,
        checkpoint,
    } = match sample {
        Poll::Finalized(row) => finalized(row),
        Poll::Depth(row) => depth(row),
    };
    {
        let mut state = f.state.lock().unwrap();
        state.calls.clear();
        state.receipt = receipt;
        state.scripted = Some(reads);
    }
    if let Some(mut health) = worker.store.get_eoa_health().await.unwrap() {
        health.last_finality_poll_at = 0;
        worker.store.update_health_data(&health).await.unwrap();
    }

    let report = worker.confirm_flow().await.unwrap();
    {
        let mut state = f.state.lock().unwrap();
        assert!(state.scripted.take().unwrap().is_empty());
        assert_eq!(
            state
                .calls
                .iter()
                .filter(|s| *s == "eth_getTransactionReceipt")
                .count(),
            1
        );
    }
    let terminal = outcome != "none";
    assert_eq!(report.moved_to_success, usize::from(outcome == "success"));
    assert_eq!(report.moved_to_failed, usize::from(outcome == "revert"));
    assert_eq!(report.moved_to_pending, 0);

    let saved = journal.execution_snapshot("intent").await.unwrap().unwrap();
    assert_eq!(
        saved.admission.replay_key.unwrap(),
        format!("evm:31337:{:#x}:0", Address::ZERO)
    );
    assert_eq!(saved.latest_evm_hash, Some(B256::repeat_byte(1)));
    let durable = journal.load_checkpoint(31337).await.unwrap();
    let expected = match outcome {
        "none" => {
            assert_eq!(saved.admission.state, AdmissionState::Admitted);
            assert!(saved.terminal.is_none() && durable.is_none());
            "submitted"
        }
        "success" | "revert" => {
            assert_eq!(saved.admission.state, AdmissionState::Terminal);
            let proof = durable.unwrap();
            assert_eq!(
                (proof.block_number, proof.checkpoint_number),
                (10, checkpoint.0)
            );
            assert_eq!(
                (proof.block_hash, proof.checkpoint_hash),
                (block, checkpoint.1)
            );
            assert_eq!(proof.policy, f.chain.policy);
            let success = outcome == "success";
            assert_eq!(
                saved.terminal.unwrap(),
                json!({
                    "chainId":31337, "transactionHash":B256::repeat_byte(1), "finality":proof,
                    "outcome":if success { "success" } else { "reverted" }
                })
            );
            if success { "confirmed" } else { "failed" }
        }
        _ => panic!("unexpected outcome {outcome}"),
    };
    let store = &worker.store;
    let (state, ttl, attempts): (String, i64, Vec<String>) = redis::pipe()
        .hget(store.transaction_data_key_name("intent"), "status")
        .ttl(store.transaction_attempts_list_name("intent"))
        .lrange(store.transaction_attempts_list_name("intent"), 0, -1)
        .query_async(&mut f.redis.clone())
        .await
        .unwrap();
    assert_eq!(state, expected);
    assert_eq!(attempts, ["exact-signed-attempt"]);
    assert!(if terminal { ttl > 0 } else { ttl == -1 });
    assert_eq!(
        store.get_submitted_transactions_count().await.unwrap(),
        u64::from(!terminal)
    );
    assert_eq!(store.get_optimistic_transaction_count().await.unwrap(), 1);
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn projected_polls() {
    const CASE: &str = "ENGINE_TEST_FINALITY_OBSERVATION";
    const CASES: &str = include_str!("../../formal/finality-observations.json");
    const DEPTH: &str = include_str!("../../formal/depth-observations.json");
    let finalized: Vec<[_; 6]> = serde_json::from_str(CASES).unwrap();
    let depth: Vec<Depth> = serde_json::from_str(DEPTH).unwrap();
    assert_eq!((finalized.len(), depth.len()), (13, 73));
    let polls = finalized
        .iter()
        .copied()
        .map(Poll::Finalized)
        .chain(depth.into_iter().map(Poll::Depth))
        .collect::<Vec<_>>();
    let Ok(index) = std::env::var(CASE) else {
        // The production journal is installed once per process. Isolate each
        // history and make a renamed or accidentally skipped test fail closed.
        for (index, poll) in polls.iter().enumerate() {
            let child = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "finality::tests::observations::projected_polls",
                    "--ignored",
                    "--nocapture",
                ])
                .env(CASE, index.to_string())
                .output()
                .unwrap();
            assert!(
                child.status.success()
                    && String::from_utf8_lossy(&child.stdout)
                        .contains(&format!("checked poll {index}.")),
                "{poll:?}: {} {}",
                String::from_utf8_lossy(&child.stdout),
                String::from_utf8_lossy(&child.stderr)
            );
        }
        if let Some(dir) = std::env::var_os("ENGINE_TLC_POLL_RESULTS") {
            std::fs::write(
                std::path::Path::new(&dir).join("polls"),
                polls.len().to_string(),
            )
            .unwrap();
        }
        return;
    };

    let observation = polls[index.parse::<usize>().unwrap()];
    let mut f = Fixture::new().await;
    if matches!(observation, Poll::Depth(_)) {
        f.chain.policy = FinalityPolicy::Depth { confirmations: 2 };
    }
    let dir = std::env::temp_dir().join(format!("observation-{}", uuid::Uuid::new_v4()));
    let path = dir.join("authority.sqlite");
    let namespace = Some(f.namespace.replace(':', "_"));
    let url = std::env::var("TEST_REDIS_URL").unwrap();
    RecoveryJournal::initialize(&path, &url, namespace.clone())
        .await
        .unwrap();
    let journal = RecoveryJournal::open(&path, &url, namespace).await.unwrap();
    recovery::install(journal.clone()).unwrap();
    let (worker, request) = submitted_eoa(&f).await;
    let payload = serde_json::to_value(request).unwrap();
    let fingerprint = recovery::admission_fingerprint("eoa", &payload).unwrap();
    journal
        .reserve_admission("eoa", "intent", &fingerprint, payload)
        .await
        .unwrap();
    journal.before_broadcast("eoa", "intent", &format!("evm:31337:{:#x}:0", Address::ZERO),
        json!({"transactionHash":B256::repeat_byte(1),"signedTransaction":"exact-signed-attempt"}))
        .await.unwrap();

    // For each finalized-policy settling trace first include the SAME hash in a block with
    // the opposite execution result, then drop that block before finality.
    if let Poll::Finalized(row) = observation
        && row[5] != "none"
    {
        let prior = if row[0] == "A" { "B" } else { "A" };
        for prefix in [[prior, prior, "none", "none", "none", "none"], ["none"; 6]] {
            assert!(finalized.contains(&prefix));
            poll(&f, &worker, &journal, Poll::Finalized(prefix)).await;
        }
    }
    poll(&f, &worker, &journal, observation).await;
    f.cleanup().await;
    std::fs::remove_dir_all(dir).unwrap();
    println!("checked poll {index}.");
}
