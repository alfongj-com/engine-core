//! Replay restart decisions from PoolRotation and all durable phase pairs from PoolViews.
use super::{
    tests::{Fixture, admit},
    *,
};
use crate::{credentials::SigningCredential, finality::FinalityPolicy, pools::SignerPools};
use serde_json::json;
use std::collections::HashMap;

// One key of each family per file avoids assuming the private file order
// matches the canonical sort order of the public address list.
struct Member {
    address: String,
    keys: Value,
    payload: Value,
}

fn member(path: &Path, evm: bool) -> Member {
    let public = SignerPools::generate(path, "pay", 1, 1, None).unwrap();
    let keys: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    let (address, payload) = if evm {
        let address = public[0].evm[0].clone();
        let credential = SigningCredential::EvmPool {
            pool: "pay".into(),
            address: address.parse().unwrap(),
            finality: FinalityPolicy::Finalized,
        };
        (
            address,
            json!({"signingCredential":credential, "chainId":u64::MAX, "rpcCredentials":"Configured"}),
        )
    } else {
        let address = public[0].solana[0].clone();
        let credential = SigningCredential::SolanaPool {
            pool: "pay".into(),
            public_key: address.parse().unwrap(),
        };
        (address, json!({"signingCredential":credential}))
    };
    Member {
        address,
        payload,
        keys: keys["pools"][0].clone(),
    }
}

fn proposal(path: &Path, evm: bool, pair: &[Member; 2], modes: [u8; 2]) -> SignerPools {
    let (family, other) = if evm {
        ("evm", "solana")
    } else {
        ("solana", "evm")
    };
    // Leave an unrelated signer in each pool to make even the empty
    // projected roster a valid file. Move every absent key into "refund"
    // to ensure availability under another name never satisfies a live pin.
    let mut pools = [json!({"name":"pay"}), json!({"name":"refund"})];
    let mut draining = vec![];
    for (i, m) in pair.iter().enumerate() {
        pools[i][other] = m.keys[other].clone();
        pools[i][family] = json!([]);
    }
    for (m, mode) in pair.iter().zip(modes) {
        let owner = match mode {
            0 => 1,
            1 => {
                draining.push(&m.address);
                0
            }
            2 => 0,
            _ => panic!("unknown member mode"),
        };
        pools[owner][family]
            .as_array_mut()
            .unwrap()
            .push(m.keys[family][0].clone());
    }
    pools[0]["draining"] = json!(draining);
    // Overwrite only the private test fixture created with mode 0600.
    fs::write(
        path,
        serde_json::to_vec(&json!({"version": 1, "pools": pools})).unwrap(),
    )
    .unwrap();
    SignerPools::read(path).unwrap()
}

const IDS: [&str; 2] = ["first", "second"];
type History = [(usize, Phase); 2];

async fn seed(journal: &Arc<RecoveryJournal>, kind: &str, id: &str, member: &Member, phase: Phase) {
    if phase == Phase::Missing {
        return;
    }
    let mut payload = member.payload.clone();
    payload["transactionId"] = json!(id);
    let evm = kind == "eoa";
    if evm {
        payload["from"] = json!(member.address);
    } else {
        payload["transaction"] = json!({"executionOptions":{"chainId":"solana:local"}});
    }
    admit(journal, kind, id, payload.clone()).await;
    if phase == Phase::Ready {
        return;
    }
    if phase == Phase::Rejected {
        let error = json!({"message":"permanent"});
        let saved = if evm {
            journal
                .record_eoa_preparation_failure(id, &payload, error)
                .await
        } else {
            journal
                .record_solana_preparation_failure(id, &payload, error)
                .await
        };
        assert!(saved.unwrap().is_some());
        return;
    }
    let n = 1 + u8::from(id == "second");
    let (key, wire, evidence) = if evm {
        let hash = alloy::primitives::B256::repeat_byte(n);
        (
            format!("evm:{}:{}:{n}", u64::MAX, member.address.to_lowercase()),
            json!({"transactionHash":hash,"signedTransaction":id}),
            json!({"chainId":u64::MAX,"transactionHash":hash,"outcome":"success",
                   "finality":{"blockNumber":10,"blockHash":"block","checkpointNumber":20,
                   "checkpointHash":"checkpoint","policy":{"mode":"finalized"}}}),
        )
    } else {
        let sig = solana_signature::Signature::from([n; 64]).to_string();
        (
            format!("solana:solana:local:{sig}"),
            json!({"chainId":"solana:local","signature":sig,
                    "attempt":{"signature":sig,"signed_transaction":id}}),
            json!({"chainId":"solana:local","signature":sig,"slot":9,
                   "commitment":"finalized","outcome":"success"}),
        )
    };
    journal
        .before_broadcast(kind, id, &key, wire)
        .await
        .unwrap();
    if phase == Phase::Settled {
        journal.record_terminal(kind, id, evidence).await.unwrap();
    }
}

async fn check_history(evm: bool, history: History, cases: &[[u8; 3]]) {
    let kind = if evm { "eoa" } else { "solana" };
    let f = Fixture::fresh();
    f.initialize().await;
    let path = f.path.with_file_name("a.json");
    let members = [
        member(&path, evm),
        member(&f.path.with_file_name("b.json"), evm),
    ];
    // Recovery quarantines all attempted work. Bind any other live
    // attempts after the recovery, before the restart under test.
    let held = history.iter().filter(|r| r.1 == Phase::Quarantined).count();
    let ns = format!("recovered_{}", uuid::Uuid::new_v4().simple());
    let open = async || {
        if held == 0 {
            f.open().await
        } else {
            RecoveryJournal::open(&f.path, &f.url, Some(ns.clone()))
                .await
                .unwrap()
        }
    };
    if held > 0 {
        let journal = f.open().await;
        for (id, (i, phase)) in IDS.into_iter().zip(history) {
            if phase == Phase::Quarantined {
                seed(&journal, kind, id, &members[i], phase).await;
            }
        }
        journal.close_and_drain().await;
        drop(journal);
        let recovery = RecoveryJournal::recover(&f.path, &f.url, Some(ns.clone()))
            .await
            .unwrap();
        assert_eq!(recovery.quarantined, held as u64);
    }
    let journal = open().await;
    let mut before = vec![];
    for (id, (i, phase)) in IDS.into_iter().zip(history) {
        if phase != Phase::Quarantined {
            seed(&journal, kind, id, &members[i], phase).await;
        }
        let saved = journal.admission(kind, id).await.unwrap();
        let actual = saved
            .as_ref()
            .map_or(Phase::Missing, |r| r.state.phase(r.replay_key.is_some()));
        assert_eq!(actual, phase);
        before.push(serde_json::to_value(saved).unwrap());
    }
    journal.close_and_drain().await;
    drop(journal);
    let journal = open().await;
    assert_eq!(cases.len(), 9);
    for &[x, y, allowed] in cases {
        let pools = proposal(&path, evm, &members, [x, y]);
        let policies = HashMap::from([(u64::MAX, FinalityPolicy::Finalized)]);
        let accepted = match journal.check_execution_config(&pools, policies).await {
            Ok(()) => true,
            Err(RecoveryError::RecoveryRequired(reason))
                if reason.contains("missing pool signer") =>
            {
                false
            }
            Err(error) => panic!("unexpected activation error: {error}"),
        };
        assert_eq!(u8::from(accepted), allowed, "{kind} {history:?} {x} {y}");
        let snapshot = journal
            .pool_activity(pools.addresses_for("pay").unwrap())
            .await;
        if accepted {
            let view = snapshot.unwrap();
            let report = if evm { view.evm } else { view.solana };
            let mut absent = 0;
            for (i, mode) in [x, y].into_iter().enumerate() {
                let count = |phase| history.iter().filter(|r| **r == (i, phase)).count() as u64;
                let expected = (mode != 0).then_some(MemberActivity {
                    draining: mode == 1,
                    admitted: count(Phase::Ready),
                    attempted: count(Phase::Bound),
                    quarantined: count(Phase::Quarantined),
                });
                if mode == 0 {
                    absent += count(Phase::Quarantined);
                }
                assert_eq!(report.get(&members[i].address), expected.as_ref());
            }
            assert_eq!(view.uninstalled_quarantined, absent);
        } else {
            assert!(matches!(snapshot, Err(RecoveryError::Storage)));
        }
        for (id, expected) in IDS.into_iter().zip(&before) {
            let actual = serde_json::to_value(journal.admission(kind, id).await.unwrap()).unwrap();
            assert!(actual == *expected, "activation changed {id}");
        }
    }
    drop(journal);
    if held == 0 {
        f.cleanup(&[]).await
    } else {
        f.cleanup(&[&ns]).await
    }
}

fn restart_row(id: u8) -> (usize, Phase) {
    match id {
        0 => (0, Phase::Missing),
        1 | 2 => (usize::from(id - 1), Phase::Ready),
        3 | 4 => (usize::from(id - 3), Phase::Rejected),
        _ => panic!("unknown roster assignment"),
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn projected_restarts() {
    let cases: Vec<[u8; 5]> =
        serde_json::from_str(include_str!("../../../formal/rotation-observations.json")).unwrap();
    assert_eq!(cases.len(), 225);
    let mut counts = [0, 0];
    for (evm, count) in [true, false].into_iter().zip(&mut counts) {
        for group in cases.chunk_by(|a, b| a[..2] == b[..2]) {
            let [a, b, ..] = group[0];
            let modes: Vec<_> = group
                .iter()
                .map(|&[_, _, x, y, allowed]| [x, y, allowed])
                .collect();
            check_history(evm, [restart_row(a), restart_row(b)], &modes).await;
            *count += group.len();
        }
    }
    if let Some(dir) = std::env::var_os("ENGINE_TLC_ROTATION") {
        fs::write(
            Path::new(&dir).join("restarts"),
            format!("{} {}", counts[0], counts[1]),
        )
        .unwrap();
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn projected_custody() {
    let cases: Vec<[u8; 6]> =
        serde_json::from_str(include_str!("../../../formal/custody-observations.json")).unwrap();
    assert_eq!(cases.len(), 100);
    let phase = |n: u8| {
        [
            Phase::Ready,
            Phase::Bound,
            Phase::Rejected,
            Phase::Settled,
            Phase::Quarantined,
        ][usize::from(n)]
    };
    let mut counts = [0, 0];
    for [family, second, a, b, first_needed, second_needed] in cases {
        let history = [(0, phase(a)), (usize::from(second - 1), phase(b))];
        let mut modes = vec![];
        for x in 0..=2 {
            for y in 0..=2 {
                let allowed = (first_needed == 0 || x != 0) && (second_needed == 0 || y != 0);
                modes.push([x, y, u8::from(allowed)]);
            }
        }
        check_history(family == 0, history, &modes).await;
        counts[usize::from(family)] += modes.len();
    }
    assert_eq!(counts, [450, 450]);
    if let Some(dir) = std::env::var_os("ENGINE_TLC_STATUS_RESULTS") {
        fs::write(
            Path::new(&dir).join("custody"),
            format!("{} {}", counts[0], counts[1]),
        )
        .unwrap();
    }
}
