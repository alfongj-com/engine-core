//! Apply every projected PoolRotation restart decision to real admitted rows.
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

async fn check_history(evm: bool, cases: &[[u8; 5]]) {
    let kind = if evm { "eoa" } else { "solana" };
    let f = Fixture::fresh();
    f.initialize().await;
    let path = f.path.with_file_name("a.json");
    let members = [
        member(&path, evm),
        member(&f.path.with_file_name("b.json"), evm),
    ];
    let journal = f.open().await;
    let ids = ["first", "second"];
    let [a, b, ..] = cases[0];
    let mut before = vec![];
    for (id, phase) in ids.into_iter().zip([a, b]) {
        if phase != 0 {
            assert!(phase <= 4);
            let payload = &members[usize::from((phase - 1) % 2)].payload;
            admit(&journal, kind, id, payload.clone()).await;
            if phase >= 3 {
                // Represent a completed intent by a durable, no-attempt terminal.
                let error = json!({"message":"permanent"});
                if evm {
                    journal
                        .record_eoa_preparation_failure(id, payload, error)
                        .await
                } else {
                    journal
                        .record_solana_preparation_failure(id, payload, error)
                        .await
                }
                .unwrap()
                .unwrap();
            }
        }
        before.push(serde_json::to_value(journal.admission(kind, id).await.unwrap()).unwrap());
    }
    drop(journal);

    let journal = f.open().await;
    assert_eq!(cases.len(), 9);
    for &[_, _, x, y, allowed] in cases {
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
        assert_eq!(u8::from(accepted), allowed, "{kind} {a} {b} {x} {y}");
        let snapshot = journal
            .pool_activity(pools.addresses_for("pay").unwrap())
            .await;
        if accepted {
            let view = snapshot.unwrap();
            assert_eq!(view.uninstalled_quarantined, 0);
            let report = if evm { view.evm } else { view.solana };
            for (i, mode) in [x, y].into_iter().enumerate() {
                let count = [a, b]
                    .into_iter()
                    .filter(|&p| usize::from(p) == i + 1)
                    .count();
                let expected = (mode != 0).then_some(MemberActivity {
                    draining: mode == 1,
                    admitted: count as u64,
                    attempted: 0,
                    quarantined: 0,
                });
                assert_eq!(report.get(&members[i].address), expected.as_ref());
            }
        } else {
            assert!(matches!(snapshot, Err(RecoveryError::Storage)));
        }
        for (id, expected) in ids.into_iter().zip(&before) {
            let actual = serde_json::to_value(journal.admission(kind, id).await.unwrap()).unwrap();
            assert!(actual == *expected, "activation changed {id}");
        }
    }
    drop(journal);
    f.cleanup(&[]).await;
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
            check_history(evm, group).await;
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
