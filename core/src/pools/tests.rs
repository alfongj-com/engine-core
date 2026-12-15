use super::*;
use crate::{credentials::SigningCredential, execution_options::solana::SolanaChainId};
use serde_json::json;
use solana_signer::Signer;
use std::{fs, path::PathBuf};

struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("engine-pool-{}", uuid::Uuid::new_v4()));
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(&path).unwrap();
        Self(path)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn cli_roundtrip_is_private_and_extending_never_reassigns_a_pin() {
    let dir = Temp::new();
    let original = dir.0.join("a.pool.json");
    let next = dir.0.join("b.pool.json");
    let public = SignerPools::generate(&original, "pay", 4, 3, None).unwrap();
    assert_eq!(public[0].evm.len(), 4);
    assert_eq!(public[0].solana.len(), 3);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(&original).unwrap().permissions().mode() & 0o077,
            0
        );
    }
    let bytes = fs::read(&original).unwrap();
    assert!(SignerPools::generate(&original, "pay", 1, 1, None).is_err());
    let pool = SignerPools::read(&original).unwrap();
    let extended = SignerPools::generate(&next, "pay", 2, 3, Some(&original)).unwrap();
    assert_eq!(fs::read(&original).unwrap(), bytes);
    let new = SignerPools::read(&next).unwrap();
    assert_eq!(extended, new.addresses());
    let public_json = serde_json::to_string(&extended).unwrap();
    let cluster = SolanaChainId::SolanaLocal;
    let mut differences = [0, 0];
    for i in 0..256 {
        let id = format!("invoice-{i}");
        let evm = pool.select_evm("pay", 1, &id, None).unwrap();
        let sol = pool.select_solana("pay", cluster, &id, None).unwrap();
        let native = pool.evm("pay", &evm).unwrap();
        let payer = pool.solana("pay", &sol).unwrap();
        assert_eq!(native.address(), evm);
        assert_eq!(payer.pubkey(), sol);
        differences[0] += usize::from(new.select_evm("pay", 1, &id, None).unwrap() != evm);
        differences[1] += usize::from(new.select_solana("pay", cluster, &id, None).unwrap() != sol);
        assert_eq!(new.select_evm("pay", 1, &id, Some(evm)).unwrap(), evm);
        assert_eq!(
            new.select_solana("pay", cluster, &id, Some(sol)).unwrap(),
            sol
        );
        let refs = [
            SigningCredential::EvmPool {
                pool: "pay".into(),
                address: evm,
                finality: crate::finality::FinalityPolicy::Finalized,
            },
            SigningCredential::SolanaPool {
                pool: "pay".into(),
                public_key: sol,
            },
        ];
        let output = format!(
            "{public_json}{} {refs:?}",
            serde_json::to_string(&refs).unwrap()
        );
        assert!(!output.contains(&alloy::hex::encode(native.to_bytes())));
        assert!(!output.contains(&serde_json::to_string(&payer.to_bytes().to_vec()).unwrap()));
    }
    assert!(differences.iter().all(|&n| n > 0));
    assert!(new.select_evm("pay", 1, "x", Some(Address::ZERO)).is_err());
    assert!(
        new.select_solana("pay", cluster, "x", Some(Pubkey::default()))
            .is_err()
    );
    assert!(new.select_evm("missing", 1, "x", None).is_err());
}

#[test]
fn order_is_irrelevant_and_sequential_external_ids_spread_across_signers() {
    let dir = Temp::new();
    let path = dir.0.join("pay.pool.json");
    SignerPools::generate(&path, "pay", 8, 0, None).unwrap();
    let original = SignerPools::read(&path).unwrap();
    let mut doc: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    doc["pools"][0]["evm"].as_array_mut().unwrap().reverse();
    fs::write(&path, serde_json::to_vec(&doc).unwrap()).unwrap();
    let reordered = SignerPools::read(&path).unwrap();
    let mut histogram = BTreeMap::new();
    for id in 0..8_192 {
        let id = id.to_string();
        let signer = original.select_evm("pay", 1, &id, None).unwrap();
        assert_eq!(signer, reordered.select_evm("pay", 1, &id, None).unwrap());
        *histogram.entry(signer).or_insert(0) += 1;
    }
    assert_eq!(histogram.len(), 8);
    assert!(histogram.values().all(|n| (880..=1168).contains(n)));
    assert!(
        original
            .select_solana("pay", SolanaChainId::SolanaLocal, "x", None)
            .is_err()
    );
    assert_ne!(hash("pay", "evm:10", "1"), hash("pay", "evm:1", "01"));
}

#[test]
fn invalid_duplicate_unreadable_and_oversized_configurations_fail_closed() {
    let dir = Temp::new();
    let path = dir.0.join("test.pool.json");
    assert!(SignerPools::generate(&path, "x", 257, 0, None).is_err());
    assert!(SignerPools::generate(&path, "x", 0, 0, None).is_err());
    for name in [
        "",
        "*.x",
        "../x",
        "a b",
        "x/y",
        "_foo",
        "🦄",
        &"a".repeat(65),
    ] {
        assert!(SignerPools::generate(&path, name, 1, 1, None).is_err());
    }
    SignerPools::generate(&path, "x", 1, 1, None).unwrap();
    let original: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let pool = original["pools"][0].clone();
    let sentinel = "PRIVATE_INVALID_BYTES_MUST_NOT_ESCAPE";
    let mut changed = Keypair::new().to_bytes().to_vec();
    changed[40] ^= 1;
    for bad in [
        json!({"version": 2, "pools":[pool]}),
        json!({"version": 1, "pools":[pool, pool]}),
        json!({"version": 1, "pools":[pool, {"name":"y","evm":pool["evm"]}]}),
        json!({"version": 1, "pools":[pool, {"name":"y","solana":pool["solana"]}]}),
        json!({"version": 1, "pools":[{"name":"x","solana":[changed]}]}),
        json!({"version": 1, "pools":[{"name":"x","evm":[sentinel]}]}),
        json!({"version": 1, "pools":[pool], "secret":sentinel}),
    ] {
        fs::write(&path, serde_json::to_vec(&bad).unwrap()).unwrap();
        let err = SignerPools::read(&path).err().expect("must reject");
        assert!(!format!("{err} {err:?}").contains(sentinel));
    }
    fs::write(&path, vec![b' '; 4 * 1024 * 1024 + 1]).unwrap();
    assert!(SignerPools::read(&path).is_err());
    #[cfg(unix)]
    {
        use std::os::unix::fs::{PermissionsExt, symlink};
        fs::write(&path, serde_json::to_vec(&original).unwrap()).unwrap();
        symlink(&path, dir.0.join("link")).unwrap();
        assert!(SignerPools::read(&dir.0.join("link")).is_err());
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(SignerPools::read(&path).is_err());
    }
}

#[test]
fn every_combination_of_eligible_draining_and_missing_keys_routes_by_identity() {
    // Three installed-or-absent keys per family, including empty and
    // entirely draining subsets. Files retain creation order. Routing
    // uses canonical byte order and the eligible subset only.
    let dir = Temp::new();
    let path = dir.0.join("roster.pool.json");
    SignerPools::generate(&path, "pay", 3, 3, None).unwrap();
    let all: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let keys = &all["pools"][0];
    let evm: Vec<_> = keys["evm"]
        .as_array()
        .unwrap()
        .iter()
        .map(|k| {
            k.as_str()
                .unwrap()
                .parse::<Secp256k1Signer>()
                .unwrap()
                .address()
        })
        .collect();
    let sol: Vec<_> = keys["solana"]
        .as_array()
        .unwrap()
        .iter()
        .map(|bytes| {
            let wire: Vec<u8> = serde_json::from_value(bytes.clone()).unwrap();
            Keypair::try_from(wire.as_slice()).unwrap().pubkey()
        })
        .collect();
    let cluster = SolanaChainId::SolanaLocal;
    for mask in 0..729 {
        let state = |i: usize| (mask / [1, 3, 9, 27, 81, 243][i]) % 3;
        let mut roster = json!({"name":"pay","evm":[],"solana":[],"draining":[]});
        let mut next_evm = vec![];
        let mut next_sol = vec![];
        for i in 0..6 {
            let (family, key) = if i < 3 {
                ("evm", evm[i].to_string())
            } else {
                ("solana", sol[i - 3].to_string())
            };
            if state(i) > 0 {
                roster[family]
                    .as_array_mut()
                    .unwrap()
                    .push(keys[family][i % 3].clone());
            }
            match state(i) {
                2 => roster["draining"].as_array_mut().unwrap().push(json!(key)),
                1 if i < 3 => next_evm.push(evm[i]),
                1 => next_sol.push(sol[i - 3]),
                _ => {}
            }
        }
        let file = json!({"version":1,"pools":[roster]});
        fs::write(&path, serde_json::to_vec(&file).unwrap()).unwrap();
        let installed = SignerPools::read(&path);
        if mask == 0 {
            assert!(installed.is_err());
            continue;
        }
        let installed = installed.unwrap();
        let public = &installed.addresses()[0];
        for i in 0..3 {
            assert_eq!(
                installed.select_evm("pay", 1, "retry", Some(evm[i])).ok(),
                (state(i) != 0).then_some(evm[i])
            );
            assert_eq!(
                installed
                    .select_solana("pay", cluster, "retry", Some(sol[i]))
                    .ok(),
                (state(i + 3) != 0).then_some(sol[i])
            );
            assert_eq!(public.draining.contains(&evm[i].to_string()), state(i) == 2);
            assert_eq!(
                public.draining.contains(&sol[i].to_string()),
                state(i + 3) == 2
            );
        }
        next_evm.sort();
        next_sol.sort();
        for n in 0..16 {
            let id = format!("fresh-{n}");
            let index = |chain: &str, len: usize| {
                ((u128::from(hash("pay", chain, &id)) * len as u128) >> 64) as usize
            };
            let sender = next_evm.get(index("evm:1", next_evm.len())).copied();
            let payer = next_sol.get(index("solana:local", next_sol.len())).copied();
            assert_eq!(installed.select_evm("pay", 1, &id, None).ok(), sender);
            assert_eq!(
                installed.select_solana("pay", cluster, &id, None).ok(),
                payer
            );
        }
    }
}

#[test]
fn invalid_draining_lists_never_hide_missing_or_repeated_members() {
    let dir = Temp::new();
    let path = dir.0.join("test.pool.json");
    let roster = SignerPools::generate(&path, "one", 1, 1, None).unwrap();
    let mut file: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let address = &roster[0].evm[0];
    let payer = &roster[0].solana[0];
    for invalid in [
        json!([payer, payer]),
        json!([address, address.to_lowercase()]),
        json!([Address::ZERO.to_string()]),
        json!([Pubkey::default().to_string()]),
        json!([address, "bad id"]),
        json!(null),
        json!(true),
        json!([["key"]]),
    ] {
        file["pools"][0]["draining"] = invalid;
        fs::write(&path, serde_json::to_vec(&file).unwrap()).unwrap();
        assert!(SignerPools::read(&path).is_err());
    }
}

#[tokio::test]
async fn type_four_never_uses_or_authorizes_an_installed_pool_member() {
    use crate::signer::{AccountSigner, EoaSigner, EoaSigningOptions};
    use crate::transaction::validate_direct_authorizations;
    use alloy::{
        consensus::{TxEip7702, TypedTransaction},
        eips::eip7702::Authorization,
        primitives::U256,
        signers::{SignerSync, local::PrivateKeySigner},
    };

    // The pool registry and environment are immutable for the lifetime of a process.
    const CHILD: &str = "ENGINE_TEST_AUTHORITY_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "pools::tests::type_four_never_uses_or_authorizes_an_installed_pool_member",
            ])
            .env(CHILD, "1")
            .env("ENGINE_PRIVATE_KEY", "11".repeat(32))
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    let dir = Temp::new();
    let path = dir.0.join("test.json");
    SignerPools::generate(&path, "pay", 2, 0, None).unwrap();
    let mut pools = SignerPools::read(&path).unwrap();
    let member = pools.0.get_mut("pay").unwrap().eligible_evm.pop().unwrap();
    let key = pools.evm("pay", &member).unwrap();
    install(pools).unwrap();
    let env = SigningCredential::environment()
        .unwrap()
        .local_signer()
        .unwrap();
    let other = PrivateKeySigner::random();
    let auth = Authorization {
        chain_id: U256::ZERO,
        address: Address::repeat_byte(5),
        nonce: 1,
    };
    for local in [key, env] {
        let sig = local.sign_hash_sync(&auth.signature_hash()).unwrap();
        let signed = auth.clone().into_signed(sig);
        assert!(validate_direct_authorizations(other.address(), &[signed], false).is_err());
    }
    let sig = other.sign_hash_sync(&auth.signature_hash()).unwrap();
    let tx = TypedTransaction::Eip7702(TxEip7702 {
        authorization_list: vec![auth.into_signed(sig)],
        chain_id: 31337,
        ..Default::default()
    });
    let signer = EoaSigner::new(thirdweb_core::iaw::IAWClient::new("http://127.0.0.1:1").unwrap());
    let result = signer
        .sign_transaction(
            EoaSigningOptions {
                from: member,
                chain_id: Some(31337),
            },
            &tx,
            &SigningCredential::EvmPool {
                pool: "pay".into(),
                address: member,
                finality: crate::finality::FinalityPolicy::Finalized,
            },
        )
        .await;
    assert!(
        matches!(result,Err(EngineError::ValidationError{message}) if message.contains("type-4"))
    );
}

#[test]
#[cfg(unix)]
fn key_publication_requires_a_private_parent_and_has_exactly_one_winner() {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let dir = Temp::new();
    let output = dir.0.join("keys.pool.json");
    fs::set_permissions(&dir.0, fs::Permissions::from_mode(0o750)).unwrap();
    assert!(SignerPools::generate(&output, "pay", 1, 1, None).is_err());
    assert!(!output.exists());
    fs::set_permissions(&dir.0, fs::Permissions::from_mode(0o700)).unwrap();
    let other = Temp::new();
    let link = other.0.join("link");
    symlink(&dir.0, &link).unwrap();
    assert!(SignerPools::generate(&link.join("keys.pool.json"), "pay", 1, 1, None).is_err());
    assert!(!output.exists());
    let barrier = std::sync::Barrier::new(4);
    let winners = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..4)
            .map(|_| {
                scope.spawn(|| {
                    barrier.wait();
                    SignerPools::generate(&output, "pay", 1, 1, None)
                })
            })
            .collect();
        workers
            .into_iter()
            .filter_map(|w| w.join().unwrap().ok())
            .collect::<Vec<_>>()
    });
    assert_eq!(winners.len(), 1);
    assert_eq!(SignerPools::read(&output).unwrap().addresses(), winners[0]);
    assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 1);
}
