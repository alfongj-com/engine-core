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
