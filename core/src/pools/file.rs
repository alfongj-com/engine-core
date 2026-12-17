//! Versioned private JSON file. No raw file contents, key paths, parse errors
//! or secret bytes are forwarded to errors, tracing or public output.
use super::*;
use serde::Deserialize;
use solana_signer::Signer;
use std::{
    collections::{BTreeSet, HashSet},
    fs::OpenOptions,
    io::{Read, Write},
    path::Path,
};
use zeroize::{Zeroize, Zeroizing};

const MAX_FILE_BYTES: u64 = 4 * 1024 * 1024;
const MAX_POOLS: usize = 32;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    version: u32,
    pools: Vec<Keys>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Keys {
    name: String,
    #[serde(default)]
    evm: Vec<String>,
    #[serde(default)]
    solana: Vec<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    draining: Vec<String>,
}

impl Drop for Keys {
    fn drop(&mut self) {
        self.evm.zeroize();
        self.solana.zeroize();
    }
}

fn invalid_file() -> EngineError {
    invalid("Expected a readable private signer pool JSON file (version 1, at most 4 MiB)")
}

fn check_counts(evm: usize, solana: usize) -> Result<(), EngineError> {
    if evm > MAX_MEMBERS || solana > MAX_MEMBERS || (evm == 0 && solana == 0) {
        return Err(invalid(
            "A pool must have at least one signer and at most 256 per chain family",
        ));
    }
    Ok(())
}

fn canonical_member(value: &str) -> Result<String, EngineError> {
    let invalid_address = || invalid("Expected a public EVM address or Solana public key");
    if value.starts_with("0x") {
        return value
            .parse::<Address>()
            .map(|k| k.to_string())
            .map_err(|_| invalid_address());
    }
    value
        .parse::<Pubkey>()
        .map(|k| k.to_string())
        .map_err(|_| invalid_address())
}

fn evm_signer(key: &str) -> Result<Secp256k1Signer, EngineError> {
    key.parse::<Secp256k1Signer>()
        .map_err(|_| invalid("Invalid EVM private key in signer pool"))
}

fn solana_payer(bytes: &[u8]) -> Result<Keypair, EngineError> {
    Keypair::try_from(bytes)
        .map_err(|_| invalid("Expected a valid 64-byte Solana keypair in signer pool"))
}

impl Keys {
    fn change(
        &mut self,
        members: &Pool,
        action: MemberChange,
        addresses: &[String],
    ) -> Result<(), EngineError> {
        use routing::{MemberState::*, transition};
        if addresses.is_empty() || addresses.len() > self.evm.len() + self.solana.len() {
            return Err(invalid(
                "Select one or more distinct members of the named pool",
            ));
        }
        let mut draining: BTreeSet<_> = members.draining.iter().cloned().collect();
        let installed: HashSet<_> = members
            .evm
            .keys()
            .map(ToString::to_string)
            .chain(members.solana.keys().map(ToString::to_string))
            .collect();
        let mut selected = HashSet::new();
        for address in addresses {
            let key = canonical_member(address)?;
            if !installed.contains(&key) || !selected.insert(key.clone()) {
                return Err(invalid("Unknown or repeated member in the named pool"));
            }
            let current = if draining.contains(&key) {
                Draining
            } else {
                Eligible
            };
            match transition(current, action) {
                Some(Draining) => {
                    draining.insert(key);
                }
                Some(Eligible | Retired) => {
                    draining.remove(&key);
                }
                None => {
                    return Err(invalid(
                        "Drain an eligible member before resuming or retiring it",
                    ));
                }
            }
        }
        if action == MemberChange::Retire {
            // Private arrays follow file order, not canonical public order.
            // Identify each removal by deriving its address again.
            for i in (0..self.evm.len()).rev() {
                if selected.remove(&evm_signer(&self.evm[i])?.address().to_string()) {
                    self.evm.remove(i).zeroize();
                }
            }
            for i in (0..self.solana.len()).rev() {
                if selected.remove(&solana_payer(&self.solana[i])?.pubkey().to_string()) {
                    self.solana.remove(i).zeroize();
                }
            }
            if !selected.is_empty() {
                return Err(invalid_file());
            }
        }
        self.draining = draining.into_iter().collect();
        Ok(())
    }
}

impl Config {
    fn read(path: &Path) -> Result<Self, EngineError> {
        if !cfg!(unix) {
            return Err(invalid("Pool files require a supported Unix filesystem"));
        }
        let mut options = OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        }
        let file = options.open(path).map_err(|_| invalid_file())?;
        let metadata = file.metadata().map_err(|_| invalid_file())?;
        if !metadata.is_file() || metadata.len() > MAX_FILE_BYTES {
            return Err(invalid_file());
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if metadata.permissions().mode() & 0o077 != 0 {
                return Err(invalid(
                    "Signer pool file must be private. Set its mode to 0600 or 0400",
                ));
            }
        }
        let mut data = Zeroizing::new(Vec::with_capacity(metadata.len() as usize));
        file.take(MAX_FILE_BYTES + 1)
            .read_to_end(&mut data)
            .map_err(|_| invalid_file())?;
        if data.len() as u64 > MAX_FILE_BYTES {
            return Err(invalid_file());
        }
        serde_json::from_slice(&data).map_err(|_| invalid_file())
    }

    fn load(&self) -> Result<SignerPools, EngineError> {
        if self.version != 1 || !(1..=MAX_POOLS).contains(&self.pools.len()) {
            return Err(invalid(
                "Expected version 1 with 1 to 32 named signer pools",
            ));
        }
        let mut pools = SignerPools::default();
        let (mut addresses, mut payers) = (HashSet::new(), HashSet::new());
        for keys in &self.pools {
            if !valid_name(&keys.name) || pools.0.contains_key(&keys.name) {
                return Err(invalid(
                    "Pool names must be unique and use 1 to 64 ASCII letters, digits, hyphens or underscores, starting with a letter or digit",
                ));
            }
            check_counts(keys.evm.len(), keys.solana.len())?;
            let mut pool = Pool::default();
            for key in &keys.evm {
                let signer = evm_signer(key)?;
                if !addresses.insert(signer.address()) {
                    return Err(invalid("Repeated EVM signer in pool configuration"));
                }
                pool.evm.insert(signer.address(), signer);
            }
            for bytes in &keys.solana {
                let keypair = solana_payer(bytes)?;
                if !payers.insert(keypair.pubkey()) {
                    return Err(invalid("Repeated Solana signer in pool configuration"));
                }
                pool.solana.insert(keypair.pubkey(), keypair);
            }
            let draining = keys
                .draining
                .iter()
                .map(|s| canonical_member(s))
                .collect::<Result<BTreeSet<_>, _>>()?;
            pool.eligible_evm = pool
                .evm
                .keys()
                .copied()
                .filter(|k| !draining.contains(&k.to_string()))
                .collect();
            pool.eligible_solana = pool
                .solana
                .keys()
                .copied()
                .filter(|k| !draining.contains(&k.to_string()))
                .collect();
            let excluded = pool.evm.len() + pool.solana.len()
                - pool.eligible_evm.len()
                - pool.eligible_solana.len();
            if draining.len() != keys.draining.len() || draining.len() != excluded {
                return Err(invalid(
                    "Unknown or repeated draining member in a signer pool",
                ));
            }
            pool.draining = draining.into_iter().collect();
            pools.0.insert(keys.name.clone(), pool);
        }
        Ok(pools)
    }

    fn publish(&self, path: &Path) -> Result<Vec<PoolAddresses>, EngineError> {
        let public = self.load()?.addresses();
        self.write_new(path, &public)?;
        Ok(public)
    }

    fn write_new(&self, path: &Path, expected: &[PoolAddresses]) -> Result<(), EngineError> {
        let bytes = Zeroizing::new(serde_json::to_vec(self).map_err(|_| invalid_file())?);
        if bytes.len() as u64 >= MAX_FILE_BYTES {
            return Err(invalid_file());
        }
        // A bare CLI filename refers to the current directory, which must
        // pass the same private-directory check as an absolute parent.
        let output = Path::new(".").join(path);
        crate::recovery::publish_private_path(&output, |staged, file| {
            file.write_all(&bytes)?;
            file.write_all(b"\n")?;
            file.sync_all()?;
            let verified = SignerPools::read(staged)
                .map_err(|_| crate::recovery::RecoveryError::Storage)?;
            if verified.addresses() != expected {
                return Err(crate::recovery::RecoveryError::Storage);
            }
            Ok(())
        }).map_err(|_| invalid(
            "Cannot publish pool file. Use a new path in a private 0700 directory on a local Unix filesystem. Do not fund an unverified output",
        ))
    }
}

impl SignerPools {
    pub fn read(path: &Path) -> Result<Self, EngineError> {
        Config::read(path)?.load()
    }

    /// With a source file, extend one existing pool. Always create a separate
    /// file. Keys are never taken on the command line or returned to stdout.
    pub fn generate(
        path: &Path,
        name: &str,
        evm: usize,
        solana: usize,
        source: Option<&Path>,
    ) -> Result<Vec<PoolAddresses>, EngineError> {
        Self::provision(path, name, evm, solana, source, source.is_none())
    }

    /// Provision a distinct pool in an existing private file.
    pub fn add(
        path: &Path,
        name: &str,
        evm: usize,
        solana: usize,
        source: &Path,
    ) -> Result<Vec<PoolAddresses>, EngineError> {
        Self::provision(path, name, evm, solana, Some(source), true)
    }

    fn provision(
        path: &Path,
        name: &str,
        evm: usize,
        solana: usize,
        source: Option<&Path>,
        create: bool,
    ) -> Result<Vec<PoolAddresses>, EngineError> {
        check_counts(evm, solana)?;
        if !valid_name(name) {
            return Err(invalid("Invalid signer pool name"));
        }
        let mut config = if let Some(source) = source {
            let config = Config::read(source)?;
            config.load()?;
            config
        } else {
            Config {
                version: 1,
                pools: vec![],
            }
        };
        if create {
            if config.pools.len() >= MAX_POOLS || config.pools.iter().any(|p| p.name == name) {
                return Err(invalid("Choose a new name and keep at most 32 pools"));
            }
            config.pools.push(Keys {
                name: name.into(),
                evm: vec![],
                solana: vec![],
                draining: vec![],
            });
        }
        let keys = config
            .pools
            .iter_mut()
            .find(|keys| keys.name == name)
            .ok_or_else(|| invalid("Choose an existing pool to extend"))?;
        check_counts(keys.evm.len() + evm, keys.solana.len() + solana)?;
        for _ in 0..evm {
            let signer = Secp256k1Signer::random();
            let secret = Zeroizing::new(signer.to_bytes().0);
            keys.evm.push(alloy::hex::encode_prefixed(&secret[..]));
        }
        for _ in 0..solana {
            let secret = Zeroizing::new(Keypair::new().to_bytes());
            keys.solana.push(secret.to_vec());
        }
        config.publish(path)
    }

    /// Create a proposed configuration without modifying the source file.
    /// Startup checks every live assignment against the resulting key set.
    pub fn change_members(
        path: &Path,
        name: &str,
        source: &Path,
        action: MemberChange,
        addresses: &[String],
    ) -> Result<Vec<PoolAddresses>, EngineError> {
        let mut config = Config::read(source)?;
        let installed = config.load()?;
        let members = installed.pool(name)?;
        let keys = config
            .pools
            .iter_mut()
            .find(|keys| keys.name == name)
            .ok_or_else(invalid_file)?;
        keys.change(members, action, addresses)?;
        config.publish(path)
    }
}

#[test]
#[cfg(unix)]
fn failed_staging_verification_never_publishes_keys() {
    let dir = std::env::temp_dir().join(format!("verify-{}", uuid::Uuid::new_v4()));
    use std::os::unix::fs::DirBuilderExt;
    std::fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
    let path = dir.join("original.pool.json");
    SignerPools::generate(&path, "pay", 1, 1, None).unwrap();
    let config = Config::read(&path).unwrap();
    let output = dir.join("rejected.pool.json");
    assert!(config.write_new(&output, &[]).is_err());
    assert!(!output.exists());
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);
    std::fs::remove_dir_all(dir).unwrap();
}
