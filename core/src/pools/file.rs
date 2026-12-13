//! Versioned private JSON file. No raw file contents, key paths, parse errors
//! or secret bytes are forwarded to errors, tracing or public output.
use super::*;
use serde::Deserialize;
use solana_signer::Signer;
use std::{
    collections::HashSet,
    fs::{File, OpenOptions},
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

impl Config {
    fn read(path: &Path) -> Result<Self, EngineError> {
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
                let signer = key
                    .parse::<Secp256k1Signer>()
                    .map_err(|_| invalid("Invalid EVM private key in signer pool"))?;
                if !addresses.insert(signer.address()) {
                    return Err(invalid("Repeated EVM signer in pool configuration"));
                }
                pool.evm.insert(signer.address(), signer);
            }
            for bytes in &keys.solana {
                let keypair = Keypair::try_from(bytes.as_slice()).map_err(|_| {
                    invalid("Expected a valid 64-byte Solana keypair in signer pool")
                })?;
                if !payers.insert(keypair.pubkey()) {
                    return Err(invalid("Repeated Solana signer in pool configuration"));
                }
                pool.solana.insert(keypair.pubkey(), keypair);
            }
            pools.0.insert(keys.name.clone(), pool);
        }
        Ok(pools)
    }

    fn write_new(&self, path: &Path) -> Result<(), EngineError> {
        let bytes = Zeroizing::new(serde_json::to_vec(self).map_err(|_| invalid_file())?);
        if bytes.len() as u64 >= MAX_FILE_BYTES {
            return Err(invalid_file());
        }
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(path).map_err(|_| {
            invalid("Cannot create pool file. Use a new path in an existing private directory")
        })?;
        let failed = |_| invalid("Pool file write or sync failed. Do not fund the output");
        file.write_all(&bytes).map_err(failed)?;
        file.write_all(b"\n").map_err(failed)?;
        file.sync_all().map_err(failed)?;
        #[cfg(unix)]
        {
            let parent = path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            File::open(parent)
                .and_then(|directory| directory.sync_all())
                .map_err(failed)?;
        }
        Ok(())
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
                pools: vec![Keys {
                    name: name.into(),
                    evm: vec![],
                    solana: vec![],
                }],
            }
        };
        let keys = config
            .pools
            .iter_mut()
            .find(|keys| keys.name == name)
            .ok_or_else(|| invalid("Choose an existing pool to extend"))?;
        check_counts(keys.evm.len() + evm, keys.solana.len() + solana)?;
        for _ in 0..evm {
            let signer = Secp256k1Signer::random();
            keys.evm
                .push(alloy::hex::encode_prefixed(signer.to_bytes()));
        }
        for _ in 0..solana {
            keys.solana.push(Keypair::new().to_bytes().to_vec());
        }
        let public = config.load()?.addresses();
        config.write_new(path)?;
        // Publish addresses for funding only after the persisted keys roundtrip.
        if Self::read(path)?.addresses() != public {
            return Err(invalid("Pool verification failed. Do not fund the output"));
        }
        Ok(public)
    }
}
