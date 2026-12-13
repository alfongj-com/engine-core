//! Local EVM and Solana signer pools. Secrets are loaded once before workers
//! start. Only the pool name and the pinned public identity enter a request.
use crate::error::EngineError;
use alloy::{primitives::Address, signers::local::Secp256k1Signer};
use routing::{Assignment, MAX_MEMBERS, select};
use serde::Serialize;
use sha2::{Digest, Sha256};
use solana_keypair::Keypair;
use solana_pubkey::Pubkey;
use std::{collections::BTreeMap, sync::OnceLock};

mod file;
mod routing;

static INSTALLED: OnceLock<SignerPools> = OnceLock::new();

/// A process has a single immutable key set. Rotation is offline and checked
/// against every active durable assignment before starting execution.
pub fn install(pools: SignerPools) -> Result<(), EngineError> {
    INSTALLED
        .set(pools)
        .map_err(|_| EngineError::InternalError {
            message: "Signer pools already installed".into(),
        })
}

pub fn configured() -> Result<&'static SignerPools, EngineError> {
    INSTALLED
        .get()
        .ok_or_else(|| invalid("Signer pools are not configured"))
}

fn invalid(message: &str) -> EngineError {
    EngineError::ValidationError {
        message: message.into(),
    }
}

fn missing_member() -> EngineError {
    invalid(
        "The admitted signer is missing from its pool. Restore the original key before resuming this transaction",
    )
}

pub fn valid_name(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && name.as_bytes()[0].is_ascii_alphanumeric()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

#[derive(Default)]
pub struct SignerPools(BTreeMap<String, Pool>);

#[derive(Default)]
struct Pool {
    evm: BTreeMap<Address, Secp256k1Signer>,
    solana: BTreeMap<Pubkey, Keypair>,
}

/// The only representation exported by the CLI and HTTP discovery endpoint.
#[derive(Debug, Serialize, utoipa::ToSchema, PartialEq, Eq)]
pub struct PoolAddresses {
    pub name: String,
    pub evm: Vec<String>,
    pub solana: Vec<String>,
}

fn hash(name: &str, chain: &str, id: &str) -> u64 {
    let mut hash = Sha256::new();
    hash.update(b"engine-core/pool/v1");
    for value in [name, chain, id] {
        hash.update((value.len() as u64).to_be_bytes());
        hash.update(value.as_bytes());
    }
    let digest = hash.finalize();
    u64::from_be_bytes(
        digest[..8]
            .try_into()
            .expect("SHA-256 has at least eight bytes"),
    )
}

fn resolve<K: Ord + Copy, V>(
    members: &BTreeMap<K, V>,
    name: &str,
    chain: &str,
    id: &str,
    pin: Option<K>,
) -> Result<K, EngineError> {
    let assignment = match pin {
        Some(key) => Assignment::Pinned(members.keys().position(|member| *member == key)),
        None => Assignment::Fresh(hash(name, chain, id)),
    };
    let index = select(members.len(), assignment).ok_or_else(|| {
        if pin.is_some() {
            missing_member()
        } else {
            invalid("This pool has no signers for the requested chain family")
        }
    })?;
    members
        .keys()
        .nth(index)
        .copied()
        .ok_or_else(missing_member)
}

impl SignerPools {
    pub fn addresses(&self) -> Vec<PoolAddresses> {
        self.0
            .iter()
            .map(|(name, pool)| PoolAddresses {
                name: name.clone(),
                evm: pool.evm.keys().map(ToString::to_string).collect(),
                solana: pool.solana.keys().map(ToString::to_string).collect(),
            })
            .collect()
    }

    fn pool(&self, name: &str) -> Result<&Pool, EngineError> {
        self.0
            .get(name)
            .ok_or_else(|| invalid("Unknown signer pool"))
    }

    pub fn select_evm(
        &self,
        name: &str,
        chain: u64,
        id: &str,
        pin: Option<Address>,
    ) -> Result<Address, EngineError> {
        resolve(
            &self.pool(name)?.evm,
            name,
            &format!("evm:{chain}"),
            id,
            pin,
        )
    }

    pub fn select_solana(
        &self,
        name: &str,
        chain: crate::execution_options::solana::SolanaChainId,
        id: &str,
        pin: Option<Pubkey>,
    ) -> Result<Pubkey, EngineError> {
        resolve(&self.pool(name)?.solana, name, chain.as_str(), id, pin)
    }

    pub(crate) fn evm(
        &self,
        name: &str,
        address: &Address,
    ) -> Result<Secp256k1Signer, EngineError> {
        self.pool(name)?
            .evm
            .get(address)
            .cloned()
            .ok_or_else(missing_member)
    }

    pub(crate) fn solana(&self, name: &str, public_key: &Pubkey) -> Result<Keypair, EngineError> {
        self.pool(name)?
            .solana
            .get(public_key)
            .map(Keypair::insecure_clone)
            .ok_or_else(missing_member)
    }
}

#[cfg(test)]
mod tests;
