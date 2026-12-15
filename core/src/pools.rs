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
pub use routing::MemberChange;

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
    // Built once at startup. Fresh dispatch is an indexed lookup and
    // neither snapshot changes while the process owns its journal.
    eligible_evm: Vec<Address>,
    eligible_solana: Vec<Pubkey>,
    draining: Vec<String>,
}

/// The only representation exported by the CLI and HTTP discovery endpoint.
#[derive(Debug, Serialize, utoipa::ToSchema, PartialEq, Eq)]
pub struct PoolAddresses {
    pub name: String,
    /// All installed senders, including those finishing existing work.
    pub evm: Vec<String>,
    /// All installed payers, including those finishing existing work.
    pub solana: Vec<String>,
    /// These addresses receive no fresh assignments. Omitted if empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub draining: Vec<String>,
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
    eligible: &[K],
    name: &str,
    chain: &str,
    id: &str,
    pin: Option<K>,
) -> Result<K, EngineError> {
    let size = members.len();
    if let Some(key) = pin {
        let rank = members.keys().position(|member| *member == key);
        select(size, eligible.len(), Assignment::Pinned(rank)).ok_or_else(missing_member)?;
        return Ok(key);
    }
    select(
        size,
        eligible.len(),
        Assignment::Fresh(hash(name, chain, id)),
    )
    .and_then(|index| eligible.get(index).copied())
    .ok_or_else(|| invalid("This pool has no eligible signers for the requested chain family"))
}

impl Pool {
    fn addresses(&self, name: &str) -> PoolAddresses {
        PoolAddresses {
            name: name.to_owned(),
            evm: self.evm.keys().map(ToString::to_string).collect(),
            solana: self.solana.keys().map(ToString::to_string).collect(),
            draining: self.draining.clone(),
        }
    }
}

impl SignerPools {
    /// Include draining members. Their older reservations still need protection.
    pub(crate) fn manages_evm(&self, address: &Address) -> bool {
        self.0.values().any(|pool| pool.evm.contains_key(address))
    }

    pub fn addresses(&self) -> Vec<PoolAddresses> {
        self.0
            .iter()
            .map(|(name, pool)| pool.addresses(name))
            .collect()
    }

    pub fn addresses_for(&self, name: &str) -> Result<PoolAddresses, EngineError> {
        Ok(self.pool(name)?.addresses(name))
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
        let pool = self.pool(name)?;
        resolve(
            &pool.evm,
            &pool.eligible_evm,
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
        let pool = self.pool(name)?;
        resolve(
            &pool.solana,
            &pool.eligible_solana,
            name,
            chain.as_str(),
            id,
            pin,
        )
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
