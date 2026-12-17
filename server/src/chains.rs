use crate::config::EvmRpcConfig;
use alloy::providers::Provider;
use engine_core::{
    chain::{Chain, ChainService, ConfiguredChain},
    error::EngineError,
    finality::FinalityPolicy,
};
use std::{collections::HashMap, time::Duration};

/// One configured provider per chain, shared by all wallet jobs. Explicit
/// endpoints are validated at startup and remain cached.
pub struct ConfiguredChainService {
    configured: HashMap<u64, ConfiguredChain>,
    // Immutable providers for the lifetime of this service. Successes cannot
    // be inherited by a new configuration or shared across chain IDs.
    verified: moka::future::Cache<u64, ()>,
}

impl ConfiguredChainService {
    pub fn new(rpc: &EvmRpcConfig) -> Result<Self, EngineError> {
        if rpc.request_timeout_ms == 0 || rpc.connect_timeout_ms == 0 {
            return Err(EngineError::RpcConfigError {
                message: "RPC timeouts must be positive".into(),
            });
        }
        let mut service = Self {
            configured: HashMap::new(),
            verified: moka::future::Cache::builder()
                .max_capacity(rpc.endpoints.len() as u64)
                .time_to_live(Duration::from_secs(60))
                .build(),
        };
        for (id, endpoint) in &rpc.endpoints {
            let chain_id = id.parse::<u64>().ok().filter(|id| *id > 0).ok_or_else(|| {
                EngineError::RpcConfigError {
                    message: "Configured EVM chain IDs must be positive integers".into(),
                }
            })?;
            if service.configured.contains_key(&chain_id) {
                return Err(EngineError::RpcConfigError {
                    message: "Duplicate configured EVM chain ID".into(),
                });
            }
            let chain = ConfiguredChain::from_endpoint(
                chain_id,
                endpoint,
                Duration::from_millis(rpc.request_timeout_ms),
                Duration::from_millis(rpc.connect_timeout_ms),
            )?;
            service.configured.insert(chain_id, chain);
        }
        Ok(service)
    }

    pub fn is_configured(&self, chain_id: u64) -> bool {
        self.configured.contains_key(&chain_id)
    }

    pub fn configured_policies(&self) -> HashMap<u64, FinalityPolicy> {
        self.configured
            .iter()
            .map(|(&id, chain)| (id, chain.finality_policy()))
            .collect()
    }

    /// A new pool intent needs an explicit, matching network. Existing IDs
    /// retain the policy under which they were admitted.
    pub async fn pool_policy(&self, chain_id: u64) -> Result<FinalityPolicy, EngineError> {
        let chain = self
            .configured
            .get(&chain_id)
            .ok_or_else(|| EngineError::ValidationError {
                message: "Signer pools require an explicitly configured EVM chain".into(),
            })?;
        self.verify_chain_id(chain_id).await?;
        Ok(chain.finality_policy())
    }
}

#[allow(refining_impl_trait)]
impl ChainService for ConfiguredChainService {
    async fn verify_chain_id(&self, chain_id: u64) -> Result<(), EngineError> {
        let chain = self
            .configured
            .get(&chain_id)
            .ok_or_else(|| EngineError::RpcConfigError {
                message: format!(
                    "Chain {chain_id} is not configured in evm_rpc.endpoints; configure an explicit RPC URL"
                ),
            })?;
        self.verified
            .try_get_with(chain_id, async {
                let actual = chain.provider().get_chain_id().await.map_err(|_| {
                    EngineError::RecoveryRequired {
                        message: format!(
                            "Cannot verify the configured EVM network for chain {chain_id}"
                        ),
                    }
                })?;
                if actual != chain_id {
                    return Err(EngineError::RecoveryRequired {
                        message: format!(
                            "The configured EVM endpoint does not serve chain {chain_id}"
                        ),
                    });
                }
                Ok(())
            })
            .await
            .map_err(|error| (*error).clone())
    }

    fn get_chain(&self, chain_id: u64) -> Result<ConfiguredChain, EngineError> {
        self.configured
            .get(&chain_id)
            .cloned()
            .ok_or_else(|| EngineError::RpcConfigError {
                message: format!(
                    "Chain {chain_id} is not configured in evm_rpc.endpoints; configure an explicit RPC URL"
                ),
            })
    }
}

#[cfg(test)]
#[path = "chains_tests.rs"]
mod tests;
