use crate::config::EvmRpcConfig;
use engine_core::{
    chain::{ChainService, ConfiguredChain},
    error::EngineError,
};
use std::{collections::HashMap, time::Duration};

/// One configured provider per chain, shared by all wallet jobs. Explicit
/// endpoints are validated at startup and remain cached; unconfigured chains
/// fail closed instead of falling back to an implicit hosted provider.
pub struct ConfiguredChainService {
    configured: HashMap<u64, ConfiguredChain>,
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
}

#[allow(refining_impl_trait)]
impl ChainService for ConfiguredChainService {
    fn get_chain(&self, chain_id: u64) -> Result<ConfiguredChain, EngineError> {
        self.configured
            .get(&chain_id)
            .cloned()
            .ok_or_else(|| EngineError::RpcConfigError {
                message: format!("No RPC endpoint configured for chain {chain_id}"),
            })
    }
}

#[cfg(test)]
#[path = "chains_tests.rs"]
mod tests;
