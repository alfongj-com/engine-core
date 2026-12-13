pub mod admin;
pub mod contract_encode;
pub mod contract_read;
pub mod contract_write;

pub mod pools;
pub mod sign_message;
pub mod sign_solana_transaction;
pub mod sign_typed_data;
pub mod solana_transaction;
pub mod transaction;
pub mod transaction_write;

use engine_aa_core::signer::{SmartAccountSigner, SmartAccountSignerBuilder};
use engine_core::{
    chain::{ChainService, ThirdwebChain},
    credentials::SigningCredential,
    error::EngineError,
    signer::Erc4337SigningOptions,
};

use crate::http::server::EngineServerState;

pub(crate) async fn build_smart_account_signer(
    state: &EngineServerState,
    signing_credential: &SigningCredential,
    smart_account_options: &Erc4337SigningOptions,
) -> Result<SmartAccountSigner<ThirdwebChain>, EngineError> {
    if state.chains.is_configured(smart_account_options.chain_id)
        && !matches!(signing_credential, SigningCredential::Environment { .. })
    {
        return Err(EngineError::ValidationError {
            message: "Configured RPC access requires the authenticated environment signer".into(),
        });
    }
    let chain = state
        .chains
        .get_chain(smart_account_options.chain_id)
        .map_err(|e| EngineError::ValidationError {
            message: format!(
                "Failed to get chain {}: {}",
                smart_account_options.chain_id, e
            ),
        })?;
    SmartAccountSignerBuilder::new(
        state.eoa_signer.clone(),
        signing_credential.clone(),
        smart_account_options.clone(),
        chain,
    )
    .build()
    .await
}
