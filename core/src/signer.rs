use alloy::{
    consensus::TypedTransaction,
    dyn_abi::TypedData,
    eips::eip7702::SignedAuthorization,
    hex,
    network::TxSigner,
    primitives::{Address, Bytes, ChainId, U256},
    rpc::types::Authorization,
    signers::{Signer, SignerSync},
};
use serde::{Deserialize, Serialize};
use serde_with::{DisplayFromStr, PickFirst, serde_as};
use thirdweb_core::iaw::IAWClient;

use crate::{
    credentials::SigningCredential,
    defs::AddressDef,
    error::{EngineError, SerialisableAwsSignerError},
    execution_options::aa::{EntrypointAndFactoryDetails, EntrypointAndFactoryDetailsDeserHelper},
};

/// Alloy boxes AWS errors behind its signer interface. Keep their SDK/crypto
/// variants so callers can distinguish a service outage from invalid input.
pub(crate) fn aws_signing_error(error: alloy::signers::Error) -> EngineError {
    match error {
        alloy::signers::Error::Other(error) => {
            match error.downcast::<alloy_signer_aws::AwsSignerError>() {
                Ok(error) => EngineError::from(*error),
                Err(error) => match error.downcast::<alloy::signers::Error>() {
                    // TxSigner wraps the Signer error again; preserve the
                    // underlying AWS cause through both Alloy interfaces.
                    Ok(error) => aws_signing_error(*error),
                    Err(error) => EngineError::AwsKmsSignerError {
                        error: SerialisableAwsSignerError::Unknown {
                            message: error.to_string(),
                        },
                    },
                },
            }
        }
        error => EngineError::ValidationError {
            message: format!("Invalid AWS KMS signing request: {error}"),
        },
    }
}

/// Encoding of a message before EIP-191 personal signing.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum MessageFormat {
    Text,
    Hex,
}

/// EOA signing options
#[serde_as]
#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct EoaSigningOptions {
    /// The EOA address to sign with
    #[schema(value_type = AddressDef)]
    pub from: Address,
    /// Optional chain ID for the signature
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde_as(as = "Option<PickFirst<(_, DisplayFromStr)>>")]
    pub chain_id: Option<ChainId>,
}

/// ### ERC4337 (Smart Account) Signing Options
/// This struct allows flexible configuration of ERC-4337 signing options,
/// with intelligent defaults and inferences based on provided values.
///
/// ### Field Inference
/// When fields are omitted, the system uses the following inference rules:
///
/// 1. Version Inference:
///     - If `entrypointVersion` is provided, it's used directly
///     - Otherwise, tries to infer from `entrypointAddress` (if provided)
///     - If that fails, tries to infer from `factoryAddress` (if provided)
///     - Defaults to version 0.7 if no inference is possible
///
/// 2. Entrypoint Address Inference:
///    - If provided explicitly, it's used as-is
///    - Otherwise, uses the default address corresponding to the inferred version:
///      - V0.6: 0x5FF137D4b0FDCD49DcA30c7CF57E578a026d2789
///      - V0.7: 0x0576a174D229E3cFA37253523E645A78A0C91B57
///
/// 3. Factory Address Inference:
///    - If provided explicitly, it's used as-is
///    - Otherwise, uses the default factory corresponding to the inferred version:
///      - V0.6: 0x85e23b94e7F5E9cC1fF78BCe78cfb15B81f0DF00 [DEFAULT_FACTORY_ADDRESS_V0_6]
///      - V0.7: 0x4bE0ddfebcA9A5A4a617dee4DeCe99E7c862dceb [DEFAULT_FACTORY_ADDRESS_V0_7]
///
/// 4. Account Salt:
///    - If provided explicitly, it's used as-is
///    - Otherwise, defaults to "0x" (commonly used as the defauult "null" salt for smart accounts)
///
/// 5. Smart Account Address:
///    - If provided explicitly, it's used as-is
///    - Otherwise, it's read from the smart account factory
///
/// All optional fields can be omitted for a minimal configuration using version 0.7 defaults.
///
/// The most minimal usage only requires `signerAddress` + `chainId`
#[serde_as]
#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct Erc4337SigningOptions {
    /// The smart account address (if deployed)
    #[schema(value_type = Option<AddressDef>)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub smart_account_address: Option<Address>,

    /// The EOA that controls the smart account
    #[schema(value_type = AddressDef)]
    pub signer_address: Address,

    #[serde(flatten)]
    #[schema(value_type = EntrypointAndFactoryDetailsDeserHelper)]
    pub entrypoint_details: EntrypointAndFactoryDetails,

    /// Account salt for deterministic addresses
    #[serde(default = "default_account_salt")]
    pub account_salt: String,

    /// Chain ID for smart account operations
    #[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
    pub chain_id: ChainId,
}

impl Erc4337SigningOptions {
    /// Parse account salt into Bytes, handling both hex and plain string formats
    pub fn get_salt_data(&self) -> Result<Bytes, EngineError> {
        crate::execution_options::aa::parse_salt_data(&self.account_salt)
    }
}

/// Configuration options for signing operations
#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum SigningOptions {
    #[serde(rename = "EOA")]
    #[schema(title = "EOA Signing Options")]
    Eoa(EoaSigningOptions),

    /// ### ERC4337 (Smart Account) Signing Options
    /// This struct allows flexible configuration of ERC-4337 signing options,
    /// with intelligent defaults and inferences based on provided values.
    ///
    /// ### Field Inference
    /// When fields are omitted, the system uses the following inference rules:
    ///
    /// 1. Version Inference:
    ///     - If `entrypointVersion` is provided, it's used directly
    ///     - Otherwise, tries to infer from `entrypointAddress` (if provided)
    ///     - If that fails, tries to infer from `factoryAddress` (if provided)
    ///     - Defaults to version 0.7 if no inference is possible
    ///
    /// 2. Entrypoint Address Inference:
    ///    - If provided explicitly, it's used as-is
    ///    - Otherwise, uses the default address corresponding to the inferred version:
    ///      - V0.6: 0x5FF137D4b0FDCD49DcA30c7CF57E578a026d2789
    ///      - V0.7: 0x0576a174D229E3cFA37253523E645A78A0C91B57
    ///
    /// 3. Factory Address Inference:
    ///    - If provided explicitly, it's used as-is
    ///    - Otherwise, uses the default factory corresponding to the inferred version:
    ///      - V0.6: 0x85e23b94e7F5E9cC1fF78BCe78cfb15B81f0DF00 [DEFAULT_FACTORY_ADDRESS_V0_6]
    ///      - V0.7: 0x4bE0ddfebcA9A5A4a617dee4DeCe99E7c862dceb [DEFAULT_FACTORY_ADDRESS_V0_7]
    ///
    /// 4. Account Salt:
    ///    - If provided explicitly, it's used as-is
    ///    - Otherwise, defaults to "0x" (commonly used as the defauult "null" salt for smart accounts)
    ///
    /// 5. Smart Account Address:
    ///    - If provided explicitly, it's used as-is
    ///    - Otherwise, it's read from the smart account factory
    ///
    /// All optional fields can be omitted for a minimal configuration using version 0.7 defaults.
    ///
    /// The most minimal usage only requires `signerAddress` + `chainId`
    #[serde(rename = "ERC4337")]
    #[schema(title = "ERC4337 Signing Options")]
    ERC4337(Erc4337SigningOptions),
}

pub trait AccountSigner {
    /// Sign a message
    fn sign_message(
        &self,
        options: EoaSigningOptions,
        message: &str,
        format: MessageFormat,
        credentials: &SigningCredential,
    ) -> impl std::future::Future<Output = Result<String, EngineError>> + Send;

    /// Sign typed data
    fn sign_typed_data(
        &self,
        options: EoaSigningOptions,
        typed_data: &TypedData,
        credentials: &SigningCredential,
    ) -> impl std::future::Future<Output = Result<String, EngineError>> + Send;

    /// Sign a transaction
    fn sign_transaction(
        &self,
        options: EoaSigningOptions,
        transaction: &TypedTransaction,
        credentials: &SigningCredential,
    ) -> impl std::future::Future<Output = Result<String, EngineError>> + Send;

    /// Sign EIP-7702 authorization
    fn sign_authorization(
        &self,
        options: EoaSigningOptions,
        chain_id: u64,
        address: Address,
        nonce: u64,
        credentials: &SigningCredential,
    ) -> impl std::future::Future<Output = Result<SignedAuthorization, EngineError>> + Send;
}

/// EOA signer implementation
#[derive(Clone)]
pub struct EoaSigner {
    pub iaw_client: IAWClient,
}

impl EoaSigner {
    /// Create a new EOA signer
    pub fn new(iaw_client: IAWClient) -> Self {
        Self { iaw_client }
    }
}

impl AccountSigner for EoaSigner {
    async fn sign_message(
        &self,
        options: EoaSigningOptions,
        message: &str,
        format: MessageFormat,
        credentials: &SigningCredential,
    ) -> Result<String, EngineError> {
        match credentials {
            SigningCredential::SolanaEnvironment { .. } | SigningCredential::SolanaPool { .. } => {
                Err(EngineError::ValidationError {
                    message: "Solana credentials cannot sign EVM payloads".into(),
                })
            }
            SigningCredential::Iaw {
                auth_token,
                thirdweb_auth,
            } => {
                // Convert MessageFormat to IAW MessageFormat
                let iaw_format = match format {
                    MessageFormat::Text => thirdweb_core::iaw::MessageFormat::Text,
                    MessageFormat::Hex => thirdweb_core::iaw::MessageFormat::Hex,
                };

                let iaw_result = self
                    .iaw_client
                    .sign_message(
                        auth_token,
                        thirdweb_auth,
                        message,
                        options.from,
                        options.chain_id,
                        Some(iaw_format),
                    )
                    .await
                    .map_err(|e| {
                        tracing::error!("Error signing message with EOA (IAW): {:?}", e);
                        EngineError::from(e)
                    })?;

                Ok(iaw_result.signature)
            }
            SigningCredential::AwsKms(creds) => {
                let signer = creds.get_signer(options.chain_id).await?;
                crate::credentials::validate_signer_address(
                    Signer::address(&signer),
                    options.from,
                )?;
                let message = match format {
                    MessageFormat::Text => message.to_string().into_bytes(),
                    MessageFormat::Hex => {
                        hex::decode(message).map_err(|_| EngineError::ValidationError {
                            message: "Invalid hex string".to_string(),
                        })?
                    }
                };

                let signature = signer.sign_message(&message).await.map_err(|e| {
                    tracing::error!("Error signing message with EOA (AWS KMS): {:?}", e);
                    aws_signing_error(e)
                })?;
                Ok(signature.to_string())
            }
            SigningCredential::EvmPool { .. } => Err(EngineError::ValidationError {
                message: "Pool signers are restricted to EOA transactions".into(),
            }),
            SigningCredential::PrivateKey(_) | SigningCredential::Environment { .. } => {
                let signer = credentials.local_signer()?;
                crate::credentials::validate_signer_address(
                    Signer::address(&signer),
                    options.from,
                )?;
                let message_bytes = match format {
                    MessageFormat::Text => message.to_string().into_bytes(),
                    MessageFormat::Hex => {
                        alloy::hex::decode(message).map_err(|_| EngineError::ValidationError {
                            message: "Invalid hex string".to_string(),
                        })?
                    }
                };

                let signature = signer.sign_message(&message_bytes).await.map_err(|e| {
                    tracing::error!("Error signing message with EOA (PrivateKey): {:?}", e);
                    EngineError::ValidationError {
                        message: format!("Failed to sign message: {e}"),
                    }
                })?;
                Ok(signature.to_string())
            }
        }
    }

    async fn sign_typed_data(
        &self,
        options: EoaSigningOptions,
        typed_data: &TypedData,
        credentials: &SigningCredential,
    ) -> Result<String, EngineError> {
        match &credentials {
            SigningCredential::SolanaEnvironment { .. } | SigningCredential::SolanaPool { .. } => {
                Err(EngineError::ValidationError {
                    message: "Solana credentials cannot sign EVM payloads".into(),
                })
            }
            SigningCredential::Iaw {
                auth_token,
                thirdweb_auth,
            } => {
                let iaw_result = self
                    .iaw_client
                    .sign_typed_data(auth_token, thirdweb_auth, typed_data, options.from)
                    .await
                    .map_err(|e| {
                        tracing::error!("Error signing typed data with EOA (IAW): {:?}", e);
                        EngineError::from(e)
                    })?;

                Ok(iaw_result.signature)
            }

            SigningCredential::AwsKms(creds) => {
                let signer = creds.get_signer(options.chain_id).await?;
                crate::credentials::validate_signer_address(
                    Signer::address(&signer),
                    options.from,
                )?;

                let signature = signer
                    .sign_dynamic_typed_data(typed_data)
                    .await
                    .map_err(|e| {
                        tracing::error!("Error signing typed data with EOA (AWS KMS): {:?}", e);
                        aws_signing_error(e)
                    })?;
                Ok(signature.to_string())
            }
            SigningCredential::EvmPool { .. } => Err(EngineError::ValidationError {
                message: "Pool signers are restricted to EOA transactions".into(),
            }),
            SigningCredential::PrivateKey(_) | SigningCredential::Environment { .. } => {
                let signer = credentials.local_signer()?;
                crate::credentials::validate_signer_address(
                    Signer::address(&signer),
                    options.from,
                )?;
                let signature = signer
                    .sign_dynamic_typed_data(typed_data)
                    .await
                    .map_err(|e| {
                        tracing::error!("Error signing typed data with EOA (PrivateKey): {:?}", e);
                        EngineError::ValidationError {
                            message: format!("Failed to sign typed data: {e}"),
                        }
                    })?;
                Ok(signature.to_string())
            }
        }
    }

    async fn sign_transaction(
        &self,
        options: EoaSigningOptions,
        transaction: &TypedTransaction,
        credentials: &SigningCredential,
    ) -> Result<String, EngineError> {
        if let TypedTransaction::Eip7702(tx) = transaction {
            crate::transaction::validate_direct_authorizations(
                options.from,
                &tx.authorization_list,
                matches!(credentials, SigningCredential::EvmPool { .. }),
            )?;
        }
        match credentials {
            SigningCredential::SolanaEnvironment { .. } | SigningCredential::SolanaPool { .. } => {
                Err(EngineError::ValidationError {
                    message: "Solana credentials cannot sign EVM payloads".into(),
                })
            }
            SigningCredential::Iaw {
                auth_token,
                thirdweb_auth,
            } => {
                let iaw_result = self
                    .iaw_client
                    .sign_transaction(auth_token, thirdweb_auth, transaction)
                    .await
                    .map_err(|e| {
                        tracing::error!("Error signing transaction with EOA (IAW): {:?}", e);
                        EngineError::from(e)
                    })?;

                Ok(iaw_result.signature)
            }
            SigningCredential::AwsKms(creds) => {
                let signer = creds.get_signer(options.chain_id).await?;
                crate::credentials::validate_signer_address(
                    Signer::address(&signer),
                    options.from,
                )?;
                let mut transaction = transaction.clone();

                let signature = signer
                    .sign_transaction(&mut transaction)
                    .await
                    .map_err(|e| {
                        tracing::error!("Error signing transaction with EOA (AWS KMS): {:?}", e);
                        aws_signing_error(e)
                    })?;
                Ok(signature.to_string())
            }
            SigningCredential::EvmPool { .. }
            | SigningCredential::PrivateKey(_)
            | SigningCredential::Environment { .. } => {
                let signer = credentials.local_signer()?;
                crate::credentials::validate_signer_address(
                    Signer::address(&signer),
                    options.from,
                )?;
                let mut transaction = transaction.clone();
                let signature = signer
                    .sign_transaction(&mut transaction)
                    .await
                    .map_err(|e| {
                        tracing::error!("Error signing transaction with EOA (PrivateKey): {:?}", e);
                        EngineError::ValidationError {
                            message: format!("Failed to sign transaction: {e}"),
                        }
                    })?;
                Ok(signature.to_string())
            }
        }
    }

    async fn sign_authorization(
        &self,
        options: EoaSigningOptions,
        chain_id: u64,
        address: Address,
        nonce: u64,
        credentials: &SigningCredential,
    ) -> Result<SignedAuthorization, EngineError> {
        // Create the Authorization struct that both clients expect
        let authorization = Authorization {
            chain_id: U256::from(chain_id),
            address,
            nonce,
        };
        match credentials {
            SigningCredential::SolanaEnvironment { .. } | SigningCredential::SolanaPool { .. } => {
                Err(EngineError::ValidationError {
                    message: "Solana credentials cannot sign EVM payloads".into(),
                })
            }
            SigningCredential::Iaw {
                auth_token,
                thirdweb_auth,
            } => {
                let iaw_result = self
                    .iaw_client
                    .sign_authorization(auth_token, thirdweb_auth, options.from, &authorization)
                    .await
                    .map_err(|e| {
                        tracing::error!("Error signing authorization with EOA (IAW): {:?}", e);
                        e
                    })?;

                // Return the signed authorization as Authorization
                Ok(iaw_result.signed_authorization)
            }
            SigningCredential::AwsKms(creds) => {
                let signer = creds.get_signer(options.chain_id).await?;
                crate::credentials::validate_signer_address(
                    Signer::address(&signer),
                    options.from,
                )?;
                let authorization_hash = authorization.signature_hash();

                let signature = signer.sign_hash(&authorization_hash).await.map_err(|e| {
                    tracing::error!("Error signing authorization with EOA (AWS KMS): {:?}", e);
                    aws_signing_error(e)
                })?;

                Ok(authorization.into_signed(signature))
            }
            SigningCredential::EvmPool { .. } => Err(EngineError::ValidationError {
                message: "Pool signers are restricted to EOA transactions".into(),
            }),
            SigningCredential::PrivateKey(_) | SigningCredential::Environment { .. } => {
                let signer = credentials.local_signer()?;
                crate::credentials::validate_signer_address(
                    Signer::address(&signer),
                    options.from,
                )?;
                let authorization_hash = authorization.signature_hash();
                let signature = signer.sign_hash_sync(&authorization_hash).map_err(|e| {
                    tracing::error!("Error signing authorization with EOA (PrivateKey): {:?}", e);
                    EngineError::ValidationError {
                        message: format!("Failed to sign authorization: {e}"),
                    }
                })?;

                Ok(authorization.into_signed(signature))
            }
        }
    }
}
/// Parameters for signing a message (used in routes)
pub struct MessageSignerParams {
    pub credentials: SigningCredential,
    pub message: String,
    pub format: MessageFormat,
    pub signing_options: SigningOptions,
}

/// Parameters for signing typed data (used in routes)
pub struct TypedDataSignerParams {
    pub credentials: SigningCredential,
    pub typed_data: TypedData,
    pub signing_options: SigningOptions,
}

fn default_account_salt() -> String {
    "0x".to_string()
}

/// Solana Signer Implementation
#[derive(Clone)]
pub struct SolanaSigner {
    pub iaw_client: IAWClient,
}

/// Only missing or changed key material can be fixed by restoring the
/// deployment. A malformed message or co-signature is an input error.
#[derive(Debug)]
pub enum SolanaSigningError {
    Invalid(EngineError),
    Unavailable(EngineError),
}

impl From<EngineError> for SolanaSigningError {
    fn from(error: EngineError) -> Self {
        Self::Invalid(error)
    }
}

impl SolanaSigner {
    /// Create a new Solana signer
    pub fn new(iaw_client: IAWClient) -> Self {
        Self { iaw_client }
    }

    /// Sign only the configured payer's slot. Preserve the message and valid
    /// co-signatures; a partially signed transaction must supply every other signer.
    pub async fn sign_transaction(
        &self,
        transaction: solana_transaction::versioned::VersionedTransaction,
        from: solana_pubkey::Pubkey,
        credentials: &SigningCredential,
    ) -> Result<solana_transaction::versioned::VersionedTransaction, EngineError> {
        self.try_sign(transaction, from, credentials)
            .map_err(|error| match error {
                SolanaSigningError::Invalid(e) | SolanaSigningError::Unavailable(e) => e,
            })
    }

    pub fn try_sign(
        &self,
        mut transaction: solana_transaction::versioned::VersionedTransaction,
        from: solana_pubkey::Pubkey,
        credentials: &SigningCredential,
    ) -> Result<solana_transaction::versioned::VersionedTransaction, SolanaSigningError> {
        use solana_signature::Signature;
        use solana_signer::Signer;
        let invalid = |message: &str| EngineError::ValidationError {
            message: message.into(),
        };
        engine_solana_core::transaction::validate_fresh_transaction(&transaction)
            .map_err(|error| invalid(&error.to_string()))?;
        let required = usize::from(transaction.message.header().num_required_signatures);
        let keys = transaction.message.static_account_keys();
        if required == 0 || keys.first() != Some(&from) {
            return Err(invalid("Solana fee payer must match the requested signer").into());
        }
        let message = transaction.message.serialize();
        for (index, signature) in transaction.signatures.iter().enumerate() {
            if index == 0 && *signature == Signature::default() {
                continue;
            }
            if !signature.verify(keys[index].as_ref(), &message) {
                return Err(invalid("Missing or invalid required Solana signature").into());
            }
        }
        let keypair = credentials
            .solana_keypair()
            .map_err(|error| match credentials {
                SigningCredential::SolanaEnvironment { .. }
                | SigningCredential::SolanaPool { .. } => SolanaSigningError::Unavailable(error),
                _ => SolanaSigningError::Invalid(error),
            })?;
        if keypair.pubkey() != from {
            return Err(SolanaSigningError::Unavailable(invalid(
                "Configured Solana key does not match the requested signer",
            )));
        }
        if transaction.signatures[0] == Signature::default() {
            transaction.signatures[0] = keypair.sign_message(&message);
        }
        Ok(transaction)
    }
}
