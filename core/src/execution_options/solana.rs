use serde::{Deserialize, Serialize};
use serde_with::{DisplayFromStr, serde_as};
use solana_commitment_config::CommitmentLevel as SolanaCommitmentLevel;
use solana_pubkey::Pubkey;

/// Solana chain identifier
#[derive(
    Deserialize,
    Serialize,
    Debug,
    Clone,
    utoipa::ToSchema,
    Hash,
    Eq,
    PartialEq,
    Ord,
    PartialOrd,
    Copy,
)]
pub enum SolanaChainId {
    /// Solana mainnet-beta
    #[serde(rename = "solana:mainnet")]
    SolanaMainnet,
    /// Solana devnet
    #[serde(rename = "solana:devnet")]
    SolanaDevnet,
    /// Local Solana cluster (usually localhost)
    #[serde(rename = "solana:local")]
    SolanaLocal,
}

impl SolanaChainId {
    /// Get the RPC URL for this chain
    pub fn default_rpc_url(&self) -> &'static str {
        match self {
            SolanaChainId::SolanaMainnet => "https://api.mainnet-beta.solana.com",
            SolanaChainId::SolanaDevnet => "https://api.devnet.solana.com",
            SolanaChainId::SolanaLocal => "http://127.0.0.1:8899",
        }
    }

    /// Get a string representation for logging
    pub fn as_str(&self) -> &'static str {
        match self {
            SolanaChainId::SolanaMainnet => "solana:mainnet",
            SolanaChainId::SolanaDevnet => "solana:devnet",
            SolanaChainId::SolanaLocal => "solana:local",
        }
    }
}

/// ### Solana Execution Options
/// This struct configures Solana transaction execution.
///
/// Solana execution sends transactions directly to Solana RPC nodes with
/// support for priority fees, compute budgets, and commitment levels.
///
/// ### Use Cases
/// - SOL transfers
/// - SPL token operations
/// - Program interactions (NFTs, DeFi, etc.)
/// - Arbitrary instruction composition
///
/// ### Features
/// - Serialized transactions and instruction-built v0 messages
/// - Priority fee configuration for faster inclusion
/// - Compute budget optimization
/// - Finalized settlement and identical-byte recovery
#[serde_as]
#[derive(Deserialize, Serialize, Debug, Clone, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SolanaExecutionOptions {
    /// The Solana address (public key) to send transactions from
    /// This account must have sufficient SOL to pay for transaction fees
    #[serde_as(as = "DisplayFromStr")]
    #[schema(value_type = PubkeyDef)]
    pub signer_address: Pubkey,

    /// Solana chain to use
    pub chain_id: SolanaChainId,

    /// Must be zero. An ambiguous submission cannot be signed again with a different blockhash.
    #[serde(default)]
    pub max_blockhash_retries: u32,

    /// Commitment preference for non-durable operations ("confirmed" or "finalized").
    /// Durable execution always waits for finalized status and a matching receipt,
    /// including for legacy queued requests that selected "confirmed".
    #[serde(default)]
    pub commitment: CommitmentLevel,

    /// Optional price policy for instruction submissions. Only adaptive pricing enforces a per-transaction priority cap.
    #[serde(default)]
    pub priority_fee: Option<SolanaPriorityFee>,

    /// An explicit CU limit. Omit to simulate with adaptive pricing or use the network default otherwise.
    #[serde(default)]
    pub compute_unit_limit: Option<u32>,
}

#[derive(Serialize, Deserialize, Clone, Debug, utoipa::ToSchema, Copy, Eq, PartialEq, Hash)]
#[schema(title = "Solana Priority Fee")]
#[serde(rename_all = "camelCase", tag = "type", deny_unknown_fields)]
pub enum SolanaPriorityFee {
    /// Uncapped legacy 75th percentile. Use adaptive for a spending limit.
    #[serde(deserialize_with = "strict_auto")]
    Auto,
    /// Manually set the priority fee
    #[serde(rename_all = "camelCase")]
    Manual { micro_lamports_per_unit: u64 },
    /// Select the priority fee based on the current network conditions
    Percentile {
        #[schema(maximum = 100)]
        percentile: u8,
    },
    /// Bid on recent writable-account prices and finalized feedback under a hard priority cap.
    #[serde(rename_all = "camelCase")]
    Adaptive {
        /// Desired delay from quote to inclusion in slots. Actual inclusion depends on the network.
        #[schema(minimum = 1, maximum = 32)]
        target_slots: u8,
        /// Maximum priority lamports per transaction. Excludes the signature fee.
        max_lamports: u64,
    },
}

// Serde's internally tagged unit visitor otherwise discards extra keys,
// including a caller's maxLamports, even with deny_unknown_fields on the enum.
fn strict_auto<'de, D: serde::Deserializer<'de>>(de: D) -> Result<(), D::Error> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Empty {}
    Empty::deserialize(de).map(|_| ())
}

#[derive(Serialize, Deserialize, Clone, utoipa::ToSchema, Default, Debug)]
#[schema(title = "Commitment Level")]
pub enum CommitmentLevel {
    #[serde(rename = "confirmed")]
    Confirmed,
    #[serde(rename = "finalized")]
    #[default]
    Finalized,
}

#[derive(Serialize, Deserialize, Clone, utoipa::ToSchema)]
#[schema(title = "Pubkey")]
pub struct PubkeyDef(pub String);

impl CommitmentLevel {
    pub fn to_commitment_level(&self) -> SolanaCommitmentLevel {
        match self {
            CommitmentLevel::Confirmed => SolanaCommitmentLevel::Confirmed,
            CommitmentLevel::Finalized => SolanaCommitmentLevel::Finalized,
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, utoipa::ToSchema)]
#[schema(title = "Solana Transaction Options")]
#[serde(rename_all = "camelCase")]
pub struct SolanaTransactionOptions {
    /// Transaction input
    #[serde(flatten)]
    pub input: engine_solana_core::transaction::SolanaTransactionInput,

    /// Solana execution options
    pub execution_options: SolanaExecutionOptions,
}

/// Request to send a Solana transaction
#[derive(Serialize, Deserialize, Clone, Debug, utoipa::ToSchema)]
// #[serde(rename_all = "camelCase")]
pub struct SendSolanaTransactionRequest {
    /// Idempotency key for this transaction (defaults to random UUID)
    #[serde(default = "super::default_idempotency_key")]
    #[serde(rename = "idempotencyKey")]
    pub idempotency_key: String,

    /// Transaction input (either instructions or serialized transaction)
    #[serde(flatten)]
    pub input: engine_solana_core::transaction::SolanaTransactionInput,

    /// Solana execution options
    #[serde(rename = "executionOptions")]
    pub execution_options: SolanaExecutionOptions,

    /// Webhook options for transaction status notifications
    #[serde(default)]
    #[serde(rename = "webhookOptions")]
    pub webhook_options: Vec<super::WebhookOptions>,
}

/// Response for a queued Solana transaction
#[derive(Serialize, Deserialize, Clone, Debug, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct QueuedSolanaTransactionResponse {
    /// The idempotency key for this transaction
    pub transaction_id: String,
    /// The Solana chain
    pub chain_id: SolanaChainId,
    /// The signer address
    pub signer_address: String,
}
