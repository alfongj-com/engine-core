use base64::{Engine, engine::general_purpose::STANDARD as Base64Engine};
use serde::{Deserialize, Serialize};
use serde_with::{DisplayFromStr, serde_as};
use solana_compute_budget_interface::ComputeBudgetInstruction;
use solana_instruction::Instruction;
use solana_message::AccountMeta;
use solana_message::VersionedMessage;
use solana_message::v0;
use solana_pubkey::Pubkey;
use solana_transaction::versioned::VersionedTransaction;

/// Input for Solana transaction - either build from instructions or use pre-built
#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(untagged)]
pub enum SolanaTransactionInput {
    /// Build transaction from instructions
    Instructions(SolanaTransactionInputInstructions),
    /// Use pre-built serialized VersionedTransaction (base64)
    Serialized(SolanaTransactionInputSerialized),
}

impl SolanaTransactionInput {
    pub fn new_with_instructions(instructions: Vec<SolanaInstructionData>) -> Self {
        Self::Instructions(SolanaTransactionInputInstructions { instructions })
    }

    pub fn new_with_serialized(transaction: String) -> Self {
        Self::Serialized(SolanaTransactionInputSerialized { transaction })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
pub struct SolanaTransactionInputInstructions {
    pub instructions: Vec<SolanaInstructionData>,
}

#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
pub struct SolanaTransactionInputSerialized {
    pub transaction: String,
}

/// Solana instruction data provided by the user
/// This is a simplified representation that will be converted to a proper Instruction
#[serde_as]
#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SolanaInstructionData {
    /// Program ID to invoke
    #[serde_as(as = "DisplayFromStr")]
    #[schema(value_type = PubkeyDef)]
    pub program_id: Pubkey,

    /// Account keys that will be passed to the program
    pub accounts: Vec<SolanaAccountMeta>,

    /// Instruction data (hex-encoded or base64)
    pub data: String,
    pub encoding: InstructionDataEncoding,
}

#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
pub enum InstructionDataEncoding {
    #[serde(rename = "hex")]
    Hex,
    #[serde(rename = "base64")]
    Base64,
}

#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
pub struct PubkeyDef(pub String);

/// Account metadata for Solana instructions
#[serde_as]
#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SolanaAccountMeta {
    /// Public key of the account
    #[serde_as(as = "DisplayFromStr")]
    #[schema(value_type = PubkeyDef)]
    pub pubkey: Pubkey,

    /// Whether the account should sign the transaction
    pub is_signer: bool,

    /// Whether the account is writable
    pub is_writable: bool,
}

impl SolanaAccountMeta {
    pub fn to_account_meta(&self) -> AccountMeta {
        match self.is_writable {
            true => AccountMeta::new(self.pubkey, self.is_signer),
            false => AccountMeta::new_readonly(self.pubkey, self.is_signer),
        }
    }
}

/// Complete resolved Solana transaction request
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SolanaTransaction {
    /// Transaction input
    #[serde(flatten)]
    pub input: SolanaTransactionInput,

    /// Compute budget limit (compute units)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compute_unit_limit: Option<u32>,

    /// Compute budget price (micro-lamports per compute unit)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compute_unit_price: Option<u64>,
}

impl SolanaInstructionData {
    pub fn get_data_bytes(&self) -> Result<Vec<u8>, SolanaTransactionError> {
        match self.encoding {
            // try to decode both prefixed and non-prefixed hex
            InstructionDataEncoding::Hex => {
                let s = self
                    .data
                    .strip_prefix("0x")
                    .or_else(|| self.data.strip_prefix("0X"))
                    .unwrap_or(self.data.as_str());
                hex::decode(s).map_err(|e| SolanaTransactionError::InvalidData {
                    error: e.to_string(),
                })
            }
            InstructionDataEncoding::Base64 => {
                Ok(Base64Engine.decode(&self.data).map_err(|e| {
                    SolanaTransactionError::InvalidData {
                        error: e.to_string(),
                    }
                })?)
            }
        }
    }

    pub fn to_instruction(&self) -> Result<Instruction, SolanaTransactionError> {
        let data_bytes = self.get_data_bytes()?;
        Ok(Instruction {
            program_id: self.program_id,
            accounts: self
                .accounts
                .iter()
                .map(|acc| acc.to_account_meta())
                .collect(),
            data: data_bytes,
        })
    }
}

impl SolanaTransaction {
    /// Build or deserialize a VersionedTransaction
    pub fn to_versioned_transaction(
        &self,
        payer: Pubkey,
        recent_blockhash: solana_hash::Hash,
    ) -> Result<VersionedTransaction, SolanaTransactionError> {
        let tx = match &self.input {
            SolanaTransactionInput::Instructions(i) => {
                self.build_from_instructions(&i.instructions, payer, recent_blockhash)
            }
            SolanaTransactionInput::Serialized(t) => {
                self.deserialize_transaction(&t.transaction, payer)
            }
        }?;
        validate_fresh_transaction(&tx)?;
        Ok(tx)
    }

    /// Build transaction from instructions
    fn build_from_instructions(
        &self,
        instructions: &[SolanaInstructionData],
        payer: Pubkey,
        recent_blockhash: solana_hash::Hash,
    ) -> Result<VersionedTransaction, SolanaTransactionError> {
        let mut inst_list: Vec<Instruction> = Vec::new();

        // Add compute budget instructions if specified
        if let Some(limit) = self.compute_unit_limit {
            let compute_limit_ix = ComputeBudgetInstruction::set_compute_unit_limit(limit);
            inst_list.push(compute_limit_ix);
        }

        if let Some(price) = self.compute_unit_price {
            let compute_price_ix = ComputeBudgetInstruction::set_compute_unit_price(price);
            inst_list.push(compute_price_ix);
        }

        for inst in instructions.iter() {
            inst_list.push(inst.to_instruction()?);
        }

        let message =
            v0::Message::try_compile(&payer, &inst_list, &[], recent_blockhash).map_err(|e| {
                SolanaTransactionError::MessageCompilationFailed {
                    error: e.to_string(),
                }
            })?;

        let message = VersionedMessage::V0(message);
        let num_signatures = message.header().num_required_signatures as usize;
        let signatures = vec![solana_signature::Signature::default(); num_signatures];

        Ok(VersionedTransaction {
            signatures,
            message,
        })
    }

    /// Deserialize pre-built transaction and verify fee payer
    /// Note: compute_unit_limit and compute_unit_price are ignored for serialized transactions
    /// as they would require adding new instructions which would invalidate existing signatures
    fn deserialize_transaction(
        &self,
        tx_base64: &str,
        expected_payer: Pubkey,
    ) -> Result<VersionedTransaction, SolanaTransactionError> {
        if tx_base64.len() > MAX_TRANSACTION_BASE64_BYTES {
            return Err(SolanaTransactionError::DeserializationFailed {
                error: "Invalid Solana transaction wire bytes".into(),
            });
        }

        let tx_bytes = Base64Engine.decode(tx_base64).map_err(|e| {
            SolanaTransactionError::DeserializationFailed {
                error: format!("Invalid base64: {}", e),
            }
        })?;

        let transaction = decode_transaction_wire(&tx_bytes)?;
        let fee_payer = *transaction
            .message
            .static_account_keys()
            .first()
            .ok_or_else(|| SolanaTransactionError::DeserializationFailed {
                error: "Missing fee payer".into(),
            })?;
        if fee_payer != expected_payer {
            return Err(SolanaTransactionError::FeePayerMismatch {
                expected: expected_payer.to_string(),
                got: fee_payer.to_string(),
            });
        }

        Ok(transaction)
    }
}

// Keep the durable decoder compatible with existing retained records.
// A fresh transaction must also fit into a single Solana packet.
const MAX_TRANSACTION_WIRE_BYTES: usize = 16_384;
/// Maximum wire accepted by the TPU. Older journal entries may be larger.
pub const MAX_PACKET_BYTES: usize = 1232;

/// Require a sanitized, recent-blockhash message that fits after every signature is filled.
pub fn validate_fresh_transaction(tx: &VersionedTransaction) -> Result<(), SolanaTransactionError> {
    let invalid = |reason: &str| SolanaTransactionError::InvalidData {
        error: reason.into(),
    };
    tx.sanitize()
        .map_err(|_| invalid("Malformed transaction"))?;
    if tx.uses_durable_nonce() {
        return Err(invalid(
            "Durable nonce transactions require a separate recovery policy",
        ));
    }
    // Signatures and blockhashes have fixed width. Placeholder slots are
    // already allocated, so this is the exact final size before key access.
    bincode::serde::encode_into_slice(tx, &mut [0u8; MAX_PACKET_BYTES], bincode::config::legacy())
        .map_err(|_| invalid("Compiled Solana transaction exceeds the 1232-byte packet limit"))?;
    Ok(())
}
const MAX_TRANSACTION_BASE64_BYTES: usize = MAX_TRANSACTION_WIRE_BYTES.div_ceil(3) * 4;

#[derive(Debug, thiserror::Error)]
pub enum SolanaTransactionError {
    #[error("Invalid pubkey for {field}: {value} - {error}")]
    InvalidPubkey {
        field: String,
        value: String,
        error: String,
    },

    #[error("Invalid instruction data: {error}")]
    InvalidData { error: String },

    #[error("Failed to compile message: {error}")]
    MessageCompilationFailed { error: String },

    #[error("Invalid blockhash: {error}")]
    InvalidBlockhash { error: String },

    #[error("Failed to deserialize transaction: {error}")]
    DeserializationFailed { error: String },

    #[error("Fee payer mismatch: expected {expected}, got {got}")]
    FeePayerMismatch { expected: String, got: String },
}

/// Solana's SDK wire format uses bincode 1's fixed-integer configuration.
/// Signature placeholders are allowed; cryptographic verification belongs to signing/submission.
pub fn encode_transaction_wire(
    transaction: &VersionedTransaction,
) -> Result<Vec<u8>, SolanaTransactionError> {
    transaction
        .sanitize()
        .map_err(|_| SolanaTransactionError::InvalidData {
            error: "Malformed transaction".into(),
        })?;
    let wire =
        bincode::serde::encode_to_vec(transaction, bincode::config::legacy()).map_err(|_| {
            SolanaTransactionError::InvalidData {
                error: "Transaction encoding failed".into(),
            }
        })?;
    if wire.len() > MAX_TRANSACTION_WIRE_BYTES {
        return Err(SolanaTransactionError::InvalidData {
            error: "Solana transaction exceeds the retained wire limit".into(),
        });
    }
    Ok(wire)
}

pub fn decode_transaction_wire(
    bytes: &[u8],
) -> Result<VersionedTransaction, SolanaTransactionError> {
    let invalid = || SolanaTransactionError::DeserializationFailed {
        error: "Invalid Solana transaction wire bytes".into(),
    };
    if bytes.len() > MAX_TRANSACTION_WIRE_BYTES {
        return Err(invalid());
    }
    let (transaction, consumed): (VersionedTransaction, usize) = bincode::serde::decode_from_slice(
        bytes,
        bincode::config::legacy().with_limit::<MAX_TRANSACTION_WIRE_BYTES>(),
    )
    .map_err(|_| invalid())?;
    if consumed != bytes.len() {
        return Err(invalid());
    }
    transaction.sanitize().map_err(|_| invalid())?;
    if transaction.message.header().num_required_signatures == 0 {
        return Err(invalid());
    }
    Ok(transaction)
}

#[cfg(test)]
#[path = "transaction_wire_tests.rs"]
mod wire_tests;
