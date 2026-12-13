use super::invalid;
use base64::{Engine, engine::general_purpose::STANDARD};
use engine_core::{
    error::EngineError,
    execution_options::solana::{
        CommitmentLevel, SendSolanaTransactionRequest, SolanaChainId, SolanaExecutionOptions,
        SolanaPriorityFee,
    },
};
use engine_executors::solana_executor::worker::instruction_transaction;
use engine_solana_core::transaction::{
    InstructionDataEncoding, SolanaAccountMeta, SolanaInstructionData, SolanaTransactionInput,
    encode_transaction_wire,
};
use serde::Deserialize;
use solana_pubkey::Pubkey;

/// Supply exactly one of transfer or instructions. An already compiled or
/// signed message cannot safely be reassigned to a different payer.
#[derive(Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SolanaPoolRequest {
    pub chain_id: SolanaChainId,
    pub idempotency_key: String,
    transfer: Option<NativeTransfer>,
    instructions: Option<Vec<PoolInstruction>>,
    compute_unit_limit: Option<u32>,
    micro_lamports_per_unit: Option<u64>,
}

#[derive(Deserialize, utoipa::ToSchema)]
#[serde(deny_unknown_fields)]
struct NativeTransfer {
    to: String,
    lamports: u64,
}

#[derive(Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PoolInstruction {
    program_id: String,
    accounts: Vec<PoolAccount>,
    data: String,
    encoding: InstructionDataEncoding,
}

#[derive(Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PoolAccount {
    /// Use $payer for the selected signer or a public key for a non-signer.
    pubkey: String,
    is_signer: bool,
    is_writable: bool,
}

fn key(text: &str) -> Result<Pubkey, EngineError> {
    text.parse()
        .map_err(|_| invalid("Invalid Solana public key"))
}

impl NativeTransfer {
    fn resolve(self, payer: Pubkey) -> Result<SolanaInstructionData, EngineError> {
        let to = key(&self.to)?;
        if self.lamports == 0 || to == payer {
            return Err(invalid(
                "A native transfer requires positive lamports and a distinct recipient",
            ));
        }
        let transfer = solana_system_interface::instruction::transfer(&payer, &to, self.lamports);
        Ok(SolanaInstructionData {
            program_id: transfer.program_id,
            accounts: transfer
                .accounts
                .into_iter()
                .map(|meta| SolanaAccountMeta {
                    pubkey: meta.pubkey,
                    is_signer: meta.is_signer,
                    is_writable: meta.is_writable,
                })
                .collect(),
            data: STANDARD.encode(transfer.data),
            encoding: InstructionDataEncoding::Base64,
        })
    }
}

impl PoolInstruction {
    fn resolve(self, payer: Pubkey) -> Result<SolanaInstructionData, EngineError> {
        let accounts = self
            .accounts
            .into_iter()
            .map(|meta| {
                let is_payer = meta.pubkey == "$payer";
                let pubkey = if is_payer { payer } else { key(&meta.pubkey)? };
                if is_payer != meta.is_signer || (!is_payer && pubkey == payer) {
                    return Err(invalid(
                        "Every signer must be $payer and every $payer must be marked isSigner",
                    ));
                }
                Ok(SolanaAccountMeta {
                    pubkey,
                    is_signer: meta.is_signer,
                    is_writable: meta.is_writable,
                })
            })
            .collect::<Result<Vec<_>, EngineError>>()?;
        Ok(SolanaInstructionData {
            program_id: key(&self.program_id)?,
            accounts,
            data: self.data,
            encoding: self.encoding,
        })
    }
}

impl SolanaPoolRequest {
    pub(super) fn resolve(
        self,
        payer: Pubkey,
    ) -> Result<SendSolanaTransactionRequest, EngineError> {
        if self.compute_unit_limit == Some(0) {
            return Err(invalid("computeUnitLimit must be positive"));
        }
        let instructions = match (self.transfer, self.instructions) {
            (Some(transfer), None) => vec![transfer.resolve(payer)?],
            (None, Some(items)) if !items.is_empty() => items
                .into_iter()
                .map(|ix| ix.resolve(payer))
                .collect::<Result<_, _>>()?,
            _ => {
                return Err(invalid(
                    "Supply either a transfer or a nonempty list of instructions",
                ));
            }
        };
        // Compile the same message shape, including the engine memo. A dummy
        // blockhash and signature have their final wire sizes. No signing occurs.
        let tx = instruction_transaction(
            &instructions,
            &self.idempotency_key,
            self.compute_unit_limit,
            self.micro_lamports_per_unit,
        )
        .to_versioned_transaction(payer, solana_hash::Hash::default())
        .map_err(|_| invalid("Cannot compile Solana instructions"))?;
        if tx.signatures.len() != 1 || tx.uses_durable_nonce() {
            return Err(invalid("Pools require one payer and a recent blockhash"));
        }
        let wire = encode_transaction_wire(&tx).map_err(|_| invalid("Invalid Solana message"))?;
        if wire.len() > 1232 {
            return Err(invalid(
                "Compiled Solana message exceeds the 1232-byte pool wire limit including the ID memo",
            ));
        }
        Ok(SendSolanaTransactionRequest {
            idempotency_key: self.idempotency_key,
            input: SolanaTransactionInput::new_with_instructions(instructions),
            execution_options: SolanaExecutionOptions {
                signer_address: payer,
                chain_id: self.chain_id,
                max_blockhash_retries: 0,
                commitment: CommitmentLevel::Finalized,
                priority_fee: self.micro_lamports_per_unit.map(|micro_lamports_per_unit| {
                    SolanaPriorityFee::Manual {
                        micro_lamports_per_unit,
                    }
                }),
                compute_unit_limit: self.compute_unit_limit,
            },
            webhook_options: vec![],
        })
    }
}
