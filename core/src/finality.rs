//! Finality evidence from a qualified RPC. This is not a consensus/light-client
//! proof. Callers must durably fence checkpoint advancement and terminal effects.

pub(crate) mod decision;

use alloy::{
    consensus::TxReceipt,
    primitives::B256,
    providers::Provider,
    rpc::types::{BlockNumberOrTag, TransactionReceipt},
};
use serde::{Deserialize, Serialize};

use crate::{
    chain::Chain,
    error::{AlloyRpcErrorToEngineError, EngineError},
};

/// Depth is an explicit probabilistic policy, never a fallback for finalized.
/// `confirmations` counts blocks *after* the receipt's block.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum FinalityPolicy {
    #[default]
    Finalized,
    Depth {
        confirmations: u64,
    },
}

impl<'de> Deserialize<'de> for FinalityPolicy {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // A unit variant silently ignores extra fields even with Serde's
        // deny_unknown_fields. An empty struct variant rejects ambiguous config.
        #[derive(Deserialize)]
        #[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
        enum Policy {
            Finalized {},
            Depth {
                #[serde(deserialize_with = "deserialize_confirmations")]
                confirmations: u64,
            },
        }
        Ok(match Policy::deserialize(deserializer)? {
            Policy::Finalized {} => Self::Finalized,
            Policy::Depth { confirmations } => Self::Depth { confirmations },
        })
    }
}

// config::Environment represents nested enum fields as strings unless global
// coercion is enabled. Accept decimal strings without broadening the policy to
// floats, negatives, booleans, or overflow; serialization remains numeric.
fn deserialize_confirmations<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<u64, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum NumberOrString {
        Number(u64),
        Text(String),
    }
    match NumberOrString::deserialize(deserializer)? {
        NumberOrString::Number(value) => Ok(value),
        NumberOrString::Text(value)
            if !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()) =>
        {
            value.parse().map_err(serde::de::Error::custom)
        }
        NumberOrString::Text(_) => Err(serde::de::Error::custom(
            "Finality confirmations must be an unsigned decimal integer",
        )),
    }
}

impl FinalityPolicy {
    pub fn validate(self, chain_id: u64) -> Result<(), EngineError> {
        if matches!(self, Self::Depth { confirmations: 0 }) && chain_id != 31337 {
            return Err(EngineError::RpcConfigError {
                message: "Finality depth must be positive; zero is restricted to local chain 31337"
                    .into(),
            });
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FinalityEvidence {
    pub block_number: u64,
    pub block_hash: B256,
    /// Highest qualified block: finalized tag, or observed latest minus depth.
    /// The unqualified tip must never become a durable depth checkpoint.
    pub checkpoint_number: u64,
    pub checkpoint_hash: B256,
    /// A depth policy must be displayed as probabilistic, not consensus finality.
    pub policy: FinalityPolicy,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FinalityAssessment {
    Pending {
        canonical: bool,
    },
    Orphaned,
    /// The configured policy is satisfied; inspect `policy` before describing
    /// the guarantee. Explicit depth policies remain probabilistic.
    Finalized(FinalityEvidence),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointContinuity {
    Consistent,
    Unavailable,
    Conflict,
}

/// Check a retained checkpoint against the provider's current canonical view.
/// A null/failed lookup is not proof of a reorg. The caller must persist/fence
/// monotonic checkpoint progress separately and quarantine positive conflicts.
pub async fn assess_checkpoint_continuity(
    chain: &impl Chain,
    previous: &FinalityEvidence,
) -> Result<CheckpointContinuity, EngineError> {
    let Some(block) = chain
        .provider()
        .get_block_by_number(BlockNumberOrTag::Number(previous.checkpoint_number))
        .await
        .map_err(|error| error.to_engine_error(chain))?
    else {
        return Ok(CheckpointContinuity::Unavailable);
    };
    if block.header.number != previous.checkpoint_number {
        return Err(inconsistent(
            "RPC returned the wrong checkpoint block number",
        ));
    }
    Ok(if block.header.hash == previous.checkpoint_hash {
        CheckpointContinuity::Consistent
    } else {
        CheckpointContinuity::Conflict
    })
}

fn inconsistent(message: &'static str) -> EngineError {
    EngineError::InternalError {
        message: message.into(),
    }
}

/// The identity shared by receipts in one block. Validate every receipt's
/// hash and status separately before sharing any block-level evidence.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ReceiptBlock {
    number: u64,
    hash: B256,
}

impl ReceiptBlock {
    pub fn from_receipt<R: TxReceipt>(
        expected_hash: B256,
        receipt: &TransactionReceipt<R>,
    ) -> Result<Option<Self>, EngineError> {
        if receipt.transaction_hash != expected_hash {
            return Err(inconsistent(
                "Receipt transaction hash does not match stored attempt",
            ));
        }
        if receipt.inner.status_or_post_state().as_eip658().is_none() {
            return Err(inconsistent("Receipt does not contain an execution status"));
        }
        Ok(receipt
            .block_number
            .zip(receipt.block_hash)
            .map(|(number, hash)| Self { number, hash }))
    }
}

type Assessment = Result<FinalityAssessment, EngineError>;
const FINALITY_RPC_CONCURRENCY: usize = 8;

struct Observation {
    block: ReceiptBlock,
    // Only an unresolved entry proceeds to the next phase.
    outcome: Option<Assessment>,
}

async fn read_block(
    chain: &impl Chain,
    tag: BlockNumberOrTag,
) -> Result<Option<ReceiptBlock>, EngineError> {
    let Some(block) = chain
        .provider()
        .get_block_by_number(tag)
        .await
        .map_err(|error| error.to_engine_error(chain))?
    else {
        return Ok(None);
    };
    if matches!(tag, BlockNumberOrTag::Number(n) if block.header.number != n) {
        return Err(inconsistent(
            "RPC returned the wrong canonical block number",
        ));
    }
    Ok(Some(ReceiptBlock {
        number: block.header.number,
        hash: block.header.hash,
    }))
}

async fn compare_canonical(chain: &impl Chain, observations: &mut [Observation]) {
    use futures::{StreamExt, stream};
    stream::iter(observations)
        .for_each_concurrent(FINALITY_RPC_CONCURRENCY, |entry| async move {
            if entry.outcome.is_some() {
                return;
            }
            entry.outcome =
                match read_block(chain, BlockNumberOrTag::Number(entry.block.number)).await {
                    Ok(Some(actual)) if actual == entry.block => None,
                    Ok(Some(_)) => Some(Ok(FinalityAssessment::Orphaned)),
                    Ok(None) => Some(Ok(FinalityAssessment::Pending { canonical: false })),
                    Err(error) => Some(Err(error)),
                };
        })
        .await;
}

// Independent reads from a load-balanced endpoint must never settle
// different hashes at a single height, including the qualified boundary.
fn consistent_blocks(boundary: ReceiptBlock, observations: &[Observation]) -> bool {
    let mut seen = std::collections::HashMap::new();
    for entry in observations.iter().filter(|r| r.outcome.is_none()) {
        let block = entry.block;
        if (block.number == boundary.number && block != boundary)
            || (observations.len() > 1
                && seen
                    .insert(block.number, block.hash)
                    .is_some_and(|previous| previous != block.hash))
        {
            return false;
        }
    }
    true
}

/// Bracket one policy head with both canonical reads for *every* qualified
/// receipt block. The head and depth boundary are never cached across pages.
/// A missing or orphaned block does not suppress another block's proof.
async fn page_boundary(
    chain: &impl Chain,
    policy: FinalityPolicy,
    observations: &mut [Observation],
) -> Result<Option<ReceiptBlock>, EngineError> {
    compare_canonical(chain, observations).await;
    if observations.iter().all(|r| r.outcome.is_some()) {
        return Ok(None);
    }
    let (tag, depth) = match policy {
        FinalityPolicy::Finalized => (BlockNumberOrTag::Finalized, 0),
        FinalityPolicy::Depth { confirmations } => (BlockNumberOrTag::Latest, confirmations),
    };
    let Some(head) = read_block(chain, tag).await? else {
        return Ok(None);
    };
    let mut qualified = None;
    for entry in observations.iter_mut().filter(|r| r.outcome.is_none()) {
        match decision::coverage(entry.block.number, head.number, depth) {
            decision::Coverage::Overflow => {
                entry.outcome = Some(Err(inconsistent(
                    "Finality depth exceeds representable block height",
                )));
            }
            decision::Coverage::Pending => {
                entry.outcome = Some(Ok(FinalityAssessment::Pending { canonical: true }));
            }
            decision::Coverage::Qualified(height) => qualified = Some(height),
        }
    }
    let Some(height) = qualified else {
        return Ok(None);
    };
    let boundary = if depth == 0 {
        head
    } else {
        let Some(block) = read_block(chain, BlockNumberOrTag::Number(height)).await? else {
            return Ok(None);
        };
        block
    };

    compare_canonical(chain, observations).await;
    if observations.iter().all(|r| r.outcome.is_some()) {
        return Ok(None);
    }
    // Keep the original order even when the boundary equals a receipt block.
    // A changing head is transient. Only qualified history can become durable.
    let Some(rechecked) = read_block(chain, BlockNumberOrTag::Number(boundary.number)).await?
    else {
        return Ok(None);
    };
    if rechecked != boundary {
        return Err(inconsistent(
            "Finality checkpoint changed during receipt reconciliation",
        ));
    }
    if !consistent_blocks(boundary, observations) {
        return Err(inconsistent(
            "Contradictory block hashes in one receipt page",
        ));
    }
    if boundary != head {
        let Some(tip) = read_block(chain, BlockNumberOrTag::Number(head.number)).await? else {
            return Ok(None);
        };
        if tip != head {
            return Err(inconsistent(
                "Observed head changed during depth reconciliation",
            ));
        }
    }
    Ok(Some(boundary))
}

/// Assess distinct blocks from one endpoint and policy. The result order is
/// the input order. All successful proofs use the exact same checkpoint.
/// Callers still own the durable checkpoint compare-and-swap and chain fence.
pub async fn assess_receipt_blocks(chain: &impl Chain, blocks: &[ReceiptBlock]) -> Vec<Assessment> {
    let policy = chain.finality_policy();
    let mut observations: Vec<_> = blocks
        .iter()
        .map(|&block| Observation {
            block,
            outcome: None,
        })
        .collect();
    let boundary = match policy.validate(chain.chain_id()) {
        Ok(()) => page_boundary(chain, policy, &mut observations).await,
        Err(error) => Err(error),
    };
    observations
        .into_iter()
        .map(|entry| {
            entry.outcome.unwrap_or_else(|| match &boundary {
                Err(error) => Err(error.clone()),
                Ok(None) => Ok(FinalityAssessment::Pending { canonical: true }),
                Ok(Some(checkpoint)) => Ok(FinalityAssessment::Finalized(FinalityEvidence {
                    block_number: entry.block.number,
                    block_hash: entry.block.hash,
                    checkpoint_number: checkpoint.number,
                    checkpoint_hash: checkpoint.hash,
                    policy,
                })),
            })
        })
        .collect()
}

/// A single receipt uses the same checks as a one-block page.
pub async fn assess_receipt_finality<R: TxReceipt>(
    chain: &impl Chain,
    expected_hash: B256,
    receipt: &TransactionReceipt<R>,
) -> Result<FinalityAssessment, EngineError> {
    chain.finality_policy().validate(chain.chain_id())?;
    let Some(block) = ReceiptBlock::from_receipt(expected_hash, receipt)? else {
        return Ok(FinalityAssessment::Pending { canonical: false });
    };
    assess_receipt_blocks(chain, &[block])
        .await
        .pop()
        .ok_or_else(|| inconsistent("Missing receipt assessment"))?
}

#[cfg(test)]
#[path = "finality_tests.rs"]
mod tests;
