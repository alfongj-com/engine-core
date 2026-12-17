//! An explicit public allowlist. Never return the journal payload, raw signed
//! wire, credentials, free-form error strings or arbitrary RPC responses.
use super::*;
use alloy::primitives::B256;
use engine_core::{
    execution_options::solana::SolanaChainId,
    finality::{FinalityEvidence, FinalityPolicy},
    recovery::{AdmissionState, ExecutionSnapshot},
};
use solana_signature::Signature;

#[derive(Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
enum State {
    Admitted,
    Attempted,
    Terminal,
    Quarantined,
}

#[derive(Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
enum Outcome {
    Success,
    Reverted,
    PreparationFailed,
}

#[serde_with::skip_serializing_none]
#[derive(Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PoolStatus {
    transaction_id: String,
    pool: String,
    chain_id: String,
    signer_address: String,
    state: State,
    outcome: Option<Outcome>,
    nonce: Option<u64>,
    /// Latest authorized hash, or the winning receipt hash once terminal.
    transaction_hash: Option<String>,
    signature: Option<String>,
    block_number: Option<u64>,
    slot: Option<u64>,
    /// Probabilistic depth when configured. Absent for consensus finality.
    depth: Option<u64>,
}

impl PoolStatus {
    pub(super) fn needs_check(&self, expected: &str) -> Result<bool, EngineError> {
        if self.signature.as_deref() != Some(expected) {
            return Err(invalid("Expected the original pooled Solana signature"));
        }
        match self.state {
            State::Attempted => Ok(true),
            State::Terminal => Ok(false),
            State::Admitted | State::Quarantined => Err(invalid(
                "Transaction is not eligible for a Solana receipt check",
            )),
        }
    }
}

fn inconsistent() -> EngineError {
    EngineError::RecoveryRequired {
        message: "Inconsistent pool transaction evidence".into(),
    }
}

pub(super) async fn load(
    journal: &Arc<RecoveryJournal>,
    pool: &str,
    id: &str,
) -> Result<Option<PoolStatus>, EngineError> {
    let Some(snapshot) = journal
        .pool_execution_snapshot(pool, id)
        .await
        .map_err(crate::recovery::recovery_error)?
    else {
        return Ok(None);
    };
    public_status(pool, snapshot)
}

pub(super) fn public_status(
    pool: &str,
    snapshot: ExecutionSnapshot,
) -> Result<Option<PoolStatus>, EngineError> {
    let ExecutionSnapshot {
        admission,
        latest_evm_hash,
        terminal,
    } = snapshot;
    let payload = &admission.payload;
    let mut nonce = None;
    let mut signature = None;
    let credential = SigningCredential::deserialize(&payload["signingCredential"]);
    let (chain_id, signer_address, pinned_policy) = match credential {
        Ok(SigningCredential::EvmPool {
            pool: name,
            address,
            finality,
        }) if name == pool && admission.kind == "eoa" => {
            let chain = payload["chainId"].as_u64().ok_or_else(inconsistent)?;
            if let Some(key) = admission.replay_key.as_deref() {
                nonce = Some(
                    key.strip_prefix(&format!("evm:{chain}:{address:#x}:"))
                        .ok_or_else(inconsistent)?
                        .parse::<u64>()
                        .map_err(|_| inconsistent())?,
                );
            }
            (format!("evm:{chain}"), address.to_string(), Some(finality))
        }
        Ok(SigningCredential::SolanaPool {
            pool: name,
            public_key,
        }) if name == pool && admission.kind == "solana" => {
            let chain =
                SolanaChainId::deserialize(&payload["transaction"]["executionOptions"]["chainId"])
                    .map_err(|_| inconsistent())?
                    .as_str();
            if let Some(key) = admission.replay_key.as_deref() {
                signature = Some(
                    key.strip_prefix(&format!("solana:{chain}:"))
                        .ok_or_else(inconsistent)?
                        .parse::<Signature>()
                        .map_err(|_| inconsistent())?
                        .to_string(),
                );
            }
            (chain.into(), public_key.to_string(), None)
        }
        _ => return Ok(None),
    };
    if (admission.state == AdmissionState::Terminal) != terminal.is_some()
        || (admission.kind == "eoa" && nonce.is_some() != latest_evm_hash.is_some())
    {
        return Err(inconsistent());
    }
    let mut status = PoolStatus {
        transaction_id: admission.id,
        pool: pool.into(),
        chain_id,
        signer_address,
        nonce,
        signature,
        state: match admission.state {
            AdmissionState::Admitted if admission.replay_key.is_some() => State::Attempted,
            AdmissionState::Admitted => State::Admitted,
            AdmissionState::Terminal => State::Terminal,
            AdmissionState::Quarantined => State::Quarantined,
        },
        outcome: None,
        transaction_hash: latest_evm_hash.map(|h| h.to_string()),
        block_number: None,
        slot: None,
        depth: None,
    };
    if let Some(evidence) = terminal {
        if admission.replay_key.is_none()
            && engine_core::recovery::is_preparation_failure(&admission.kind, &evidence)
        {
            status.outcome = Some(Outcome::PreparationFailed);
        } else {
            if admission.replay_key.is_none() {
                return Err(inconsistent());
            }
            status.outcome = Some(match evidence["outcome"].as_str() {
                Some("success") => Outcome::Success,
                Some("reverted") => Outcome::Reverted,
                _ => return Err(inconsistent()),
            });
            if admission.kind == "eoa" {
                if evidence["chainId"] != payload["chainId"] {
                    return Err(inconsistent());
                }
                status.transaction_hash = Some(
                    B256::deserialize(&evidence["transactionHash"])
                        .map_err(|_| inconsistent())?
                        .to_string(),
                );
                let finality = FinalityEvidence::deserialize(&evidence["finality"])
                    .map_err(|_| inconsistent())?;
                if Some(finality.policy) != pinned_policy {
                    return Err(inconsistent());
                }
                status.block_number = Some(finality.block_number);
                if let FinalityPolicy::Depth { confirmations } = finality.policy {
                    status.depth = Some(confirmations);
                }
            } else {
                if evidence["chainId"] != status.chain_id
                    || evidence["signature"].as_str() != status.signature.as_deref()
                    || evidence["commitment"] != "finalized"
                {
                    return Err(inconsistent());
                }
                status.slot = Some(evidence["slot"].as_u64().ok_or_else(inconsistent)?);
            }
        }
    }
    Ok(Some(status))
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy::primitives::Address;
    use engine_core::recovery::AdmissionRecord;
    use serde_json::{Value, json};
    use solana_pubkey::Pubkey;

    fn snapshot(chain: &str, state: AdmissionState, bound: bool) -> ExecutionSnapshot {
        let public_key = Pubkey::new_unique();
        let address = Address::repeat_byte(7);
        let signature = Signature::from([2; 64]);
        let (credential, key) = if chain == "eoa" {
            (
                SigningCredential::EvmPool {
                    pool: "pay".into(),
                    address,
                    finality: FinalityPolicy::Depth { confirmations: 2 },
                },
                format!("evm:1:{address:#x}:42"),
            )
        } else {
            (
                SigningCredential::SolanaPool {
                    pool: "pay".into(),
                    public_key,
                },
                format!("solana:solana:local:{signature}"),
            )
        };
        ExecutionSnapshot {
            admission:AdmissionRecord{
                id:"invoice".into(), kind:chain.into(), fingerprint:"hidden".into(),state,
                payload:json!({"signingCredential":credential,"chainId":1,
                    "transaction":{"executionOptions":{"chainId":"solana:local"}},
                    "webhookOptions":[{"secret":"hidden"}],"data":"hidden"}),
                replay_key: bound.then_some(key),
            },
            latest_evm_hash:(chain=="eoa" && bound).then_some(B256::repeat_byte(8)),
            terminal:(state==AdmissionState::Terminal).then(|| {
                if !bound {
                    json!({"kind":format!("{chain}_preparation_failure"),"error":{"message":"hidden"}})
                } else if chain=="eoa" {
                    json!({"outcome":"success","chainId":1,"transactionHash": B256::repeat_byte(9),
                        "finality":{"policy":{"mode":"depth","confirmations":2},"blockNumber":121,
                        "blockHash":B256::repeat_byte(10),"checkpointNumber":122,"checkpointHash":B256::repeat_byte(11)}})
                } else {
                    json!({"outcome":"reverted","signature":signature.to_string(),"slot":123,"chainId":"solana:local","commitment":"finalized"})
                }
            })
        }
    }

    fn read(source: ExecutionSnapshot) -> Value {
        let public = public_status("pay", source).unwrap().unwrap();
        let body = serde_json::to_value(public).unwrap();
        for forbidden in [
            "hidden",
            "signingCredential",
            "replayKey",
            "webhook",
            "private",
        ] {
            assert!(!body.to_string().contains(forbidden));
        }
        body
    }

    #[test]
    fn every_public_phase_is_redacted_and_terminal_identity_is_the_receipt_winner() {
        for kind in ["eoa", "solana"] {
            assert!(
                public_status("another", snapshot(kind, AdmissionState::Terminal, true))
                    .unwrap()
                    .is_none()
            );
            assert_eq!(
                read(snapshot(kind, AdmissionState::Admitted, false))["state"],
                "admitted"
            );
            let authorized = read(snapshot(kind, AdmissionState::Admitted, true));
            assert_eq!(authorized["state"], "attempted");
            assert!(authorized.get("outcome").is_none());
            assert_eq!(
                read(snapshot(kind, AdmissionState::Quarantined, true))["state"],
                "quarantined"
            );
            let rejected = read(snapshot(kind, AdmissionState::Terminal, false));
            assert_eq!(rejected["state"], "terminal");
            assert_eq!(rejected["outcome"], "preparationFailed");
            assert!(
                rejected.get("signature").is_none() && rejected.get("transactionHash").is_none()
            );
            let result = read(snapshot(kind, AdmissionState::Terminal, true));
            if kind == "eoa" {
                assert_eq!(
                    authorized["transactionHash"],
                    B256::repeat_byte(8).to_string()
                );
                assert_eq!(result["transactionHash"], B256::repeat_byte(9).to_string());
                assert_eq!(result["outcome"], "success");
                assert_eq!(result["nonce"], 42);
                assert_eq!(result["blockNumber"], 121);
                assert_eq!(result["depth"], 2);
            } else {
                assert_eq!(result["outcome"], "reverted");
                assert_eq!(result["slot"], 123);
                assert_eq!(result["signature"], authorized["signature"]);
                assert!(result.get("nonce").is_none());
            }
        }
    }

    #[test]
    fn mismatched_or_missing_evidence_is_not_a_public_outcome() {
        for kind in ["eoa", "solana"] {
            let mut source = snapshot(kind, AdmissionState::Terminal, true);
            source.terminal = None;
            assert!(public_status("pay", source).is_err());
            let mut source = snapshot(kind, AdmissionState::Terminal, true);
            source.terminal.as_mut().unwrap()["chainId"] = json!("other");
            assert!(public_status("pay", source).is_err());
            let mut source = snapshot(kind, AdmissionState::Terminal, true);
            source.admission.replay_key = Some("foreign".into());
            assert!(public_status("pay", source).is_err());
        }
        let mut source = snapshot("eoa", AdmissionState::Terminal, true);
        source.terminal.as_mut().unwrap()["finality"]["policy"]["confirmations"] = json!(1);
        assert!(public_status("pay", source).is_err());
        let mut source = snapshot("solana", AdmissionState::Terminal, true);
        source.terminal.as_mut().unwrap()["signature"] =
            json!(Signature::from([7; 64]).to_string());
        assert!(public_status("pay", source).is_err());
    }
}

#[cfg(test)]
#[path = "status_observations.rs"]
mod observations;
