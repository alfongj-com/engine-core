//! Durable authorization at the last boundary before transaction broadcast.

use crate::eoa::{EoaTransactionRequest, worker::error::EoaExecutorWorkerError};
use alloy::{
    consensus::{Signed, Transaction, TxEnvelope, TypedTransaction},
    eips::eip2718::Encodable2718,
};
use engine_core::{error::EngineError, recovery};
use serde::Serialize;
use serde_json::json;
use std::time::Duration;
use twmq::job::{JobError, RequeuePosition};

pub(crate) async fn validate<T: Serialize>(
    kind: &str,
    id: &str,
    payload: &T,
) -> Result<(), EngineError> {
    if let Some(journal) = recovery::global() {
        let value =
            serde_json::to_value(payload).map_err(|_| error("Cannot encode recovery payload"))?;
        journal
            .validate_payload(kind, id, &value)
            .await
            .map_err(from_journal_error)?;
    }
    Ok(())
}

pub(crate) fn error(message: &str) -> EngineError {
    EngineError::InternalError {
        message: message.into(),
    }
}

/// Preserve the one recoverable journal error through executor adapters. A
/// pending publication is not broadcast permission: retry all original gates.
pub(crate) fn from_journal_error(error: recovery::RecoveryError) -> EngineError {
    match error {
        recovery::RecoveryError::PublicationPending => EngineError::RecoveryPending {
            message: error.to_string(),
        },
        _ => self::error(&error.to_string()),
    }
}

/// Keep the executor's existing delay for every other error. Only the typed
/// publication state may bypass a long reconciliation polling delay.
pub(crate) fn nack<T>(
    error: EngineError,
    fallback_delay: Duration,
    wrap: impl FnOnce(EngineError) -> T,
) -> JobError<T> {
    let delay = if matches!(error, EngineError::RecoveryPending { .. }) {
        Duration::from_secs(2)
    } else {
        fallback_delay
    };
    JobError::Nack {
        error: wrap(error),
        delay: Some(delay),
        position: RequeuePosition::Last,
    }
}

pub(crate) fn eoa_error(error: EngineError) -> EoaExecutorWorkerError {
    match error {
        EngineError::RecoveryPending { message } => {
            EoaExecutorWorkerError::RecoveryPending { message }
        }
        _ => eoa_required(error),
    }
}

pub(crate) fn eoa_journal_error(error: recovery::RecoveryError) -> EoaExecutorWorkerError {
    eoa_error(from_journal_error(error))
}

pub(crate) fn eoa_required(error: impl std::fmt::Display) -> EoaExecutorWorkerError {
    EoaExecutorWorkerError::RecoveryRequired {
        message: error.to_string(),
    }
}

pub(crate) async fn validate_eoa_nonce(
    request: &EoaTransactionRequest,
    nonce: u64,
) -> Result<(), EoaExecutorWorkerError> {
    if nonce >= crate::eoa::nonce::MAX_CURSOR {
        return Err(eoa_required("Nonce exceeds exact storage bounds"));
    }
    if let Some(journal) = recovery::global() {
        let key = format!("evm:{}:{:#x}:{nonce}", request.chain_id, request.from);
        let payload = serde_json::to_value(request).map_err(eoa_required)?;
        journal
            .validate_eoa_preparation(&request.transaction_id, &key, &payload)
            .await
            .map_err(eoa_journal_error)?;
    }
    Ok(())
}

pub(crate) async fn before_eoa(
    request: &EoaTransactionRequest,
    tx: &Signed<TypedTransaction>,
) -> Result<(), EoaExecutorWorkerError> {
    let Some(journal) = recovery::global() else {
        return Ok(());
    };
    journal
        .before_broadcast_batch(vec![eoa_attempt(request, tx)?])
        .await
        .map_err(eoa_journal_error)
}

pub(crate) async fn before_eoa_range(
    transactions: &[crate::eoa::store::BorrowedTransaction],
) -> Result<(), EoaExecutorWorkerError> {
    let Some(journal) = recovery::global() else {
        return Ok(());
    };
    let requests = transactions
        .iter()
        .map(|borrowed| eoa_attempt(&borrowed.user_request, &borrowed.signed_transaction))
        .collect::<Result<Vec<_>, _>>()?;
    journal
        .before_broadcast_batch(requests)
        .await
        .map_err(eoa_journal_error)
}

fn eoa_attempt(
    request: &EoaTransactionRequest,
    tx: &Signed<TypedTransaction>,
) -> Result<recovery::Broadcast, EoaExecutorWorkerError> {
    let wire_bytes = validate_eoa_wire_bytes(request, tx)?;
    let nonce = tx.tx().nonce();
    let key = format!("evm:{}:{:#x}:{nonce}", request.chain_id, request.from);
    let payload = serde_json::to_value(request).map_err(eoa_required)?;
    recovery::Broadcast::new(
        "eoa",
        &request.transaction_id,
        &key,
        &payload,
        json!({
            "transactionHash": tx.hash().to_string(), "chainId": request.chain_id,
            "sender": request.from, "nonce": nonce,
            "signedTransaction": format!("0x{}", hex::encode(&wire_bytes)),
        }),
    )
    .map_err(eoa_journal_error)
}

pub(crate) fn validate_eoa_wire(
    request: &EoaTransactionRequest,
    tx: &Signed<TypedTransaction>,
) -> Result<(), EoaExecutorWorkerError> {
    validate_eoa_wire_bytes(request, tx).map(|_| ())
}

#[cfg(test)]
fn validate_noop_wire(
    chain_id: u64,
    sender: alloy::primitives::Address,
    tx: &Signed<TypedTransaction>,
) -> Result<(), EoaExecutorWorkerError> {
    validate_noop_wire_bytes(chain_id, sender, tx).map(|_| ())
}

fn validate_eoa_wire_bytes(
    request: &EoaTransactionRequest,
    tx: &Signed<TypedTransaction>,
) -> Result<Vec<u8>, EoaExecutorWorkerError> {
    let wire_bytes = validate_signed_hash(tx)?;
    let transaction = tx.tx();
    if let TypedTransaction::Eip7702(tx) = transaction {
        engine_core::transaction::validate_direct_authorizations(
            request.from,
            &tx.authorization_list,
            matches!(
                request.signing_credential,
                engine_core::credentials::SigningCredential::EvmPool { .. }
            ),
        )
        .map_err(eoa_required)?;
    }
    let expected_authorizations = match &request.transaction_type_data {
        Some(engine_core::transaction::TransactionTypeData::Eip7702(data)) => {
            data.authorization_list.as_deref().unwrap_or_default()
        }
        _ => &[],
    };
    if transaction.chain_id() != Some(request.chain_id)
        || !crate::eoa::worker::honors_fee_policy(transaction, Some(request))
        || transaction.to() != request.to
        || transaction.value() != request.value
        || transaction.input() != &request.data
        || transaction.authorization_list().unwrap_or_default() != expected_authorizations
        || tx
            .signature()
            .recover_address_from_prehash(&tx.signature_hash())
            .ok()
            != Some(request.from)
    {
        return Err(eoa_required(
            "Signed transaction does not match its durable admission",
        ));
    }
    Ok(wire_bytes)
}

pub(crate) async fn reserve_noop(
    chain_id: u64,
    sender: alloy::primitives::Address,
    nonce: u64,
) -> Result<String, EoaExecutorWorkerError> {
    let id = format!("__engine_noop:{chain_id}:{sender:#x}:{nonce}");
    if let Some(journal) = recovery::global() {
        let payload = json!({"chainId":chain_id, "sender":sender, "nonce":nonce});
        let fingerprint =
            recovery::admission_fingerprint("eoa_noop", &payload).map_err(eoa_journal_error)?;
        let reserved = journal
            .reserve_admission("eoa_noop", &id, &fingerprint, payload)
            .await
            .map_err(eoa_journal_error)?;
        if reserved.terminal {
            return Err(eoa_required("Finalized NOOP cannot be broadcast again"));
        }
        journal
            .validate_replay_binding(
                "eoa_noop",
                &id,
                &format!("evm:{chain_id}:{sender:#x}:{nonce}"),
            )
            .await
            .map_err(eoa_journal_error)?;
    }
    Ok(id)
}

/// Read a retained signed identity without granting broadcast permission.
/// Callers must validate the exact admission and journal again before send.
pub(crate) fn decode_retained_evm(
    attempt: &serde_json::Value,
    nonce: u64,
) -> Result<Signed<TypedTransaction>, EoaExecutorWorkerError> {
    use alloy::eips::eip2718::Decodable2718;
    let invalid = || eoa_required("Malformed or inconsistent retained EVM identity");
    let bytes = attempt
        .get("signedTransaction")
        .and_then(|x| x.as_str())
        .and_then(|wire| wire.strip_prefix("0x"))
        .ok_or_else(invalid)?;
    let bytes = hex::decode(bytes).map_err(|_| invalid())?;
    let mut remaining = bytes.as_slice();
    let envelope = TxEnvelope::decode_2718(&mut remaining).map_err(|_| invalid())?;
    if !remaining.is_empty()
        || envelope.encoded_2718() != bytes
        || envelope.nonce() != nonce
        || attempt.get("transactionHash").and_then(|x| x.as_str())
            != Some(envelope.tx_hash().to_string().as_str())
    {
        return Err(invalid());
    }
    Ok(envelope.into_signed())
}

pub(crate) async fn before_noop(
    id: &str,
    chain_id: u64,
    sender: alloy::primitives::Address,
    tx: &Signed<TypedTransaction>,
) -> Result<(), EoaExecutorWorkerError> {
    let Some(journal) = recovery::global() else {
        return Ok(());
    };
    let wire_bytes = validate_noop_wire_bytes(chain_id, sender, tx)?;
    let expected_id = format!("__engine_noop:{chain_id}:{sender:#x}:{}", tx.tx().nonce());
    if id != expected_id {
        return Err(eoa_required("NOOP ID does not match its nonce reservation"));
    }
    journal
        .validate_payload(
            "eoa_noop",
            id,
            &json!({"chainId":chain_id,"sender":sender,"nonce":tx.tx().nonce()}),
        )
        .await
        .map_err(eoa_journal_error)?;
    let replay_key = format!("evm:{chain_id}:{sender:#x}:{}", tx.tx().nonce());
    journal
        .before_broadcast(
            "eoa_noop",
            id,
            &replay_key,
            json!({
                "transactionHash": tx.hash().to_string(), "chainId":chain_id,
                "sender":sender, "nonce":tx.tx().nonce(),
                "signedTransaction":format!("0x{}", hex::encode(&wire_bytes)),
            }),
        )
        .await
        .map_err(eoa_journal_error)
}

fn validate_noop_wire_bytes(
    chain_id: u64,
    sender: alloy::primitives::Address,
    tx: &Signed<TypedTransaction>,
) -> Result<Vec<u8>, EoaExecutorWorkerError> {
    let wire_bytes = validate_signed_hash(tx)?;
    let transaction = tx.tx();
    if transaction.chain_id() != Some(chain_id)
        || !crate::eoa::worker::honors_fee_policy(transaction, None)
        || transaction.to() != Some(sender)
        || !transaction.value().is_zero()
        || !transaction.input().is_empty()
        || !transaction
            .authorization_list()
            .unwrap_or_default()
            .is_empty()
        || tx
            .signature()
            .recover_address_from_prehash(&tx.signature_hash())
            .ok()
            != Some(sender)
    {
        return Err(eoa_required(
            "Signed NOOP does not match its durable reservation",
        ));
    }
    Ok(wire_bytes)
}

/// Alloy's Signed deserializer accepts a cached hash without recomputing it.
/// The durable identity must refer to the bytes we actually authorize/broadcast.
fn validate_signed_hash(tx: &Signed<TypedTransaction>) -> Result<Vec<u8>, EoaExecutorWorkerError> {
    let envelope: TxEnvelope = tx.clone().into();
    let wire_bytes = envelope.encoded_2718();
    if alloy::primitives::keccak256(&wire_bytes) != *tx.hash() {
        return Err(eoa_required(
            "Cached transaction hash does not match signed wire bytes",
        ));
    }
    Ok(wire_bytes)
}

#[cfg(test)]
#[path = "recovery_tests.rs"]
mod tests;
