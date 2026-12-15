use super::fee_reads::FeeReads;
use std::time::Duration;

/// Fixed overhead added to gas estimates to account for estimation inaccuracies
const GAS_ESTIMATION_FIXED_OVERHEAD: u64 = 50_000;

/// Etherlink chain ID - requires extra gas per authorization list item
const ETHERLINK_CHAIN_ID: u64 = 42793;
/// Extra gas to add per authorization list item on Etherlink
const ETHERLINK_GAS_PER_AUTHORIZATION: u64 = 500_000;

use alloy::{
    consensus::{
        SignableTransaction, Signed, Transaction, TxEip4844Variant, TxEip4844WithSidecar,
        TypedTransaction,
    },
    network::{TransactionBuilder, TransactionBuilder7702},
    primitives::{Bytes, TxKind, U256},
    providers::Provider,
    rpc::types::TransactionRequest as AlloyTransactionRequest,
    signers::Signature,
    transports::RpcError,
};
use engine_core::{
    chain::Chain,
    credentials::SigningCredential,
    error::AlloyRpcErrorToEngineError,
    signer::{AccountSigner, EoaSigningOptions},
    transaction::TransactionTypeData,
};

use crate::eoa::{
    EoaTransactionRequest,
    store::{
        BorrowedTransaction, BorrowedTransactionData, PendingTransaction, SubmittedNoopTransaction,
    },
    worker::{
        EoaExecutorWorker,
        error::{
            EoaExecutorWorkerError, is_retryable_preparation_error, is_unsupported_eip1559_error,
        },
    },
};

// Retry constants for preparation phase
const MAX_PREPARATION_RETRIES: u32 = 3;
const PREPARATION_RETRY_DELAY_MS: u64 = 100;

#[path = "fee_math.rs"]
mod fee_math;

fn limits(requested: Option<&TransactionTypeData>) -> fee_math::Limits {
    use fee_math::Limits;
    let (total, priority) = match requested {
        Some(TransactionTypeData::Legacy(data)) => {
            return data.gas_price.map_or(Limits::Auto, Limits::Legacy);
        }
        Some(TransactionTypeData::Eip1559(data)) => {
            (data.max_fee_per_gas, data.max_priority_fee_per_gas)
        }
        Some(TransactionTypeData::Eip7702(data)) => {
            (data.max_fee_per_gas, data.max_priority_fee_per_gas)
        }
        None => return Limits::Auto,
    };
    if total.is_none() && priority.is_none() {
        Limits::Auto
    } else {
        Limits::Dynamic { total, priority }
    }
}

/// Validate the signed fields during initial authorization, every replay
/// and offline reconstruction. NOOPs have no caller-supplied limits.
/// The API cannot admit access lists or blobs.
pub(crate) fn honors_fee_policy(
    tx: &TypedTransaction,
    request: Option<&EoaTransactionRequest>,
) -> bool {
    let supported = match tx {
        TypedTransaction::Legacy(_) | TypedTransaction::Eip1559(_) => true,
        TypedTransaction::Eip7702(tx) => !tx.authorization_list.is_empty(),
        _ => false,
    };
    supported
        && tx.access_list().is_none_or(|list| list.is_empty())
        && limits(request.and_then(|r| r.transaction_type_data.as_ref())).allows(
            request.and_then(|r| r.gas_limit),
            tx.gas_limit(),
            tx.max_fee_per_gas(),
            tx.max_priority_fee_per_gas(),
        )
}

/// Explicit caller fees remain ceilings during recovery. An unchanged fee pair
/// is not a replacement and must not cause another signature/broadcast attempt.
fn bump_transaction_fees(
    mut tx: TypedTransaction,
    multiplier: u32,
    requested: Option<&TransactionTypeData>,
) -> Option<TypedTransaction> {
    if multiplier <= 100 {
        return None;
    }
    let (fee_cap, priority_cap) = limits(requested).caps();
    let old_fees = (tx.max_fee_per_gas(), tx.max_priority_fee_per_gas());
    let dynamic = |fee: &mut u128, priority: &mut u128| {
        (*fee, *priority) =
            fee_math::capped_dynamic_fees(*fee, *priority, multiplier, fee_cap, priority_cap);
    };
    match &mut tx {
        TypedTransaction::Legacy(tx) => {
            tx.gas_price = fee_math::capped_increase(tx.gas_price, multiplier, fee_cap)
        }
        TypedTransaction::Eip2930(tx) => {
            tx.gas_price = fee_math::capped_increase(tx.gas_price, multiplier, fee_cap)
        }
        TypedTransaction::Eip1559(tx) => {
            dynamic(&mut tx.max_fee_per_gas, &mut tx.max_priority_fee_per_gas)
        }
        TypedTransaction::Eip7702(tx) => {
            dynamic(&mut tx.max_fee_per_gas, &mut tx.max_priority_fee_per_gas)
        }
        TypedTransaction::Eip4844(tx) => match tx {
            TxEip4844Variant::TxEip4844(tx)
            | TxEip4844Variant::TxEip4844WithSidecar(TxEip4844WithSidecar { tx, .. }) => {
                dynamic(&mut tx.max_fee_per_gas, &mut tx.max_priority_fee_per_gas)
            }
        },
    }
    (old_fees != (tx.max_fee_per_gas(), tx.max_priority_fee_per_gas())).then_some(tx)
}

#[cfg(test)]
#[path = "fee_tests.rs"]
mod fee_tests;

/// These errors are useful only before the first signature/dispatch. A send
/// error with the same text remains uncertain and never frees its nonce.
fn is_invalid_preflight_envelope(message: &str) -> bool {
    let message = message.to_ascii_lowercase();
    [
        "intrinsic gas too low",
        "intrinsic gas exceeds",
        "exceeds block gas limit",
        "transaction gas limit too high",
        "unsupported transaction type",
        "transaction type not supported",
        "oversized",
        "max initcode size exceeded",
    ]
    .iter()
    .any(|reason| message.contains(reason))
}

impl<C: Chain> EoaExecutorWorker<C> {
    pub async fn build_and_sign_single_transaction_with_retries(
        &self,
        pending_transaction: &PendingTransaction,
        nonce: u64,
    ) -> Result<BorrowedTransaction, EoaExecutorWorkerError> {
        self.prepare(pending_transaction, nonce, &FeeReads::default())
            .await
    }

    pub(super) async fn prepare<'a>(
        &'a self,
        pending_transaction: &PendingTransaction,
        nonce: u64,
        fees: &FeeReads<'a>,
    ) -> Result<BorrowedTransaction, EoaExecutorWorkerError> {
        let mut last_error = None;

        // Internal retry loop for retryable errors
        for attempt in 0..=MAX_PREPARATION_RETRIES {
            if attempt > 0 {
                // Simple exponential backoff
                let delay = PREPARATION_RETRY_DELAY_MS * (2_u64.pow(attempt - 1));
                tokio::time::sleep(Duration::from_millis(delay)).await;

                tracing::debug!(
                    transaction_id = ?pending_transaction.transaction_id,
                    attempt = attempt,
                    "Retrying transaction preparation"
                );
            }

            match self.prepare_once(pending_transaction, nonce, fees).await {
                Ok(result) => return Ok(result),
                Err(error) => {
                    if matches!(error, EoaExecutorWorkerError::RecoveryRequired { .. })
                        && let Some(journal) = engine_core::recovery::global()
                    {
                        let payload = serde_json::to_value(&pending_transaction.user_request)
                            .map_err(|_| {
                                crate::recovery::eoa_required("Cannot encode recovery payload")
                            })?;
                        if let Some(retained) = journal
                            .eoa_preparation_failure(&pending_transaction.transaction_id, &payload)
                            .await
                            .map_err(crate::recovery::eoa_journal_error)?
                        {
                            let original: EoaExecutorWorkerError = serde_json::from_value(retained)
                                .map_err(|_| {
                                    crate::recovery::eoa_required(
                                        "Invalid preparation failure evidence",
                                    )
                                })?;
                            // Feed the existing failure projection even if a
                            // later release changes the original classifier.
                            // The store re-reads and publishes the first error.
                            return Err(EoaExecutorWorkerError::TransactionBuildFailed {
                                message: format!("Durably rejected before broadcast: {original}"),
                            });
                        }
                        if journal
                            .admission("eoa", &pending_transaction.transaction_id)
                            .await
                            .map_err(crate::recovery::eoa_journal_error)?
                            .is_some_and(|record| {
                                record.state == engine_core::recovery::AdmissionState::Terminal
                                    && record.payload == payload
                            })
                        {
                            // The exact terminal payload was already checked by
                            // eoa_preparation_failure. Route only its stale pending
                            // membership to the store's fenced terminal cleanup;
                            // it must not publish a replacement failure or wait
                            // behind the ordinary unsigned retry/age limits.
                            return Err(EoaExecutorWorkerError::TransactionBuildFailed {
                                message: "Durably terminal intent needs pending scheduling cleanup"
                                    .into(),
                            });
                        }
                    }
                    if is_retryable_preparation_error(&error) && attempt < MAX_PREPARATION_RETRIES {
                        tracing::warn!(
                            transaction_id = ?pending_transaction.transaction_id,
                            attempt = attempt,
                            error = ?error,
                            "Retryable error during transaction preparation, will retry"
                        );
                        last_error = Some(error);
                        continue;
                    } else {
                        // Either deterministic error or exceeded max retries
                        return Err(error);
                    }
                }
            }
        }

        // This should never be reached, but just in case
        Err(
            last_error.unwrap_or_else(|| EoaExecutorWorkerError::InternalError {
                message: "Unexpected error in retry loop".to_string(),
            }),
        )
    }

    pub async fn build_and_sign_single_transaction(
        &self,
        pending_transaction: &PendingTransaction,
        nonce: u64,
    ) -> Result<BorrowedTransaction, EoaExecutorWorkerError> {
        self.prepare_once(pending_transaction, nonce, &FeeReads::default())
            .await
    }

    async fn prepare_once<'a>(
        &'a self,
        pending_transaction: &PendingTransaction,
        nonce: u64,
        fees: &FeeReads<'a>,
    ) -> Result<BorrowedTransaction, EoaExecutorWorkerError> {
        let request = &pending_transaction.user_request;
        // The first operation checks the complete payload, replay key and
        // existing owner in the same SQL snapshot, before any external RPC.
        let typed = self.build_with_fees(request, nonce, fees).await?;
        self.validate_supplied_gas(request, &typed).await?;
        let signed_tx = self
            .sign_transaction(typed, &request.signing_credential)
            .await?;

        Ok(BorrowedTransaction {
            data: BorrowedTransactionData {
                transaction_id: pending_transaction.transaction_id.clone(),
                hash: signed_tx.hash().to_string(),
                signed_transaction: signed_tx,
                borrowed_at: crate::clock::current_timestamp_ms(),
                queued_at: pending_transaction.queued_at,
            },
            user_request: pending_transaction.user_request.clone(),
        })
    }

    pub async fn build_and_sign_noop_transaction(
        &self,
        nonce: u64,
    ) -> Result<Signed<TypedTransaction>, EoaExecutorWorkerError> {
        // Create a minimal transaction to consume the recycled nonce
        // Send 0 ETH to self with minimal gas

        // Build no-op transaction (send 0 to self)
        let mut tx_request = AlloyTransactionRequest::default()
            .with_from(self.eoa)
            .with_to(self.eoa) // Send to self
            .with_value(U256::ZERO) // Send 0 value
            .with_input(Bytes::new()) // No data
            .with_chain_id(self.chain.chain_id())
            .with_nonce(nonce);

        // Estimate gas for the noop — some chains charge
        // significantly more than the standard 21k for a basic transfer.
        let gas_limit = self
            .chain
            .provider()
            .estimate_gas(tx_request.clone())
            .await
            .map_err(|e| EoaExecutorWorkerError::RpcError {
                message: format!(
                    "NOOP gas estimation failed: {}",
                    engine_core::error::rpc_error_diagnostic(&e)
                ),
                inner_error: e.to_engine_error(&self.chain),
            })?;
        tx_request = tx_request.with_gas_limit(gas_limit);

        let tx_request = self
            .estimate_gas_fees(tx_request, &FeeReads::default())
            .await?;
        let built_tx = tx_request.build_typed_tx().map_err(|e| {
            EoaExecutorWorkerError::TransactionBuildFailed {
                message: format!("Failed to build typed transaction for no-op: {e:?}"),
            }
        })?;

        let tx = self
            .sign_transaction(built_tx, &self.noop_signing_credential)
            .await?;

        Ok(tx)
    }

    pub async fn send_noop_transaction(
        &self,
        nonce: u64,
    ) -> Result<SubmittedNoopTransaction, EoaExecutorWorkerError> {
        self.store.ensure_eoa_lock_owned().await?;
        let recovery_id = crate::recovery::reserve_noop(self.chain_id, self.eoa, nonce).await?;
        let retained = if let Some(journal) = engine_core::recovery::global() {
            let replay = format!("evm:{}:{:#x}:{nonce}", self.chain_id, self.eoa);
            journal
                .latest_noop_attempt(&recovery_id, &replay)
                .await
                .map_err(crate::recovery::eoa_journal_error)?
        } else {
            None
        };
        let tx = match retained {
            Some(attempt) => crate::recovery::decode_retained_evm(&attempt, nonce)?,
            None => self.build_and_sign_noop_transaction(nonce).await?,
        };

        self.authorize_while_owned(crate::recovery::before_noop(
            &recovery_id,
            self.chain_id,
            self.eoa,
            &tx,
        ))
        .await?;

        // The nonce is durably assigned even if dispatch is rejected or its
        // response is lost. Remove it from recycling before contacting the node.
        // NOOP has no borrowed retry slot. Gap replay reuses this exact wire.
        let submitted = SubmittedNoopTransaction {
            nonce,
            transaction_hash: tx.hash().to_string(),
        };
        self.store
            .process_noop_transactions(std::slice::from_ref(&submitted))
            .await?;
        self.broadcast_signed(tx).await.map_err(|e| {
            EoaExecutorWorkerError::TransactionSendError {
                message: format!(
                    "NOOP broadcast outcome unknown; retaining reserved identity: {}",
                    engine_core::error::rpc_error_diagnostic(&e)
                ),
                inner_error: e.to_engine_error(&self.chain),
            }
        })?;
        Ok(submitted)
    }

    async fn gas_price<'a>(&'a self, fees: &FeeReads<'a>) -> Result<u128, EoaExecutorWorkerError> {
        fees.legacy
            .join(async {
                self.chain.provider().get_gas_price().await.map_err(|e| {
                    EoaExecutorWorkerError::RpcError {
                        message: format!(
                            "Failed to get legacy gas price: {}",
                            engine_core::error::rpc_error_diagnostic(&e)
                        ),
                        inner_error: e.to_engine_error(&self.chain),
                    }
                })
            })
            .await
    }

    async fn estimate_gas_fees<'a>(
        &'a self,
        tx: AlloyTransactionRequest,
        fees: &FeeReads<'a>,
    ) -> Result<AlloyTransactionRequest, EoaExecutorWorkerError> {
        if tx.gas_price.is_some()
            || (tx.max_fee_per_gas.is_some() && tx.max_priority_fee_per_gas.is_some())
        {
            return Ok(tx);
        }
        let quote = fees
            .dynamic
            .join(async {
                match self.chain.provider().estimate_eip1559_fees().await {
                    Ok(estimate) => Ok(Some((
                        estimate.max_fee_per_gas,
                        estimate.max_priority_fee_per_gas,
                    ))),
                    Err(e) if is_unsupported_eip1559_error(&e) => Ok(None),
                    Err(e) => Err(EoaExecutorWorkerError::RpcError {
                        message: format!(
                            "Failed to estimate EIP-1559 fees: {}",
                            engine_core::error::rpc_error_diagnostic(&e)
                        ),
                        inner_error: e.to_engine_error(&self.chain),
                    }),
                }
            })
            .await?;
        if let Some((max, priority)) = quote {
            let mut result = tx;
            let (fee, tip) = fee_math::complete_quote(
                result.max_fee_per_gas,
                result.max_priority_fee_per_gas,
                max,
                priority,
            )
            .ok_or_else(|| EoaExecutorWorkerError::ChainServiceError {
                chain_id: self.chain_id,
                message: "RPC returned an inverted EIP-1559 quote".into(),
            })?;
            result.max_fee_per_gas = Some(fee);
            result.max_priority_fee_per_gas = Some(tip);
            return Ok(result);
        }
        if tx.max_fee_per_gas.is_some() || tx.max_priority_fee_per_gas.is_some() {
            return Err(EoaExecutorWorkerError::TransactionBuildFailed {
                message: "Cannot estimate explicit EIP-1559 fees on this chain; refusing legacy fallback that would discard caller fee limits".into(),
            });
        }
        if tx.authorization_list().is_some() {
            return Err(EoaExecutorWorkerError::TransactionBuildFailed {
                message: "EIP7702 transactions not supported on chain".into(),
            });
        }
        Ok(tx.with_gas_price(self.gas_price(fees).await?))
    }

    pub async fn build_typed_transaction(
        &self,
        request: &EoaTransactionRequest,
        nonce: u64,
    ) -> Result<TypedTransaction, EoaExecutorWorkerError> {
        self.build_with_fees(request, nonce, &FeeReads::default())
            .await
    }

    async fn build_with_fees<'a>(
        &'a self,
        request: &EoaTransactionRequest,
        nonce: u64,
        fees: &FeeReads<'a>,
    ) -> Result<TypedTransaction, EoaExecutorWorkerError> {
        crate::recovery::validate_eoa_nonce(request, nonce).await?;
        if let Some(TransactionTypeData::Eip7702(data)) = &request.transaction_type_data {
            engine_core::transaction::validate_direct_authorizations(
                request.from,
                data.authorization_list.as_deref().unwrap_or_default(),
                matches!(
                    request.signing_credential,
                    SigningCredential::EvmPool { .. }
                ),
            )
            .map_err(|error| EoaExecutorWorkerError::TransactionBuildFailed {
                message: error.to_string(),
            })?;
        }
        // Build transaction request from stored data
        let mut tx_request = AlloyTransactionRequest::default()
            .with_from(request.from)
            .with_value(request.value)
            .with_input(request.data.clone())
            .with_chain_id(request.chain_id)
            .with_nonce(nonce)
            .with_kind(request.to.map_or(TxKind::Create, TxKind::Call));

        if let Some(gas_limit) = request.gas_limit {
            tx_request = tx_request.with_gas_limit(gas_limit);
        }

        match &request.transaction_type_data {
            Some(TransactionTypeData::Legacy(data)) => {
                let price = match data.gas_price {
                    Some(explicit) => explicit,
                    None => self.gas_price(fees).await?,
                };
                tx_request = tx_request.with_gas_price(price);
            }
            Some(TransactionTypeData::Eip1559(data)) => {
                tx_request.max_fee_per_gas = data.max_fee_per_gas;
                tx_request.max_priority_fee_per_gas = data.max_priority_fee_per_gas;
            }
            Some(TransactionTypeData::Eip7702(data)) => {
                // Recipient code cannot justify deleting admitted authorizations.
                if let Some(list) = &data.authorization_list
                    && !list.is_empty()
                {
                    tx_request = tx_request.with_authorization_list(list.clone());
                }
                tx_request.max_fee_per_gas = data.max_fee_per_gas;
                tx_request.max_priority_fee_per_gas = data.max_priority_fee_per_gas;
            }
            None => {}
        }
        tx_request = self.estimate_gas_fees(tx_request, fees).await?;

        // Estimate gas if needed
        if tx_request.gas.is_none() {
            match self.chain.provider().estimate_gas(tx_request.clone()).await {
                Ok(gas_limit) => {
                    // Widen before scaling: an out-of-range RPC estimate must not
                    // panic a worker or wrap into a smaller signed gas limit.
                    let buffered = u128::from(gas_limit) * 120 / 100
                        + u128::from(GAS_ESTIMATION_FIXED_OVERHEAD);
                    let buffered = u64::try_from(buffered).map_err(|_| {
                        EoaExecutorWorkerError::TransactionBuildFailed {
                            message:
                                "Buffered gas estimate exceeds the transaction gas limit range"
                                    .into(),
                        }
                    })?;
                    tx_request = tx_request.with_gas_limit(buffered);
                }
                Err(e) => {
                    // Check if this is a revert
                    if let RpcError::ErrorResp(error_payload) = &e {
                        if let Some(revert_data) = error_payload.as_revert_data() {
                            // This is a revert - the transaction is fundamentally broken
                            // This should fail the individual transaction, not the worker
                            return Err(EoaExecutorWorkerError::TransactionSimulationFailed {
                                message: format!(
                                    "Transaction reverted during gas estimation: {} (revert: {})",
                                    error_payload.message,
                                    hex::encode(&revert_data)
                                ),
                                inner_error: e.to_engine_error(&self.chain),
                            });
                        } else if error_payload.message.to_lowercase().contains("revert") {
                            // This is a revert - the transaction is fundamentally broken
                            // This should fail the individual transaction, not the worker
                            // We need this fallback case because some providers don't return revert data
                            return Err(EoaExecutorWorkerError::TransactionSimulationFailed {
                                message: format!(
                                    "Transaction reverted during gas estimation: {}",
                                    error_payload.message
                                ),
                                inner_error: e.to_engine_error(&self.chain),
                            });
                        } else if is_invalid_preflight_envelope(&error_payload.message) {
                            return Err(EoaExecutorWorkerError::TransactionSimulationFailed {
                                message: format!(
                                    "Transaction rejected before signing during gas estimation: {}",
                                    error_payload.message
                                ),
                                inner_error: e.to_engine_error(&self.chain),
                            });
                        }
                    }

                    // Not a revert - could be RPC issue, this should nack the worker
                    let engine_error = e.to_engine_error(&self.chain);
                    return Err(EoaExecutorWorkerError::RpcError {
                        message: format!("Gas estimation failed: {engine_error}"),
                        inner_error: engine_error,
                    });
                }
            }
        }

        // Etherlink (42793) requires extra gas per authorization list item
        // because their node's gas estimation doesn't account for it.
        if request.chain_id == ETHERLINK_CHAIN_ID && request.gas_limit.is_none() {
            if let Some(auth_list) = &tx_request.authorization_list {
                let extra = auth_list.len() as u64 * ETHERLINK_GAS_PER_AUTHORIZATION;
                let current_gas = tx_request.gas.unwrap_or(0);
                tracing::debug!(
                    chain_id = ETHERLINK_CHAIN_ID,
                    authorization_count = auth_list.len(),
                    extra_gas = extra,
                    "Adding Etherlink authorization list gas overhead"
                );
                let gas_limit = current_gas.checked_add(extra).ok_or_else(|| {
                    EoaExecutorWorkerError::TransactionBuildFailed {
                        message:
                            "Authorization gas overhead exceeds the transaction gas limit range"
                                .into(),
                    }
                })?;
                tx_request = tx_request.with_gas_limit(gas_limit);
            }
        }

        if let (Some(max_fee), Some(priority)) = (
            tx_request.max_fee_per_gas,
            tx_request.max_priority_fee_per_gas,
        ) {
            if priority > max_fee {
                return Err(EoaExecutorWorkerError::TransactionBuildFailed {
                    message: "Estimated maxPriorityFeePerGas exceeds maxFeePerGas; refusing an invalid fee pair".into(),
                });
            }
        }

        // Build typed transaction
        tx_request
            .build_typed_tx()
            .map_err(|e| EoaExecutorWorkerError::TransactionBuildFailed {
                message: format!("Failed to build typed transaction: {e:?}"),
            })
    }

    pub async fn sign_transaction(
        &self,
        typed_tx: TypedTransaction,
        credential: &SigningCredential,
    ) -> Result<Signed<TypedTransaction>, EoaExecutorWorkerError> {
        engine_core::recovery::ensure_healthy()
            .await
            .map_err(crate::recovery::eoa_journal_error)?;
        let signing_options = EoaSigningOptions {
            from: self.eoa,
            chain_id: Some(self.chain_id),
        };

        let credential = match credential {
            SigningCredential::AwsKms(kms) if kms.kms_client_cache.is_none() => {
                std::borrow::Cow::Owned(
                    credential
                        .clone()
                        .with_aws_kms_cache(&self.kms_client_cache),
                )
            }
            _ => std::borrow::Cow::Borrowed(credential),
        };

        let signature = self
            .signer
            .sign_transaction(signing_options, &typed_tx, credential.as_ref())
            .await
            .map_err(|engine_error| EoaExecutorWorkerError::SigningError {
                message: format!("Failed to sign transaction: {engine_error}"),
                inner_error: engine_error,
            })?;

        let signature = signature.parse::<Signature>().map_err(|e| {
            EoaExecutorWorkerError::SignatureParsingFailed {
                message: format!("Failed to parse signature: {e}"),
            }
        })?;

        Ok(typed_tx.into_signed(signature))
    }

    /// Supplied gas used to bypass all node validation, allowing a permanently
    /// invalid envelope to reserve a nonce at its first dispatch. Ask the node
    /// about its current rules before signing, retaining the caller's gas limit.
    /// This is not a mempool-acceptance promise: rules/state can change, RPCs do
    /// not expose every admission cap, and L2 gas accounting is chain-specific.
    async fn validate_supplied_gas(
        &self,
        request: &EoaTransactionRequest,
        typed_tx: &TypedTransaction,
    ) -> Result<(), EoaExecutorWorkerError> {
        let Some(gas_limit) = request.gas_limit else {
            return Ok(()); // Already estimated while building.
        };
        let rpc_request: AlloyTransactionRequest = typed_tx.clone().into();
        let rpc_request = rpc_request.with_from(request.from);
        match self.chain.provider().estimate_gas(rpc_request).await {
            Ok(estimate) if estimate > gas_limit => {
                Err(EoaExecutorWorkerError::TransactionBuildFailed {
                    message: format!(
                        "Supplied gasLimit {gas_limit} is below the node estimate {estimate}"
                    ),
                })
            }
            Ok(_) => Ok(()),
            Err(error) => {
                if let RpcError::ErrorResp(payload) = &error {
                    if is_invalid_preflight_envelope(&payload.message) {
                        return Err(EoaExecutorWorkerError::TransactionSimulationFailed {
                            message: format!(
                                "Transaction rejected before signing: {}",
                                payload.message
                            ),
                            inner_error: error.to_engine_error(&self.chain),
                        });
                    }
                    // An intentionally reverting execution is still a valid
                    // transaction that consumes its nonce. Explicit gas keeps
                    // that behavior; intrinsic/type/size failures above do not.
                    if payload.as_revert_data().is_some()
                        || payload
                            .message
                            .to_ascii_lowercase()
                            .contains("execution reverted")
                    {
                        return Ok(());
                    }
                }
                Err(EoaExecutorWorkerError::RpcError {
                    message: format!(
                        "Pre-sign gas validation failed: {}",
                        engine_core::error::rpc_error_diagnostic(&error)
                    ),
                    inner_error: error.to_engine_error(&self.chain),
                })
            }
        }
    }

    pub fn apply_gas_bump_to_typed_transaction(
        &self,
        typed_tx: TypedTransaction,
        bump_multiplier: u32, // e.g., 120 for 20% increase
        request: &EoaTransactionRequest,
    ) -> Option<TypedTransaction> {
        bump_transaction_fees(
            typed_tx,
            bump_multiplier,
            request.transaction_type_data.as_ref(),
        )
    }
}
