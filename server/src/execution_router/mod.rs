use std::sync::Arc;

use alloy::primitives::U256;
use engine_core::{
    chain::{ChainService, RpcCredentials},
    credentials::SigningCredential,
    error::EngineError,
    execution_options::{
        BaseExecutionOptions, ExecutionOptions, QueuedTransaction, SendTransactionRequest,
        SpecificExecutionOptions, WebhookOptions, aa::Erc4337ExecutionOptions,
        eoa::EoaExecutionOptions,
    },
    transaction::InnerTransaction,
};
use engine_eip7702_core::delegated_account::DelegatedAccount;
use engine_executors::{
    eoa::{
        EoaExecutorJobHandler, EoaExecutorStore, EoaTransactionRequest,
        authorization_cache::EoaAuthorizationCache,
    },
    external_bundler::send::{ExternalBundlerSendHandler, ExternalBundlerSendJobData},
    solana_executor::worker::{SolanaExecutorJobData, SolanaExecutorJobHandler},
    transaction_registry::TransactionRegistry,
    webhook::WebhookJobHandler,
};
use twmq::{Queue, error::TwmqError, redis::aio::ConnectionManager};

use crate::chains::ThirdwebChainService;

pub struct ExecutionRouter {
    pub redis: ConnectionManager,
    pub namespace: Option<String>,
    pub webhook_queue: Arc<Queue<WebhookJobHandler>>,
    pub external_bundler_send_queue: Arc<Queue<ExternalBundlerSendHandler<ThirdwebChainService>>>,
    pub eoa_executor_queue: Arc<Queue<EoaExecutorJobHandler<ThirdwebChainService>>>,
    pub solana_executor_queue: Arc<Queue<SolanaExecutorJobHandler>>,
    pub transaction_registry: Arc<TransactionRegistry>,
    pub chains: Arc<ThirdwebChainService>,
    pub authorization_cache: EoaAuthorizationCache,
}

impl ExecutionRouter {
    pub(crate) fn validate_webhooks(&self, options: &[WebhookOptions]) -> Result<(), EngineError> {
        self.webhook_queue
            .handler
            .validate_destinations(options)
            .map_err(|error| EngineError::ValidationError {
                message: error.to_string(),
            })
    }

    pub async fn execute(
        &self,
        execution_request: SendTransactionRequest,
        rpc_credentials: RpcCredentials,
        signing_credential: engine_core::credentials::SigningCredential,
    ) -> Result<Vec<QueuedTransaction>, EngineError> {
        engine_core::recovery::fairness::scope(
            engine_core::recovery::fairness::ChainScope::Evm(
                execution_request.execution_options.base.chain_id,
            ),
            self.execute_scoped(execution_request, rpc_credentials, signing_credential),
        )
        .await
    }

    async fn execute_scoped(
        &self,
        execution_request: SendTransactionRequest,
        rpc_credentials: RpcCredentials,
        signing_credential: engine_core::credentials::SigningCredential,
    ) -> Result<Vec<QueuedTransaction>, EngineError> {
        let SendTransactionRequest {
            execution_options,
            params,
            webhook_options,
        } = execution_request;
        let route = validate_execution_request(&execution_options, &params)?;
        self.validate_webhooks(&webhook_options)?;
        let base = &execution_options.base;
        let configured = self.chains.is_configured(base.chain_id);
        let operator_rpc = matches!(rpc_credentials, RpcCredentials::Configured);
        if configured && !operator_rpc {
            return Err(EngineError::ValidationError {
                message: "Configured RPC access requires x-engine-signing-token without Thirdweb RPC headers".into()
            });
        }
        // Only a single pool request may be a read-only retry of a
        // retired chain. execute_eoa checks its complete fingerprint.
        let pool_retry =
            matches!(signing_credential, SigningCredential::EvmPool { .. }) && params.len() == 1;
        if operator_rpc && ((!configured && !pool_retry) || !matches!(route, Route::Eoa(_))) {
            return Err(EngineError::ValidationError {
                message: "Configured RPC credentials require an explicitly configured chain and EOA execution".into()
            });
        }

        match route {
            Route::Bundler(options) => {
                // The generated ERC-4337 nonce is persisted in the original
                // admission and reused on retries after ambiguous broadcasts.
                self.execute_external_bundler(
                    base,
                    options,
                    &webhook_options,
                    &params,
                    rpc_credentials,
                    signing_credential,
                    Some(U256::from_limbs([
                        0,
                        rand::random(),
                        rand::random(),
                        rand::random(),
                    ])),
                )
                .await?;
            }
            Route::Eoa(options) => {
                self.execute_eoa(
                    base,
                    options,
                    webhook_options,
                    &params,
                    rpc_credentials,
                    signing_credential,
                )
                .await?;
            }
        }
        Ok(vec![QueuedTransaction {
            id: base.idempotency_key.clone(),
            batch_index: 0,
            execution_params: execution_options,
            transaction_params: params,
        }])
    }

    async fn execute_external_bundler(
        &self,
        base_execution_options: &BaseExecutionOptions,
        erc4337_execution_options: &Erc4337ExecutionOptions,
        webhook_options: &[WebhookOptions],
        transactions: &[InnerTransaction],
        rpc_credentials: RpcCredentials,
        signing_credential: SigningCredential,
        pregenerated_nonce: Option<U256>,
    ) -> Result<(), EngineError> {
        let job_data = ExternalBundlerSendJobData {
            transaction_id: base_execution_options.idempotency_key.clone(),
            chain_id: base_execution_options.chain_id,
            transactions: transactions.to_vec(),
            execution_options: erc4337_execution_options.clone(),
            signing_credential,
            webhook_options: webhook_options.to_owned(),
            rpc_credentials,
            pregenerated_nonce,
        };

        let Some((job_data, reserved_payload)) = crate::recovery::reserve_with_payload(
            "erc4337",
            &base_execution_options.idempotency_key,
            job_data,
        )
        .await?
        else {
            return Ok(());
        };

        // Register transaction in registry first
        self.transaction_registry
            .set_transaction_queue(
                &base_execution_options.idempotency_key,
                "external_bundler_send",
            )
            .await
            .map_err(|e| TwmqError::Runtime {
                message: format!("Failed to register transaction: {e}"),
            })?;

        let transaction_id = job_data.transaction_id.clone();

        // Create job with transaction ID as the job ID for idempotency
        self.external_bundler_send_queue
            .clone()
            .job(job_data)
            .with_id(&base_execution_options.idempotency_key)
            .push()
            .await?;

        if let (Some(journal), Some(payload)) =
            (engine_core::recovery::global(), reserved_payload.as_ref())
        {
            reconcile_external_bundler_enqueue_payload(
                &self.external_bundler_send_queue,
                &self.transaction_registry,
                &journal,
                &transaction_id,
                payload,
            )
            .await?;
        }

        tracing::debug!(
            transaction_id = base_execution_options.idempotency_key,
            queue = "external_bundler_send",
            "Job queued successfully"
        );

        Ok(())
    }

    async fn execute_eoa(
        &self,
        base_execution_options: &BaseExecutionOptions,
        eoa_execution_options: &EoaExecutionOptions,
        webhook_options: Vec<WebhookOptions>,
        transactions: &[InnerTransaction],
        rpc_credentials: RpcCredentials,
        signing_credential: SigningCredential,
    ) -> Result<(), EngineError> {
        let retired = matches!(rpc_credentials, RpcCredentials::Configured)
            && !self.chains.is_configured(base_execution_options.chain_id);
        let chain = || {
            self.chains
                .get_chain(base_execution_options.chain_id)
                .map_err(|e| EngineError::InternalError {
                    message: format!("Failed to get chain: {e}"),
                })
        };
        let transaction = if transactions.len() > 1 {
            let delegated_account = DelegatedAccount::new(eoa_execution_options.from, chain()?);
            let is_minimal_account = self
                .authorization_cache
                .is_minimal_account(&delegated_account, None)
                .await
                .map_err(|e| EngineError::InternalError {
                    message: format!("Failed to check 7702 delegation: {e:?}"),
                })?;

            if !is_minimal_account {
                return Err(EngineError::ValidationError {
                    message: "EOA is not a 7702 delegated account. Batching transactions requires 7702 delegation. Configure delegation independently before starting the sender.".to_string(),
                });
            }

            let calldata = delegated_account
                .owner_transaction(transactions)
                .calldata_for_self_execution();

            InnerTransaction {
                to: Some(eoa_execution_options.from),
                data: calldata.into(),
                gas_limit: None,
                transaction_type_data: None,
                value: U256::ZERO,
            }
        } else {
            // Validate fallback RPC configuration before any new admission.
            // Only an archived pool lookup must skip provider construction.
            if !retired {
                chain()?;
            }
            transactions[0].clone()
        };

        let eoa_transaction_request = EoaTransactionRequest {
            transaction_id: base_execution_options.idempotency_key.clone(),
            chain_id: base_execution_options.chain_id,
            from: eoa_execution_options.from,
            to: transaction.to,
            value: transaction.value,
            data: transaction.data,
            gas_limit: transaction.gas_limit,
            webhook_options,
            signing_credential: signing_credential.clone(),
            rpc_credentials,
            transaction_type_data: transaction.transaction_type_data,
        };

        if retired {
            // Never look up a fallback RPC or project new work. A retired
            // chain may still have terminal or quarantined deduplication IDs.
            use crate::recovery::RetryAdmission;
            return match crate::recovery::retry_admission(
                "eoa",
                &eoa_transaction_request.transaction_id,
                &eoa_transaction_request,
            )
            .await?
            {
                RetryAdmission::Terminal => Ok(()),
                RetryAdmission::Active => Err(EngineError::RecoveryRequired {
                    message: "Restore the original endpoint for this active transaction".into(),
                }),
                RetryAdmission::Missing => Err(EngineError::ValidationError {
                    message: "This chain has no configured EVM endpoint".into(),
                }),
            };
        }

        let eoa_executor_store = EoaExecutorStore::new(
            self.redis.clone(),
            self.namespace.clone(),
            eoa_execution_options.from,
            base_execution_options.chain_id,
            self.eoa_executor_queue
                .handler
                .completed_transaction_ttl_seconds,
        );

        if let Err(error) = eoa_executor_store
            .check_admission_capacity(&base_execution_options.idempotency_key)
            .await
        {
            match error {
                engine_executors::eoa::store::TransactionStoreError::CapacityExceeded => {
                    match crate::recovery::retry_admission(
                        "eoa",
                        &base_execution_options.idempotency_key,
                        &eoa_transaction_request,
                    )
                    .await?
                    {
                        crate::recovery::RetryAdmission::Terminal => return Ok(()),
                        crate::recovery::RetryAdmission::Active => {
                            return Err(crate::recovery::admission_pending(
                                &base_execution_options.idempotency_key,
                            ));
                        }
                        crate::recovery::RetryAdmission::Missing => {}
                    }
                    return Err(EngineError::Overloaded {
                        message: error.to_string(),
                    });
                }
                other => {
                    // A broken capacity read can be the first symptom of
                    // lost Redis continuity. Preserve the recovery contract
                    // without adding an extra round trip to healthy writes.
                    engine_core::recovery::ensure_healthy()
                        .await
                        .map_err(crate::recovery::recovery_error)?;
                    return Err(EngineError::from(TwmqError::Runtime {
                        message: format!("Cannot check EOA admission capacity: {other}"),
                    }));
                }
            }
        }

        let Some(eoa_transaction_request) = crate::recovery::reserve(
            "eoa",
            &base_execution_options.idempotency_key,
            eoa_transaction_request,
        )
        .await?
        else {
            return Ok(());
        };

        // Project pending state, registry and wallet wakeup in one Redis command.
        eoa_executor_store
            .admit(
                eoa_transaction_request,
                &self.transaction_registry,
                &self.eoa_executor_queue,
            )
            .await
            .map_err(|e| {
                crate::recovery::eoa_enqueue_error(
                    e,
                    &base_execution_options.idempotency_key,
                    engine_core::recovery::global().is_some(),
                )
            })?;

        tracing::debug!(
            transaction_id = base_execution_options.idempotency_key,
            eoa = ?eoa_execution_options.from,
            chain_id = base_execution_options.chain_id,
            queue = "eoa_executor",
            "EOA transaction added to store and worker job ensured"
        );

        Ok(())
    }

    pub async fn execute_solana(
        &self,
        request: engine_core::execution_options::solana::SendSolanaTransactionRequest,
        signing_credential: SigningCredential,
    ) -> Result<engine_core::execution_options::solana::QueuedSolanaTransactionResponse, EngineError>
    {
        engine_core::recovery::fairness::scope(
            engine_core::recovery::fairness::ChainScope::Solana(request.execution_options.chain_id),
            self.execute_solana_scoped(request, signing_credential),
        )
        .await
    }

    async fn execute_solana_scoped(
        &self,
        request: engine_core::execution_options::solana::SendSolanaTransactionRequest,
        signing_credential: SigningCredential,
    ) -> Result<engine_core::execution_options::solana::QueuedSolanaTransactionResponse, EngineError>
    {
        use engine_core::execution_options::solana::{
            QueuedSolanaTransactionResponse, SolanaTransactionOptions,
        };

        validate_external_id(&request.idempotency_key)?;
        self.validate_webhooks(&request.webhook_options)?;
        if request.execution_options.max_blockhash_retries != 0 {
            return Err(EngineError::ValidationError { message: "Automatic Solana resubmission with a new blockhash is unsupported: maxBlockhashRetries must be 0; ambiguous expired transactions require operator reconciliation".into() });
        }
        if !matches!(
            request.execution_options.commitment,
            engine_core::execution_options::solana::CommitmentLevel::Finalized
        ) {
            return Err(EngineError::ValidationError {
                message: "Durable Solana execution requires finalized commitment; confirmed inclusion is provisional".into(),
            });
        }
        let transaction_id = request.idempotency_key.clone();
        let chain_id = request.execution_options.chain_id;
        let signer_address = request.execution_options.signer_address;
        match &signing_credential {
            SigningCredential::SolanaEnvironment { public_key }
            | SigningCredential::SolanaPool { public_key, .. }
                if *public_key == signer_address => {}
            _ => {
                return Err(EngineError::ValidationError {
                    message: "Configured Solana signer does not match the requested payer".into(),
                });
            }
        }

        if matches!(
            &request.input,
            engine_solana_core::transaction::SolanaTransactionInput::Serialized(_)
        ) {
            if request.execution_options.compute_unit_limit.is_some()
                || request.execution_options.priority_fee.is_some()
            {
                return Err(EngineError::ValidationError { message: "Serialized Solana transactions must contain their own compute budget; submission preserves the supplied message".into() });
            }
            // Reject malformed wire/payer before durable admission. Cryptographic
            // signature validation is performed by the signer before broadcast.
            engine_solana_core::transaction::SolanaTransaction {
                input: request.input.clone(),
                compute_unit_limit: None,
                compute_unit_price: None,
            }
            .to_versioned_transaction(signer_address, solana_hash::Hash::default())
            .map_err(|error| EngineError::ValidationError {
                message: error.to_string(),
            })?;
        }

        // Pool requests have already compiled this exact shape. Fixed-signer
        // instructions also need the memo and optional compute-budget slots.
        if let engine_solana_core::transaction::SolanaTransactionInput::Instructions(input) =
            &request.input
            && matches!(
                signing_credential,
                SigningCredential::SolanaEnvironment { .. }
            )
        {
            engine_executors::solana_executor::worker::instruction_transaction(
                &input.instructions,
                &transaction_id,
                request.execution_options.compute_unit_limit,
                request.execution_options.priority_fee.as_ref().map(|_| 0),
            )
            .to_versioned_transaction(signer_address, solana_hash::Hash::default())
            .map_err(|error| EngineError::ValidationError {
                message: error.to_string(),
            })?;
        }

        let transaction = SolanaTransactionOptions {
            input: request.input,
            execution_options: request.execution_options,
        };

        let job_data = SolanaExecutorJobData {
            transaction_id: transaction_id.clone(),
            transaction,
            signing_credential,
            webhook_options: request.webhook_options,
        };

        if let Some(job_data) =
            crate::recovery::reserve("solana", &transaction_id, job_data).await?
        {
            crate::solana_admission::admit(
                &self.redis,
                &self.solana_executor_queue,
                &self.transaction_registry,
                &self.solana_executor_queue.handler.storage,
                &job_data,
            )
            .await?;
        }

        tracing::debug!(
            transaction_id = %transaction_id,
            chain_id = %chain_id.as_str(),
            signer = %signer_address,
            queue = "solana_executor",
            "Solana job queued successfully"
        );

        Ok(QueuedSolanaTransactionResponse {
            transaction_id,
            chain_id,
            signer_address: signer_address.to_string(),
        })
    }
}

/// Prevent external transactions from occupying worker-internal identities.
fn validate_external_id(id: &str) -> Result<(), EngineError> {
    if id.is_empty()
        || id.len() > 1024
        || id == engine_executors::eoa::store::NO_OP_TRANSACTION_ID
        || id.starts_with("__engine_noop:")
    {
        return Err(EngineError::ValidationError {
            message: "Invalid or reserved idempotency key".into(),
        });
    }
    Ok(())
}

/// Only qualified transaction types can reach an enqueue path. A direct
/// type-4 EOA envelope is independent of the disabled bundled executor.
enum Route<'a> {
    Eoa(&'a EoaExecutionOptions),
    Bundler(&'a Erc4337ExecutionOptions),
}

/// Validate before any provider calls or durable queue writes.
fn validate_execution_request<'a>(
    options: &'a ExecutionOptions,
    params: &[InnerTransaction],
) -> Result<Route<'a>, EngineError> {
    validate_external_id(&options.base.idempotency_key)?;
    crate::batch::validate_size(params.len())?;
    if params.is_empty() {
        return Err(EngineError::ValidationError {
            message: "At least one transaction is required.".to_string(),
        });
    }
    let route = match &options.specific {
        SpecificExecutionOptions::EOA(options) => Route::Eoa(options),
        SpecificExecutionOptions::ERC4337(options) => Route::Bundler(options),
        SpecificExecutionOptions::Auto(_) => {
            return Err(EngineError::ValidationError {
                message: "Automatic execution is not implemented. Choose EOA or ERC4337 explicitly. Bundled EIP7702 is disabled pending on-chain attribution qualification.".into(),
            });
        }
        SpecificExecutionOptions::EIP7702(_) => {
            return Err(EngineError::ValidationError {
                message: engine_executors::eip7702_executor::BUNDLED_EXECUTION_DISABLED_REASON
                    .into(),
            });
        }
    };
    for transaction in params {
        if let Some(engine_core::transaction::TransactionTypeData::Eip7702(data)) =
            &transaction.transaction_type_data
        {
            let Route::Eoa(eoa) = route else {
                return Err(EngineError::ValidationError {
                    message: "authorizationList requires direct EOA execution".into(),
                });
            };
            if params.len() != 1 || transaction.to.is_none() {
                return Err(EngineError::ValidationError {
                    message: "authorizationList requires one EOA transaction with a recipient"
                        .into(),
                });
            }
            engine_core::transaction::validate_direct_authorizations(
                eoa.from,
                data.authorization_list.as_deref().unwrap_or_default(),
                false,
            )?;
        }
    }
    // CALL-based account execution does not implement contract creation. Replacing
    // an absent recipient with address(0) would silently change the user's intent.
    let supports_creation = matches!(route, Route::Eoa(_)) && params.len() == 1;
    if !supports_creation && params.iter().any(|tx| tx.to.is_none()) {
        return Err(EngineError::ValidationError {
            message: "Contract creation requires a single EOA transaction with no recipient."
                .to_string(),
        });
    }
    Ok(route)
}

/// Cancellation can commit between registry publication and queue insertion.
/// Recheck after insertion so that intake cannot report acceptance of a job
/// already revoked at that point. A worker handles a crash before this cleanup.
async fn reconcile_external_bundler_enqueue_payload<H>(
    queue: &Arc<Queue<H>>,
    registry: &TransactionRegistry,
    journal: &Arc<engine_core::recovery::RecoveryJournal>,
    transaction_id: &str,
    payload: &serde_json::Value,
) -> Result<(), EngineError>
where
    H: twmq::DurableExecution<JobData = ExternalBundlerSendJobData>,
{
    if !journal
        .cancelled_unbroadcast_payload(transaction_id, payload)
        .await
        .map_err(crate::recovery::recovery_error)?
    {
        return Ok(());
    }
    queue.cancel_job(transaction_id).await?;
    registry.remove_transaction(transaction_id).await?;
    Err(EngineError::ValidationError {
        message: "Transaction was cancelled before intake completed".into(),
    })
}

#[cfg(test)]
async fn reconcile_external_bundler_enqueue<H>(
    queue: &Arc<Queue<H>>,
    registry: &TransactionRegistry,
    journal: &Arc<engine_core::recovery::RecoveryJournal>,
    data: &ExternalBundlerSendJobData,
) -> Result<(), EngineError>
where
    H: twmq::DurableExecution<JobData = ExternalBundlerSendJobData>,
{
    let payload = serde_json::to_value(data).map_err(|_| EngineError::InternalError {
        message: "Cannot encode recovery payload".into(),
    })?;
    reconcile_external_bundler_enqueue_payload(
        queue,
        registry,
        journal,
        &data.transaction_id,
        &payload,
    )
    .await
}

#[cfg(test)]
#[path = "cancellation_tests.rs"]
mod cancellation_tests;

#[cfg(test)]
mod request_validation_tests {
    use super::*;
    use serde_json::json;

    fn validate(executor_type: Option<&str>, params: serde_json::Value) -> Result<(), EngineError> {
        let mut options =
            json!({"chainId": 31337, "from": "0x1111111111111111111111111111111111111111"});
        if let Some(executor_type) = executor_type {
            options["type"] = json!(executor_type);
        }
        let request: SendTransactionRequest =
            serde_json::from_value(json!({"executionOptions": options, "params": params})).unwrap();
        validate_execution_request(&request.execution_options, &request.params).map(|_| ())
    }

    #[test]
    fn direct_authorization_recovers_the_authority_before_admission() {
        use alloy::{
            eips::eip7702::Authorization,
            primitives::Address,
            signers::{SignerSync, local::PrivateKeySigner},
        };
        let sender = PrivateKeySigner::random();
        let foreign = PrivateKeySigner::random();
        let sign = |key: &PrivateKeySigner, target: Address, chain: u64| {
            let auth = Authorization {
                chain_id: U256::from(chain),
                address: target,
                nonce: 1,
            };
            let sig = key.sign_hash_sync(&auth.signature_hash()).unwrap();
            auth.into_signed(sig)
        };
        let recipient = Address::repeat_byte(7);
        let other = sign(&foreign, sender.address(), 31337);
        let check = |list: serde_json::Value| {
            let request: SendTransactionRequest = serde_json::from_value(json!({
                "executionOptions":{"type":"EOA","chainId":31337,"from":sender.address()},
                "params":[{"to":recipient,"authorizationList":list}]
            }))
            .unwrap();
            validate_execution_request(&request.execution_options, &request.params).map(|_| ())
        };
        // A delegate equal to the sender is harmless when signed by a foreign authority.
        check(json!([other])).unwrap();
        for chain in [0, 31337] {
            let own = sign(&sender, recipient, chain);
            assert!(
                matches!(check(json!([other,own])), Err(EngineError::ValidationError{message}) if message.contains("managed sender nonce"))
            );
        }
        let mut invalid = json!(other);
        invalid["r"] = json!("0x0");
        assert!(check(json!([invalid])).is_err());
        assert!(
            validate(
                Some("EOA"),
                json!([{"to":recipient,"authorizationList":[other]},{"to":recipient}])
            )
            .is_err()
        );
    }

    #[test]
    fn empty_and_automatic_execution_are_rejected_before_execution() {
        assert!(validate(Some("EOA"), json!([])).is_err());
        for executor_type in [None, Some("auto")] {
            assert!(validate(executor_type, json!([{"to": null}])).is_err());
        }
    }

    #[test]
    fn contract_creation_requires_single_eoa_transaction() {
        assert!(validate(Some("EOA"), json!([{"to": null}])).is_ok());
        assert!(validate(Some("EOA"), json!([{"to": null}, {"to": null}])).is_err());
        assert!(validate(Some("EIP7702"), json!([{"to": null}])).is_err());
    }
}
