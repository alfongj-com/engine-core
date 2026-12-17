//! Pool selection precedes ordinary admission. The journal, never Redis
//! scheduling history or the current member count, owns an existing ID.
use crate::http::{
    error::ApiEngineError,
    extractors::{EngineJson, PoolAuth},
    server::EngineServerState,
    types::SuccessResponse,
};
use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use engine_core::{
    chain::RpcCredentials,
    credentials::SigningCredential,
    error::EngineError,
    execution_options::{
        BaseExecutionOptions, ExecutionOptions, SendTransactionRequest, SpecificExecutionOptions,
        eoa::EoaExecutionOptions,
    },
    pools::{self, PoolAddresses},
    recovery::{self, AdmissionState, PoolActivity, RecoveryJournal},
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

mod evm;
mod solana;
mod status;
#[cfg(test)]
mod tests;
use evm::EvmPoolRequest;
use solana::SolanaPoolRequest;
use status::PoolStatus;

fn invalid(message: &str) -> EngineError {
    EngineError::ValidationError {
        message: message.into(),
    }
}

fn validate_id(id: &str) -> Result<(), EngineError> {
    if !(1..=128).contains(&id.len())
        || id == "noop"
        || !id.as_bytes()[0].is_ascii_alphanumeric()
        || !id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b'-' | b':'))
    {
        return Err(invalid(
            "Choose a stable, non-reserved ID of 1 to 128 ASCII characters, starting with a letter or digit and using only letters, digits, dot, hyphen, underscore or colon",
        ));
    }
    Ok(())
}

fn journal() -> Result<Arc<RecoveryJournal>, EngineError> {
    recovery::global().ok_or_else(|| EngineError::RecoveryRequired {
        message: "Pool execution requires a recovery journal".into(),
    })
}

fn conflict() -> EngineError {
    invalid("This transaction ID already belongs to another request")
}

async fn original(
    kind: &str,
    id: &str,
) -> Result<Option<(SigningCredential, AdmissionState)>, EngineError> {
    validate_id(id)?;
    let Some(record) = journal()?
        .admission(kind, id)
        .await
        .map_err(crate::recovery::recovery_error)?
    else {
        return Ok(None);
    };
    // A non-pool, other-family, or different-pool admission cannot become a
    // fresh selection. The normal reservation still compares the full intent.
    SigningCredential::deserialize(&record.payload["signingCredential"])
        .map(|credential| Some((credential, record.state)))
        .map_err(|_| conflict())
}

#[derive(Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PoolSubmission {
    pub transaction_id: String,
    pub pool: String,
    /// Canonical network name, for example evm:1 or solana:devnet.
    pub chain_id: String,
    pub signer_address: String,
}

impl PoolSubmission {
    fn accepted(self) -> Response {
        (StatusCode::ACCEPTED, Json(SuccessResponse::new(self))).into_response()
    }
}

#[utoipa::path(get, path="/pools", tag="Pools", operation_id="listPools",
    params(("x-engine-signing-token"=String, Header)),
    responses((status=200, description="Public pool members", body=SuccessResponse<Vec<PoolAddresses>>)))]
/// List the public addresses to fund. All pool endpoints require the signing token.
pub async fn list_pools(_: PoolAuth) -> Result<impl IntoResponse, ApiEngineError> {
    Ok(Json(SuccessResponse::new(pools::configured()?.addresses())))
}

#[utoipa::path(get, path="/pools/{pool}/activity", tag="Pools", operation_id="getPoolActivity",
    params(("pool"=String, Path), ("x-engine-signing-token"=String, Header)),
    responses((status=200, description="Unfinished journal assignments per public address", body=SuccessResponse<PoolActivity>),
              (status=400, description="Unknown signer pool"),
              (status=429, description="A pool activity query is already running"),
              (status=503, description="Journal information unavailable")))]
/// Inspect the currently installed roster before retiring a drained signer.
/// The counts are a snapshot across networks. Startup checks live work again.
pub async fn pool_activity(
    _: PoolAuth,
    Path(pool): Path<String>,
) -> Result<impl IntoResponse, ApiEngineError> {
    let roster = pools::configured()?.addresses_for(&pool)?;
    let activity = journal()?
        .pool_activity(roster)
        .await
        .map_err(|e| match e {
            recovery::RecoveryError::Busy => EngineError::Overloaded {
                message: "Another pool activity scan is in progress".into(),
            },
            other => crate::recovery::recovery_error(other),
        })?;
    Ok(Json(SuccessResponse::new(activity)))
}

#[utoipa::path(post, path="/pools/{pool}/evm", tag="Pools", operation_id="submitPooledEvmTransaction",
    params(("pool"=String, Path), ("x-engine-signing-token"=String, Header)),
    request_body=EvmPoolRequest,
    responses((status=202, description="Durable EOA admission or identical retry", body=SuccessResponse<PoolSubmission>),
              (status=400, description="Invalid request or conflicting ID"),
              (status=429, description="Overloaded, retry with the same ID"),
              (status=503, description="Check status and retry only the original intent")))]
/// Assign one EVM transaction to an EOA on an operator-configured chain.
pub async fn submit_evm(
    _: PoolAuth,
    State(state): State<EngineServerState>,
    Path(pool): Path<String>,
    EngineJson(request): EngineJson<EvmPoolRequest>,
) -> Result<Response, ApiEngineError> {
    let EvmPoolRequest {
        chain_id,
        idempotency_key: id,
        transaction,
    } = request;
    let transaction = transaction.resolve()?;
    let (from, finality) = match original("eoa", &id).await? {
        None => {
            let address = pools::configured()?.select_evm(&pool, chain_id, &id, None)?;
            let policy = state.execution_router.chains.pool_policy(chain_id).await?;
            (address, policy)
        }
        Some((
            SigningCredential::EvmPool {
                pool: name,
                address,
                finality,
            },
            state,
        )) if pool == name => {
            if !state.requires_pool_member() {
                // Preserve the public pin after retirement. The journal
                // compares the intent, accepts terminal retries and fences
                // quarantines. Neither can enqueue another transaction.
                (address, finality)
            } else {
                (
                    pools::configured()?.select_evm(&pool, chain_id, &id, Some(address))?,
                    finality,
                )
            }
        }
        _ => return Err(conflict().into()),
    };
    let request = SendTransactionRequest {
        execution_options: ExecutionOptions {
            base: BaseExecutionOptions {
                chain_id,
                idempotency_key: id.clone(),
            },
            specific: SpecificExecutionOptions::EOA(EoaExecutionOptions { from }),
        },
        params: vec![transaction],
        webhook_options: vec![],
    };
    state
        .execution_router
        .execute(
            request,
            RpcCredentials::Configured,
            SigningCredential::EvmPool {
                pool: pool.clone(),
                address: from,
                finality,
            },
        )
        .await?;
    Ok(PoolSubmission {
        pool,
        transaction_id: id,
        chain_id: format!("evm:{chain_id}"),
        signer_address: from.to_string(),
    }
    .accepted())
}

#[utoipa::path(post, path="/pools/{pool}/solana", tag="Pools", operation_id="submitPooledSolanaTransaction",
    params(("pool"=String, Path), ("x-engine-signing-token"=String, Header)),
    request_body=SolanaPoolRequest,
    responses((status=202, description="Durable payer admission or identical retry", body=SuccessResponse<PoolSubmission>),
              (status=400, description="Invalid request or conflicting ID"),
              (status=429, description="Overloaded, retry with the same ID"),
              (status=503, description="Check status and retry only the original intent")))]
/// Submit a native SOL transfer or instructions. Use $payer in signer account positions.
pub async fn submit_solana(
    _: PoolAuth,
    State(state): State<EngineServerState>,
    Path(pool): Path<String>,
    EngineJson(request): EngineJson<SolanaPoolRequest>,
) -> Result<Response, ApiEngineError> {
    let id = request.idempotency_key.clone();
    let chain_id = request.chain_id;
    let public_key = match original("solana", &id).await? {
        None => pools::configured()?.select_solana(&pool, chain_id, &id, None)?,
        Some((
            SigningCredential::SolanaPool {
                pool: name,
                public_key,
            },
            state,
        )) if pool == name => {
            if !state.requires_pool_member() {
                // Preserve the public pin after retirement. The journal
                // compares the intent, accepts terminal retries and fences
                // quarantines. Neither can enqueue another transaction.
                public_key
            } else {
                pools::configured()?.select_solana(&pool, chain_id, &id, Some(public_key))?
            }
        }
        _ => return Err(conflict().into()),
    };
    state
        .execution_router
        .execute_solana(
            request.resolve(public_key)?,
            SigningCredential::SolanaPool {
                pool: pool.clone(),
                public_key,
            },
        )
        .await?;
    Ok(PoolSubmission {
        pool,
        transaction_id: id,
        chain_id: chain_id.as_str().into(),
        signer_address: public_key.to_string(),
    }
    .accepted())
}

#[utoipa::path(get, path="/pools/{pool}/transactions/{id}", tag="Pools", operation_id="getPoolTransaction",
    params(("pool"=String, Path), ("id"=String, Path), ("x-engine-signing-token"=String, Header)),
    responses((status=200, description="Durable status and public identity", body=SuccessResponse<PoolStatus>),
              (status=404, description="No such pool transaction"),
              (status=429, description="Too many concurrent status reads"),
              (status=503, description="Evidence unavailable or inconsistent")))]
/// Read the durable assignment and outcome, including after queue history expires.
pub async fn pool_status(
    _: PoolAuth,
    Path((pool, id)): Path<(String, String)>,
) -> Result<Response, ApiEngineError> {
    validate_id(&id)?;
    Ok(status_read(async move {
        let Some(status) = status::load(&journal()?, &pool, &id).await? else {
            return Ok(unknown_transaction());
        };
        Ok(Json(SuccessResponse::new(status)).into_response())
    })
    .await?)
}

static STATUS_READERS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(8);

/// A disconnected HTTP caller must not return capacity while the database
/// snapshot or its publication check is still running. GET and POST share
/// the same admission budget and never wait in an unbounded queue.
async fn status_read(
    read: impl Future<Output = Result<Response, EngineError>> + Send + 'static,
) -> Result<Response, EngineError> {
    let slot = STATUS_READERS
        .try_acquire()
        .map_err(|_| EngineError::Overloaded {
            message: "Too many concurrent status reads".into(),
        })?;
    tokio::spawn(async move {
        let _slot = slot;
        read.await
    })
    .await
    .map_err(|_| EngineError::RecoveryRequired {
        message: "Status read interrupted".into(),
    })?
}

#[derive(Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StatusRequest {
    /// Stable operation IDs. Repeated IDs occupy repeated result positions.
    #[schema(min_items = 1, max_items = 32)]
    transaction_ids: Vec<String>,
}

#[utoipa::path(post, path="/pools/{pool}/statuses", tag="Pools", operation_id="getPoolTransactions",
    params(("pool"=String, Path), ("x-engine-signing-token"=String, Header)),
    request_body=StatusRequest,
    responses((status=200, description="One result per input position, null for unknown or out-of-scope IDs", body=SuccessResponse<Vec<Option<PoolStatus>>>),
              (status=400, description="Invalid ID or page length"),
              (status=413, description="Split the page or read individual IDs"),
              (status=429, description="Too many concurrent status pages"),
              (status=503, description="Evidence unavailable or inconsistent")))]
/// Read up to 32 durable statuses in one snapshot. This never sends a
/// transaction or asks a chain provider for a new observation.
pub async fn pool_statuses(
    _: PoolAuth,
    Path(pool): Path<String>,
    EngineJson(request): EngineJson<StatusRequest>,
) -> Result<Response, ApiEngineError> {
    use recovery::{ExecutionPage, MAX_STATUS_IDS};
    let ids = request.transaction_ids;
    if !(1..=MAX_STATUS_IDS).contains(&ids.len()) {
        return Err(invalid("Provide between 1 and 32 transaction IDs").into());
    }
    for id in &ids {
        validate_id(id)?;
    }
    Ok(status_read(async move {
        let page = journal()?
            .pool_execution_page(pool.clone(), ids)
            .await
            .map_err(crate::recovery::recovery_error)?;
        let ExecutionPage::Ready(snapshots) = page else {
            return Ok::<_,EngineError>((StatusCode::PAYLOAD_TOO_LARGE,
                Json(serde_json::json!({"error":{"message":"Split this page or use individual status reads"}}))).into_response());
        };
        let rows = snapshots
            .into_iter()
            .map(|item| match item {
                Some(snapshot) => status::public_status(&pool, snapshot),
                None => Ok(None),
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Json(SuccessResponse::new(rows)).into_response())
    }).await?)
}

fn unknown_transaction() -> Response {
    (
        StatusCode::NOT_FOUND,
        Json(serde_json::json!({"error":{"message":"Unknown pool transaction"}})),
    )
        .into_response()
}

#[derive(Deserialize, utoipa::ToSchema)]
#[serde(deny_unknown_fields)]
pub struct CheckSolanaReceipt {
    /// The signature already returned by the authenticated status endpoint.
    signature: String,
}

#[utoipa::path(post, path="/pools/{pool}/transactions/{id}/reconcile-solana", tag="Pools",
    operation_id="reconcilePooledSolanaTransaction",
    params(("pool"=String, Path), ("id"=String, Path), ("x-engine-signing-token"=String, Header)),
    request_body=CheckSolanaReceipt,
    responses((status=200, description="Current durable status after the check", body=SuccessResponse<PoolStatus>),
              (status=400, description="Not a matching, eligible Solana signature"),
              (status=404, description="No such pool transaction"),
              (status=429, description="Too many concurrent checks"),
              (status=503, description="Evidence unavailable or inconsistent, check status before retrying")))]
/// Ask for one fresh Solana receipt check. This cannot sign, rebroadcast,
/// unquarantine an intent or reset its background retry counters.
pub async fn reconcile_solana(
    auth: PoolAuth,
    State(state): State<EngineServerState>,
    Path((pool, id)): Path<(String, String)>,
    EngineJson(request): EngineJson<CheckSolanaReceipt>,
) -> Result<Response, ApiEngineError> {
    static CAPACITY: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);
    validate_id(&id)?;
    let slot = CAPACITY
        .try_acquire()
        .map_err(|_| EngineError::Overloaded {
            message: "Too many concurrent Solana receipt checks".into(),
        })?;
    // A client disconnect must not release the slot while a batch RPC
    // or a journal write is still pending. The underlying check owns it.
    let check = tokio::spawn(async move {
        let _slot = slot;
        let Some(current) = status::load(&journal()?, &pool, &id).await? else {
            return Ok(unknown_transaction());
        };
        if !current.needs_check(&request.signature)? {
            return Ok(Json(SuccessResponse::new(current)).into_response());
        }
        state
            .execution_router
            .solana_executor_queue
            .handler
            .check_pool_receipt(&pool, &id, &request.signature)
            .await?;
        pool_status(auth, Path((pool, id))).await
    });
    match tokio::time::timeout(std::time::Duration::from_secs(30), check).await {
        Ok(Ok(result)) => result,
        _ => Err(EngineError::RecoveryRequired {
            message:
                "Solana check did not return in time. Read the transaction status before retrying"
                    .into(),
        }
        .into()),
    }
}
