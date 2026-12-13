use std::{
    sync::{Arc, LazyLock},
    time::Duration,
};

use axum::{
    Json, Router,
    extract::{MatchedPath, Request, State},
    http::{Method, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
};
use engine_core::{
    credentials::KmsClientCache,
    signer::{EoaSigner, SolanaSigner},
    userop::UserOpSigner,
};
use engine_executors::solana_executor::rpc_cache::SolanaRpcCache;
use http_body_util::BodyExt;
use serde_json::json;
use thirdweb_core::abi::ThirdwebAbiService;
use tokio::{
    sync::{Semaphore, watch},
    task::JoinHandle,
};
use utoipa::OpenApi;
use utoipa_axum::{router::OpenApiRouter, routes};
use utoipa_scalar::{Scalar, Servable};

use crate::{
    chains::ThirdwebChainService, execution_router::ExecutionRouter,
    http::routes::admin::eoa_diagnostics::eoa_diagnostics_router, queue::manager::QueueManager,
};
use tower_http::{
    cors::{Any, CorsLayer},
    trace::TraceLayer,
};

#[derive(Clone)]
pub struct EngineServerState {
    pub chains: Arc<ThirdwebChainService>,
    pub userop_signer: Arc<UserOpSigner>,
    pub eoa_signer: Arc<EoaSigner>,
    pub solana_signer: Arc<SolanaSigner>,
    pub solana_rpc_cache: Arc<SolanaRpcCache>,
    pub abi_service: Arc<ThirdwebAbiService>,

    pub execution_router: Arc<ExecutionRouter>,
    pub queue_manager: Arc<QueueManager>,

    pub diagnostic_access_password: Option<String>,
    pub metrics_registry: Arc<prometheus::Registry>,
    pub kms_client_cache: KmsClientCache,
}

pub struct EngineServer {
    handle: Option<JoinHandle<Result<(), std::io::Error>>>,
    shutdown_tx: Option<watch::Sender<bool>>,
    app: Router,
}

const SCALAR_HTML: &str = include_str!("../../res/scalar.html");

impl EngineServer {
    pub async fn new(state: EngineServerState) -> Self {
        #[derive(OpenApi)]
        struct ApiDoc;

        let cors = CorsLayer::new()
            .allow_origin(Any)
            .allow_methods(Any)
            .allow_headers(Any)
            .allow_credentials(false);

        let v1_router = OpenApiRouter::new()
            .routes(routes!(crate::http::routes::pools::list_pools))
            .routes(routes!(crate::http::routes::pools::pool_activity))
            .routes(routes!(crate::http::routes::pools::submit_evm))
            .routes(routes!(crate::http::routes::pools::submit_solana))
            .routes(routes!(crate::http::routes::pools::pool_status))
            .routes(routes!(crate::http::routes::pools::pool_statuses))
            .routes(routes!(crate::http::routes::pools::reconcile_solana))
            .routes(routes!(crate::http::routes::contract_write::write_contract,))
            .routes(routes!(
                crate::http::routes::contract_encode::encode_contract
            ))
            .routes(routes!(crate::http::routes::contract_read::read_contract,))
            .routes(routes!(
                crate::http::routes::transaction_write::write_transaction
            ))
            .routes(routes!(
                crate::http::routes::solana_transaction::send_solana_transaction
            ))
            .routes(routes!(
                crate::http::routes::sign_solana_transaction::sign_solana_transaction
            ))
            .routes(routes!(
                crate::http::routes::transaction::cancel_transaction
            ))
            .routes(routes!(crate::http::routes::sign_message::sign_message))
            .routes(routes!(
                crate::http::routes::sign_typed_data::sign_typed_data
            ))
            .routes(routes!(
                crate::http::routes::admin::queue::empty_queue_idempotency_set
            ))
            .layer(cors)
            .layer(TraceLayer::new_for_http())
            .with_state(state.clone());

        let eoa_diagnostics_router = eoa_diagnostics_router().with_state(state.clone());

        // Create metrics router
        let metrics_router = Router::new()
            .route(
                "/metrics",
                get(crate::http::routes::admin::metrics::get_metrics),
            )
            .with_state(state.metrics_registry.clone());

        let (router, api) = OpenApiRouter::with_openapi(ApiDoc::openapi())
            .nest("/v1", v1_router)
            .split_for_parts();

        // Merge the hidden diagnostic routes after OpenAPI split
        let router = router.merge(eoa_diagnostics_router).merge(metrics_router);

        let api_clone = api.clone();
        let router = router
            .merge(Scalar::with_url("/reference", api).custom_html(SCALAR_HTML))
            // health endpoint with 200 and JSON response {}
            .route("/health", get(recovery_health))
            .route("/api.json", get(|| async { Json(api_clone) }))
            .layer(middleware::from_fn(recovery_gate))
            // Outer layer rejects pressure before the journal/auth/handler can queue.
            .layer(middleware::from_fn_with_state(
                Arc::new(Semaphore::new(MAX_CONCURRENT_MUTATIONS)),
                mutation_limit,
            ));

        Self {
            handle: None,
            shutdown_tx: None,
            app: router,
        }
    }

    pub fn start(&mut self, listener: tokio::net::TcpListener) -> Result<(), std::io::Error> {
        if self.handle.is_some() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "HTTP server already started",
            ));
        }
        // Create a shutdown channel
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let app = self.app.clone();

        // Start the HTTP server in a background task
        let handle = tokio::spawn(async move {
            if let Ok(address) = listener.local_addr() {
                tracing::info!(%address, "HTTP server starting");
            }

            axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let mut rx = shutdown_rx;
                    while !*rx.borrow() {
                        if rx.changed().await.is_err() {
                            break;
                        }
                    }
                    tracing::info!("HTTP server shutting down");
                })
                .await
        });

        self.handle = Some(handle);
        self.shutdown_tx = Some(shutdown_tx);

        Ok(())
    }

    /// Wait for the actual serving task. Cancelling this wait leaves its
    /// handle available for shutdown, including outstanding HTTP requests.
    pub async fn wait_for_exit(&mut self) -> std::io::Result<()> {
        let Some(handle) = &mut self.handle else {
            return Ok(());
        };
        let result = handle.await;
        self.handle = None;
        result.map_err(std::io::Error::other)?
    }

    pub async fn shutdown(&mut self) -> std::io::Result<()> {
        if let Some(tx) = self.shutdown_tx.take() {
            // The task can already be gone after an unexpected exit.
            let _ = tx.send(true);
        }
        self.wait_for_exit().await
    }
}

const MAX_CONCURRENT_MUTATIONS: usize = 64;

fn is_mutation(request: &Request) -> bool {
    if matches!(
        *request.method(),
        Method::GET | Method::HEAD | Method::OPTIONS
    ) {
        return false;
    }
    // The read-only status page checks continuity after its snapshot and
    // takes a separate permit. Match the registered route, never a prefix.
    let page = request
        .extensions()
        .get::<MatchedPath>()
        .map(MatchedPath::as_str)
        == Some("/v1/pools/{pool}/statuses");
    !(request.method() == Method::POST
        && (page
            || matches!(
                request.uri().path(),
                "/v1/read/contract" | "/v1/encode/contract"
            )))
}

async fn mutation_limit(
    State(slots): State<Arc<Semaphore>>,
    request: Request,
    next: Next,
) -> Response {
    if !is_mutation(&request) {
        return next.run(request).await;
    }
    let Ok(permit) = slots.try_acquire_owned() else {
        let mut response =
            super::error::ApiEngineError(engine_core::error::EngineError::Overloaded {
                message: "Too many concurrent mutation requests; retry the same idempotency key"
                    .into(),
            })
            .into_response();
        response.headers_mut().insert(
            axum::http::header::RETRY_AFTER,
            axum::http::HeaderValue::from_static("1"),
        );
        return response;
    };
    let response = next.run(request).await;
    response.map(|body| {
        // Keep the permit until the response body is consumed or dropped. This
        // also releases it when a client disconnects or a handler is cancelled.
        axum::body::Body::new(body.map_frame(move |frame| {
            let _keep_permit = &permit;
            frame
        }))
    })
}

/// Both pool submissions are pure validation and reads until reserve_admission,
/// which requires an installed journal, a fresh continuity check and a durable
/// decision before any projection. No direct signing, webhook, admin or custom
/// RPC path is eligible. Match the registered route, never a client prefix.
fn fenced_at_reservation(request: &Request) -> bool {
    request.method() == Method::POST
        && matches!(
            request
                .extensions()
                .get::<MatchedPath>()
                .map(MatchedPath::as_str),
            Some("/v1/pools/{pool}/evm" | "/v1/pools/{pool}/solana")
        )
}

async fn recovery_gate(request: Request, next: Next) -> Response {
    if is_mutation(&request)
        && !fenced_at_reservation(&request)
        && let Err(error) = engine_core::recovery::ensure_healthy().await
    {
        return recovery_gate_failure(error);
    }
    next.run(request).await
}

fn retryable_recovery_response(body: serde_json::Value) -> Response {
    let mut response = (StatusCode::SERVICE_UNAVAILABLE, Json(body)).into_response();
    response.headers_mut().insert(
        axum::http::header::RETRY_AFTER,
        axum::http::HeaderValue::from_static("1"),
    );
    response
}

fn recovery_gate_failure(error: engine_core::recovery::RecoveryError) -> Response {
    if matches!(error, engine_core::recovery::RecoveryError::Busy) {
        return retryable_recovery_response(json!({
            "error": "RECOVERY_BUSY", "retryable": true,
            "message": "Recovery operations are draining; retry the same transaction ID"
        }));
    }
    if matches!(
        error,
        engine_core::recovery::RecoveryError::PublicationPending
    ) {
        return retryable_recovery_response(json!({
            "error": "RECOVERY_PENDING", "retryable": true,
            "message": "Checkpoint publication is pending; retry the same transaction ID"
        }));
    }
    (StatusCode::SERVICE_UNAVAILABLE, Json(json!({
        "error": "RECOVERY_REQUIRED", "message": "Transaction writes and signing are paused; inspect the recovery journal"
    }))).into_response()
}

const MAX_CONCURRENT_HEALTH_CHECKS: usize = 4;
const HEALTH_CHECK_TIMEOUT: Duration = Duration::from_secs(5);
static HEALTH_CHECK_SLOTS: LazyLock<Arc<Semaphore>> =
    LazyLock::new(|| Arc::new(Semaphore::new(MAX_CONCURRENT_HEALTH_CHECKS)));

async fn recovery_health() -> Response {
    bounded_recovery_health(
        HEALTH_CHECK_SLOTS.clone(),
        HEALTH_CHECK_TIMEOUT,
        engine_core::recovery::ensure_healthy(),
    )
    .await
}

/// Public probes must not queue unbounded work on the journal's shared mutex.
/// Admission/signing fences remain independent and uncached. Only a freshly
/// completed healthy check returns 200; saturation and timeout mean unknown.
async fn bounded_recovery_health(
    slots: Arc<Semaphore>,
    timeout: Duration,
    check: impl Future<Output = Result<(), engine_core::recovery::RecoveryError>> + Send + 'static,
) -> Response {
    let Ok(permit) = slots.try_acquire_owned() else {
        let mut response = (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"status": "busy"})),
        )
            .into_response();
        response.headers_mut().insert(
            axum::http::header::RETRY_AFTER,
            axum::http::HeaderValue::from_static("1"),
        );
        return response;
    };
    // The journal can await blocking SQLite work and persist a detected halt.
    // Neither a disconnected client nor this HTTP deadline may cancel it and
    // free its slot while that work still runs. A detached task owns the slot
    // until completion; four stuck checks remain four, with no readiness cache.
    let mut task = tokio::spawn(async move {
        let _permit = permit;
        check.await
    });
    match tokio::time::timeout(timeout, &mut task).await {
        Ok(Ok(Ok(()))) => Json(json!({"status": "ok"})).into_response(),
        Ok(Ok(Err(engine_core::recovery::RecoveryError::PublicationPending))) => {
            retryable_recovery_response(json!({"status": "recovery_pending", "retryable": true}))
        }
        Ok(Ok(Err(engine_core::recovery::RecoveryError::Busy))) => {
            retryable_recovery_response(json!({"status": "busy", "retryable": true}))
        }
        Ok(Ok(Err(_))) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"status": "recovery_required"})),
        )
            .into_response(),
        Err(_) | Ok(Err(_)) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"status": "unknown"})),
        )
            .into_response(),
    }
}

#[cfg(test)]
#[path = "server_tests.rs"]
mod tests;
