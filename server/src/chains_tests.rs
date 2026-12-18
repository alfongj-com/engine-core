use super::*;
use alloy::{providers::Provider, transports::http::reqwest::header::HeaderMap};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{ConnectInfo, State},
    http::{StatusCode, Uri},
    response::{IntoResponse, Response},
    routing::any,
};
use engine_core::{
    chain::{Chain, RpcEndpointConfig},
    error::AlloyRpcErrorToEngineError,
    finality::FinalityPolicy,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    sync::{Arc, Mutex},
};

#[derive(Clone)]
enum Mode {
    Success,
    Nonces,
    HttpError,
    RpcError,
    Malformed,
    MalformedResult,
    OversizedDeclared,
    OversizedChunked,
    Slow,
    Redirect(String),
}
struct Seen {
    request: Value,
    uri: String,
    headers: HeaderMap,
    peer: SocketAddr,
}
struct StubState {
    mode: Mode,
    seen: Mutex<Vec<Seen>>,
}
struct Stub {
    address: SocketAddr,
    state: Arc<StubState>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Stub {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Stub {
    async fn start(mode: Mode) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let state = Arc::new(StubState {
            mode,
            seen: Mutex::default(),
        });
        let app = Router::new().fallback(any(reply)).with_state(state.clone());
        let task = tokio::spawn(async move {
            axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await
            .unwrap();
        });
        Self {
            address,
            state,
            task,
        }
    }
    fn url(&self) -> String {
        format!("http://{}/secret-path?key=secret-query", self.address)
    }
}

async fn reply(
    State(state): State<Arc<StubState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let request: Value = serde_json::from_slice(&body).unwrap();
    state.seen.lock().unwrap().push(Seen {
        request: request.clone(),
        uri: uri.to_string(),
        headers,
        peer,
    });
    match &state.mode {
        Mode::Nonces => Json(json!({"jsonrpc":"2.0","id":request["id"],"result":if request["params"][1] == "pending" {"0x63"} else {"0x7"}})).into_response(),
        Mode::Success => Json(json!({"jsonrpc":"2.0","id":request["id"],"result":"0x7"})).into_response(),
        Mode::Slow => { tokio::time::sleep(Duration::from_secs(5)).await; StatusCode::NO_CONTENT.into_response() }
        Mode::HttpError => (StatusCode::UNAUTHORIZED, "secret-path secret-query secret-header secret-token").into_response(),
        Mode::Malformed => Json(json!({"jsonrpc":"secret-token","id":{},"result":"secret-query"})).into_response(),
        Mode::MalformedResult => Json(json!({"jsonrpc":"2.0","id":request["id"],"result":"secret-query secret-token"})).into_response(),
        Mode::OversizedDeclared => Response::builder()
            .header("content-length", (16 * 1024 * 1024 + 1).to_string())
            .body(axum::body::Body::from_stream(futures::stream::pending::<Result<Bytes, std::io::Error>>()))
            .unwrap(),
        Mode::OversizedChunked => Response::new(axum::body::Body::from_stream(
            futures::stream::iter((0..17).map(|_| Ok::<_, std::io::Error>(vec![b'x'; 1024 * 1024])))
        )),
        Mode::RpcError => Json(json!({"jsonrpc":"2.0","id":request["id"],"error":{"code":-32000,"message":"insufficient funds secret-path secret-query secret-header secret-token","data":{"secret-query":"secret-header"}}})).into_response(),
        Mode::Redirect(destination) => (StatusCode::TEMPORARY_REDIRECT, [("location", destination.as_str())], "secret-query").into_response(),
    }
}

fn config(url: String) -> EvmRpcConfig {
    EvmRpcConfig {
        endpoints: BTreeMap::from([(
            "11155111".into(),
            RpcEndpointConfig {
                url,
                headers: BTreeMap::from([
                    ("authorization".into(), "Bearer secret-token".into()),
                    ("x-api-key".into(), "secret-header".into()),
                ]),
                ..Default::default()
            },
        )]),
        ..Default::default()
    }
}
fn assert_redacted(text: &str) {
    for secret in [
        "secret-path",
        "secret-query",
        "secret-header",
        "secret-token",
    ] {
        assert!(
            !text.contains(secret),
            "credential present in diagnostic output"
        );
    }
}

#[tokio::test]
async fn chain_identity_is_checked_per_network_and_only_success_is_cached() {
    // Both configured networks point at a node which actually serves chain 7.
    let node = Stub::start(Mode::Success).await;
    let mut rpc = config(node.url());
    rpc.endpoints
        .insert("7".into(), rpc.endpoints["11155111"].clone());
    let service = ConfiguredChainService::new(&rpc).unwrap();

    for _ in 0..2 {
        service.verify_chain_id(7).await.unwrap();
        let error = service.verify_chain_id(11155111).await.unwrap_err();
        assert!(matches!(error, EngineError::RecoveryRequired { .. }));
        assert_redacted(&error.to_string());
    }
    let seen = node.state.seen.lock().unwrap();
    assert_eq!(seen.len(), 3, "one success and two retryable mismatches");
    for call in seen.iter() {
        assert_eq!(call.request["method"], "eth_chainId");
        assert_eq!(call.headers["x-api-key"], "secret-header");
    }
}

#[tokio::test]
async fn finality_defaults_are_strong_and_depth_requires_explicit_valid_configuration() {
    let mut rpc = config("http://127.0.0.1:1".into());
    let service = ConfiguredChainService::new(&rpc).unwrap();
    assert_eq!(
        service.get_chain(11155111).unwrap().finality_policy(),
        FinalityPolicy::Finalized
    );
    assert!(matches!(
        service.get_chain(1),
        Err(EngineError::RpcConfigError { .. })
    ));
    let endpoint = rpc.endpoints.get_mut("11155111").unwrap();
    endpoint.finality = FinalityPolicy::Depth { confirmations: 12 };
    let service = ConfiguredChainService::new(&rpc).unwrap();
    assert_eq!(
        service.get_chain(11155111).unwrap().finality_policy(),
        FinalityPolicy::Depth { confirmations: 12 }
    );
    rpc.endpoints.get_mut("11155111").unwrap().finality =
        FinalityPolicy::Depth { confirmations: 0 };
    assert!(ConfiguredChainService::new(&rpc).is_err());
    let local = rpc.endpoints.remove("11155111").unwrap();
    rpc.endpoints.insert("31337".into(), local);
    assert_eq!(
        ConfiguredChainService::new(&rpc)
            .unwrap()
            .get_chain(31337)
            .unwrap()
            .finality_policy(),
        FinalityPolicy::Depth { confirmations: 0 }
    );
    for invalid in [
        json!({"mode":"latest"}),
        json!({"mode":"depth", "confirmations":-1}),
        json!({"mode":"depth"}),
        json!({"mode":"finalized", "confirmations":0}),
    ] {
        assert!(
            serde_json::from_value::<RpcEndpointConfig>(
                json!({"url":"http://127.0.0.1:1", "finality": invalid})
            )
            .is_err(),
            "Unexpected accepted finality config: {invalid}"
        );
    }
}

#[tokio::test]
async fn finality_depth_parses_environment_strings_and_rejects_malformed_values() {
    for (chain_id, value, valid) in [
        (31337, "0", true),
        (11155111, "12", true),
        (11155111, "0", false),
        (31337, "-1", false),
        (31337, "1.5", false),
        (31337, "true", false),
        (31337, "18446744073709551616", false),
        (31337, "", false),
    ] {
        let prefix = format!("APP__EVM_RPC__ENDPOINTS__{chain_id}");
        let source = std::collections::HashMap::from([
            (format!("{prefix}__URL"), "http://127.0.0.1:1".into()),
            (format!("{prefix}__FINALITY__MODE"), "depth".into()),
            (format!("{prefix}__FINALITY__CONFIRMATIONS"), value.into()),
        ]);
        let loaded = ::config::Config::builder()
            .add_source(
                ::config::Environment::with_prefix("app")
                    .separator("__")
                    .source(Some(source)),
            )
            .build()
            .unwrap()
            .get::<EvmRpcConfig>("evm_rpc");
        let policy = loaded.and_then(|rpc| {
            ConfiguredChainService::new(&rpc)
                .and_then(|service| service.get_chain(chain_id))
                .map(|chain| chain.finality_policy())
                .map_err(|error| ::config::ConfigError::Message(error.to_string()))
        });
        assert_eq!(policy.is_ok(), valid, "chain {chain_id}, depth {value:?}");
        if valid {
            assert_eq!(
                policy.unwrap(),
                FinalityPolicy::Depth {
                    confirmations: value.parse().unwrap()
                }
            );
        }
    }
}

#[tokio::test]
async fn configured_rpc_routes_headers_and_reuses_connection_across_wallet_cycles() {
    let first = Stub::start(Mode::Success).await;
    let second = Stub::start(Mode::Success).await;
    let mut rpc = config(first.url());
    rpc.endpoints.insert(
        "84532".into(),
        RpcEndpointConfig {
            url: second.url(),
            headers: BTreeMap::new(),
            ..Default::default()
        },
    );
    let service = ConfiguredChainService::new(&rpc).unwrap();
    assert!(service.is_configured(11155111));
    assert!(!service.is_configured(1));
    for _ in 0..3 {
        // Simulates separate worker cycles: no provider handle survives this iteration.
        let chain = service.get_chain(11155111).unwrap();
        assert_eq!(chain.provider().get_block_number().await.unwrap(), 7);
        assert_redacted(&format!("{:?}", chain.provider()));
    }
    service
        .get_chain(84532)
        .unwrap()
        .provider()
        .get_block_number()
        .await
        .unwrap();
    let calls = first.state.seen.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert!(
        calls.iter().all(|call| call.peer == calls[0].peer),
        "HTTP connection was not reused"
    );
    for call in calls.iter() {
        assert_eq!(call.uri, "/secret-path?key=secret-query");
        assert_eq!(call.headers["authorization"], "Bearer secret-token");
        assert_eq!(call.headers["x-api-key"], "secret-header");
        for header in ["x-client-id", "x-secret-key", "x-thirdweb-secret-key"] {
            assert!(!call.headers.contains_key(header));
        }
    }
    let calls = second.state.seen.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert!(!calls[0].headers.contains_key("authorization"));
    assert!(!calls[0].headers.contains_key("x-api-key"));
    assert!(!calls[0].headers.contains_key("x-secret-key"));
}

#[tokio::test]
async fn configured_rpc_redacts_http_protocol_and_json_rpc_errors() {
    for mode in [Mode::HttpError, Mode::Malformed, Mode::RpcError] {
        let stub = Stub::start(mode).await;
        let rpc = config(stub.url());
        assert_redacted(&format!("{rpc:?}"));
        let chain = ConfiguredChainService::new(&rpc)
            .unwrap()
            .get_chain(11155111)
            .unwrap();
        let error = chain.provider().get_block_number().await.unwrap_err();
        assert_redacted(&format!("{error:?} {error}"));
        let public = error.to_engine_error(&chain);
        assert_redacted(&format!("{public:?} {public}"));
        assert_redacted(&serde_json::to_string(&public).unwrap());
        if matches!(stub.state.mode, Mode::RpcError) {
            assert!(
                error.to_string().contains("insufficient funds"),
                "RPC classification text must survive redaction"
            );
            assert!(error.is_error_resp());
        }
    }
}

#[tokio::test]
async fn configured_rpc_does_not_follow_redirects_or_forward_credentials() {
    let destination = Stub::start(Mode::Success).await;
    let source = Stub::start(Mode::Redirect(destination.url())).await;
    let service = ConfiguredChainService::new(&config(source.url())).unwrap();
    let error = service
        .get_chain(11155111)
        .unwrap()
        .provider()
        .get_block_number()
        .await
        .unwrap_err();
    assert_redacted(&error.to_string());
    assert!(destination.state.seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn configured_rpc_timeout_is_bounded_and_redacted() {
    let stub = Stub::start(Mode::Slow).await;
    let mut rpc = config(stub.url());
    rpc.request_timeout_ms = 40;
    let service = ConfiguredChainService::new(&rpc).unwrap();
    let chain = service.get_chain(11155111).unwrap();
    let error = tokio::time::timeout(Duration::from_secs(2), chain.provider().get_block_number())
        .await
        .expect("request timeout not enforced")
        .unwrap_err();
    assert_redacted(&format!("{error:?} {error}"));
    assert_redacted(&serde_json::to_string(&error.to_engine_error(&chain)).unwrap());
}

#[test]
fn invalid_config_is_rejected_without_echoing_credentials() {
    for url in [
        "not a URL secret-query",
        "ftp://example.com/secret-path",
        "https://secret-token@example.com",
        "https://example.com/#secret-query",
    ] {
        let error = ConfiguredChainService::new(&config(url.into()))
            .err()
            .expect("invalid endpoint accepted");
        assert_redacted(&format!("{error:?} {error}"));
    }
    for (header, value) in [
        ("host", "secret-header"),
        ("x-api-key", "secret-header\ninvalid"),
        ("bad name", "secret-header"),
    ] {
        let mut rpc = config("https://example.com".into());
        rpc.endpoints
            .get_mut("11155111")
            .unwrap()
            .headers
            .insert(header.into(), value.into());
        let error = ConfiguredChainService::new(&rpc)
            .err()
            .expect("invalid header accepted");
        assert_redacted(&format!("{error:?} {error}"));
    }
}

#[test]
fn endpoint_configuration_accepts_environment_style_paths() {
    let source = HashMap::from([
        (
            "APP__EVM_RPC__ENDPOINTS__11155111__URL".into(),
            "http://127.0.0.1:8545".into(),
        ),
        (
            "APP__EVM_RPC__ENDPOINTS__11155111__BUNDLER_URL".into(),
            "http://127.0.0.1:4337".into(),
        ),
        (
            "APP__EVM_RPC__ENDPOINTS__11155111__PAYMASTER_URL".into(),
            "http://127.0.0.1:4338".into(),
        ),
        (
            "APP__EVM_RPC__ENDPOINTS__11155111__HEADERS__AUTHORIZATION".into(),
            "Bearer secret-token".into(),
        ),
        (
            "APP__EVM_RPC__ENDPOINTS__11155111__USE_PENDING_FOR_PRECONFIRMATION".into(),
            "true".into(),
        ),
        ("APP__EVM_RPC__REQUEST_TIMEOUT_MS".into(), "1234".into()),
    ]);
    let parsed: EvmRpcConfig = ::config::Config::builder()
        .add_source(
            ::config::Environment::with_prefix("app")
                .separator("__")
                .source(Some(source)),
        )
        .build()
        .unwrap()
        .get("evm_rpc")
        .unwrap();
    assert!(parsed.endpoints["11155111"].use_pending_for_preconfirmation);
    assert_eq!(
        parsed.endpoints["11155111"].bundler_url.as_deref(),
        Some("http://127.0.0.1:4337")
    );
    assert_eq!(
        parsed.endpoints["11155111"].paymaster_url.as_deref(),
        Some("http://127.0.0.1:4338")
    );
    assert_eq!(parsed.request_timeout_ms, 1234);
    assert_eq!(
        parsed.endpoints["11155111"].headers["authorization"],
        "Bearer secret-token"
    );
    assert_redacted(&format!("{parsed:?}"));
}

#[test]
fn configured_provider_is_reused_and_unconfigured_chains_fail_closed() {
    let mut rpc = config("http://127.0.0.1:9876/custom".into());
    let endpoint = rpc.endpoints.remove("11155111").unwrap();
    rpc.endpoints.insert("31337".into(), endpoint);
    let service = ConfiguredChainService::new(&rpc).unwrap();
    let first = service.get_chain(31337).unwrap();
    let second = service.get_chain(31337).unwrap();
    assert!(std::ptr::eq(
        first.provider().client(),
        second.provider().client()
    ));
    assert_eq!(first.rpc_url().port(), Some(9876));
    assert!(matches!(
        service.get_chain(1),
        Err(EngineError::RpcConfigError { .. })
    ));
}

#[tokio::test]
async fn base_pending_mempool_count_requires_explicit_preconfirmation_capability() {
    use engine_executors::FlashblocksTransactionCount;
    let stub = Stub::start(Mode::Nonces).await;
    for enabled in [false, true] {
        let mut rpc = config(stub.url());
        let mut endpoint = rpc.endpoints.remove("11155111").unwrap();
        endpoint.use_pending_for_preconfirmation = enabled;
        rpc.endpoints.insert("84532".into(), endpoint);
        let service = ConfiguredChainService::new(&rpc).unwrap();
        let chain = service.get_chain(84532).unwrap();
        let counts = chain
            .provider()
            .get_transaction_counts_with_flashblocks_support(
                alloy::primitives::Address::ZERO,
                chain.use_pending_for_preconfirmation(),
            )
            .await
            .unwrap();
        assert_eq!(counts.latest, 7);
        assert_eq!(counts.preconfirmed, if enabled { 99 } else { 7 });
        let mut calls = stub.state.seen.lock().unwrap();
        assert_eq!(calls.len(), if enabled { 2 } else { 1 });
        assert_eq!(
            calls
                .iter()
                .filter(|call| call.request["params"][1] == "pending")
                .count(),
            usize::from(enabled)
        );
        calls.clear();
    }
}

#[tokio::test]
async fn configured_rpc_withholds_post_transport_typed_result_errors() {
    let stub = Stub::start(Mode::MalformedResult).await;
    let chain = ConfiguredChainService::new(&config(stub.url()))
        .unwrap()
        .get_chain(11155111)
        .unwrap();
    let error = chain.provider().get_block_number().await.unwrap_err();
    // Envelope parsing succeeds. Alloy's later quantity decoder must fail,
    // without its raw result body reaching our serialized/logged error boundary.
    assert!(matches!(
        error,
        alloy::transports::RpcError::DeserError { .. }
    ));
    let public = error.to_engine_error(&chain);
    assert_redacted(&format!("{public:?} {public}"));
    assert_redacted(&serde_json::to_string(&public).unwrap());
    assert_redacted(&engine_core::error::rpc_error_diagnostic(&error));
}

#[tokio::test]
async fn configured_rpc_bounds_declared_and_chunked_response_bodies() {
    for mode in [Mode::OversizedDeclared, Mode::OversizedChunked] {
        let stub = Stub::start(mode).await;
        let chain = ConfiguredChainService::new(&config(stub.url()))
            .unwrap()
            .get_chain(11155111)
            .unwrap();
        let error =
            tokio::time::timeout(Duration::from_secs(2), chain.provider().get_block_number())
                .await
                .expect("oversized response waited for the request timeout or unbounded body")
                .unwrap_err();
        assert!(error.to_string().contains("16 MiB limit"), "{error}");
        assert_redacted(&format!("{error:?} {error}"));
        assert_redacted(&serde_json::to_string(&error.to_engine_error(&chain)).unwrap());
        assert_eq!(
            stub.state.seen.lock().unwrap().len(),
            1,
            "limit errors must not transparently retry"
        );
    }
}

#[tokio::test]
async fn configured_bundler_and_paymaster_preserve_endpoint_headers_and_isolate_cross_origin() {
    use engine_core::chain::RpcCredentials;
    let combined = Stub::start(Mode::Success).await;
    let separate_bundler = Stub::start(Mode::Success).await;

    // 1. Same-origin bundler/paymaster inherits RPC headers and preserves them
    //    across `with_new_default_headers(RpcCredentials::Configured.to_header_map())`.
    let rpc = config(combined.url());
    let chain = ConfiguredChainService::new(&rpc)
        .unwrap()
        .get_chain(11155111)
        .unwrap();
    let worker_chain =
        chain.with_new_default_headers(RpcCredentials::Configured.to_header_map().unwrap());
    let _: serde_json::Value = worker_chain
        .bundler_client()
        .inner
        .request("eth_supportedEntryPoints", ())
        .await
        .unwrap();
    let _: serde_json::Value = worker_chain
        .paymaster_client()
        .inner
        .request("pm_getPaymasterData", ())
        .await
        .unwrap();
    {
        let calls = combined.state.seen.lock().unwrap();
        assert_eq!(calls.len(), 2);
        for call in calls.iter() {
            assert_eq!(call.headers["authorization"], "Bearer secret-token");
            assert_eq!(call.headers["x-api-key"], "secret-header");
        }
    }

    // 2. Cross-origin bundler never inherits RPC headers unless explicitly configured.
    let mut split = config(combined.url());
    let endpoint = split.endpoints.get_mut("11155111").unwrap();
    endpoint.bundler_url = Some(separate_bundler.url());
    let chain = ConfiguredChainService::new(&split)
        .unwrap()
        .get_chain(11155111)
        .unwrap();
    let worker_chain =
        chain.with_new_default_headers(RpcCredentials::Configured.to_header_map().unwrap());
    let _: serde_json::Value = worker_chain
        .bundler_client()
        .inner
        .request("eth_supportedEntryPoints", ())
        .await
        .unwrap();
    let calls = separate_bundler.state.seen.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert!(!calls[0].headers.contains_key("authorization"));
    assert!(!calls[0].headers.contains_key("x-api-key"));
}

#[tokio::test]
async fn userop_builder_v06_and_v07_use_configured_rpc_fees_with_standard_sponsorship_only_paymaster()
 {
    use alloy::primitives::{Address, Bytes, U256};
    use alloy::signers::local::PrivateKeySigner;
    use alloy::sol_types::SolCall;
    use engine_aa_core::account_factory::{
        DefaultAccountFactory, SyncAccountFactory, createAccountCall,
    };
    use engine_aa_core::userop::builder::{UserOpBuilder, UserOpBuilderConfig};
    use engine_core::credentials::SigningCredential;
    use engine_core::execution_options::aa::{EntrypointAndFactoryDetails, EntrypointVersion};
    use engine_core::userop::{UserOpSigner, VersionedUserOp};
    use serde_json::json;
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn spawn_rpc<F>(
        handler: F,
    ) -> (String, Arc<Mutex<Vec<String>>>, tokio::task::JoinHandle<()>)
    where
        F: Fn(&str, &serde_json::Value) -> serde_json::Value + Send + Sync + 'static,
    {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(Vec::<String>::new()));
        let seen_task = seen.clone();
        let handler = Arc::new(handler);
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let seen_task = seen_task.clone();
                let handler = handler.clone();
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 4096];
                    let mut body_start = None;
                    let mut content_len = 0usize;
                    loop {
                        let n = socket.read(&mut chunk).await.unwrap();
                        if n == 0 {
                            break;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                        if body_start.is_none()
                            && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                        {
                            let headers = String::from_utf8_lossy(&buf[..pos]);
                            content_len = headers
                                .lines()
                                .find_map(|l| {
                                    let (k, v) = l.split_once(':')?;
                                    k.eq_ignore_ascii_case("content-length")
                                        .then(|| v.trim().parse().unwrap())
                                })
                                .unwrap_or(0);
                            body_start = Some(pos + 4);
                        }
                        if let Some(start) = body_start
                            && buf.len() >= start + content_len
                        {
                            break;
                        }
                    }
                    let req: serde_json::Value = serde_json::from_slice(
                        &buf[body_start.unwrap()..body_start.unwrap() + content_len],
                    )
                    .unwrap();
                    let method = req["method"].as_str().unwrap().to_string();
                    seen_task.lock().unwrap().push(method.clone());
                    let body = handler(&method, &req).to_string();
                    let reply = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    socket.write_all(reply.as_bytes()).await.unwrap();
                });
            }
        });
        (url, seen, handle)
    }

    // Execution RPC implements standard eth_feeHistory (used by estimate_eip1559_fees).
    let (rpc_url, rpc_methods, rpc_task) = spawn_rpc(|method, req| {
        let id = req["id"].clone();
        match method {
            "eth_feeHistory" => json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "oldestBlock": "0x1",
                    "baseFeePerGas": ["0x3b9aca00", "0x3b9aca00"],
                    "gasUsedRatio": [0.5],
                    "reward": [["0x59682f00"]]
                }
            }),
            _ => json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": {"code": -32601, "message": "Method not found"}
            }),
        }
    })
    .await;

    // Bundler implements standard eth_estimateUserOperationGas.
    let (bundler_url, bundler_methods, bundler_task) = spawn_rpc(|method, req| {
        let id = req["id"].clone();
        match method {
            "eth_estimateUserOperationGas" => json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "preVerificationGas": "0xc350",
                    "verificationGasLimit": "0x186a0",
                    "callGasLimit": "0x30d40",
                    "paymasterVerificationGasLimit": "0x10000",
                    "paymasterPostOpGasLimit": "0x8000"
                }
            }),
            _ => json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": {"code": -32601, "message": "Method not found"}
            }),
        }
    })
    .await;

    // Paymaster implements ONLY pm_sponsorUserOperation and rejects unknown methods (-32601).
    let v06_entrypoint = "0x5ff137d4b0fdcd49dca30c7cf57e578a026d2789";
    let (paymaster_url, paymaster_methods, paymaster_task) = spawn_rpc(move |method, req| {
        let id = req["id"].clone();
        match method {
            "pm_sponsorUserOperation" => {
                let entrypoint = req["params"][1].as_str().unwrap().to_ascii_lowercase();
                if entrypoint == v06_entrypoint {
                    json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "paymasterAndData": "0x1234",
                            "preVerificationGas": "0xc350",
                            "verificationGasLimit": "0x186a0",
                            "callGasLimit": "0x30d40"
                        }
                    })
                } else {
                    json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "paymaster": "0x00000000000000000000000000000000000000aa",
                            "paymasterData": "0x5678",
                            "preVerificationGas": "0xc350",
                            "verificationGasLimit": "0x186a0",
                            "callGasLimit": "0x30d40",
                            "paymasterVerificationGasLimit": "0x10000",
                            "paymasterPostOpGasLimit": "0x8000"
                        }
                    })
                }
            }
            _ => json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": {"code": -32601, "message": "Method not found"}
            }),
        }
    })
    .await;

    let mut rpc = config(rpc_url);
    let endpoint = rpc.endpoints.get_mut("11155111").unwrap();
    endpoint.bundler_url = Some(bundler_url.clone());
    endpoint.paymaster_url = Some(paymaster_url.clone());
    let chain = ConfiguredChainService::new(&rpc)
        .unwrap()
        .get_chain(11155111)
        .unwrap();

    let key = PrivateKeySigner::random();
    let signer_address = key.address();
    let credential = SigningCredential::PrivateKey(key);
    let signer = Arc::new(UserOpSigner::new());
    let init_call_data = createAccountCall {
        admin: signer_address,
        salt: Bytes::new(),
    }
    .abi_encode();

    for (version, version_str, factory) in [
        (
            EntrypointVersion::V0_6,
            "0.6",
            DefaultAccountFactory::v0_6(),
        ),
        (
            EntrypointVersion::V0_7,
            "0.7",
            DefaultAccountFactory::v0_7(),
        ),
    ] {
        let entrypoint_and_factory: EntrypointAndFactoryDetails =
            serde_json::from_value(json!({"entrypointVersion": version_str})).unwrap();
        let account_address = factory.predict_address_sync(&signer_address, &Bytes::new());
        let built = UserOpBuilder::new(UserOpBuilderConfig {
            account_address,
            signer_address,
            entrypoint_and_factory,
            call_gas_limit: None,
            call_data: Bytes::from_static(&[0xde, 0xad]),
            init_call_data: init_call_data.clone(),
            is_deployed: true,
            nonce: U256::from(1),
            credential: credential.clone(),
            chain: &chain,
            signer: signer.clone(),
        })
        .build()
        .await
        .unwrap_or_else(|e| panic!("build failed for {version:?}: {e}"));

        match (version, built) {
            (EntrypointVersion::V0_6, VersionedUserOp::V0_6(op)) => {
                assert!(op.max_fee_per_gas > U256::ZERO);
                assert!(op.max_priority_fee_per_gas > U256::ZERO);
                assert_eq!(op.paymaster_and_data, Bytes::from_static(&[0x12, 0x34]));
            }
            (EntrypointVersion::V0_7, VersionedUserOp::V0_7(op)) => {
                assert!(op.max_fee_per_gas > U256::ZERO);
                assert!(op.max_priority_fee_per_gas > U256::ZERO);
                assert_eq!(op.paymaster, Some(Address::with_last_byte(0xaa)));
                assert_eq!(op.paymaster_data, Some(Bytes::from_static(&[0x56, 0x78])));
            }
            (expected, other) => panic!("version mismatch: expected {expected:?}, got {other:?}"),
        }
    }

    let pm_calls = paymaster_methods.lock().unwrap().clone();
    assert_eq!(
        pm_calls,
        vec!["pm_sponsorUserOperation", "pm_sponsorUserOperation"]
    );
    assert!(
        rpc_methods
            .lock()
            .unwrap()
            .iter()
            .all(|m| m == "eth_feeHistory")
            && rpc_methods.lock().unwrap().len() == 2
    );
    assert!(bundler_methods.lock().unwrap().is_empty());

    rpc_task.abort();

    // Also verify eth_gasPrice fallback when eth_feeHistory returns -32004 (method not
    // supported) or returns no base fee with a non-EIP-1559 latest block (Alloy
    // `UnsupportedFeature("eip1559")`) across both v0.6 and v0.7.
    for mode in ["error_32004", "unsupported_eip1559"] {
        let (fallback_rpc_url, fallback_methods, fallback_task) = spawn_rpc(move |method, req| {
            let id = req["id"].clone();
            match (mode, method) {
                ("error_32004", "eth_feeHistory") => json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": {"code": -32004, "message": "Method not supported"}
                }),
                ("unsupported_eip1559", "eth_feeHistory") => json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "oldestBlock": "0x1",
                        "baseFeePerGas": [],
                        "gasUsedRatio": [],
                        "reward": []
                    }
                }),
                ("unsupported_eip1559", "eth_getBlockByNumber") => {
                    let block =
                        alloy::rpc::types::Block::<alloy::rpc::types::Transaction>::default();
                    json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": serde_json::to_value(block).unwrap()
                    })
                }
                (_, "eth_gasPrice") => json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": "0x77359400"
                }),
                _ => json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": {"code": -32601, "message": "Method not found"}
                }),
            }
        })
        .await;

        let mut fallback_cfg = config(fallback_rpc_url);
        let ep = fallback_cfg.endpoints.get_mut("11155111").unwrap();
        ep.bundler_url = Some(bundler_url.clone());
        ep.paymaster_url = Some(paymaster_url.clone());
        let fallback_chain = ConfiguredChainService::new(&fallback_cfg)
            .unwrap()
            .get_chain(11155111)
            .unwrap();

        for (version, version_str, factory) in [
            (
                EntrypointVersion::V0_6,
                "0.6",
                DefaultAccountFactory::v0_6(),
            ),
            (
                EntrypointVersion::V0_7,
                "0.7",
                DefaultAccountFactory::v0_7(),
            ),
        ] {
            let entrypoint_and_factory: EntrypointAndFactoryDetails =
                serde_json::from_value(json!({"entrypointVersion": version_str})).unwrap();
            let account_address = factory.predict_address_sync(&signer_address, &Bytes::new());
            let built = UserOpBuilder::new(UserOpBuilderConfig {
                account_address,
                signer_address,
                entrypoint_and_factory,
                call_gas_limit: None,
                call_data: Bytes::from_static(&[0xde, 0xad]),
                init_call_data: init_call_data.clone(),
                is_deployed: true,
                nonce: U256::from(2),
                credential: credential.clone(),
                chain: &fallback_chain,
                signer: signer.clone(),
            })
            .build()
            .await
            .unwrap_or_else(|e| panic!("fallback build failed for {mode}/{version:?}: {e}"));

            let expected_price = U256::from(2_000_000_000u64);
            match built {
                VersionedUserOp::V0_6(op) => {
                    assert_eq!(op.max_fee_per_gas, expected_price);
                    assert_eq!(op.max_priority_fee_per_gas, expected_price);
                }
                VersionedUserOp::V0_7(op) => {
                    assert_eq!(op.max_fee_per_gas, expected_price);
                    assert_eq!(op.max_priority_fee_per_gas, expected_price);
                }
            }
        }
        assert!(
            fallback_methods
                .lock()
                .unwrap()
                .iter()
                .any(|m| m == "eth_gasPrice"),
            "{mode} did not fall back to eth_gasPrice"
        );
        fallback_task.abort();
    }

    bundler_task.abort();
    paymaster_task.abort();
}
