#![recursion_limit = "256"]

//! Loopback HTTP, isolated Redis and queue lifecycle tests. No live chain access.
//! Run: REDIS_SERVER_BIN=/path/to/redis-server cargo test -p thirdweb-engine --test api_safety -- --ignored

use std::{
    process::{Child, Command, Stdio},
    sync::Arc,
    time::Duration,
};

use engine_core::{
    chain::{RpcCredentials, RpcEndpointConfig},
    credentials::{KmsClientCache, SigningCredential},
    signer::{EoaSigner, SolanaSigner},
    userop::UserOpSigner,
};
use engine_executors::{
    external_bundler::send::{ExternalBundlerSendError, ExternalBundlerSendJobData},
    solana_executor::rpc_cache::{SolanaRpcCache, SolanaRpcUrls},
};
use serde_json::json;
use thirdweb_engine::{
    ConfiguredChainService, EngineServer, EngineServerState, ExecutionRouter, MonitoringConfig,
    QueueConfig, QueueManager, SolanRpcConfigData, SolanaConfig,
};
use twmq::{
    DurableExecution,
    job::{BorrowedJob, JobError, JobStatus, RequeuePosition},
    redis::AsyncCommands,
};

struct DisposableRedis(Child);
impl Drop for DisposableRedis {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn start_redis() -> (DisposableRedis, twmq::redis::Client) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let child =
        Command::new(std::env::var("REDIS_SERVER_BIN").unwrap_or_else(|_| "redis-server".into()))
            .args([
                "--bind",
                "127.0.0.1",
                "--port",
                &port.to_string(),
                "--save",
                "",
                "--appendonly",
                "no",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect(
                "Install redis-server or set REDIS_SERVER_BIN to run the Redis integration tests",
            );
    let redis = DisposableRedis(child);
    let client = twmq::redis::Client::open(format!("redis://127.0.0.1:{port}/")).unwrap();
    for _ in 0..100 {
        if client.get_multiplexed_async_connection().await.is_ok() {
            return (redis, client);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("Disposable Redis did not become ready");
}

fn default_test_rpc() -> thirdweb_engine::EvmRpcConfig {
    thirdweb_engine::EvmRpcConfig {
        endpoints: [(
            "31337".into(),
            RpcEndpointConfig {
                url: "http://127.0.0.1:1".into(),
                ..Default::default()
            },
        )]
        .into(),
        ..Default::default()
    }
}

async fn state(client: twmq::redis::Client) -> EngineServerState {
    state_with_rpc(client, default_test_rpc()).await
}

async fn state_with_rpc(
    client: twmq::redis::Client,
    evm_rpc: thirdweb_engine::EvmRpcConfig,
) -> EngineServerState {
    state_with_solana_endpoint(client, evm_rpc, "invalid", "http://127.0.0.1:1").await
}

fn queue_config() -> QueueConfig {
    QueueConfig {
        webhook_workers: 1,
        external_bundler_send_workers: 1,
        userop_confirm_workers: 1,
        eoa_executor_workers: 1,
        eoa_max_inflight: 50,
        eoa_broadcast_concurrency: 32,
        eoa_preparation_concurrency: 32,
        solana_executor_workers: 1,
        solana_confirmation_poll_interval_seconds: 1,
        execution_namespace: Some("api_safety".into()),
        local_concurrency: 1,
        polling_interval_ms: 10,
        lease_duration_seconds: 30,
        monitoring: MonitoringConfig::default(),
        completed_transaction_ttl_seconds: 3600,
    }
}

#[path = "receipt_probe/mod.rs"]
mod receipt_probe;

async fn state_with_solana_endpoint(
    client: twmq::redis::Client,
    evm_rpc: thirdweb_engine::EvmRpcConfig,
    _unused_fallback_rpc_host: &str,
    solana_url: &str,
) -> EngineServerState {
    state_with_config(client, evm_rpc, "", solana_url, queue_config()).await
}

mod pool_retries;

async fn state_with_config(
    client: twmq::redis::Client,
    evm_rpc: thirdweb_engine::EvmRpcConfig,
    _unused_fallback_rpc_host: &str,
    solana_url: &str,
    config: QueueConfig,
) -> EngineServerState {
    // Port 1 has no test RPC service. An accidental network dependency must fail.
    let rpc_url = "http://127.0.0.1:1";
    let chains = Arc::new(ConfiguredChainService::new(&evm_rpc).unwrap());
    let userop_signer = Arc::new(UserOpSigner::new());
    let eoa_signer = Arc::new(EoaSigner::new());
    let solana_signer = Arc::new(SolanaSigner::new());
    let kms_client_cache: KmsClientCache = moka::future::Cache::new(10);
    let solana_rpc = SolanRpcConfigData {
        http_url: solana_url.into(),
        ws_url: "ws://127.0.0.1:1".into(),
        leader_routing: false,
    };
    let solana_config = SolanaConfig {
        status_batching_enabled: true,
        status_batch_window: Default::default(),
        local: solana_rpc.clone(),
        devnet: solana_rpc.clone(),
        mainnet: solana_rpc,
    };
    let queue_manager = Arc::new(
        QueueManager::new(
            client.clone(),
            &config,
            &solana_config,
            chains.clone(),
            userop_signer.clone(),
            eoa_signer.clone(),
            kms_client_cache.clone(),
        )
        .await
        .unwrap(),
    );
    let execution_router = Arc::new(ExecutionRouter {
        redis: client.get_connection_manager().await.unwrap(),
        namespace: config.execution_namespace,
        chains: chains.clone(),
        webhook_queue: queue_manager.webhook_queue.clone(),
        external_bundler_send_queue: queue_manager.external_bundler_send_queue.clone(),
        eoa_executor_queue: queue_manager.eoa_executor_queue.clone(),
        solana_executor_queue: queue_manager.solana_executor_queue.clone(),
        transaction_registry: queue_manager.transaction_registry.clone(),
    });
    EngineServerState {
        chains,
        userop_signer,
        eoa_signer,
        solana_signer,
        queue_manager,
        execution_router,
        solana_rpc_cache: Arc::new(SolanaRpcCache::new(SolanaRpcUrls {
            devnet: rpc_url.into(),
            mainnet: rpc_url.into(),
            local: rpc_url.into(),
        })),
        diagnostic_access_password: Some("test-admin-password".into()),
        metrics_registry: Arc::new(prometheus::Registry::new()),
        kms_client_cache,
    }
}

#[tokio::test]
#[ignore = "requires redis-server; starts its own disposable loopback process"]
async fn durable_cancellation_without_a_job_succeeds_and_late_work_is_drained() {
    use engine_core::recovery::{self, RecoveryJournal, admission_fingerprint};
    const CHILD: &str = "ENGINE_TEST_CANCEL_PROJECTION_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let directory =
            std::env::temp_dir().join(format!("cancel-projection-{}", rand::random::<u64>()));
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "durable_cancellation_without_a_job_succeeds_and_late_work_is_drained",
                "--ignored",
                "--nocapture",
            ])
            .env(CHILD, &directory)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        std::fs::remove_dir_all(directory).unwrap();
        return;
    }
    let directory = std::path::PathBuf::from(std::env::var_os(CHILD).unwrap());
    let (_redis, client) = start_redis().await;
    let url = match &client.get_connection_info().addr {
        twmq::redis::ConnectionAddr::Tcp(host, port) => format!("redis://{host}:{port}/"),
        _ => panic!("disposable Redis must be loopback TCP"),
    };
    let path = directory.join("journal.sqlite");
    RecoveryJournal::initialize(&path, &url, Some("api_safety".into()))
        .await
        .unwrap();
    let journal = RecoveryJournal::open(&path, &url, Some("api_safety".into()))
        .await
        .unwrap();
    recovery::install(journal.clone()).unwrap();
    let state = state(client.clone()).await;
    let queue = state.queue_manager.external_bundler_send_queue.clone();
    let registry = state.queue_manager.transaction_registry.clone();
    let data = ExternalBundlerSendJobData {
        transaction_id: "late-cancelled-job".into(),
        chain_id: 31337,
        transactions: vec![],
        execution_options: serde_json::from_value(
            json!({"signerAddress":"0x1111111111111111111111111111111111111111"}),
        )
        .unwrap(),
        signing_credential: SigningCredential::Environment {
            address: alloy::primitives::Address::repeat_byte(1),
        },
        rpc_credentials: RpcCredentials::Configured,
        webhook_options: vec![],
        pregenerated_nonce: Some(alloy::primitives::U256::from(1)),
    };
    let payload = serde_json::to_value(&data).unwrap();
    journal
        .reserve_admission(
            "erc4337",
            &data.transaction_id,
            &admission_fingerprint("erc4337", &payload).unwrap(),
            payload.clone(),
        )
        .await
        .unwrap();
    registry
        .set_transaction_queue(&data.transaction_id, "external_bundler_send")
        .await
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let mut server = EngineServer::new(state).await;
    server.start(listener).unwrap();
    // The registry is visible while intake has not yet pushed its job. The
    // successful cancellation is durable even though Redis returns NotFound.
    let response = reqwest::Client::new()
        .post(format!(
            "{base}/v1/transactions/{}/cancel",
            data.transaction_id
        ))
        .header("x-diagnostic-access-password", "test-admin-password")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    assert!(
        response
            .text()
            .await
            .unwrap()
            .contains("CANCELLED_IMMEDIATELY")
    );
    assert!(
        registry
            .get_transaction_queue(&data.transaction_id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        journal
            .cancelled_unbroadcast_payload(&data.transaction_id, &payload)
            .await
            .unwrap()
    );
    // Simulate a process cut before intake's post-push reconciliation. The
    // real send worker must complete this retained job without reaching RPC.
    queue
        .clone()
        .job(data.clone())
        .with_id(&data.transaction_id)
        .push()
        .await
        .unwrap();
    let worker = queue.work();
    tokio::time::timeout(Duration::from_secs(5), async {
        while queue.count(JobStatus::Failed).await.unwrap() != 1 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    worker.shutdown().await.unwrap();
    assert_eq!(queue.count(JobStatus::Pending).await.unwrap(), 0);
    assert_eq!(queue.count(JobStatus::Delayed).await.unwrap(), 0);
    assert_eq!(queue.count(JobStatus::Active).await.unwrap(), 0);
    let retained = journal
        .admission("erc4337", &data.transaction_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(retained.state, recovery::AdmissionState::Quarantined);
    assert!(retained.replay_key.is_none());
    assert_eq!(RecoveryJournal::status(&path).unwrap().attempts, 0);
}

#[tokio::test]
#[ignore = "requires redis-server; starts its own disposable loopback process"]
async fn public_routes_reject_unauthorized_mutations_and_invalid_execution() {
    const CHILD: &str = "ENGINE_TEST_PUBLIC_API_ACCESS_CHILD";
    const TOKEN: &str = "test-engine-access-token-at-least-32-bytes";
    if std::env::var_os(CHILD).is_none() {
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "public_routes_reject_unauthorized_mutations_and_invalid_execution",
                "--ignored",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .env("ENGINE_ACCESS_TOKEN", TOKEN)
            .env(
                "ENGINE_WEBHOOK_ALLOWED_ORIGINS",
                "https://hooks.example.com",
            )
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    let (_redis, redis_client) = start_redis().await;
    let state = state(redis_client.clone()).await;
    let queue = state.queue_manager.external_bundler_send_queue.clone();
    let registry = state.queue_manager.transaction_registry.clone();
    let kms_headers = || {
        let mut h = reqwest::header::HeaderMap::new();
        h.insert("x-engine-access-token", TOKEN.parse().unwrap());
        h.insert(
            "x-aws-kms-arn",
            "arn:aws:kms:us-east-1:123456789012:key/12345678-1234-1234-1234-123456789012"
                .parse()
                .unwrap(),
        );
        h.insert("x-aws-access-key-id", "test-access-key".parse().unwrap());
        h.insert(
            "x-aws-secret-access-key",
            "test-secret-key".parse().unwrap(),
        );
        h
    };
    queue
        .clone()
        .job(ExternalBundlerSendJobData {
            transaction_id: "protected-job".into(),
            chain_id: 31337,
            transactions: vec![],
            execution_options: serde_json::from_value(
                json!({"signerAddress": "0x1111111111111111111111111111111111111111"}),
            )
            .unwrap(),
            signing_credential: SigningCredential::Environment {
                address: alloy::primitives::Address::repeat_byte(1),
            },
            rpc_credentials: RpcCredentials::Configured,
            webhook_options: vec![],
            pregenerated_nonce: None,
        })
        .with_id("protected-job")
        .push()
        .await
        .unwrap();
    registry
        .set_transaction_queue("protected-job", "external_bundler_send")
        .await
        .unwrap();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let mut server = EngineServer::new(state.clone()).await;
    server.start(listener).unwrap();
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let mut conn = redis_client
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let dedupe = queue.dedupe_set_name();
    let legacy = BorrowedJob::new(
        queue.get_job("protected-job").await.unwrap().unwrap(),
        "test-lease".into(),
    );
    assert!(
        matches!(queue.handler.process(&legacy).await,
            Err(JobError::Nack {
                error: ExternalBundlerSendError::InternalError { ref message },
                delay: Some(delay),
                position: RequeuePosition::Last,
            }) if message.contains("Missing persisted UserOperation nonce")
                  && delay == Duration::from_secs(3600)),
        "missing replay identity must park the job before RPC without implying an on-chain failure"
    );
    for path in [
        "/v1/admin/queue/external_bundler_send/empty-idempotency-set",
        "/v1/transactions/protected-job/cancel",
    ] {
        for password in [None, Some("wrong")] {
            let mut request = http.post(format!("{base_url}{path}"));
            if let Some(password) = password {
                request = request.header("x-diagnostic-access-password", password);
            }
            assert!(request.send().await.unwrap().status().is_client_error());
            assert!(
                conn.sismember::<_, _, bool>(&dedupe, "protected-job")
                    .await
                    .unwrap()
            );
            assert_eq!(queue.count(JobStatus::Pending).await.unwrap(), 1);
            assert_eq!(
                registry
                    .get_transaction_queue("protected-job")
                    .await
                    .unwrap()
                    .as_deref(),
                Some("external_bundler_send")
            );
        }
    }
    // These valid HTTP/credential envelopes must fail validation before RPC/Redis effects.
    for body in [
        json!({"executionOptions": {"type":"EOA", "chainId":31337, "from":"0x1111111111111111111111111111111111111111", "idempotencyKey":"invalid-job"}, "params": []}),
        json!({"executionOptions": {"chainId":31337, "from":"0x1111111111111111111111111111111111111111", "idempotencyKey":"invalid-job"}, "params": [{"to":"0x1111111111111111111111111111111111111111"}]}),
    ] {
        let response = http
            .post(format!("{base_url}/v1/write/transaction"))
            .headers(kms_headers())
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::BAD_REQUEST);
        assert!(response.json::<serde_json::Value>().await.is_ok());
        assert!(
            registry
                .get_transaction_queue("invalid-job")
                .await
                .unwrap()
                .is_none()
        );
    }
    // Verify active routes are published in OpenAPI and retired ABI/signing routes return 404.
    let openapi: serde_json::Value = http
        .get(format!("{base_url}/api.json"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let paths = openapi["paths"].as_object().unwrap();
    for active in [
        "/v1/write/transaction",
        "/v1/solana/transaction",
        "/v1/transactions/{id}/cancel",
    ] {
        assert!(paths.contains_key(active), "missing active route {active}");
    }
    for retired in [
        "/v1/read/contract",
        "/v1/write/contract",
        "/v1/encode/contract",
        "/v1/sign/message",
        "/v1/sign/typed-data",
        "/v1/solana/sign/transaction",
    ] {
        assert!(
            !paths.contains_key(retired),
            "retired route {retired} still listed in /api.json"
        );
        let status = http
            .post(format!("{base_url}{retired}"))
            .json(&json!({}))
            .send()
            .await
            .unwrap()
            .status();
        assert_eq!(status, reqwest::StatusCode::NOT_FOUND, "{retired}");
    }
    let response = http
        .post(format!("{base_url}/v1/transactions/protected-job/cancel"))
        .header("x-diagnostic-access-password", "test-admin-password")
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    assert!(response.text().await.unwrap().contains("CANNOT_CANCEL"));
    assert_eq!(queue.count(JobStatus::Pending).await.unwrap(), 1);
    assert!(
        registry
            .get_transaction_queue("protected-job")
            .await
            .unwrap()
            .is_some()
    );
    // No journal is installed in this authorization fixture. The HTTP path
    // must retain tracking; clean up the generic queue fixture explicitly.
    let reset_url =
        format!("{base_url}/v1/admin/queue/external_bundler_send/empty-idempotency-set");
    let busy = http
        .post(&reset_url)
        .header("x-diagnostic-access-password", "test-admin-password")
        .send()
        .await
        .unwrap();
    assert_eq!(busy.status(), reqwest::StatusCode::BAD_REQUEST);
    assert!(
        conn.sismember::<_, _, bool>(&dedupe, "protected-job")
            .await
            .unwrap()
    );
    queue.cancel_job("protected-job").await.unwrap();
    registry.remove_transaction("protected-job").await.unwrap();
    assert!(
        http.post(&reset_url)
            .header("x-diagnostic-access-password", "test-admin-password")
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );
    assert!(
        !conn
            .sismember::<_, _, bool>(&dedupe, "protected-job")
            .await
            .unwrap()
    );
    // Admission persists replay identity; duplicate HTTP retries reuse the
    // queued nonce even though a fresh nonce was proposed by the second request.
    let body = json!({
        "executionOptions": {"type":"ERC4337", "chainId":31337,
            "signerAddress":"0x1111111111111111111111111111111111111111", "idempotencyKey":"stable-userop"},
        "params": [{"to":"0x1111111111111111111111111111111111111111"}]
    });
    let mut admitted_nonce = None;
    for _ in 0..2 {
        let response = http
            .post(format!("{base_url}/v1/write/transaction"))
            .headers(kms_headers())
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::ACCEPTED);
        let persisted = queue
            .get_job("stable-userop")
            .await
            .unwrap()
            .unwrap()
            .data
            .pregenerated_nonce
            .expect("nonce persisted before workers can broadcast");
        assert_eq!(
            persisted.as_limbs()[0],
            0,
            "fresh ERC-4337 nonce lane starts at sequence zero"
        );
        if let Some(previous) = admitted_nonce {
            assert_eq!(persisted, previous);
        }
        admitted_nonce = Some(persisted);
    }
    assert_eq!(queue.count(JobStatus::Pending).await.unwrap(), 1);

    // A webhook typo must reject the whole request before an ID is reserved or
    // queued, rather than accepting a transaction with undeliverable events.
    let mut invalid_webhook = body.clone();
    invalid_webhook["executionOptions"]["idempotencyKey"] = json!("invalid-webhook");
    invalid_webhook["webhookOptions"] = json!([
        {"url": "https://hooks.example.com/event"},
        {"url": "https://other.example.com/event?token=private"}
    ]);
    let response = http
        .post(format!("{base_url}/v1/write/transaction"))
        .headers(kms_headers())
        .json(&invalid_webhook)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::BAD_REQUEST);
    let error = response.text().await.unwrap();
    assert!(error.contains("ENGINE_WEBHOOK_ALLOWED_ORIGINS"));
    assert!(!error.contains("token=private"));
    assert!(queue.get_job("invalid-webhook").await.unwrap().is_none());
    assert!(
        registry
            .get_transaction_queue("invalid-webhook")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(queue.count(JobStatus::Pending).await.unwrap(), 1);

    // A compact body must not fan out into unbounded signing or RPC work.
    // Reject oversized batches (> 100 items) before durable admission.
    let address = "0x1111111111111111111111111111111111111111";
    let execution =
        json!({"type":"EOA","chainId":31337,"from":address,"idempotencyKey":"oversized-batch"});
    let mut oversized_body = json!({"executionOptions": execution});
    oversized_body["params"] = json!(vec![json!({"to": address}); 101]);
    let response = http
        .post(format!("{base_url}/v1/write/transaction"))
        .headers(kms_headers())
        .json(&oversized_body)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::BAD_REQUEST);
    assert!(response.text().await.unwrap().contains("at most 100 items"));
    assert_eq!(queue.count(JobStatus::Pending).await.unwrap(), 1);
    assert!(
        registry
            .get_transaction_queue("oversized-batch")
            .await
            .unwrap()
            .is_none()
    );

    // Bundled EIP7702 execution mode has been removed and must fail validation.
    let eip_body = json!({
        "executionOptions": {"type":"EIP7702", "chainId":31337,
            "from":"0x1111111111111111111111111111111111111111", "idempotencyKey":"stable-calls"},
        "params": [{"to":"0x1111111111111111111111111111111111111111"}]
    });
    let response = http
        .post(format!("{base_url}/v1/write/transaction"))
        .headers(kms_headers())
        .json(&eip_body)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::BAD_REQUEST);
    assert!(
        registry
            .get_transaction_queue("stable-calls")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        state
            .queue_manager
            .transaction_registry
            .get_transaction_queue("stable-calls")
            .await
            .unwrap()
            .is_none()
    );
    server.shutdown().await.unwrap();
}

#[test]
#[ignore = "requires redis-server; isolated credentials and actual loopback HTTP"]
fn configured_signer_routes_authenticate_and_queue_only_public_identity() {
    use solana_keypair::Keypair;
    use solana_signer::Signer;
    const TEST: &str = "configured_signer_routes_authenticate_and_queue_only_public_identity";
    const CHILD: &str = "ENGINE_CONFIGURED_SIGNER_TEST_CHILD";
    if std::env::var_os(CHILD).is_none() {
        use std::io::Write;
        let path = std::env::temp_dir().join(format!(
            "engine-http-solana-{}-{}.json",
            std::process::id(),
            rand::random::<u64>()
        ));
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        options
            .open(&path)
            .unwrap()
            .write_all(&serde_json::to_vec(&Keypair::new().to_bytes().to_vec()).unwrap())
            .unwrap();
        let evm_key = alloy::signers::local::PrivateKeySigner::random();
        let output = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", TEST, "--ignored", "--nocapture"])
            .env(CHILD, "1")
            .env(
                "ENGINE_WEBHOOK_ALLOWED_ORIGINS",
                "https://hooks.example.com",
            )
            .env("ENGINE_SOLANA_KEYPAIR_FILE", &path)
            .env("ENGINE_PRIVATE_KEY", format!("{:#x}", evm_key.to_bytes()))
            .env(
                "ENGINE_ACCESS_TOKEN",
                "isolated-test-access-token-with-32-bytes",
            )
            .env(
                "ENGINE_SIGNING_TOKEN",
                "isolated-test-operator-token-with-32-bytes",
            )
            .output()
            .unwrap();
        std::fs::remove_file(path).unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        use base64::{Engine, engine::general_purpose::STANDARD};
        use engine_solana_core::transaction::encode_transaction_wire;
        use solana_hash::Hash;
        use solana_message::{Message, VersionedMessage};
        use solana_signature::Signature;
        use solana_transaction::versioned::VersionedTransaction;
        let (_redis, client) = start_redis().await;
        let config = thirdweb_engine::EvmRpcConfig { endpoints: [("31337".into(), engine_core::chain::RpcEndpointConfig { url: "http://127.0.0.1:1".into(), ..Default::default() })].into(), ..Default::default() };
        let state = state_with_rpc(client.clone(), config).await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let mut server = EngineServer::new(state.clone()).await;
        server.start(listener).unwrap();
        let http = reqwest::Client::builder().timeout(Duration::from_secs(5)).build().unwrap();
        let solana_credentials = SigningCredential::solana_environment().unwrap();
        let payer = solana_credentials.solana_keypair().unwrap().pubkey();
        let unsigned = VersionedTransaction { signatures: vec![Signature::default()], message: VersionedMessage::Legacy(Message::new_with_blockhash(&[], Some(&payer), &Hash::new_unique())) };
        let body = json!({"transaction": STANDARD.encode(encode_transaction_wire(&unsigned).unwrap()), "executionOptions": {"signerAddress": payer.to_string(), "chainId":"solana:local"}});
        for token in [None, Some("wrong-token")] {
            let mut request = http.post(format!("{url}/v1/solana/transaction")).json(&body);
            if let Some(token) = token { request = request.header("x-engine-signing-token", token); }
            assert!(request.send().await.unwrap().status().is_client_error());
        }
        // Retired stateless signing route must return 404.
        let retired = http.post(format!("{url}/v1/solana/sign/transaction"))
            .header("x-engine-signing-token", "isolated-test-operator-token-with-32-bytes")
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(retired.status(), reqwest::StatusCode::NOT_FOUND);
        let mut queued = body.clone(); queued["idempotencyKey"] = json!("solana-authenticated");
        let mut invalid_webhook = queued.clone();
        invalid_webhook["idempotencyKey"] = json!("solana-invalid-webhook");
        invalid_webhook["webhookOptions"] = json!([{"url":"https://other.example.com/event"}]);
        let response = http.post(format!("{url}/v1/solana/transaction"))
            .header("x-engine-signing-token", "isolated-test-operator-token-with-32-bytes")
            .json(&invalid_webhook).send().await.unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::BAD_REQUEST);
        assert!(response.text().await.unwrap().contains("ENGINE_WEBHOOK_ALLOWED_ORIGINS"));
        assert_eq!(state.queue_manager.solana_executor_queue.count(JobStatus::Pending).await.unwrap(), 0);
        assert!(state.queue_manager.solana_executor_queue.get_job("solana-invalid-webhook").await.unwrap().is_none());
        let response = http.post(format!("{url}/v1/solana/transaction"))
            .header("x-engine-signing-token", "isolated-test-operator-token-with-32-bytes").json(&queued).send().await.unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::ACCEPTED);
        let retries = futures::future::join_all((0..16).map(|_| {
            http.post(format!("{url}/v1/solana/transaction"))
                .header("x-engine-signing-token", "isolated-test-operator-token-with-32-bytes")
                .json(&queued).send()
        })).await;
        assert!(retries.into_iter().all(|response| response.unwrap().status() == reqwest::StatusCode::ACCEPTED));
        assert_eq!(state.queue_manager.solana_executor_queue.count(JobStatus::Pending).await.unwrap(), 1);
        let mut changed_intent = queued.clone();
        let different_message = VersionedTransaction { signatures: vec![Signature::default()], message: VersionedMessage::Legacy(Message::new_with_blockhash(&[], Some(&payer), &Hash::new_unique())) };
        changed_intent["transaction"] = json!(STANDARD.encode(encode_transaction_wire(&different_message).unwrap()));
        let response = http.post(format!("{url}/v1/solana/transaction"))
            .header("x-engine-signing-token", "isolated-test-operator-token-with-32-bytes")
            .json(&changed_intent).send().await.unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::BAD_REQUEST);
        assert!(response.text().await.unwrap().contains("different request"));
        let mut provisional = queued.clone();
        provisional["idempotencyKey"] = json!("solana-weak-commitment");
        provisional["executionOptions"]["commitment"] = json!("confirmed");
        let response = http.post(format!("{url}/v1/solana/transaction"))
            .header("x-engine-signing-token", "isolated-test-operator-token-with-32-bytes")
            .json(&provisional).send().await.unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::BAD_REQUEST);
        assert!(response.text().await.unwrap().contains("finalized"));
        assert!(state.queue_manager.solana_executor_queue.get_job("solana-weak-commitment").await.unwrap().is_none());
        let persisted = state.queue_manager.solana_executor_queue.get_job("solana-authenticated").await.unwrap().unwrap();
        assert!(matches!(persisted.data.signing_credential, SigningCredential::SolanaEnvironment { public_key } if public_key == payer));
        let persisted = serde_json::to_string(&persisted.data).unwrap();
        assert!(!persisted.contains("isolated-test-operator-token-with-32-bytes"));
        assert!(!persisted.contains(&std::env::var("ENGINE_SOLANA_KEYPAIR_FILE").unwrap()));
        for field in ["signerAddress", "computeUnitLimit"] {
            let mut invalid = body.clone();
            invalid["idempotencyKey"] = json!("invalid-solana");
            invalid["executionOptions"][field] = if field == "signerAddress" { json!(Keypair::new().pubkey().to_string()) } else { json!(1000) };
            let response = http.post(format!("{url}/v1/solana/transaction")).header("x-engine-signing-token", "isolated-test-operator-token-with-32-bytes").json(&invalid).send().await.unwrap();
            assert_eq!(response.status(), reqwest::StatusCode::BAD_REQUEST);
        }
        assert!(state.queue_manager.solana_executor_queue.get_job("invalid-solana").await.unwrap().is_none());
        let mut retry_request = queued.clone();
        retry_request["idempotencyKey"] = json!("unsupported-solana-retry");
        retry_request["executionOptions"]["maxBlockhashRetries"] = json!(1);
        let response = http.post(format!("{url}/v1/solana/transaction"))
            .header("x-engine-signing-token", "isolated-test-operator-token-with-32-bytes")
            .json(&retry_request).send().await.unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::BAD_REQUEST);
        assert!(response.text().await.unwrap().contains("maxBlockhashRetries must be 0"));
        assert!(state.queue_manager.solana_executor_queue.get_job("unsupported-solana-retry").await.unwrap().is_none());
        let evm_credentials = SigningCredential::environment().unwrap();
        let evm_address = evm_credentials.local_signer().unwrap().address();
        let evm_body = json!({"executionOptions":{"type":"EOA", "chainId":31337, "from":evm_address, "idempotencyKey":"configured-eoa"}, "params":[{"to":evm_address,"value":"0"}]});
        for token in [None, Some("wrong-token")] {
            let mut request = http.post(format!("{url}/v1/write/transaction")).json(&evm_body);
            if let Some(token) = token { request = request.header("x-engine-signing-token", token); }
            assert!(request.send().await.unwrap().status().is_client_error());
        }
        // Retired Thirdweb RPC / IAW headers must be rejected before admission.
        let response = http.post(format!("{url}/v1/write/transaction"))
            .header("x-thirdweb-client-id", "fake").header("x-thirdweb-service-key", "fake").header("x-wallet-access-token", "fake").header("x-engine-access-token", "isolated-test-access-token-with-32-bytes")
            .json(&evm_body).send().await.unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::BAD_REQUEST);
        let response = http.post(format!("{url}/v1/write/transaction"))
            .header("x-engine-signing-token", "isolated-test-operator-token-with-32-bytes").json(&evm_body).send().await.unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::ACCEPTED);
        let store = engine_executors::eoa::EoaExecutorStore::new(client.get_connection_manager().await.unwrap(), Some("api_safety".into()), evm_address, 31337, 3600);
        let stored = store.get_transaction_data("configured-eoa").await.unwrap().unwrap();
        let stored_json = serde_json::to_string(&stored).unwrap();
        assert!(stored_json.contains("Configured"));
        assert!(!stored_json.contains("isolated-test-operator-token-with-32-bytes"));
        assert!(!stored_json.contains(&std::env::var("ENGINE_PRIVATE_KEY").unwrap()));
        let mut wrong_chain = evm_body.clone(); wrong_chain["executionOptions"]["chainId"] = json!(1);
        let response = http.post(format!("{url}/v1/write/transaction"))
            .header("x-engine-signing-token", "isolated-test-operator-token-with-32-bytes").json(&wrong_chain).send().await.unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::BAD_REQUEST);
        server.shutdown().await.unwrap();
    });
}

#[tokio::test]
#[ignore = "requires redis-server; isolated operator credentials and journal"]
async fn legacy_signers_require_operator_access_before_admission_and_preserve_backend() {
    const CHILD: &str = "ENGINE_TEST_LEGACY_ACCESS_CHILD";
    const TOKEN: &str = "test-legacy-access-token-at-least-32-bytes";
    const LOCAL: &str = "test-local-signing-token-at-least-32-bytes";
    let Ok(mode) = std::env::var(CHILD) else {
        for mode in ["unset", "short", "configured"] {
            let mut command = Command::new(std::env::current_exe().unwrap());
            command
                .args([
                    "--exact",
                    "legacy_signers_require_operator_access_before_admission_and_preserve_backend",
                    "--ignored",
                    "--nocapture",
                ])
                .env(CHILD, mode)
                .env("ENGINE_SIGNING_TOKEN", LOCAL)
                .env_remove("ENGINE_ACCESS_TOKEN");
            if mode != "unset" {
                command.env(
                    "ENGINE_ACCESS_TOKEN",
                    if mode == "short" { "short" } else { TOKEN },
                );
            }
            let output = command.output().unwrap();
            assert!(
                output.status.success(),
                "{mode}: {} {}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
        return;
    };
    let (_redis, client) = start_redis().await;
    let url = format!("redis://{}/", client.get_connection_info().addr);
    let directory =
        std::env::temp_dir().join(format!("engine-legacy-auth-{}", rand::random::<u128>()));
    let path = directory.join("ledger.sqlite");
    use engine_core::recovery::{self, RecoveryJournal};
    RecoveryJournal::initialize(&path, &url, Some("api_safety".into()))
        .await
        .unwrap();
    let journal = RecoveryJournal::open(&path, &url, Some("api_safety".into()))
        .await
        .unwrap();
    recovery::install(journal.clone()).unwrap();
    let state = state(client).await;
    let queue = state.queue_manager.external_bundler_send_queue.clone();
    let registry = state.queue_manager.transaction_registry.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let mut server = EngineServer::new(state).await;
    server.start(listener).unwrap();
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let body = json!({"executionOptions":{"type":"ERC4337","chainId":31337,"signerAddress":"0x1111111111111111111111111111111111111111","idempotencyKey":"denied"},"params":[{"to":"0x1111111111111111111111111111111111111111"}]});
    let headers = |backend: &str| {
        let mut h = reqwest::header::HeaderMap::new();
        if backend == "iaw" || backend == "mixed" {
            h.insert(
                "x-wallet-access-token",
                "arbitrary-unverified-wallet-token".parse().unwrap(),
            );
        }
        if backend == "kms" || backend == "mixed" {
            h.insert(
                "x-aws-kms-arn",
                "arn:aws:kms:us-east-1:123456789012:key/12345678-1234-1234-1234-123456789012"
                    .parse()
                    .unwrap(),
            );
            h.insert(
                "x-aws-access-key-id",
                "arbitrary-access-key".parse().unwrap(),
            );
            h.insert(
                "x-aws-secret-access-key",
                "arbitrary-secret-key".parse().unwrap(),
            );
        }
        h
    };
    for backend in ["iaw", "kms"] {
        for token in [None, Some("wrong")] {
            let mut request = http
                .post(format!("{base}/v1/write/transaction"))
                .headers(headers(backend))
                .json(&body);
            if let Some(token) = token {
                request = request.header("x-engine-access-token", token);
            }
            assert!(request.send().await.unwrap().status().is_client_error());
        }
        let response = http
            .post(format!("{base}/v1/write/transaction"))
            .headers(headers(backend))
            .header("x-engine-access-token", TOKEN)
            .header("x-engine-signing-token", LOCAL)
            .json(&body)
            .send()
            .await
            .unwrap();
        assert!(response.status().is_client_error());
        assert!(
            response
                .text()
                .await
                .unwrap()
                .contains("Ambiguous signing credentials")
        );
    }
    assert!(
        http.post(format!("{base}/v1/write/transaction"))
            .headers(headers("mixed"))
            .header("x-engine-access-token", TOKEN)
            .json(&body)
            .send()
            .await
            .unwrap()
            .status()
            .is_client_error()
    );
    // Retired IAW and Thirdweb RPC headers must be rejected even with a valid operator token.
    let retired_iaw = http
        .post(format!("{base}/v1/write/transaction"))
        .headers(headers("iaw"))
        .header("x-engine-access-token", TOKEN)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(retired_iaw.status(), reqwest::StatusCode::BAD_REQUEST);
    let retired_thirdweb_rpc = http
        .post(format!("{base}/v1/write/transaction"))
        .headers(headers("kms"))
        .header("x-thirdweb-client-id", "test")
        .header("x-engine-access-token", TOKEN)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(
        retired_thirdweb_rpc.status(),
        reqwest::StatusCode::BAD_REQUEST
    );
    assert_eq!(queue.count(JobStatus::Pending).await.unwrap(), 0);
    assert_eq!(RecoveryJournal::status(&path).unwrap().admissions, 0);
    assert!(
        registry
            .get_transaction_queue("denied")
            .await
            .unwrap()
            .is_none()
    );
    for id in ["kms-attempt", "kms"] {
        let mut body = body.clone();
        body["executionOptions"]["idempotencyKey"] = json!(id);
        let response = http
            .post(format!("{base}/v1/write/transaction"))
            .headers(headers("kms"))
            .header(
                "x-engine-access-token",
                if mode == "short" { "short" } else { TOKEN },
            )
            .json(&body)
            .send()
            .await
            .unwrap();
        if mode != "configured" {
            assert!(response.status().is_client_error());
            continue;
        }
        assert_eq!(response.status(), reqwest::StatusCode::ACCEPTED);
        let job = queue.get_job(id).await.unwrap().unwrap();
        assert!(
            matches!(job.data.signing_credential, SigningCredential::AwsKms(_)),
            "operator access must not select the local signer"
        );
    }
    if mode == "configured" {
        assert_eq!(RecoveryJournal::status(&path).unwrap().admissions, 2);
        let job = queue.get_job("kms-attempt").await.unwrap().unwrap();
        let replay = format!(
            "erc4337:31337:{:#x}:{:#x}:{}",
            job.data
                .execution_options
                .entrypoint_details
                .entrypoint_address,
            job.data.execution_options.signer_address,
            job.data.pregenerated_nonce.unwrap()
        );
        journal
            .before_broadcast(
                "erc4337",
                "kms-attempt",
                &replay,
                json!({"uncertainDispatch":true}),
            )
            .await
            .unwrap();
        let response = http
            .post(format!("{base}/v1/transactions/kms-attempt/cancel"))
            .header("x-diagnostic-access-password", "test-admin-password")
            .send()
            .await
            .unwrap();
        assert!(response.status().is_success());
        assert!(response.text().await.unwrap().contains("CANNOT_CANCEL"));
        assert!(queue.get_job("kms-attempt").await.unwrap().is_some());
        assert_eq!(queue.count(JobStatus::Pending).await.unwrap(), 2);
        assert_eq!(
            registry
                .get_transaction_queue("kms-attempt")
                .await
                .unwrap()
                .as_deref(),
            Some("external_bundler_send")
        );
        // Cancellation must revoke the authoritative unsigned intent before
        // dropping queue tracking. A stale worker with the original job cannot
        // reserve a broadcast after this HTTP response, including on ID retry.
        let unsigned = queue.get_job("kms").await.unwrap().unwrap();
        let response = http
            .post(format!("{base}/v1/transactions/kms/cancel"))
            .header("x-diagnostic-access-password", "test-admin-password")
            .send()
            .await
            .unwrap();
        assert!(response.status().is_success());
        assert!(
            response
                .text()
                .await
                .unwrap()
                .contains("CANCELLED_IMMEDIATELY")
        );
        assert_eq!(
            journal.admission_state("erc4337", "kms").await.unwrap(),
            Some(recovery::AdmissionState::Quarantined)
        );
        assert!(
            registry
                .get_transaction_queue("kms")
                .await
                .unwrap()
                .is_none()
        );
        let stale_replay = format!(
            "erc4337:31337:{:#x}:{:#x}:{}",
            unsigned
                .data
                .execution_options
                .entrypoint_details
                .entrypoint_address,
            unsigned.data.execution_options.signer_address,
            unsigned.data.pregenerated_nonce.unwrap()
        );
        assert!(
            journal
                .before_broadcast(
                    "erc4337",
                    "kms",
                    &stale_replay,
                    json!({"wire":"stale-worker"})
                )
                .await
                .is_err()
        );
        let mut cancelled = body.clone();
        cancelled["executionOptions"]["idempotencyKey"] = json!("kms");
        let response = http
            .post(format!("{base}/v1/write/transaction"))
            .headers(headers("kms"))
            .header("x-engine-access-token", TOKEN)
            .json(&cancelled)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(queue.count(JobStatus::Pending).await.unwrap(), 1);
        assert_eq!(RecoveryJournal::status(&path).unwrap().attempts, 1);
    } else {
        assert_eq!(RecoveryJournal::status(&path).unwrap().admissions, 0);
    }
    server.shutdown().await.unwrap();
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
#[ignore = "requires redis-server"]
async fn eoa_single_transaction_rejects_invalid_chain_config_before_admission() {
    let (_redis, client) = start_redis().await;
    let state = state_with_rpc(client.clone(), thirdweb_engine::EvmRpcConfig::default()).await;

    let request: engine_core::execution_options::SendTransactionRequest =
        serde_json::from_value(json!({
            "executionOptions": {
                "type": "EOA",
                "chainId": "137",
                "from": "0x1111111111111111111111111111111111111111",
                "idempotencyKey": "eoa-bad-chain"
            },
            "params": [{
                "to": "0x2222222222222222222222222222222222222222",
                "value": "0x0",
                "data": "0x"
            }]
        }))
        .unwrap();

    let err = state
        .execution_router
        .execute(
            request,
            RpcCredentials::Configured,
            SigningCredential::Environment {
                address: alloy::primitives::Address::repeat_byte(0x11),
            },
        )
        .await
        .expect_err("single-tx EOA must reject unconfigured chain before admission");

    match err {
        engine_core::error::EngineError::ValidationError { message } => {
            assert!(
                message.contains("137"),
                "unexpected error message: {message}"
            );
        }
        other => panic!("expected ValidationError, got {other:?}"),
    }

    assert!(
        state
            .queue_manager
            .transaction_registry
            .get_transaction_queue("eoa-bad-chain")
            .await
            .unwrap()
            .is_none(),
        "rejected EOA request must not be registered"
    );
    assert_eq!(
        state
            .queue_manager
            .eoa_executor_queue
            .count(JobStatus::Pending)
            .await
            .unwrap(),
        0,
        "rejected EOA request must not be queued"
    );
    let mut conn = client.get_connection_manager().await.unwrap();
    let eoa_keys: Vec<String> = conn.keys("api_safety:*").await.unwrap();
    assert!(
        eoa_keys.is_empty(),
        "rejected EOA request must not persist EOA store state: {eoa_keys:?}"
    );
}

#[tokio::test]
#[ignore = "starts its own disposable loopback redis-server"]
async fn active_queue_manager_starts_five_workers_and_reports_stats() {
    let (_redis, client) = start_redis().await;
    let manager = state(client.clone()).await.queue_manager;
    let workers = manager.start_workers(&queue_config());
    assert_eq!(workers.worker_count(), 5);
    let stats = manager.get_stats().await.unwrap();
    assert_eq!(stats.solana_executor.pending, 0);
    assert_eq!(stats.eoa_executor.pending, 0);
    assert_eq!(stats.external_bundler_send.pending, 0);
    assert_eq!(stats.userop_confirm.pending, 0);
    assert_eq!(stats.webhook.pending, 0);
    workers.shutdown().await.unwrap();
}
