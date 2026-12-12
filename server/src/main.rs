use std::{sync::Arc, time::Duration};

use engine_core::{
    credentials::KmsClientCache,
    signer::{EoaSigner, SolanaSigner},
    userop::UserOpSigner,
};
use engine_executors::{
    eoa::authorization_cache::EoaAuthorizationCache,
    metrics::{ExecutorMetrics, initialize_metrics},
    solana_executor::rpc_cache::{SolanaRpcCache, SolanaRpcUrls},
};
use thirdweb_core::{abi::ThirdwebAbiServiceBuilder, auth::ThirdwebAuth, iaw::IAWClient};
use thirdweb_engine::{
    chains::ThirdwebChainService,
    config,
    execution_router::ExecutionRouter,
    http::server::{EngineServer, EngineServerState},
    queue::manager::QueueManager,
};
use tracing_subscriber::{filter::EnvFilter, layer::SubscriberExt, util::SubscriberInitExt};

mod queue_rebuild;
mod shutdown;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let config = config::get_config();
    let subscriber = tracing_subscriber::registry()
        .with(EnvFilter::try_from_default_env().unwrap_or_else(|_| {
            // Default to info level if RUST_LOG environment variable is not set
            // Note: engine_executors::webhook=warn overrides the general engine_executors=debug
            "thirdweb_engine=debug,tower_http=debug,axum=debug,twmq=info,engine_executors=debug,engine_executors::webhook=warn,thirdweb_core=debug"
                .into()
        }));

    match config.server.log_format {
        config::LogFormat::Json => subscriber
            .with(tracing_subscriber::fmt::layer().json())
            .init(),
        config::LogFormat::Pretty => subscriber.with(tracing_subscriber::fmt::layer()).init(),
    }

    let arguments: Vec<_> = std::env::args().skip(1).collect();
    anyhow::ensure!(
        arguments.len() <= 1,
        "Expected at most one recovery command"
    );
    if arguments
        .first()
        .is_some_and(|arg| arg == "--initialize-recovery")
    {
        engine_core::recovery::RecoveryJournal::initialize(
            &config.recovery.journal_path,
            &config.redis.url,
            config.queue.execution_namespace.clone(),
        )
        .await?;
        println!("Recovery journal initialized for an empty Redis namespace.");
        return Ok(());
    }
    if arguments
        .first()
        .is_some_and(|arg| arg == "--reattach-recovery")
    {
        engine_core::recovery::RecoveryJournal::reattach(
            &config.recovery.journal_path,
            &config.redis.url,
            config.queue.execution_namespace.clone(),
        )
        .await?;
        println!("Intact Redis checkpoint reattached; replay bindings retained.");
        return Ok(());
    }
    if arguments
        .first()
        .is_some_and(|arg| arg == "--recover-redis")
    {
        engine_core::recovery::RecoveryJournal::recover(
            &config.recovery.journal_path,
            &config.redis.url,
            config.queue.execution_namespace.clone(),
        )
        .await?;
        println!("Fresh Redis namespace activated; uncertain broadcasts remain quarantined.");
        return Ok(());
    }
    let rebuild_queues = arguments.as_slice() == ["--rebuild-queues"];
    anyhow::ensure!(
        arguments.is_empty() || rebuild_queues,
        "Unknown command; expected --initialize-recovery, --reattach-recovery, --recover-redis or --rebuild-queues"
    );
    // Install the exported collectors before journal, queue, or executor work
    // can start. Timers retain the collector active when they are created.
    let metrics_registry = Arc::new(prometheus::Registry::new());
    engine_core::recovery::metrics::register(&metrics_registry)
        .expect("Failed to register journal metrics");
    twmq::metrics::initialize_metrics(
        twmq::metrics::QueueMetrics::new(&metrics_registry)
            .expect("Failed to create queue timing metrics"),
    );
    let executor_metrics =
        ExecutorMetrics::new(&metrics_registry).expect("Failed to create executor metrics");

    // Initialize the executor metrics globally
    initialize_metrics(executor_metrics);

    tracing::info!("Executor metrics initialized");

    let recovery = engine_core::recovery::RecoveryJournal::open(
        &config.recovery.journal_path,
        &config.redis.url,
        config.queue.execution_namespace.clone(),
    )
    .await?;
    engine_core::recovery::install(recovery.clone())?;
    if std::env::var_os("ENGINE_PRIVATE_KEY").is_some() {
        anyhow::ensure!(
            std::env::var("ENGINE_SIGNING_TOKEN").is_ok_and(|token| token.len() >= 32),
            "ENGINE_SIGNING_TOKEN must contain at least 32 bytes when ENGINE_PRIVATE_KEY is configured"
        );
        engine_core::credentials::SigningCredential::environment()?;
    }

    let chains = Arc::new(ThirdwebChainService::new(
        &config.thirdweb,
        &config.evm_rpc,
    )?);

    let iaw_client = IAWClient::new(&config.thirdweb.urls.iaw_service)?;
    tracing::info!("IAW client initialized");

    let kms_client_cache: KmsClientCache = moka::future::Cache::builder()
        .max_capacity(100) // Limit number of KMS clients cached
        .time_to_live(Duration::from_secs(60 * 60)) // 1 hour TTL
        .time_to_idle(Duration::from_secs(60 * 30)) // 30 minutes idle timeout
        .build();

    tracing::info!("KMS client cache initialized");

    let signer = Arc::new(UserOpSigner {
        iaw_client: iaw_client.clone(),
    });
    let eoa_signer = Arc::new(EoaSigner::new(iaw_client.clone()));
    let solana_signer = Arc::new(SolanaSigner::new(iaw_client));
    let redis_client = twmq::redis::Client::open(config.redis.url.as_str())?;

    let authorization_cache = EoaAuthorizationCache::new(
        moka::future::Cache::builder()
            .max_capacity(1024 * 1024 * 1024)
            .time_to_live(Duration::from_secs(60 * 5))
            .time_to_idle(Duration::from_secs(60))
            .build(),
    );

    // Create Solana RPC cache with configured URLs
    let solana_rpc_urls = SolanaRpcUrls {
        devnet: config.solana.devnet.http_url.clone(),
        mainnet: config.solana.mainnet.http_url.clone(),
        local: config.solana.local.http_url.clone(),
    };
    let solana_rpc_cache = Arc::new(SolanaRpcCache::new_with_status_batching(
        solana_rpc_urls,
        config.solana.status_batching_enabled,
    ));
    tracing::info!("Solana RPC cache initialized");

    let queue_manager = QueueManager::new(
        redis_client.clone(),
        &config.queue,
        &config.solana,
        chains.clone(),
        signer.clone(),
        eoa_signer.clone(),
        authorization_cache.clone(),
        kms_client_cache.clone(),
    )
    .await?;

    tracing::info!(
        "Queue manager initialized with queue config: {:?}",
        config.queue
    );

    if rebuild_queues {
        let report = queue_rebuild::rebuild(
            &recovery,
            &queue_manager,
            config.queue.execution_namespace.clone(),
            config.queue.completed_transaction_ttl_seconds,
        )
        .await;
        recovery.close_and_drain().await;
        println!("{}", serde_json::to_string_pretty(&report?)?);
        return Ok(());
    }

    let shutdown_signal = shutdown::ShutdownSignal::listen()?;

    let abi_service = ThirdwebAbiServiceBuilder::new(
        &config.thirdweb.urls.abi_service,
        ThirdwebAuth::SecretKey(config.thirdweb.secret.clone()),
    )?
    .build()?;

    let execution_router = ExecutionRouter {
        namespace: config.queue.execution_namespace.clone(),
        redis: redis_client.get_connection_manager().await?,
        authorization_cache,
        webhook_queue: queue_manager.webhook_queue.clone(),
        external_bundler_send_queue: queue_manager.external_bundler_send_queue.clone(),
        userop_confirm_queue: queue_manager.userop_confirm_queue.clone(),
        eoa_executor_queue: queue_manager.eoa_executor_queue.clone(),
        eip7702_send_queue: queue_manager.eip7702_send_queue.clone(),
        eip7702_confirm_queue: queue_manager.eip7702_confirm_queue.clone(),
        solana_executor_queue: queue_manager.solana_executor_queue.clone(),
        transaction_registry: queue_manager.transaction_registry.clone(),
        chains: chains.clone(),
    };

    let address = format!("{}:{}", config.server.host, config.server.port);
    let listener = tokio::net::TcpListener::bind(&address).await?;

    let queue_manager = Arc::new(queue_manager);
    let mut server = EngineServer::new(EngineServerState {
        userop_signer: signer.clone(),
        eoa_signer: eoa_signer.clone(),
        solana_signer: solana_signer.clone(),
        solana_rpc_cache: solana_rpc_cache.clone(),
        abi_service: Arc::new(abi_service),
        chains,
        execution_router: Arc::new(execution_router),
        queue_manager: queue_manager.clone(),
        diagnostic_access_password: config.server.diagnostic_access_password,
        metrics_registry,
        kms_client_cache: kms_client_cache.clone(),
    })
    .await;

    // Start queue workers only after all fallible initialization and listener binding succeed.
    tracing::info!("Starting queue workers...");
    let all_workers = queue_manager.start_workers(&config.queue);

    let monitored_recovery = recovery.clone();
    let recovery_monitor = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            interval.tick().await;
            match monitored_recovery.ensure_healthy().await {
                Ok(()) => {}
                Err(engine_core::recovery::RecoveryError::PublicationPending) => {
                    tracing::warn!(
                        "Recovery checkpoint publication is pending; execution remains blocked until retry succeeds"
                    );
                }
                Err(engine_core::recovery::RecoveryError::Busy) => {
                    tracing::warn!("Recovery journal is busy; health monitoring will retry");
                }
                Err(error) => {
                    tracing::error!(error = %error, "Recovery journal halted transaction admission and broadcast");
                    break;
                }
            }
        }
    });

    server.start(listener)?;

    tracing::info!("Servers started, waiting for shutdown signal");
    shutdown_signal.wait().await?;
    tracing::info!("Shutdown signal received");

    // Orchestrate shutdown with minimal wrapping since internal methods handle their own instrumentation
    tracing::info!("Starting coordinated shutdown");
    recovery_monitor.abort();

    if let Err(e) = server.shutdown().await {
        tracing::error!("Error during coordinated shutdown: {}", e);
    } else {
        tracing::info!("All servers shut down successfully");
    }

    if let Err(e) = all_workers.shutdown().await {
        tracing::error!("Error during coordinated shutdown: {}", e);
    } else {
        tracing::info!("All workers shut down successfully");
    }

    recovery.close_and_drain().await;
    tracing::info!("All owned recovery mutations drained");

    Ok(())
}
