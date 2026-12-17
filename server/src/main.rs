use std::{sync::Arc, time::Duration};

use engine_core::{credentials::KmsClientCache, signer::EoaSigner, userop::UserOpSigner};
use engine_executors::{
    eoa::authorization_cache::EoaAuthorizationCache,
    metrics::{ExecutorMetrics, initialize_metrics},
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

const HELP: &str = "Run one Engine owner from server/ or /app.

  thirdweb-engine                         Start workers and the HTTP API
  thirdweb-engine --initialize-recovery   Initialize a new journal and empty namespace once
  thirdweb-engine --reattach-recovery     Verify and reattach an intact restarted Redis
  thirdweb-engine --recover-redis         Move to a fresh namespace after verified Redis loss
  thirdweb-engine --rebuild-queues        Restore eligible scheduling from the current journal

Run recovery commands with Engine stopped. Recovery to a fresh namespace
quarantines uncertain sends. Read docs/operations.md before changing state.
Use engine-pool --help for signers and engine-recovery --help for offline inspection.";

enum Mode {
    Serve,
    Initialize,
    Reattach,
    Recover,
    Rebuild,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut args = std::env::args_os().skip(1);
    anyhow::ensure!(
        args.len() <= 1,
        "Expected at most one command. Run thirdweb-engine --help"
    );
    let mode = match args.next() {
        None => Mode::Serve,
        Some(flag) if flag == "--help" || flag == "-h" => {
            println!("{HELP}");
            return Ok(());
        }
        Some(flag) if flag == "--initialize-recovery" => Mode::Initialize,
        Some(flag) if flag == "--reattach-recovery" => Mode::Reattach,
        Some(flag) if flag == "--recover-redis" => Mode::Recover,
        Some(flag) if flag == "--rebuild-queues" => Mode::Rebuild,
        _ => anyhow::bail!("Unknown command. Run thirdweb-engine --help"),
    };

    let config = config::try_get_config()?;
    if matches!(mode, Mode::Serve) {
        config.queue.validate_workers()?;
    }
    let subscriber = tracing_subscriber::registry().with(
        EnvFilter::try_from_default_env().unwrap_or_else(|_| {
            // Keep startup and shutdown visible. Per-request diagnostics are opt-in.
            "warn,thirdweb_engine=info,thirdweb_engine::http=warn".into()
        }),
    );

    match config.server.log_format {
        config::LogFormat::Json => subscriber
            .with(tracing_subscriber::fmt::layer().json())
            .init(),
        config::LogFormat::Pretty => subscriber.with(tracing_subscriber::fmt::layer()).init(),
    }

    let rebuild_queues = match mode {
        Mode::Serve => false,
        Mode::Rebuild => true,
        Mode::Initialize => {
            engine_core::recovery::RecoveryJournal::initialize(
                &config.recovery.journal_path,
                &config.redis.url,
                config.queue.execution_namespace.clone(),
            )
            .await?;
            println!("Recovery journal initialized for an empty Redis namespace.");
            return Ok(());
        }
        Mode::Reattach => {
            engine_core::recovery::RecoveryJournal::reattach(
                &config.recovery.journal_path,
                &config.redis.url,
                config.queue.execution_namespace.clone(),
            )
            .await?;
            println!("Intact Redis checkpoint reattached with replay bindings retained.");
            return Ok(());
        }
        Mode::Recover => {
            engine_core::recovery::RecoveryJournal::recover(
                &config.recovery.journal_path,
                &config.redis.url,
                config.queue.execution_namespace.clone(),
            )
            .await?;
            println!("Fresh Redis namespace activated. Uncertain broadcasts remain quarantined.");
            return Ok(());
        }
    };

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
    let pools = match std::env::var_os("ENGINE_SIGNER_POOLS_FILE") {
        Some(path) => {
            anyhow::ensure!(
                std::env::var("ENGINE_SIGNING_TOKEN").is_ok_and(|token| token.len() >= 32),
                "ENGINE_SIGNING_TOKEN must contain at least 32 bytes when pools are configured"
            );
            engine_core::pools::SignerPools::read(std::path::Path::new(&path))?
        }
        None => engine_core::pools::SignerPools::default(),
    };
    let chains = Arc::new(ThirdwebChainService::new(
        &config.thirdweb,
        &config.evm_rpc,
    )?);

    recovery
        .check_execution_config(&pools, chains.configured_policies())
        .await?;
    engine_core::pools::install(pools)?;
    engine_core::recovery::install(recovery.clone())?;
    if std::env::var_os("ENGINE_PRIVATE_KEY").is_some() {
        anyhow::ensure!(
            std::env::var("ENGINE_SIGNING_TOKEN").is_ok_and(|token| token.len() >= 32),
            "ENGINE_SIGNING_TOKEN must contain at least 32 bytes when ENGINE_PRIVATE_KEY is configured"
        );
        engine_core::credentials::SigningCredential::environment()?;
    }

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
    let eoa_signer = Arc::new(EoaSigner::new(iaw_client));
    let redis_client = twmq::redis::Client::open(config.redis.url.as_str())?;

    let authorization_cache = EoaAuthorizationCache::new(
        moka::future::Cache::builder()
            .max_capacity(1024 * 1024 * 1024)
            .time_to_live(Duration::from_secs(60 * 5))
            .time_to_idle(Duration::from_secs(60))
            .build(),
    );

    let mut queue_manager = QueueManager::new(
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

    let address = format!("{}:{}", config.server.host, config.server.port);
    let listener = tokio::net::TcpListener::bind(&address).await?;
    queue_manager.bind_execution_leases(recovery.worker_session().await?)?;

    let execution_router = ExecutionRouter {
        namespace: config.queue.execution_namespace.clone(),
        redis: redis_client.get_connection_manager().await?,
        authorization_cache,
        webhook_queue: queue_manager.webhook_queue.clone(),
        external_bundler_send_queue: queue_manager.external_bundler_send_queue.clone(),
        eoa_executor_queue: queue_manager.eoa_executor_queue.clone(),
        solana_executor_queue: queue_manager.solana_executor_queue.clone(),
        transaction_registry: queue_manager.transaction_registry.clone(),
        chains: chains.clone(),
    };

    let queue_manager = Arc::new(queue_manager);
    let mut server = EngineServer::new(EngineServerState {
        userop_signer: signer.clone(),
        eoa_signer: eoa_signer.clone(),
        solana_signer: queue_manager
            .solana_executor_queue
            .handler
            .solana_signer
            .clone(),
        solana_rpc_cache: queue_manager
            .solana_executor_queue
            .handler
            .rpc_cache
            .clone(),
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
    let mut all_workers = queue_manager.start_workers(&config.queue);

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
    let stop: anyhow::Result<()> = tokio::select! {
        biased;
        signal = shutdown_signal.wait() => signal.map_err(Into::into),
        () = all_workers.worker_stopped() => Err(anyhow::anyhow!("Queue worker stopped unexpectedly")),
        result = server.wait_for_exit() => match result {
            Ok(()) => Err(anyhow::anyhow!("HTTP server stopped unexpectedly")),
            Err(error) => Err(error.into()),
        },
    };
    if let Err(error) = &stop {
        tracing::error!(%error, "Draining after service interruption");
    } else {
        tracing::info!("Shutdown signal received");
    }

    // Even an unexpected exit must stop intake and drain surviving workers
    // before releasing the journal lock. Return failure to the supervisor.
    tracing::info!("Starting coordinated shutdown");
    recovery_monitor.abort();
    let http = server.shutdown().await;
    let workers = all_workers.shutdown().await;
    recovery.close_and_drain().await;
    tracing::info!("All owned recovery mutations drained");
    stop?;
    http?;
    workers?;
    Ok(())
}
