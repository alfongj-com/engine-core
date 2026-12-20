// src/queue/manager.rs
use std::sync::Arc;

use engine_core::credentials::KmsClientCache;
use engine_core::error::EngineError;
use engine_executors::{
    eoa::EoaExecutorJobHandler,
    external_bundler::{
        confirm::UserOpConfirmationHandler,
        deployment::{RedisDeploymentCache, RedisDeploymentLock},
        send::ExternalBundlerSendHandler,
    },
    solana_executor::{
        rpc_cache::SolanaRpcCache, storage::SolanaTransactionStorage,
        worker::SolanaExecutorJobHandler,
    },
    transaction_registry::TransactionRegistry,
    webhook::{WebhookDestinationPolicy, WebhookJobHandler, WebhookRetryConfig},
};
use twmq::{Queue, queue::QueueOptions, shutdown::ShutdownHandle};

use crate::{chains::ConfiguredChainService, config::QueueConfig};

pub struct QueueManager {
    pub webhook_queue: Arc<Queue<WebhookJobHandler>>,
    pub external_bundler_send_queue: Arc<Queue<ExternalBundlerSendHandler<ConfiguredChainService>>>,
    pub userop_confirm_queue: Arc<Queue<UserOpConfirmationHandler<ConfiguredChainService>>>,
    pub eoa_executor_queue: Arc<Queue<EoaExecutorJobHandler<ConfiguredChainService>>>,
    pub solana_executor_queue: Arc<Queue<SolanaExecutorJobHandler>>,
    pub transaction_registry: Arc<TransactionRegistry>,
}

fn get_queue_name_for_namespace(namespace: &Option<String>, name: &str) -> String {
    match namespace {
        Some(namespace) => format!("{namespace}_{name}"),
        None => name.to_owned(),
    }
}

const EXTERNAL_BUNDLER_SEND_QUEUE_NAME: &str = "external_bundler_send";
const USEROP_CONFIRM_QUEUE_NAME: &str = "userop_confirm";
const WEBHOOK_QUEUE_NAME: &str = "webhook";
const EOA_EXECUTOR_QUEUE_NAME: &str = "eoa_executor";

impl QueueManager {
    pub async fn new(
        redis_client: twmq::redis::Client,
        queue_config: &QueueConfig,
        solana_config: &crate::config::SolanaConfig,
        chain_service: Arc<ConfiguredChainService>,
        userop_signer: Arc<engine_core::userop::UserOpSigner>,
        eoa_signer: Arc<engine_core::signer::EoaSigner>,
        kms_client_cache: KmsClientCache,
    ) -> Result<Self, EngineError> {
        queue_config
            .validate_retention()
            .map_err(|error| EngineError::ValidationError {
                message: error.to_string(),
            })?;
        // Share multiplexed sockets across related nonblocking commands.
        // Isolate the high-volume EOA and Solana paths from each other
        // and from webhooks. Queue commits have no connection-local state.
        let (control, eoa, solana) = tokio::try_join!(
            redis_client.get_connection_manager(),
            redis_client.get_connection_manager(),
            redis_client.get_connection_manager(),
        )?;
        let transaction_registry = Arc::new(TransactionRegistry::new(
            control.clone(),
            queue_config.execution_namespace.clone(),
        ));

        // Create deployment cache and lock
        let deployment_cache = RedisDeploymentCache::from_manager(control.clone())
            .with_namespace(queue_config.execution_namespace.clone());
        let deployment_lock = RedisDeploymentLock::from_manager(control.clone())
            .with_namespace(queue_config.execution_namespace.clone());

        // Create webhook queue
        let webhook_policy =
            WebhookDestinationPolicy::from_env().map_err(|error| EngineError::InternalError {
                message: error.to_string(),
            })?;
        let webhook_handler =
            WebhookJobHandler::new(webhook_policy, Arc::new(WebhookRetryConfig::default()))
                .map_err(|error| EngineError::InternalError {
                    message: error.to_string(),
                })?;

        let webhook_queue_name =
            get_queue_name_for_namespace(&queue_config.execution_namespace, WEBHOOK_QUEUE_NAME);

        let external_bundler_send_queue_name = get_queue_name_for_namespace(
            &queue_config.execution_namespace,
            EXTERNAL_BUNDLER_SEND_QUEUE_NAME,
        );

        let userop_confirm_queue_name = get_queue_name_for_namespace(
            &queue_config.execution_namespace,
            USEROP_CONFIRM_QUEUE_NAME,
        );

        let eoa_executor_queue_name = get_queue_name_for_namespace(
            &queue_config.execution_namespace,
            EOA_EXECUTOR_QUEUE_NAME,
        );

        let webhook_queue = Queue::builder()
            .name(webhook_queue_name)
            .options(queue_config.worker_options(queue_config.webhook_workers))
            .handler(webhook_handler)
            .redis_manager(control.clone())
            .build()
            .await?
            .arc();

        // Create confirmation queues first (needed by send queues)
        let confirm_handler = UserOpConfirmationHandler::new(
            chain_service.clone(),
            deployment_lock.clone(),
            webhook_queue.clone(),
            transaction_registry.clone(),
        );

        let userop_confirm_queue = Queue::builder()
            .name(userop_confirm_queue_name)
            .options(queue_config.worker_options(queue_config.userop_confirm_workers))
            .handler(confirm_handler)
            .redis_manager(control.clone())
            .build()
            .await?
            .arc();

        let solana_signer = Arc::new(engine_core::signer::SolanaSigner::new());

        // Create send queues
        let send_handler = ExternalBundlerSendHandler {
            chain_service: chain_service.clone(),
            userop_signer,
            deployment_cache,
            deployment_lock,
            webhook_queue: webhook_queue.clone(),
            confirm_queue: userop_confirm_queue.clone(),
            transaction_registry: transaction_registry.clone(),
        };

        let external_bundler_send_queue = Queue::builder()
            .name(external_bundler_send_queue_name)
            .options(queue_config.worker_options(queue_config.external_bundler_send_workers))
            .handler(send_handler)
            .redis_manager(control.clone())
            .build()
            .await?
            .arc();

        // Create EOA executor queue
        let eoa_metrics = engine_executors::metrics::EoaMetrics::new(
            queue_config
                .monitoring
                .eoa_send_degradation_threshold_seconds,
            queue_config
                .monitoring
                .eoa_confirmation_degradation_threshold_seconds,
            queue_config.monitoring.eoa_stuck_threshold_seconds,
        );

        let eoa_executor_handler = EoaExecutorJobHandler {
            redis_client,
            chain_service: chain_service.clone(),
            eoa_signer: eoa_signer.clone(),
            webhook_queue: webhook_queue.clone(),
            namespace: queue_config.execution_namespace.clone(),
            redis: eoa.clone(),
            max_inflight: queue_config.eoa_max_inflight,
            broadcast_concurrency: queue_config.eoa_broadcast_concurrency,
            preparation_concurrency: queue_config.eoa_preparation_concurrency,
            max_recycled_nonces: 50,
            eoa_metrics,
            kms_client_cache,
            delegation_cache: engine_executors::eoa::worker::default_delegation_cache(),
            completed_transaction_ttl_seconds: queue_config.completed_transaction_ttl_seconds,
        };

        let eoa_executor_queue = Queue::builder()
            .name(eoa_executor_queue_name)
            .options(QueueOptions {
                idempotency_mode: twmq::IdempotencyMode::Active,
                ..queue_config.worker_options(queue_config.eoa_executor_workers)
            })
            .handler(eoa_executor_handler)
            .redis_manager(eoa)
            .build()
            .await?
            .arc();

        // Create Solana executor queue
        let solana_executor_queue_name =
            get_queue_name_for_namespace(&queue_config.execution_namespace, "solana_executor");

        let solana_rpc_urls = engine_executors::solana_executor::rpc_cache::SolanaRpcUrls {
            devnet: solana_config.devnet.http_url.clone(),
            mainnet: solana_config.mainnet.http_url.clone(),
            local: solana_config.local.http_url.clone(),
        };
        use engine_core::execution_options::solana::SolanaChainId;
        let routes = [
            (SolanaChainId::SolanaDevnet, &solana_config.devnet),
            (SolanaChainId::SolanaMainnet, &solana_config.mainnet),
            (SolanaChainId::SolanaLocal, &solana_config.local),
        ];
        let solana_rpc_cache = Arc::new(
            SolanaRpcCache::new_with_status_window(
                solana_rpc_urls,
                solana_config
                    .status_batching_enabled
                    .then_some(solana_config.status_batch_window),
            )
            .with_leader_routing(
                routes
                    .into_iter()
                    .filter_map(|(chain, cfg)| cfg.leader_routing.then_some(chain)),
            ),
        );
        let solana_storage =
            SolanaTransactionStorage::new(solana.clone(), queue_config.execution_namespace.clone())
                .with_completed_transaction_ttl_seconds(
                    queue_config.completed_transaction_ttl_seconds,
                );
        let solana_executor_handler = SolanaExecutorJobHandler {
            confirmation_poll_interval: std::time::Duration::from_secs(
                queue_config.solana_confirmation_poll_interval_seconds,
            ),
            solana_signer,
            rpc_cache: solana_rpc_cache,
            storage: Arc::new(solana_storage),
            webhook_queue: webhook_queue.clone(),
            transaction_registry: transaction_registry.clone(),
        };

        let solana_executor_queue = Queue::builder()
            .name(solana_executor_queue_name)
            .options(queue_config.worker_options(queue_config.solana_executor_workers))
            .handler(solana_executor_handler)
            .redis_manager(solana)
            .build()
            .await?
            .arc();

        Ok(Self {
            webhook_queue,
            external_bundler_send_queue,
            userop_confirm_queue,
            eoa_executor_queue,
            solana_executor_queue,
            transaction_registry,
        })
    }

    /// Bind only queues whose handlers reconcile signed attempts before
    /// sending. Webhooks and external bundler operations retain normal TTLs.
    pub fn bind_execution_leases(
        &mut self,
        session: twmq::generation::LeaseGeneration,
    ) -> anyhow::Result<()> {
        let evm = Arc::get_mut(&mut self.eoa_executor_queue)
            .ok_or_else(|| anyhow::anyhow!("EOA worker queue already shared"))?;
        let solana = Arc::get_mut(&mut self.solana_executor_queue)
            .ok_or_else(|| anyhow::anyhow!("Solana worker queue already shared"))?;
        evm.set_lease_generation(session.clone());
        solana.set_lease_generation(session);
        Ok(())
    }

    pub fn start_workers(&self, queue_config: &QueueConfig) -> ShutdownHandle {
        tracing::info!(
            webhook = queue_config.webhook_workers,
            bundler = queue_config.external_bundler_send_workers,
            userop = queue_config.userop_confirm_workers,
            eoa = queue_config.eoa_executor_workers,
            solana = queue_config.solana_executor_workers,
            "Starting queue workers"
        );
        ShutdownHandle::with_worker(self.webhook_queue.work())
            .and_worker(self.external_bundler_send_queue.work())
            .and_worker(self.userop_confirm_queue.work())
            .and_worker(self.eoa_executor_queue.work())
            .and_worker(self.solana_executor_queue.work())
    }

    pub async fn get_stats(&self) -> Result<QueueStats, Box<dyn std::error::Error + Send + Sync>> {
        Ok(QueueStats {
            webhook: QueueStatistics::read(&self.webhook_queue).await?,
            external_bundler_send: QueueStatistics::read(&self.external_bundler_send_queue).await?,
            userop_confirm: QueueStatistics::read(&self.userop_confirm_queue).await?,
            eoa_executor: QueueStatistics::read(&self.eoa_executor_queue).await?,
            solana_executor: QueueStatistics::read(&self.solana_executor_queue).await?,
        })
    }
}

#[derive(Debug, serde::Serialize)]
pub struct QueueStats {
    pub webhook: QueueStatistics,
    pub external_bundler_send: QueueStatistics,
    pub userop_confirm: QueueStatistics,
    pub eoa_executor: QueueStatistics,
    pub solana_executor: QueueStatistics,
}

#[derive(Debug, serde::Serialize)]
pub struct QueueStatistics {
    pub pending: usize,
    pub active: usize,
    pub delayed: usize,
    pub success: usize,
    pub failed: usize,
}

impl QueueStatistics {
    async fn read<H: twmq::DurableExecution>(
        queue: &Queue<H>,
    ) -> Result<Self, twmq::error::TwmqError> {
        use twmq::job::JobStatus;
        let (pending, active, delayed, success, failed) = tokio::try_join!(
            queue.count(JobStatus::Pending),
            queue.count(JobStatus::Active),
            queue.count(JobStatus::Delayed),
            queue.count(JobStatus::Success),
            queue.count(JobStatus::Failed)
        )?;
        Ok(Self {
            pending,
            active,
            delayed,
            success,
            failed,
        })
    }
}
