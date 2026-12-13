use std::{marker::PhantomData, sync::Arc, time::Duration};

use redis::{Client, aio::ConnectionManager};
use serde::{Deserialize, Serialize};

use crate::{DurableExecution, Queue, error::TwmqError};

/// Defines how job idempotency is handled
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum IdempotencyMode {
    /// Jobs stay in the deduplication set until pruned (existing behavior)
    /// This prevents duplicate jobs from being added even after completion
    Permanent,
    /// Jobs are removed from the deduplication set immediately upon completion
    /// This only prevents duplicates of pending/delayed/active jobs
    Active,
}

impl Default for IdempotencyMode {
    fn default() -> Self {
        Self::Permanent
    }
}

#[derive(Clone, Debug)]
pub struct QueueOptions {
    pub max_success: usize,
    pub max_failed: usize,
    pub lease_duration: Duration,
    pub local_concurrency: usize,

    pub polling_interval: Duration,

    /// If true, always poll for jobs even if there are no available permits
    /// This is important, because polling is how delayed and timed out jobs are handled
    /// If you have a horizontally scaled deployment, this can be set to the default of false
    /// But if there's only one node, you can set this to true to avoid the local concurrency from blocking queue housekeeping
    pub always_poll: bool,

    /// Controls how job idempotency is handled
    pub idempotency_mode: IdempotencyMode,
}

impl Default for QueueOptions {
    fn default() -> Self {
        Self {
            max_success: 1000,
            max_failed: 10000,
            local_concurrency: 100,
            polling_interval: Duration::from_millis(100),
            lease_duration: Duration::from_secs(30),
            always_poll: false,
            idempotency_mode: IdempotencyMode::default(),
        }
    }
}

const LUA_MAX_INTEGER: u64 = (1_u64 << 53) - 1;

impl QueueOptions {
    /// A seconds value that fits exactly in a Redis Lua number. Even at this
    /// limit, converting to an absolute millisecond expiry fits in Redis i64.
    pub const MAX_LEASE_SECONDS: u64 = LUA_MAX_INTEGER;

    pub(crate) fn check_lease(&self) -> redis::RedisResult<()> {
        if !(1..=Self::MAX_LEASE_SECONDS).contains(&self.lease_duration.as_secs()) {
            return Err(redis::RedisError::from((
                redis::ErrorKind::InvalidClientConfig,
                "lease_duration_seconds must be at least 1 and fit in a Redis expiry",
            )));
        }
        Ok(())
    }

    /// Check before starting a worker or accepting requests for its queue.
    pub fn validate_worker(&self) -> Result<(), TwmqError> {
        self.check_lease()?;
        if self.local_concurrency == 0 || self.local_concurrency as u64 > LUA_MAX_INTEGER {
            return Err(TwmqError::Runtime {
                message: "Worker concurrency must be positive and fit exactly in Redis Lua".into(),
            });
        }
        if self.polling_interval.is_zero()
            || std::time::Instant::now()
                .checked_add(self.polling_interval)
                .is_none()
        {
            return Err(TwmqError::Runtime {
                message: "polling_interval_ms must advance the worker clock".into(),
            });
        }
        Ok(())
    }
}

// Typestate markers for tracking builder state
pub struct NoRedis;
pub struct HasRedis;
pub struct NoName;
pub struct HasName;
pub struct NoHandler;
pub struct HasHandler;

enum RedisSource {
    Url(String),
    Client(Client),
    ConnectionManager(ConnectionManager, Client),
}

// Builder with typestate pattern
pub struct QueueBuilder<H, R, N, Hn>
where
    H: DurableExecution,
{
    redis_source: Option<RedisSource>,
    name: Option<String>,
    options: Option<QueueOptions>,
    handler: Option<H>,
    _phantom: PhantomData<(R, N, Hn)>,
}

impl<H: DurableExecution> Default for QueueBuilder<H, NoRedis, NoName, NoHandler> {
    fn default() -> Self {
        Self::new()
    }
}

impl<H: DurableExecution> QueueBuilder<H, NoRedis, NoName, NoHandler> {
    /// Create a new queue builder
    pub fn new() -> Self {
        Self {
            redis_source: None,
            name: None,
            options: None,
            handler: None,
            _phantom: PhantomData,
        }
    }
}

// Redis configuration methods
impl<H: DurableExecution, N, Hn> QueueBuilder<H, NoRedis, N, Hn> {
    /// Set Redis connection from URL
    pub fn redis_url<S: Into<String>>(self, url: S) -> QueueBuilder<H, HasRedis, N, Hn> {
        QueueBuilder {
            redis_source: Some(RedisSource::Url(url.into())),
            name: self.name,
            options: self.options,
            handler: self.handler,
            _phantom: PhantomData,
        }
    }

    /// Set Redis connection from existing client
    pub fn redis_client(self, client: Client) -> QueueBuilder<H, HasRedis, N, Hn> {
        QueueBuilder {
            redis_source: Some(RedisSource::Client(client)),
            name: self.name,
            options: self.options,
            handler: self.handler,
            _phantom: PhantomData,
        }
    }

    /// Set an existing manager and its source client (same server, database and auth).
    /// The client creates isolated connections for lease-protected transactions.
    pub fn redis_connection_manager(
        self,
        manager: ConnectionManager,
        source_client: Client,
    ) -> QueueBuilder<H, HasRedis, N, Hn> {
        QueueBuilder {
            redis_source: Some(RedisSource::ConnectionManager(manager, source_client)),
            name: self.name,
            options: self.options,
            handler: self.handler,
            _phantom: PhantomData,
        }
    }
}

// Name configuration methods
impl<H: DurableExecution, R, Hn> QueueBuilder<H, R, NoName, Hn> {
    /// Set queue name
    pub fn name<S: Into<String>>(self, name: S) -> QueueBuilder<H, R, HasName, Hn> {
        QueueBuilder {
            redis_source: self.redis_source,
            name: Some(name.into()),
            options: self.options,
            handler: self.handler,
            _phantom: PhantomData,
        }
    }
}

// Handler configuration methods
impl<H: DurableExecution, R, N> QueueBuilder<H, R, N, NoHandler> {
    /// Set the handler
    pub fn handler(self, handler: H) -> QueueBuilder<H, R, N, HasHandler> {
        QueueBuilder {
            redis_source: self.redis_source,
            name: self.name,
            options: self.options,
            handler: Some(handler),
            _phantom: PhantomData,
        }
    }
}

// Options can be set at any time (it's optional)
impl<H: DurableExecution, R, N, Hn> QueueBuilder<H, R, N, Hn> {
    /// Set queue options (optional)
    pub fn options(self, options: QueueOptions) -> Self {
        Self {
            redis_source: self.redis_source,
            name: self.name,
            options: Some(options),
            handler: self.handler,
            _phantom: PhantomData,
        }
    }
}

// Build method is only available when all required fields are set
impl<H: DurableExecution> QueueBuilder<H, HasRedis, HasName, HasHandler> {
    /// Build the Queue (only available when all required fields are set)
    pub async fn build(self) -> Result<Queue<H>, TwmqError> {
        // We can safely unwrap because the typestate guarantees these are Some
        let redis_source = self.redis_source.unwrap();
        let name = self.name.unwrap();
        let handler = self.handler.unwrap();

        let (redis, client) = match redis_source {
            RedisSource::Url(url) => {
                let client = Client::open(url)?;
                (client.get_connection_manager().await?, client)
            }
            RedisSource::Client(client) => (client.get_connection_manager().await?, client),
            RedisSource::ConnectionManager(manager, client) => (manager, client),
        };

        let keys = crate::QueueKeys::new(&name);
        Ok(Queue {
            redis,
            #[cfg(test)]
            poll_count: std::sync::atomic::AtomicUsize::new(0),
            transaction_connections: crate::transaction::TransactionConnections::new(client),
            keys,
            generation: None,
            name,
            options: self.options.unwrap_or_default(),
            handler: Arc::new(handler),
        })
    }
}

impl<H: DurableExecution> Queue<H> {
    pub fn builder() -> QueueBuilder<H, NoRedis, NoName, NoHandler> {
        QueueBuilder::new()
    }
}
