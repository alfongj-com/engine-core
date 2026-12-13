//! Isolated connections for connection-scoped Redis transactions.
use crate::error::TwmqError;
use crate::metrics::{self as timings, Outcome, Phase, QueueType, Timer};
use redis::{Client, Pipeline, aio::MultiplexedConnection};
use std::{sync::Mutex, time::Duration};

const CONNECTION_TIMEOUT: Duration = Duration::from_secs(5);
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(5);
const IDLE_PROBE_TIMEOUT: Duration = Duration::from_secs(1);

/// A checked-out connection is exclusively owned by one acknowledgement. It is
/// returned only after EXEC or UNWATCH cleared connection state. Cancellation or
/// a transport error drops it, including any abandoned WATCH state.
pub(crate) struct TransactionConnections {
    client: Client,
    idle: Mutex<Vec<MultiplexedConnection>>,
}

impl TransactionConnections {
    pub(crate) fn new(client: Client) -> Self {
        Self {
            client,
            idle: Mutex::new(Vec::new()),
        }
    }

    async fn open_fresh(&self) -> Result<MultiplexedConnection, TwmqError> {
        let config = redis::AsyncConnectionConfig::new()
            .set_connection_timeout(CONNECTION_TIMEOUT)
            .set_response_timeout(RESPONSE_TIMEOUT);
        Ok(self
            .client
            .get_multiplexed_async_connection_with_config(&config)
            .await?)
    }

    async fn checkout_with_origin(&self) -> Result<(MultiplexedConnection, bool), TwmqError> {
        if let Some(connection) = self.idle.lock().expect("transaction pool poisoned").pop() {
            return Ok((connection, true));
        }
        Ok((self.open_fresh().await?, false))
    }

    fn checkin(&self, connection: MultiplexedConnection) {
        self.idle
            .lock()
            .expect("transaction pool poisoned")
            .push(connection);
    }

    /// Send both reads on the same exclusively owned physical connection.
    /// This is an ordered pipeline, not MULTI. The watched lease can expire
    /// before either read or before EXEC, so both replies still matter.
    async fn watch_owner(
        connection: &mut MultiplexedConnection,
        lease_key: &str,
    ) -> Result<bool, TwmqError> {
        let (watched, owned): (String, bool) = redis::pipe()
            .cmd("WATCH")
            .arg(lease_key)
            .cmd("EXISTS")
            .arg(lease_key)
            .query_async(connection)
            .await?;
        if watched != "OK" {
            return Err(TwmqError::Runtime {
                message: "Unexpected reply to queue lease WATCH".into(),
            });
        }
        Ok(owned)
    }

    /// Return true only when the lease-protected writes committed. Redis nil is
    /// an optimistic conflict, not a successful empty transaction.
    pub(crate) async fn commit_if_leased(
        &self,
        queue: QueueType,
        lease_key: &str,
        mut pipeline: Pipeline,
    ) -> Result<bool, TwmqError> {
        let (mut connection, mut from_pool) =
            timings::measure(queue, Phase::Connection, self.checkout_with_origin()).await?;
        pipeline.atomic();
        for _ in 0..10 {
            // A dead idle socket may be discarded only before submitting
            // any writes. A timeout or a lost EXEC reply must never replay
            // hook commands. An explicit nil EXEC remains retryable.
            let owned = if std::mem::take(&mut from_pool) {
                let timer = Timer::start(queue, Phase::WatchOwner);
                match tokio::time::timeout(
                    IDLE_PROBE_TIMEOUT,
                    Self::watch_owner(&mut connection, lease_key),
                )
                .await
                {
                    Ok(Ok(owned)) => {
                        timer.finish(Outcome::Success);
                        owned
                    }
                    Ok(Err(_)) | Err(_) => {
                        timer.finish(Outcome::Error);
                        connection =
                            timings::measure(queue, Phase::Connection, self.open_fresh()).await?;
                        timings::measure(
                            queue,
                            Phase::WatchOwner,
                            Self::watch_owner(&mut connection, lease_key),
                        )
                        .await?
                    }
                }
            } else {
                timings::measure(
                    queue,
                    Phase::WatchOwner,
                    Self::watch_owner(&mut connection, lease_key),
                )
                .await?
            };
            if !owned {
                timings::measure(
                    queue,
                    Phase::Unwatch,
                    redis::cmd("UNWATCH").query_async::<()>(&mut connection),
                )
                .await?;
                self.checkin(connection);
                return Ok(false);
            }
            let timer = Timer::start(queue, Phase::Exec);
            let result = pipeline
                .query_async::<Option<Vec<redis::Value>>>(&mut connection)
                .await;
            timer.finish(match &result {
                Ok(Some(_)) => Outcome::Success,
                Ok(None) => Outcome::Conflict,
                Err(_) => Outcome::Error,
            });
            match result? {
                Some(_) => {
                    self.checkin(connection);
                    return Ok(true);
                }
                None => continue,
            }
        }
        Err(TwmqError::Runtime {
            message: "Lease changed repeatedly while completing a job".into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use redis::AsyncCommands;

    #[tokio::test]
    #[ignore = "requires disposable Redis in TEST_REDIS_URL"]
    async fn dead_idle_connection_is_replaced_before_completion_without_bypassing_lease() {
        let client =
            Client::open(std::env::var("TEST_REDIS_URL").expect("disposable Redis URL")).unwrap();
        let pool = TransactionConnections::new(client.clone());
        let mut observer = client.get_multiplexed_async_connection().await.unwrap();
        let key = format!("transaction-pool:{}", nanoid::nanoid!());
        let lease = format!("{key}:lease");
        let effects = format!("{key}:effects");
        let mut pipeline = redis::pipe();
        pipeline.incr(&effects, 1);

        for lease_exists in [true, false] {
            let (mut idle, _) = pool.checkout_with_origin().await.unwrap();
            let id: i64 = redis::cmd("CLIENT")
                .arg("ID")
                .query_async(&mut idle)
                .await
                .unwrap();
            pool.checkin(idle);
            // Drop only the pooled socket, as Redis restart does, without
            // disrupting unrelated suites sharing the disposable test Redis.
            let killed: usize = redis::cmd("CLIENT")
                .arg("KILL")
                .arg("ID")
                .arg(id)
                .query_async(&mut observer)
                .await
                .unwrap();
            assert_eq!(killed, 1);
            if lease_exists {
                let _: () = observer.set_ex(&lease, "owned", 30).await.unwrap();
            } else {
                let _: usize = observer.del(&lease).await.unwrap();
            }
            assert_eq!(
                tokio::time::timeout(
                    Duration::from_secs(3),
                    pool.commit_if_leased(
                        crate::metrics::QueueType::Single,
                        &lease,
                        pipeline.clone()
                    )
                )
                .await
                .expect("stale idle connection blocked acknowledgement")
                .unwrap(),
                lease_exists
            );
            assert_eq!(
                observer.get::<_, u64>(&effects).await.unwrap(),
                1,
                "reconnecting must neither duplicate writes nor bypass an expired lease"
            );
        }
        let _: usize = observer.del(&[lease, effects]).await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires disposable Redis in TEST_REDIS_URL"]
    async fn pipelined_watch_remains_armed_until_exec_and_expired_effects_are_not_replayed() {
        let client = Client::open(std::env::var("TEST_REDIS_URL").unwrap()).unwrap();
        let pool = TransactionConnections::new(client.clone());
        let mut observer = client.get_multiplexed_async_connection().await.unwrap();
        let key = format!("watched-lease:{}", nanoid::nanoid!());
        let effect = format!("{key}:effect");
        let _: () = observer.set_ex(&key, "live", 60).await.unwrap();
        let (mut connection, _) = pool.checkout_with_origin().await.unwrap();
        assert!(
            TransactionConnections::watch_owner(&mut connection, &key)
                .await
                .unwrap()
        );
        let _: () = observer.del(&key).await.unwrap();
        let mut hooks = redis::pipe();
        hooks.atomic().incr(&effect, 1);
        assert!(
            hooks
                .query_async::<Option<Vec<redis::Value>>>(&mut connection)
                .await
                .unwrap()
                .is_none()
        );
        pool.checkin(connection);
        // Retrying a nil EXEC rechecks ownership, even on the same socket.
        assert!(
            !pool
                .commit_if_leased(QueueType::Single, &key, hooks)
                .await
                .unwrap()
        );
        assert!(!observer.exists::<_, bool>(&effect).await.unwrap());
    }
}
