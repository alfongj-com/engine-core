//! Opt-in routing shared by all payers of one verified cluster. Only the
//! current processing owner has the signed bytes. A direct write can neither
//! satisfy an RPC call nor change a journal decision or the retry schedule.

mod discovery;
mod quic;
#[cfg(test)]
pub(super) mod tests;

use super::{leader_policy, storage::TransactionLock, worker::ValidatedWire};
use crate::metrics::record_leader_routing as record;
use engine_core::execution_options::solana::SolanaChainId;
use futures::FutureExt;
use quinn::Connection;
use serde_json::{Value, json};
use solana_commitment_config::CommitmentLevel;
use solana_pubkey::Pubkey;
use solana_rpc_client::nonblocking::rpc_client::RpcClient;
use solana_rpc_client_api::{client_error::Result as RpcResult, request::RpcRequest};
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::{
    sync::{Semaphore, mpsc, watch},
    time::{Instant, sleep, timeout},
};

const MAX_AGE: Duration = Duration::from_millis(1200);
const SLOW_SEND: Duration = Duration::from_millis(50);
// AOF fsync and other durable writers can stall a multiplexed Redis
// connection. Bound the extra fence without giving up after a single tick.
const CHECK_TIMEOUT: Duration = Duration::from_millis(125);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Target {
    key: Pubkey,
    address: SocketAddr,
}

#[derive(Clone, Default)]
struct Routes {
    observed: Option<Instant>,
    connections: Arc<[Connection]>,
}

impl Routes {
    fn ready(&self) -> bool {
        self.observed.is_some_and(|t| t.elapsed() < MAX_AGE)
            && self.connections.iter().any(|c| c.close_reason().is_none())
    }
}

#[derive(Clone, Default)]
pub(super) struct Routers(Arc<HashMap<SolanaChainId, OnceLock<Router>>>);

impl Routers {
    pub fn new(chains: impl IntoIterator<Item = SolanaChainId>) -> Self {
        Self(Arc::new(
            chains
                .into_iter()
                .map(|chain| (chain, OnceLock::new()))
                .collect(),
        ))
    }

    pub fn attach(&self, chain: SolanaChainId, rpc: &Arc<RpcClient>, preparing: bool) {
        if let Some(entry) = self.0.get(&chain) {
            let router = entry.get_or_init(|| Router::start(chain, rpc.clone()));
            // Overlap discovery with construction. Receipt/status reads
            // alone must not keep a cluster polling or dialing.
            if preparing {
                let _ = router.demand.try_send(());
            }
        }
    }

    pub fn get(&self, chain: SolanaChainId) -> Option<&Router> {
        self.0.get(&chain)?.get()
    }
}

pub(super) struct Router {
    chain: SolanaChainId,
    demand: mpsc::Sender<()>,
    routes: watch::Receiver<Routes>,
    probes: Semaphore,
}

impl Router {
    fn start(chain: SolanaChainId, rpc: Arc<RpcClient>) -> Self {
        let (demand, rx) = mpsc::channel(1);
        let (tx, routes) = watch::channel(Routes::default());
        tokio::spawn(async move {
            tokio::select! {
                _ = tx.closed() => {}
                _ = discovery::run(chain, rpc, rx, tx.clone()) => {}
            }
        });
        Self {
            chain,
            demand,
            routes,
            probes: Semaphore::new(32),
        }
    }

    /// A slow send can be overtaken only by a successful preflight of the
    /// exact signed transaction at the same commitment. No wallet access,
    /// blockhash substitution, or unsigned fee-sizing simulation here.
    async fn slow_preflight(
        &self,
        rpc: &RpcClient,
        wire: &ValidatedWire,
        commitment: CommitmentLevel,
        lock: &TransactionLock,
    ) -> Option<bool> {
        sleep(SLOW_SEND).await;
        // While the RPC is still pending, let cold handshakes complete.
        // An ordinary ACK always cancels this wait. No signed data enters
        // discovery and a stalled route cannot delay the primary.
        let mut rx = self.routes.clone();
        timeout(Duration::from_millis(450), rx.wait_for(Routes::ready))
            .await
            .ok()?
            .ok()?;
        let Ok(_permit) = self.probes.try_acquire() else {
            record(self.chain, "probe_busy");
            return None;
        };
        if !held(self.chain, lock.still_held()).await {
            return Some(false);
        }
        record(self.chain, "probe");
        let params = json!([wire.encoded, {
            "encoding": "base64", "sigVerify": true, "replaceRecentBlockhash": false, "commitment": commitment,
        }]);
        let result = timeout(
            Duration::from_millis(500),
            rpc.send::<Value>(RpcRequest::SimulateTransaction, params),
        )
        .await;
        Some(matches!(result, Ok(Ok(response)) if
            response.pointer("/context/slot").is_some_and(Value::is_u64)
            && response.pointer("/value/err") == Some(&Value::Null)))
    }

    /// Called only after the existing authorization, immutable wire validation,
    /// attempt debit and ownership checks. Always await the ordinary RPC result.
    pub async fn dispatch(
        &self,
        primary: impl Future<Output = RpcResult<String>>,
        rpc: &RpcClient,
        wire: &ValidatedWire,
        commitment: CommitmentLevel,
        expected: &str,
        lock: &TransactionLock,
    ) -> RpcResult<String> {
        // One queued signal covers the entire pool, including restored jobs.
        let _ = self.demand.try_send(());
        tokio::pin!(primary);
        let mut response = tokio::select! {
            biased;
            result = &mut primary => Some(result),
            passed = self.slow_preflight(rpc, wire, commitment, lock) => {
                match passed {
                    Some(true) => None,
                    None => Some(primary.as_mut().await),
                    Some(false) => {
                        record(self.chain, "probe_unavailable");
                        return primary.await;
                    }
                }
            }
        };
        if let Some(ref result) = response
            && result.as_deref().ok() != Some(expected)
        {
            record(self.chain, "unacknowledged");
        } else if !self.routes.borrow().ready() {
            record(self.chain, "no_route");
        } else {
            // Re-read the lease after all preflight I/O. A send response that
            // became available during this check takes precedence over a probe.
            let simulated = response.is_none();
            let owner = held(self.chain, lock.still_held()).await;
            if simulated {
                response = primary.as_mut().now_or_never();
            }
            let accepted = response
                .as_ref()
                .map(|r| r.as_deref().ok() == Some(expected));
            let routes = self.routes.borrow().clone();
            if leader_policy::permitted(accepted, simulated, owner, routes.ready()) {
                record(
                    self.chain,
                    if accepted.is_some() {
                        "acknowledged"
                    } else {
                        "overtook_rpc"
                    },
                );
                // No await or detached writes between the final fence and
                // either stream. Connection setup is entirely off this path.
                for connection in routes.connections.iter() {
                    let outcome = if quic::write(connection, &wire.bytes) {
                        "stream_finished"
                    } else {
                        "stream_busy"
                    };
                    record(self.chain, outcome);
                }
            } else {
                record(self.chain, "withheld");
            }
        }
        match response {
            Some(result) => result,
            None => primary.await,
        }
    }
}

async fn held(
    chain: SolanaChainId,
    check: impl Future<Output = Result<bool, twmq::redis::RedisError>>,
) -> bool {
    let outcome = match timeout(CHECK_TIMEOUT, check).await {
        Ok(Ok(true)) => return true,
        Ok(Ok(false)) => "lease_lost",
        Ok(Err(_)) => "lease_error",
        Err(_) => "lease_timeout",
    };
    record(chain, outcome);
    false
}
