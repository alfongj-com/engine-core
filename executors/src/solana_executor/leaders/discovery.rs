//! Only discovery and connection setup run in the background. This task
//! has no transaction bytes, Redis credentials, signers or send permissions.

use super::{Routes, Target, leader_policy, quic, record};
use engine_core::execution_options::solana::SolanaChainId;
use futures::{StreamExt, stream::FuturesUnordered};
use quinn::{Connection, Endpoint};
use solana_commitment_config::CommitmentConfig;
use solana_pubkey::Pubkey;
use solana_rpc_client::nonblocking::rpc_client::RpcClient;
use std::{collections::HashMap, net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    sync::{mpsc, watch},
    time::{Instant, sleep, timeout},
};

const POLL: Duration = Duration::from_millis(300);
const BACKOFF: Duration = Duration::from_secs(2);
const MAX_READ: Duration = Duration::from_millis(900);
const MAX_CONNECT: Duration = Duration::from_millis(500);
const CONTACT_TTL: Duration = Duration::from_secs(60);
const WINDOW: usize = 32;
const MAX_CONTACTS: usize = 16_384;

#[derive(Default)]
struct Discovery {
    seen: Option<(u64, Instant)>,
    schedule: Vec<Pubkey>,
    start: u64,
    contacts: HashMap<Pubkey, Option<SocketAddr>>,
    contacts_at: Option<Instant>,
}

impl Discovery {
    fn track(&mut self, slot: u64, at: Instant) -> Option<Instant> {
        let sample = leader_policy::observation(self.seen, slot, at)?;
        self.seen = Some(sample);
        Some(sample.1)
    }

    async fn targets(&mut self, rpc: &RpcClient, local: bool) -> Option<(Instant, Vec<Target>)> {
        let at = Instant::now();
        let slot = rpc
            .get_slot_with_commitment(CommitmentConfig::processed())
            .await
            .ok()?;
        let observed = self.track(slot, at)?;
        if observed.elapsed() >= super::MAX_AGE {
            return None;
        }
        let offset = slot
            .checked_sub(self.start)
            .and_then(|n| usize::try_from(n).ok());
        let offset = match offset {
            Some(n) if self.schedule.len().saturating_sub(n) >= leader_policy::LOOKAHEAD => n,
            _ => {
                let schedule = rpc.get_slot_leaders(slot, WINDOW as u64).await.ok()?;
                if schedule.is_empty() || schedule.len() > WINDOW {
                    return None;
                }
                self.schedule = schedule;
                self.start = slot;
                0
            }
        };
        if self.contacts_at.is_none_or(|t| t.elapsed() >= CONTACT_TTL) {
            let nodes = rpc.get_cluster_nodes().await.ok()?;
            if nodes.is_empty() || nodes.len() > MAX_CONTACTS {
                return None;
            }
            self.contacts.clear();
            for node in nodes {
                let Ok(key) = node.pubkey.parse::<Pubkey>() else {
                    continue;
                };
                let address = node.tpu_quic.filter(|addr| match addr {
                    SocketAddr::V4(v4) => {
                        leader_policy::endpoint_allowed(local, v4.ip().octets(), v4.port())
                    }
                    SocketAddr::V6(_) => false,
                });
                // Conflicting records for one identity make it ineligible.
                self.contacts
                    .entry(key)
                    .and_modify(|entry| *entry = None)
                    .or_insert(address);
            }
            self.contacts_at = Some(at);
        }
        let targets = leader_policy::leaders(&self.schedule[offset..])
            .into_iter()
            .flatten()
            .filter_map(|key| {
                Some(Target {
                    key,
                    address: (*self.contacts.get(&key)?)?,
                })
            })
            .collect();
        Some((observed, targets))
    }
}

struct Connections {
    endpoint: Endpoint,
    peers: HashMap<Target, Connection>,
    retry: HashMap<Target, Instant>,
}

impl Connections {
    async fn update(
        &mut self,
        chain: SolanaChainId,
        tx: &watch::Sender<Routes>,
        observed: Instant,
        targets: &[Target],
    ) {
        self.peers
            .retain(|key, conn| targets.contains(key) && conn.close_reason().is_none());
        self.retry
            .retain(|key, until| targets.contains(key) && *until > Instant::now());
        let publish = |peers: &HashMap<Target, Connection>| {
            tx.send_replace(Routes {
                observed: Some(observed),
                connections: targets
                    .iter()
                    .filter_map(|key| peers.get(key).cloned())
                    .collect(),
            });
        };
        publish(&self.peers);
        let mut connects = FuturesUnordered::new();
        let endpoint = &self.endpoint;
        for &target in targets {
            if !self.peers.contains_key(&target) && !self.retry.contains_key(&target) {
                connects.push(async move {
                    (
                        target,
                        timeout(MAX_CONNECT, quic::connect(endpoint, target)).await,
                    )
                });
            }
        }
        // A slow or unreachable next leader cannot hold up the current one.
        while let Some((target, outcome)) = connects.next().await {
            if let Ok(Some(connection)) = outcome {
                record(chain, "connected");
                self.peers.insert(target, connection);
                publish(&self.peers);
            } else {
                record(chain, "connect_failed");
                self.retry.insert(target, Instant::now() + BACKOFF);
            }
        }
    }
}

pub(super) async fn run(
    chain: SolanaChainId,
    rpc: Arc<RpcClient>,
    mut demand: mpsc::Receiver<()>,
    tx: watch::Sender<Routes>,
) {
    let local = chain == SolanaChainId::SolanaLocal;
    let mut discovery = Discovery::default();
    let mut connections = None;
    while demand.recv().await.is_some() {
        let mut active = Instant::now();
        loop {
            if demand.try_recv().is_ok() {
                active = Instant::now();
            }
            if active.elapsed() >= Duration::from_secs(2) || demand.is_closed() {
                break;
            }
            let refreshed = timeout(MAX_READ, discovery.targets(&rpc, local)).await;
            if let Ok(Some((observed, targets))) = refreshed {
                if targets.is_empty() {
                    record(chain, "no_contact");
                }
                if connections.is_none() {
                    connections = quic::endpoint(local).map(|endpoint| Connections {
                        endpoint,
                        peers: HashMap::new(),
                        retry: HashMap::new(),
                    });
                }
                if let Some(peers) = &mut connections {
                    peers.update(chain, &tx, observed, &targets).await;
                    sleep(POLL).await;
                    continue;
                }
            }
            record(chain, "discovery_failed");
            tx.send_replace(Routes::default());
            sleep(BACKOFF).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn regressing_or_frozen_slots_cannot_keep_a_stale_schedule_alive() {
        let mut state = Discovery::default();
        let now = Instant::now();
        let later = now + Duration::from_secs(5);
        assert_eq!(state.track(900, now), Some(now));
        assert_eq!(state.track(899, later), None);
        assert_eq!(state.track(900, later), Some(now));
        assert_eq!(state.track(901, later), Some(later));
    }
}
