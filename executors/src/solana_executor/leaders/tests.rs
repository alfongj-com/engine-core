use super::*;
use leader_policy::{endpoint_allowed, leaders, permitted};
use quinn::{Endpoint, ServerConfig, crypto::rustls::QuicServerConfig};
use solana_keypair::Keypair;
use solana_rpc_client::{
    rpc_client::RpcClientConfig,
    rpc_sender::{RpcSender, RpcTransportStats},
};
use solana_signer::Signer;
use solana_tls_utils::{new_dummy_x509_certificate, tls_server_config_builder};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

const LOCAL: SolanaChainId = SolanaChainId::SolanaLocal;
const WAIT: Duration = Duration::from_secs(5);

#[tokio::test]
async fn ownership_check_tolerates_short_storage_stalls_but_fails_closed() {
    assert!(
        held(LOCAL, async {
            sleep(Duration::from_millis(45)).await;
            Ok(true)
        })
        .await
    );
    assert!(!held(LOCAL, async { Ok(false) }).await);
    let disconnected = std::io::Error::from(std::io::ErrorKind::ConnectionReset);
    assert!(!held(LOCAL, async { Err(disconnected.into()) }).await);
    let stalled = held(LOCAL, std::future::pending());
    assert!(!timeout(Duration::from_secs(1), stalled).await.unwrap());
}

#[test]
fn the_local_profile_can_only_reach_the_fixture_and_public_profiles_cannot() {
    for address in [
        [0, 1, 2, 3],
        [10, 1, 2, 3],
        [127, 0, 0, 1],
        [127, 0, 0, 2],
        [100, 64, 0, 0],
        [100, 127, 255, 255],
        [169, 254, 169, 254],
        [168, 63, 129, 16],
        [172, 16, 1, 1],
        [172, 31, 255, 254],
        [192, 0, 0, 1],
        [192, 0, 2, 1],
        [192, 88, 99, 1],
        [192, 168, 1, 1],
        [198, 18, 1, 1],
        [198, 19, 1, 1],
        [198, 51, 100, 1],
        [203, 0, 113, 1],
        [224, 0, 0, 1],
        [255; 4],
    ] {
        assert!(!endpoint_allowed(false, address, 8004));
        assert_eq!(
            endpoint_allowed(true, address, 8004),
            address == [127, 0, 0, 1]
        );
    }
    for addr in [[1, 1, 1, 1], [172, 32, 0, 2], [100, 63, 255, 254]] {
        assert!(endpoint_allowed(false, addr, 1024));
        assert!(!endpoint_allowed(true, addr, 1024));
        assert!(!endpoint_allowed(false, addr, 1023));
    }
    assert!(!endpoint_allowed(true, [127, 0, 0, 1], 0));
}

#[test]
fn do_not_skip_a_scheduled_producer_or_expand_the_fanout() {
    assert_eq!(leaders::<u8>(&[]), [None, None]);
    assert_eq!(leaders(&[0, 0, 0, 1, 2, 3]), [Some(0), Some(1)]);
    assert_eq!(leaders(&[0, 0, 0, 0, 0, 0, 0, 0, 1]), [Some(0), None]);
    for ack in [None, Some(true), Some(false)] {
        for flags in 0u8..8 {
            let probe = flags & 1 != 0;
            let owner = flags & 2 != 0;
            let fresh = flags & 4 != 0;
            assert_eq!(
                permitted(ack, probe, owner, fresh),
                owner && fresh && (ack == Some(true) || (ack.is_none() && probe))
            );
        }
    }
}

fn validator() -> (Endpoint, Target) {
    let key = Keypair::new();
    let (cert, secret) = new_dummy_x509_certificate(&key);
    let mut tls = tls_server_config_builder()
        .with_single_cert(vec![cert], secret)
        .unwrap();
    tls.alpn_protocols = vec![b"solana-tpu".to_vec()];
    let crypto = QuicServerConfig::try_from(tls).unwrap();
    let server = Endpoint::server(
        ServerConfig::with_crypto(Arc::new(crypto)),
        "127.0.0.1:0".parse().unwrap(),
    )
    .unwrap();
    let address = server.local_addr().unwrap();
    (
        server,
        Target {
            key: key.pubkey(),
            address,
        },
    )
}

async fn accept(server: &Endpoint) -> Connection {
    timeout(WAIT, async {
        server.accept().await.unwrap().await.unwrap()
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn wrong_validator_certificate_never_becomes_a_route() {
    let (server, mut target) = validator();
    target.key = Keypair::new().pubkey();
    let endpoint = quic::endpoint(true).unwrap();
    let (client, peer) = tokio::join!(quic::connect(&endpoint, target), async {
        timeout(WAIT, async { server.accept().await.unwrap().await })
            .await
            .unwrap()
    });
    assert!(client.is_none());
    if let Ok(peer) = peer {
        assert!(timeout(WAIT, peer.accept_uni()).await.unwrap().is_err());
    }
}

struct Network {
    slot: AtomicU64,
    leaders: Vec<Pubkey>,
    nodes: Value,
    contacts: AtomicUsize,
    schedules: AtomicUsize,
}

struct Stub(Arc<Network>);

#[async_trait::async_trait]
impl RpcSender for Stub {
    async fn send(&self, request: RpcRequest, params: Value) -> RpcResult<Value> {
        Ok(match request {
            RpcRequest::GetSlot => {
                assert_eq!(params[0]["commitment"], "processed");
                json!(self.0.slot.load(Ordering::SeqCst))
            }
            RpcRequest::GetSlotLeaders => {
                self.0.schedules.fetch_add(1, Ordering::SeqCst);
                let start = params[0].as_u64().unwrap() as usize;
                let keys = self
                    .0
                    .leaders
                    .iter()
                    .cycle()
                    .skip(start)
                    .take(32)
                    .map(ToString::to_string)
                    .collect::<Vec<_>>();
                json!(keys)
            }
            RpcRequest::GetClusterNodes => {
                self.0.contacts.fetch_add(1, Ordering::SeqCst);
                self.0.nodes.clone()
            }
            _ => panic!("unexpected method {request:?}"),
        })
    }
    fn get_transport_stats(&self) -> RpcTransportStats {
        RpcTransportStats::default()
    }
    fn url(&self) -> String {
        "fixture".into()
    }
}

fn client(leader_keys: Vec<Pubkey>, nodes: Value) -> (Arc<RpcClient>, Arc<Network>) {
    let network = Arc::new(Network {
        slot: AtomicU64::new(0),
        leaders: leader_keys,
        nodes,
        contacts: AtomicUsize::new(0),
        schedules: AtomicUsize::new(0),
    });
    let rpc = RpcClient::new_sender(Stub(network.clone()), RpcClientConfig::default());
    (Arc::new(rpc), network)
}

fn node(t: Target) -> Value {
    json!({"pubkey": t.key.to_string(), "tpuQuic": t.address.to_string()})
}

pub(in crate::solana_executor) async fn packet(peer: &Connection) -> Vec<u8> {
    timeout(WAIT, async {
        peer.accept_uni()
            .await
            .unwrap()
            .read_to_end(1232)
            .await
            .unwrap()
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn one_discovery_per_cluster_pins_two_distinct_leaders_and_reuses_the_next_connection() {
    let (a, first) = validator();
    let (b, second) = validator();
    let (rpc, network) = client(
        vec![first.key, first.key, second.key, second.key],
        json!([node(first), node(second)]),
    );
    let routers = Routers::new([LOCAL]);
    for _ in 0..64 {
        routers.clone().attach(LOCAL, &rpc, true);
        routers.attach(SolanaChainId::SolanaDevnet, &rpc, true);
    }
    assert!(routers.get(SolanaChainId::SolanaDevnet).is_none());
    let mut ready = routers.get(LOCAL).unwrap().routes.clone();
    let (a_conn, b_conn) = tokio::join!(accept(&a), accept(&b));
    let peers = timeout(WAIT, ready.wait_for(|s| s.connections.len() == 2))
        .await
        .unwrap()
        .unwrap()
        .clone();
    assert!(peers.ready());
    for connection in peers.connections.iter() {
        assert!(!quic::write(connection, &[]));
        assert!(!quic::write(connection, &[0; 1233]));
        assert!(quic::write(connection, b"same retained bytes"));
    }
    assert_eq!(packet(&a_conn).await, b"same retained bytes");
    assert_eq!(packet(&b_conn).await, b"same retained bytes");
    let next = peers.connections[1].stable_id();
    network.slot.store(2, Ordering::SeqCst);
    timeout(
        WAIT,
        ready.wait_for(|s| s.connections.first().is_some_and(|c| c.stable_id() == next)),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(network.contacts.load(Ordering::SeqCst), 1);
    assert_eq!(network.schedules.load(Ordering::SeqCst), 1);
    drop(routers);
    drop(ready);
    timeout(WAIT, async {
        while Arc::strong_count(&rpc) > 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn missing_ambiguous_or_cross_network_contacts_have_no_route() {
    let (_server, target) = validator();
    for nodes in [
        json!([node(target), node(target)]),
        json!([{"pubkey":target.key.to_string(), "tpuQuic":"[::1]:8004"}]),
        json!([{"pubkey":target.key.to_string(), "tpuQuic":"10.20.30.40:8004"}]),
        json!([{"pubkey":target.key.to_string(), "tpu":target.address.to_string()}]),
        json!([{"pubkey":Pubkey::new_unique().to_string(), "tpuQuic":target.address.to_string()}]),
    ] {
        let (rpc, _) = client(vec![target.key], nodes);
        let router = Router::start(LOCAL, rpc);
        let mut ready = router.routes.clone();
        router.demand.try_send(()).unwrap();
        timeout(WAIT, ready.changed()).await.unwrap().unwrap();
        assert!(ready.borrow().observed.is_some());
        assert!(ready.borrow().connections.is_empty());
    }
}

/// A genuine peer, driven by mocked discovery only. The processing owner
/// still has to use the normal Redis and RPC authorization paths.
pub(in crate::solana_executor) async fn warm(routers: &Routers) -> (Endpoint, Connection) {
    let (server, first) = validator();
    let (rpc, _) = client(vec![first.key], json!([node(first)]));
    routers.attach(LOCAL, &rpc, true);
    let peer = accept(&server).await;
    let mut rx = routers.get(LOCAL).unwrap().routes.clone();
    timeout(WAIT, rx.wait_for(Routes::ready))
        .await
        .unwrap()
        .unwrap();
    (server, peer)
}
