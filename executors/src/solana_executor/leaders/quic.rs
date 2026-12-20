//! A single ephemeral QUIC client per enabled cluster. Neither the payer
//! keys nor RPC credentials are ever used as the transport identity.

use super::Target;
use engine_solana_core::transaction::MAX_PACKET_BYTES;
use futures::FutureExt;
use quinn::{
    ClientConfig, Connection, Endpoint, TransportConfig, crypto::rustls::QuicClientConfig,
};
use solana_tls_utils::{
    QuicClientCertificate, get_remote_pubkey, socket_addr_to_quic_server_name,
    tls_client_config_builder,
};
use std::{net::Ipv4Addr, sync::Arc, time::Duration};

const ALPN: &[u8] = b"solana-tpu";

pub(super) fn endpoint(local: bool) -> Option<Endpoint> {
    let ip = if local {
        Ipv4Addr::LOCALHOST
    } else {
        Ipv4Addr::UNSPECIFIED
    };
    let mut endpoint = Endpoint::client((ip, 0).into()).ok()?;
    let cert = QuicClientCertificate::new(None);
    let mut tls = tls_client_config_builder()
        .with_client_auth_cert(vec![cert.certificate], cert.key)
        .ok()?;
    tls.alpn_protocols = vec![ALPN.to_vec()];
    tls.enable_early_data = false;
    tls.resumption = quinn::rustls::client::Resumption::disabled();
    let mut config = ClientConfig::new(Arc::new(QuicClientConfig::try_from(tls).ok()?));
    let mut transport = TransportConfig::default();
    transport
        .max_idle_timeout(Some(Duration::from_secs(5).try_into().ok()?))
        .max_concurrent_uni_streams(0u32.into())
        .max_concurrent_bidi_streams(0u32.into())
        .datagram_receive_buffer_size(None)
        .send_window(128 * MAX_PACKET_BYTES as u64)
        .send_fairness(false);
    config.transport_config(Arc::new(transport));
    endpoint.set_default_client_config(config);
    Some(endpoint)
}

/// Agave verifies the TLS handshake signature, not a DNS certificate. Require
/// possession of the *scheduled validator's* key before opening any streams.
pub(super) async fn connect(endpoint: &Endpoint, target: Target) -> Option<Connection> {
    let name = socket_addr_to_quic_server_name(target.address);
    let connection = endpoint.connect(target.address, &name).ok()?.await.ok()?;
    if get_remote_pubkey(&connection) != Some(target.key)
        || connection.remote_address() != target.address
    {
        connection.close(0u32.into(), b"unexpected leader");
        return None;
    }
    Some(connection)
}

/// No application queue, delayed send, or second stream on failure. If flow
/// control won't take the complete packet now, leave delivery to the RPC.
pub(super) fn write(connection: &Connection, bytes: &[u8]) -> bool {
    if bytes.is_empty() || bytes.len() > MAX_PACKET_BYTES {
        return false;
    }
    let Some(Ok(mut stream)) = connection.open_uni().now_or_never() else {
        return false;
    };
    if !matches!(stream.write(bytes).now_or_never(), Some(Ok(n)) if n == bytes.len()) {
        let _ = stream.reset(0u32.into());
        return false;
    }
    stream.finish().is_ok()
}
