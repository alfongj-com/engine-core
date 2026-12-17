use crate::rpc_clients::{BundlerClient, PaymasterClient, transport::SharedClientTransportBuilder};
use alloy::{
    providers::{ProviderBuilder, RootProvider},
    rpc::client::RpcClient,
    transports::http::reqwest::{
        ClientBuilder as HttpClientBuilder, Url,
        header::{HeaderMap, HeaderValue},
    },
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fmt, time::Duration};

use crate::error::EngineError;
use crate::finality::FinalityPolicy;

/// Compatibility-only mirror of pre-removal `ThirdwebClientIdAndServiceKey`.
/// Preserves the exact original struct field serialization order (`client_id`,
/// `service_key`, `ecosystem_id`, `ecosystem_partner_id`) so offline queue
/// rebuild reproduces byte-identical pre-upgrade Redis payloads alongside
/// canonical SQLite journal fingerprints.
#[derive(Clone, Serialize, Deserialize)]
pub struct LegacyThirdwebClientIdAndServiceKey {
    pub client_id: String,
    pub service_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ecosystem_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ecosystem_partner_id: Option<String>,
}

impl fmt::Debug for LegacyThirdwebClientIdAndServiceKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ClientIdServiceKey([redacted])")
    }
}

/// Compatibility-only mirror of pre-removal `ThirdwebAuth` for decoding
/// retained pre-upgrade EOA/ERC-4337 admissions without emitting headers.
#[derive(Clone, Serialize, Deserialize)]
pub enum LegacyThirdwebAuth {
    ClientIdServiceKey(LegacyThirdwebClientIdAndServiceKey),
    SecretKey(String),
}

impl fmt::Debug for LegacyThirdwebAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Thirdweb([redacted])")
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub enum RpcCredentials {
    /// Use an operator-configured EVM endpoint; carries no provider credential.
    #[default]
    Configured,
    /// Upgrade-only retained credential from jobs admitted before hosted Thirdweb RPC removal.
    /// Preserves both exact pre-upgrade struct field order (for Redis rebuild equality) and
    /// canonical JSON / admission fingerprint (for SQLite journal verification), while
    /// `to_header_map()` returns empty headers so retired secrets are never sent outbound
    /// and `Debug` always redacts the inner value.
    #[serde(rename = "Thirdweb")]
    LegacyThirdweb(LegacyThirdwebAuth),
}

impl fmt::Debug for RpcCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Configured => f.write_str("Configured"),
            Self::LegacyThirdweb(_) => f.write_str("Thirdweb([redacted])"),
        }
    }
}

impl RpcCredentials {
    pub fn to_header_map(&self) -> Result<HeaderMap, EngineError> {
        Ok(HeaderMap::new())
    }
}

/// Operator-owned endpoint configuration, never stored with a transaction.
#[derive(Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RpcEndpointConfig {
    pub url: String,
    #[serde(default)]
    pub bundler_url: Option<String>,
    #[serde(default)]
    pub paymaster_url: Option<String>,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(default)]
    pub bundler_headers: BTreeMap<String, String>,
    #[serde(default)]
    pub paymaster_headers: BTreeMap<String, String>,
    /// Only enable when the endpoint guarantees `pending` means sequencer
    /// preconfirmation, rather than ordinary mempool acceptance.
    #[serde(default)]
    pub use_pending_for_preconfirmation: bool,
    /// Terminal evidence policy. Unsupported finalized tags never fall back.
    #[serde(default)]
    pub finality: FinalityPolicy,
}

impl fmt::Debug for RpcEndpointConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RpcEndpointConfig")
            .field("url", &"[redacted]")
            .field(
                "bundler_url",
                &self.bundler_url.as_ref().map(|_| "[redacted]"),
            )
            .field(
                "paymaster_url",
                &self.paymaster_url.as_ref().map(|_| "[redacted]"),
            )
            .field("headers", &"[redacted]")
            .field("bundler_headers", &"[redacted]")
            .field("paymaster_headers", &"[redacted]")
            .field("finality", &self.finality)
            .finish()
    }
}

fn validate_endpoint_url(raw: &str, label: &str) -> Result<Url, EngineError> {
    let fail = |message: String| EngineError::RpcConfigError { message };
    let url = Url::parse(raw).map_err(|_| fail(format!("Invalid configured {label} URL")))?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(fail(format!(
            "{label} URL must use HTTP(S), without userinfo or a fragment"
        )));
    }
    Ok(url)
}

fn validate_headers(raw: &BTreeMap<String, String>, label: &str) -> Result<HeaderMap, EngineError> {
    let fail = |message: String| EngineError::RpcConfigError { message };
    let mut headers = HeaderMap::new();
    for (name, value) in raw {
        let name =
            alloy::transports::http::reqwest::header::HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| fail(format!("Invalid configured {label} header name")))?;
        if matches!(
            name.as_str(),
            "host"
                | "content-length"
                | "transfer-encoding"
                | "connection"
                | "proxy-authorization"
                | "proxy-connection"
        ) {
            return Err(fail(format!(
                "Configured {label} header controls HTTP routing or framing"
            )));
        }
        let mut value = HeaderValue::from_str(value)
            .map_err(|_| fail(format!("Invalid configured {label} header value")))?;
        value.set_sensitive(true);
        headers.insert(name, value);
    }
    Ok(headers)
}

impl RpcEndpointConfig {
    pub fn validate(&self) -> Result<(Url, HeaderMap), EngineError> {
        let url = validate_endpoint_url(&self.url, "EVM RPC")?;
        let headers = validate_headers(&self.headers, "EVM RPC")?;
        Ok((url, headers))
    }

    pub fn validate_all(
        &self,
    ) -> Result<(Url, Url, Url, HeaderMap, HeaderMap, HeaderMap), EngineError> {
        let (rpc_url, rpc_headers) = self.validate()?;
        let bundler_url = match self.bundler_url.as_deref() {
            Some(raw) => validate_endpoint_url(raw, "bundler")?,
            None => rpc_url.clone(),
        };
        let paymaster_url = match self.paymaster_url.as_deref() {
            Some(raw) => validate_endpoint_url(raw, "paymaster")?,
            None => bundler_url.clone(),
        };
        // Only inherit RPC credentials across endpoints that share the same origin;
        // cross-origin bundler/paymaster endpoints must configure explicit headers.
        let bundler_headers = if !self.bundler_headers.is_empty() {
            validate_headers(&self.bundler_headers, "bundler")?
        } else if bundler_url.origin() == rpc_url.origin() {
            rpc_headers.clone()
        } else {
            HeaderMap::new()
        };
        let paymaster_headers = if !self.paymaster_headers.is_empty() {
            validate_headers(&self.paymaster_headers, "paymaster")?
        } else if paymaster_url.origin() == bundler_url.origin() {
            bundler_headers.clone()
        } else if paymaster_url.origin() == rpc_url.origin() {
            rpc_headers.clone()
        } else {
            HeaderMap::new()
        };
        Ok((
            rpc_url,
            bundler_url,
            paymaster_url,
            rpc_headers,
            bundler_headers,
            paymaster_headers,
        ))
    }
}

pub trait Chain: Send + Sync {
    fn chain_id(&self) -> u64;
    fn finality_policy(&self) -> FinalityPolicy {
        FinalityPolicy::Finalized
    }
    fn use_pending_for_preconfirmation(&self) -> bool {
        false
    }
    fn rpc_url(&self) -> Url;
    fn bundler_url(&self) -> Url;
    fn paymaster_url(&self) -> Url;

    fn provider(&self) -> &RootProvider;
    fn bundler_client(&self) -> &BundlerClient;
    fn paymaster_client(&self) -> &PaymasterClient;

    fn bundler_client_with_headers(&self, headers: HeaderMap) -> BundlerClient;
    fn paymaster_client_with_headers(&self, headers: HeaderMap) -> PaymasterClient;

    fn with_new_default_headers(&self, headers: HeaderMap) -> Self;
}

#[derive(Clone)]
pub struct ConfiguredChain {
    transport_builder: SharedClientTransportBuilder,

    chain_id: u64,
    use_pending_for_preconfirmation: bool,
    finality: FinalityPolicy,
    rpc_url: Url,
    bundler_url: Url,
    paymaster_url: Url,
    bundler_default_headers: HeaderMap,
    paymaster_default_headers: HeaderMap,

    /// Default clients (these also use the shared connection pool)
    pub bundler_client: BundlerClient,
    pub paymaster_client: PaymasterClient,
    pub provider: RootProvider,
}

fn merge_headers(base: &HeaderMap, overrides: &HeaderMap) -> HeaderMap {
    let mut merged = base.clone();
    for (name, value) in overrides {
        merged.insert(name, value.clone());
    }
    merged
}

impl Chain for ConfiguredChain {
    fn finality_policy(&self) -> FinalityPolicy {
        self.finality
    }

    fn use_pending_for_preconfirmation(&self) -> bool {
        self.use_pending_for_preconfirmation
    }

    fn chain_id(&self) -> u64 {
        self.chain_id
    }

    fn rpc_url(&self) -> Url {
        self.rpc_url.clone()
    }

    fn bundler_url(&self) -> Url {
        self.bundler_url.clone()
    }

    fn paymaster_url(&self) -> Url {
        self.paymaster_url.clone()
    }

    fn provider(&self) -> &RootProvider {
        &self.provider
    }

    fn bundler_client(&self) -> &BundlerClient {
        &self.bundler_client
    }

    fn paymaster_client(&self) -> &PaymasterClient {
        &self.paymaster_client
    }

    fn bundler_client_with_headers(&self, headers: HeaderMap) -> BundlerClient {
        let merged = merge_headers(&self.bundler_default_headers, &headers);
        let transport = self
            .transport_builder
            .with_headers(self.bundler_url.clone(), merged);
        let rpc_client = RpcClient::builder().transport(transport, false);
        BundlerClient { inner: rpc_client }
    }

    fn paymaster_client_with_headers(&self, headers: HeaderMap) -> PaymasterClient {
        let merged = merge_headers(&self.paymaster_default_headers, &headers);
        let transport = self
            .transport_builder
            .with_headers(self.paymaster_url.clone(), merged);
        let rpc_client = RpcClient::builder().transport(transport, false);
        PaymasterClient { inner: rpc_client }
    }

    fn with_new_default_headers(&self, headers: HeaderMap) -> Self {
        if headers.is_empty() {
            return self.to_owned();
        }
        let mut new_self = self.to_owned();
        new_self.bundler_default_headers = merge_headers(&self.bundler_default_headers, &headers);
        new_self.paymaster_default_headers =
            merge_headers(&self.paymaster_default_headers, &headers);
        new_self.bundler_client = self.bundler_client_with_headers(headers.clone());
        new_self.paymaster_client = self.paymaster_client_with_headers(headers);

        new_self
    }
}

impl ConfiguredChain {
    pub fn from_endpoint(
        chain_id: u64,
        endpoint: &RpcEndpointConfig,
        request_timeout: Duration,
        connect_timeout: Duration,
    ) -> Result<Self, EngineError> {
        if request_timeout.is_zero() || connect_timeout.is_zero() {
            return Err(EngineError::RpcConfigError {
                message: "RPC timeouts must be positive".into(),
            });
        }
        endpoint.finality.validate(chain_id)?;
        let (rpc_url, bundler_url, paymaster_url, rpc_headers, bundler_headers, paymaster_headers) =
            endpoint.validate_all()?;

        let reqwest_client = HttpClientBuilder::new()
            .timeout(request_timeout)
            .connect_timeout(connect_timeout)
            .redirect(alloy::transports::http::reqwest::redirect::Policy::none())
            .pool_idle_timeout(Duration::from_secs(90))
            .build()
            .map_err(|e| EngineError::RpcConfigError {
                message: format!("Failed to build HTTP client: {e}"),
            })?;

        let transport_builder = SharedClientTransportBuilder::new(reqwest_client);

        let paymaster_transport =
            transport_builder.with_headers(paymaster_url.clone(), paymaster_headers.clone());
        let bundler_transport =
            transport_builder.with_headers(bundler_url.clone(), bundler_headers.clone());

        let paymaster_rpc_client = RpcClient::builder().transport(paymaster_transport, false);
        let bundler_rpc_client = RpcClient::builder().transport(bundler_transport, false);

        Ok(Self {
            transport_builder: transport_builder.clone(),
            chain_id,
            finality: endpoint.finality,
            use_pending_for_preconfirmation: endpoint.use_pending_for_preconfirmation,
            rpc_url: rpc_url.clone(),
            bundler_default_headers: bundler_headers,
            paymaster_default_headers: paymaster_headers,
            bundler_client: BundlerClient {
                inner: bundler_rpc_client,
            },
            paymaster_client: PaymasterClient {
                inner: paymaster_rpc_client,
            },
            provider: ProviderBuilder::new()
                .disable_recommended_fillers()
                .connect_client(
                    RpcClient::builder()
                        .transport(transport_builder.with_headers(rpc_url, rpc_headers), false),
                ),
            bundler_url,
            paymaster_url,
        })
    }

    pub fn local_anvil() -> Result<Self, EngineError> {
        Self::from_endpoint(
            31337,
            &RpcEndpointConfig {
                url: "http://127.0.0.1:8545".into(),
                ..Default::default()
            },
            Duration::from_secs(30),
            Duration::from_secs(5),
        )
    }
}

pub trait ChainService {
    /// Verify the operator endpoint before starting a wallet cycle. Services
    /// without configured transports keep responsibility for their own routing.
    fn verify_chain_id(
        &self,
        _chain_id: u64,
    ) -> impl std::future::Future<Output = Result<(), EngineError>> + Send {
        std::future::ready(Ok(()))
    }

    fn get_chain(&self, chain_id: u64) -> Result<impl Chain + Clone, EngineError>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn legacy_thirdweb_rpc_credentials_preserve_canonical_identity_without_outbound_headers() {
        let configured: RpcCredentials = serde_json::from_value(json!("Configured")).unwrap();
        assert!(matches!(configured, RpcCredentials::Configured));
        assert_eq!(
            serde_json::to_value(&configured).unwrap(),
            json!("Configured")
        );
        assert!(configured.to_header_map().unwrap().is_empty());

        for payload in [
            json!({"Thirdweb": {"SecretKey": "legacy-secret-sentinel"}}),
            json!({
                "Thirdweb": {
                    "ClientIdServiceKey": {
                        "client_id": "legacy-client",
                        "service_key": "legacy-service-sentinel"
                    }
                }
            }),
            json!({
                "Thirdweb": {
                    "ClientIdServiceKey": {
                        "client_id": "legacy-client",
                        "ecosystem_id": "ecosystem.test",
                        "ecosystem_partner_id": "partner-1",
                        "service_key": "legacy-service-sentinel"
                    }
                }
            }),
        ] {
            let decoded: RpcCredentials = serde_json::from_value(payload.clone()).unwrap();
            assert!(matches!(decoded, RpcCredentials::LegacyThirdweb(_)));
            assert_eq!(
                serde_json::to_value(&decoded).unwrap(),
                payload,
                "canonical payload must remain identical for journal fingerprint verification"
            );
            assert!(decoded.to_header_map().unwrap().is_empty());
            let debug = format!("{decoded:?}");
            assert_eq!(debug, "Thirdweb([redacted])");
            assert!(!debug.contains("legacy-secret-sentinel"));
            assert!(!debug.contains("legacy-service-sentinel"));
        }

        // Canonical SQLite key order (alphabetical: client_id, ecosystem_id, ecosystem_partner_id, service_key)
        // must re-serialize in the exact pre-upgrade Redis struct field order
        // (client_id, service_key, ecosystem_id, ecosystem_partner_id) for queue rebuild byte equality.
        let canonical_sqlite = r#"{"Thirdweb":{"ClientIdServiceKey":{"client_id":"cid","ecosystem_id":"eco.id","ecosystem_partner_id":"partner","service_key":"sk"}}}"#;
        let expected_redis = r#"{"Thirdweb":{"ClientIdServiceKey":{"client_id":"cid","service_key":"sk","ecosystem_id":"eco.id","ecosystem_partner_id":"partner"}}}"#;
        let decoded: RpcCredentials = serde_json::from_str(canonical_sqlite).unwrap();
        assert_eq!(serde_json::to_string(&decoded).unwrap(), expected_redis);

        assert!(serde_json::from_value::<RpcCredentials>(json!({"Unknown": "x"})).is_err());
    }

    #[test]
    fn endpoint_headers_are_origin_scoped_and_preserved_across_empty_overrides() {
        let same_origin = RpcEndpointConfig {
            url: "https://rpc.example.com/v1".into(),
            bundler_url: Some("https://rpc.example.com/bundler".into()),
            paymaster_url: None,
            headers: BTreeMap::from([("authorization".into(), "Bearer rpc-secret".into())]),
            ..Default::default()
        };
        let (_, _, _, rpc_h, bundler_h, paymaster_h) = same_origin.validate_all().unwrap();
        assert_eq!(rpc_h["authorization"], "Bearer rpc-secret");
        assert_eq!(bundler_h["authorization"], "Bearer rpc-secret");
        assert_eq!(paymaster_h["authorization"], "Bearer rpc-secret");

        let cross_origin = RpcEndpointConfig {
            url: "https://rpc.example.com/v1".into(),
            bundler_url: Some("https://bundler.other.com/rpc".into()),
            paymaster_url: Some("https://paymaster.third.com/rpc".into()),
            headers: BTreeMap::from([("authorization".into(), "Bearer rpc-secret".into())]),
            paymaster_headers: BTreeMap::from([("x-api-key".into(), "pm-secret".into())]),
            ..Default::default()
        };
        let (_, _, _, rpc_h, bundler_h, paymaster_h) = cross_origin.validate_all().unwrap();
        assert_eq!(rpc_h["authorization"], "Bearer rpc-secret");
        assert!(
            !bundler_h.contains_key("authorization"),
            "RPC headers must not leak to a different bundler origin"
        );
        assert!(!paymaster_h.contains_key("authorization"));
        assert_eq!(paymaster_h["x-api-key"], "pm-secret");

        let chain = ConfiguredChain::from_endpoint(
            11155111,
            &same_origin,
            Duration::from_secs(5),
            Duration::from_secs(1),
        )
        .unwrap();
        let preserved =
            chain.with_new_default_headers(RpcCredentials::Configured.to_header_map().unwrap());
        assert_eq!(
            preserved.bundler_default_headers["authorization"],
            "Bearer rpc-secret"
        );
        assert_eq!(
            preserved.paymaster_default_headers["authorization"],
            "Bearer rpc-secret"
        );
    }
}
