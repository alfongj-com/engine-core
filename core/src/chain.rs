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

#[derive(Clone, Default, Serialize, Deserialize)]
pub enum RpcCredentials {
    /// Use an operator-configured EVM endpoint; carries no provider credential.
    #[default]
    Configured,
}

impl fmt::Debug for RpcCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Configured => f.write_str("Configured"),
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

impl RpcEndpointConfig {
    pub fn validate(&self) -> Result<(Url, HeaderMap), EngineError> {
        let fail = |message: &str| EngineError::RpcConfigError {
            message: message.into(),
        };
        let url = validate_endpoint_url(&self.url, "EVM RPC")?;
        let mut headers = HeaderMap::new();
        for (name, value) in &self.headers {
            let name =
                alloy::transports::http::reqwest::header::HeaderName::from_bytes(name.as_bytes())
                    .map_err(|_| fail("Invalid configured EVM RPC header name"))?;
            if matches!(
                name.as_str(),
                "host"
                    | "content-length"
                    | "transfer-encoding"
                    | "connection"
                    | "proxy-authorization"
                    | "proxy-connection"
            ) {
                return Err(fail(
                    "Configured EVM RPC header controls HTTP routing or framing",
                ));
            }
            let mut value = HeaderValue::from_str(value)
                .map_err(|_| fail("Invalid configured EVM RPC header value"))?;
            value.set_sensitive(true);
            headers.insert(name, value);
        }
        Ok((url, headers))
    }

    pub fn validate_all(&self) -> Result<(Url, Url, Url, HeaderMap), EngineError> {
        let (rpc_url, headers) = self.validate()?;
        let bundler_url = match self.bundler_url.as_deref() {
            Some(raw) => validate_endpoint_url(raw, "bundler")?,
            None => rpc_url.clone(),
        };
        let paymaster_url = match self.paymaster_url.as_deref() {
            Some(raw) => validate_endpoint_url(raw, "paymaster")?,
            None => bundler_url.clone(),
        };
        Ok((rpc_url, bundler_url, paymaster_url, headers))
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

    /// Default clients (these also use the shared connection pool)
    pub bundler_client: BundlerClient,
    pub paymaster_client: PaymasterClient,
    pub provider: RootProvider,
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
        let transport = self
            .transport_builder
            .with_headers(self.bundler_url.clone(), headers);
        let rpc_client = RpcClient::builder().transport(transport, false);
        BundlerClient { inner: rpc_client }
    }

    fn paymaster_client_with_headers(&self, headers: HeaderMap) -> PaymasterClient {
        let transport = self
            .transport_builder
            .with_headers(self.paymaster_url.clone(), headers);
        let rpc_client = RpcClient::builder().transport(transport, false);
        PaymasterClient { inner: rpc_client }
    }

    fn with_new_default_headers(&self, headers: HeaderMap) -> Self {
        let mut new_self = self.to_owned();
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
        let (rpc_url, bundler_url, paymaster_url, rpc_headers) = endpoint.validate_all()?;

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
            transport_builder.with_headers(paymaster_url.clone(), rpc_headers.clone());
        let bundler_transport =
            transport_builder.with_headers(bundler_url.clone(), rpc_headers.clone());

        let paymaster_rpc_client = RpcClient::builder().transport(paymaster_transport, false);
        let bundler_rpc_client = RpcClient::builder().transport(bundler_transport, false);

        Ok(Self {
            transport_builder: transport_builder.clone(),
            chain_id,
            finality: endpoint.finality,
            use_pending_for_preconfirmation: endpoint.use_pending_for_preconfirmation,
            rpc_url: rpc_url.clone(),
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
    fn get_chain(&self, chain_id: u64) -> Result<impl Chain + Clone, EngineError>;
}
