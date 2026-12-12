use alloy::{
    rpc::json_rpc::{RequestPacket, Response, ResponsePacket, ResponsePayload},
    transports::{
        TransportError, TransportErrorKind, TransportFut, TransportResult, http::reqwest,
    },
};
use std::{fmt, task};
use tower::Service;
use tracing::{Instrument, debug, debug_span};

/// Engine methods return bounded transaction/receipt data. Reject unexpectedly
/// large provider responses before retaining their entire body in memory.
const MAX_RPC_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

/// Endpoint paths, queries, userinfo and even subdomains may contain credentials.
/// Chain IDs identify the destination in diagnostics without exposing its URL.
pub fn diagnostic_url(url: &reqwest::Url) -> String {
    format!("{}://[redacted]", url.scheme())
}

fn push_url_secret_variants(secrets: &mut Vec<String>, value: &str) {
    secrets.push(value.to_owned());
    // Path/userinfo percent decoding preserves '+'. Query form decoding is
    // collected separately because it also interprets '+' as a space.
    secrets.push(
        percent_encoding::percent_decode_str(value)
            .decode_utf8_lossy()
            .into_owned(),
    );
}

/// Numeric chain IDs and conventional RPC/version routes are public routing
/// data. Treating `1`, `10` or `v2` as a credential corrupts unrelated messages
/// and encoded revert bytes. Explicit header/query/userinfo secrets still win.
fn is_public_route(value: &str) -> bool {
    let decoded = percent_encoding::percent_decode_str(value).decode_utf8_lossy();
    let value = decoded.as_ref();
    let is_number = |part: &str| !part.is_empty() && part.bytes().all(|c| c.is_ascii_digit());
    is_number(value)
        || matches!(
            value,
            "rpc" | "bundler" | "paymaster" | "api" | "eth" | "evm" | "mainnet" | "testnet"
        )
        || value.strip_prefix('v').is_some_and(is_number)
}

struct TransportInner {
    client: reqwest::Client,
    url: reqwest::Url,
    custom_headers: reqwest::header::HeaderMap,
    redaction_secrets: std::sync::OnceLock<Box<[String]>>,
}

impl TransportInner {
    fn redaction_secrets(&self) -> &[String] {
        self.redaction_secrets.get_or_init(|| {
            let mut secrets = vec![self.url.as_str().to_owned()];
            // Some RPC services put an API key in a subdomain, and may echo only
            // that label in an error rather than the complete endpoint URL.
            if let Some(host) = self.url.host_str() {
                secrets.push(host.to_owned());
            }
            if let Some(domain) = self.url.domain() {
                let labels: Vec<_> = domain.split('.').collect();
                secrets.extend(
                    labels[..labels.len().saturating_sub(2)]
                        .iter()
                        .filter(|label| !is_public_route(label))
                        .map(|label| (*label).to_owned()),
                );
            }
            for segment in self.url.path_segments().into_iter().flatten() {
                // URL path segments remain percent-encoded, while providers may
                // echo their decoded routing/key value.
                if !is_public_route(segment) {
                    push_url_secret_variants(&mut secrets, segment);
                }
            }
            if let Some(query) = self.url.query() {
                for pair in query.split('&') {
                    if let Some((_, value)) = pair.split_once('=') {
                        push_url_secret_variants(&mut secrets, value);
                    }
                }
            }
            secrets.extend(self.url.query_pairs().map(|(_, value)| value.into_owned()));
            push_url_secret_variants(&mut secrets, self.url.username());
            if let Some(password) = self.url.password() {
                push_url_secret_variants(&mut secrets, password);
            }
            for value in self.custom_headers.values() {
                if let Ok(value) = value.to_str() {
                    secrets.push(value.to_owned());
                    // Protect a bearer token even if the endpoint omits the scheme when echoing it.
                    if let Some((scheme, token)) = value.split_once(char::is_whitespace) {
                        if scheme.eq_ignore_ascii_case("bearer") {
                            secrets.push(token.trim().to_owned());
                        }
                    }
                }
            }
            secrets.retain(|value| !value.is_empty());
            // Sort longest-first while preserving discovery order among equal-length secrets.
            secrets.sort_by(|a, b| b.len().cmp(&a.len()));
            let mut deduped = Vec::with_capacity(secrets.len());
            for secret in secrets {
                if !deduped.contains(&secret) {
                    deduped.push(secret);
                }
            }
            deduped.into_boxed_slice()
        })
    }
}

/// Shared HTTP connection pool with request-scoped headers. Credentials are never
/// installed as client defaults, so one service cannot inherit another's headers.
#[derive(Clone)]
pub struct HeaderInjectingTransport {
    inner: std::sync::Arc<TransportInner>,
}

impl fmt::Debug for HeaderInjectingTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HeaderInjectingTransport")
            .field("endpoint", &diagnostic_url(&self.inner.url))
            .field("headers", &"[redacted]")
            .finish()
    }
}

impl HeaderInjectingTransport {
    pub fn new(
        client: reqwest::Client,
        url: reqwest::Url,
        mut headers: reqwest::header::HeaderMap,
    ) -> Self {
        for value in headers.values_mut() {
            value.set_sensitive(true);
        }
        Self {
            inner: std::sync::Arc::new(TransportInner {
                client,
                url,
                custom_headers: headers,
                redaction_secrets: std::sync::OnceLock::new(),
            }),
        }
    }

    pub fn with_auth(
        client: reqwest::Client,
        url: reqwest::Url,
        client_id: &str,
        secret_key: &str,
    ) -> Result<Self, reqwest::header::InvalidHeaderValue> {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("x-client-id", client_id.parse()?);
        headers.insert("x-secret-key", secret_key.parse()?);
        Ok(Self::new(client, url, headers))
    }

    fn redact(&self, text: &str) -> String {
        let secrets = self.inner.redaction_secrets();
        let mut result = std::borrow::Cow::Borrowed(text);
        for secret in secrets {
            if result.contains(secret.as_str()) {
                result = std::borrow::Cow::Owned(result.replace(secret.as_str(), "[redacted]"));
            }
        }
        result.into_owned()
    }

    fn redact_response(&self, response: &mut Response) {
        if let ResponsePayload::Failure(error) = &mut response.payload {
            error.message = self.redact(&error.message).into();
            if let Some(data) = &error.data {
                // Decode before redaction so JSON escaping cannot hide a credential.
                if let Ok(mut value) = serde_json::from_str::<serde_json::Value>(data.get()) {
                    self.redact_json(&mut value);
                    error.data = serde_json::value::to_raw_value(&value).ok();
                } else {
                    error.data = None;
                }
            }
        }
    }

    fn redact_json(&self, value: &mut serde_json::Value) {
        match value {
            serde_json::Value::String(text) => *text = self.redact(text),
            serde_json::Value::Array(items) => {
                items.iter_mut().for_each(|item| self.redact_json(item))
            }
            serde_json::Value::Object(fields) => {
                // Keys may also contain echoed credentials.
                let old = std::mem::take(fields);
                for (key, mut value) in old {
                    self.redact_json(&mut value);
                    fields.insert(self.redact(&key), value);
                }
            }
            _ => {}
        }
    }

    async fn do_request(self, req: RequestPacket) -> TransportResult<ResponsePacket> {
        let mut resp = self
            .inner
            .client
            .post(self.inner.url.clone())
            .json(&req)
            .headers(self.inner.custom_headers.clone())
            .send()
            .await
            .map_err(|error| TransportErrorKind::custom(error.without_url()))?;
        let status = resp.status();
        debug!(?status, "RPC HTTP response");
        // HTTP error pages frequently echo credential-bearing request URLs.
        if !status.is_success() {
            return Err(TransportErrorKind::http_error(
                status.as_u16(),
                "RPC response body withheld".into(),
            ));
        }
        let too_large = || {
            TransportErrorKind::custom(std::io::Error::other(
                "RPC response exceeded the 16 MiB limit; body withheld",
            ))
        };
        if resp
            .content_length()
            .is_some_and(|length| length > MAX_RPC_RESPONSE_BYTES as u64)
        {
            return Err(too_large());
        }
        let mut body = Vec::new();
        while let Some(chunk) = resp
            .chunk()
            .await
            .map_err(|error| TransportErrorKind::custom(error.without_url()))?
        {
            if chunk.len() > MAX_RPC_RESPONSE_BYTES - body.len() {
                return Err(too_large());
            }
            body.extend_from_slice(&chunk);
        }
        let mut response: ResponsePacket = serde_json::from_slice(&body).map_err(|_| {
            // serde's own diagnostic can echo a malformed string from the body.
            let error: serde_json::Error = serde::de::Error::custom("Invalid RPC response");
            TransportError::deser_err(error, "RPC response body withheld")
        })?;
        match &mut response {
            ResponsePacket::Single(item) => self.redact_response(item),
            ResponsePacket::Batch(items) => {
                items.iter_mut().for_each(|item| self.redact_response(item))
            }
        }
        Ok(response)
    }
}

impl Service<RequestPacket> for HeaderInjectingTransport {
    type Response = ResponsePacket;
    type Error = TransportError;
    type Future = TransportFut<'static>;

    fn poll_ready(&mut self, _cx: &mut task::Context<'_>) -> task::Poll<Result<(), Self::Error>> {
        task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: RequestPacket) -> Self::Future {
        Box::pin(
            self.clone()
                .do_request(req)
                .instrument(debug_span!("RPC HTTP request")),
        )
    }
}

#[derive(Clone)]
pub struct SharedClientTransportBuilder {
    shared_client: reqwest::Client,
}

impl fmt::Debug for SharedClientTransportBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedClientTransportBuilder")
            .finish_non_exhaustive()
    }
}

impl SharedClientTransportBuilder {
    pub fn new(client: reqwest::Client) -> Self {
        Self {
            shared_client: client,
        }
    }

    pub fn with_headers(
        &self,
        url: reqwest::Url,
        headers: reqwest::header::HeaderMap,
    ) -> HeaderInjectingTransport {
        HeaderInjectingTransport::new(self.shared_client.clone(), url, headers)
    }

    pub fn default_transport(&self, url: reqwest::Url) -> HeaderInjectingTransport {
        self.with_headers(url, reqwest::header::HeaderMap::new())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_redaction_protects_bearer_tokens_and_credential_subdomains() {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("authorization", "bEaReR private-token".parse().unwrap());
        let transport = HeaderInjectingTransport::new(
            reqwest::Client::new(),
            "https://private-subdomain.rpc.example/keypath?token=query-secret"
                .parse()
                .unwrap(),
            headers,
        );
        let message =
            transport.redact("nonce too low: private-subdomain private-token keypath query-secret");
        assert!(message.starts_with("nonce too low:"));
        for secret in [
            "private-subdomain",
            "private-token",
            "keypath",
            "query-secret",
        ] {
            assert!(!message.contains(secret), "credential fragment leaked");
        }
        // An IP's individual octets are not secret labels. Replacing them would
        // corrupt ordinary nonce/fee diagnostics and revert data.
        let local = HeaderInjectingTransport::new(
            reqwest::Client::new(),
            "http://127.0.0.1:8788".parse().unwrap(),
            reqwest::header::HeaderMap::new(),
        );
        assert_eq!(
            local.redact("nonce too low: expected 10"),
            "nonce too low: expected 10"
        );
    }

    #[test]
    fn error_redaction_protects_encoded_and_decoded_path_credentials() {
        let transport = HeaderInjectingTransport::new(
            reqwest::Client::new(),
            "https://rpc.example/api%2Fsecret/key%20with+plus/%E2%98%83"
                .parse()
                .unwrap(),
            reqwest::header::HeaderMap::new(),
        );
        let mut response: Response = serde_json::from_value(serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "error": {
                "code": -32000,
                "message": "nonce too low: api/secret api%2Fsecret key with+plus key%20with+plus ☃ %E2%98%83",
                "data": {"api/secret": ["key with+plus", {"nested": "☃"}]}
            }
        })).unwrap();

        transport.redact_response(&mut response);

        let ResponsePayload::Failure(error) = response.payload else {
            panic!("expected RPC error");
        };
        assert_eq!(error.code, -32000);
        assert_eq!(
            error.message,
            "nonce too low: [redacted] [redacted] [redacted] [redacted] [redacted] [redacted]"
        );
        let data: serde_json::Value = serde_json::from_str(error.data.unwrap().get()).unwrap();
        assert_eq!(
            data,
            serde_json::json!({"[redacted]": ["[redacted]", {"nested": "[redacted]"}]})
        );
    }

    #[test]
    fn error_redaction_protects_raw_and_decoded_userinfo_and_query_values() {
        let transport = HeaderInjectingTransport::new(
            reqwest::Client::new(),
            "https://operator%40engine:pass%2Fword+plus@rpc.example/?key=opaque%2Fquery%2Bpart+with%20space"
                .parse()
                .unwrap(),
            reqwest::header::HeaderMap::new(),
        );
        let credentials = [
            "operator%40engine",
            "operator@engine",
            "pass%2Fword+plus",
            "pass/word+plus",
            "opaque%2Fquery%2Bpart+with%20space",
            "opaque/query+part+with space",
            "opaque/query+part with space",
        ];
        let mut response: Response = serde_json::from_value(serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "error": {
                "code": -32000,
                "message": format!("authentication failed: {}", credentials.join(" | ")),
                "data": {"opaque%2Fquery%2Bpart+with%20space": {"operator@engine": "pass/word+plus"}}
            }
        })).unwrap();

        transport.redact_response(&mut response);

        let ResponsePayload::Failure(error) = response.payload else {
            panic!("expected RPC error");
        };
        assert_eq!(error.code, -32000);
        assert_eq!(
            error.message,
            format!("authentication failed: {}", ["[redacted]"; 7].join(" | "))
        );
        let data: serde_json::Value = serde_json::from_str(error.data.unwrap().get()).unwrap();
        assert_eq!(
            data,
            serde_json::json!({"[redacted]": {"[redacted]": "[redacted]"}})
        );
    }

    #[test]
    fn url_redaction_preserves_success_payloads_and_revert_bytes() {
        let transport = HeaderInjectingTransport::new(
            reqwest::Client::new(),
            "https://operator%40engine:pass%2Fword+plus@rpc.example/api%2Fsecret?key=opaque%2Fquery"
                .parse()
                .unwrap(),
            reqwest::header::HeaderMap::new(),
        );
        // Successful results can legitimately contain arbitrary strings. Only
        // RPC error diagnostics are redacted, never successful contract output.
        let mut success: Response = serde_json::from_str(
            r#"{"jsonrpc":"2.0","id":1,"result":{"value":"api/secret","encoded":"api%2Fsecret","userinfo":"operator@engine pass/word+plus","query":"opaque/query opaque%2Fquery"}}"#,
        )
        .unwrap();
        let original_success = serde_json::to_string(&success).unwrap();
        transport.redact_response(&mut success);
        assert_eq!(serde_json::to_string(&success).unwrap(), original_success);

        // Solidity Panic(uint256), code 0x11: callers need these exact bytes to
        // classify the revert rather than a changed or discarded error payload.
        let revert_bytes =
            "0x4e487b710000000000000000000000000000000000000000000000000000000000000011";
        let mut reverted: Response = serde_json::from_value(serde_json::json!({
            "jsonrpc": "2.0",
            "id": 2,
            "error": {"code": 3, "message": "execution reverted", "data": revert_bytes}
        }))
        .unwrap();
        let original_revert = serde_json::to_string(&reverted).unwrap();
        transport.redact_response(&mut reverted);
        assert_eq!(serde_json::to_string(&reverted).unwrap(), original_revert);
    }

    #[test]
    fn public_routes_do_not_corrupt_revert_data_or_numeric_diagnostics() {
        let revert = "0x4e487b710000000000000000000000000000000000000000000000000000000000000011";
        for url in [
            "https://1.rpc.thirdweb.com/v2",
            "https://1.bundler.thirdweb.com/v2",
            "https://10.rpc.example/1/10/v2",
            "https://10.rpc.example/%31/%31%30/%76%32",
            "https://rpc.example/api/v1",
        ] {
            let transport = HeaderInjectingTransport::new(
                reqwest::Client::new(),
                url.parse().unwrap(),
                reqwest::header::HeaderMap::new(),
            );
            let mut response: Response = serde_json::from_value(serde_json::json!({
                "jsonrpc":"2.0", "id":1,
                "error":{"code":3,"message":"execution reverted: rpc v2 nonce 1 below 10","data":{"data":revert}}
            }))
            .unwrap();
            let before = serde_json::to_string(&response).unwrap();
            transport.redact_response(&mut response);
            assert_eq!(serde_json::to_string(&response).unwrap(), before, "{url}");
            let ResponsePayload::Failure(error) = response.payload else {
                panic!("expected RPC error");
            };
            assert_eq!(error.as_revert_data().unwrap().to_string(), revert, "{url}");
        }
    }

    #[test]
    fn public_route_exemption_never_applies_to_explicit_credentials() {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("authorization", "Bearer v2".parse().unwrap());
        let transport = HeaderInjectingTransport::new(
            reqwest::Client::new(),
            "https://rpc.example/1?key=rpc".parse().unwrap(),
            headers,
        );
        assert_eq!(
            transport.redact("credentials: rpc v2"),
            "credentials: [redacted] [redacted]"
        );
    }

    #[test]
    fn equal_length_overlapping_secrets_preserve_discovery_order() {
        // Path segment `zzz123` is discovered before query value `123aaa` (both length 6).
        // On the overlapping string `zzz123aaa`, discovery order redacts `zzz123` first.
        let transport = HeaderInjectingTransport::new(
            reqwest::Client::new(),
            "https://rpc.example/zzz123?token=123aaa".parse().unwrap(),
            reqwest::header::HeaderMap::new(),
        );
        assert_eq!(transport.redact("zzz123aaa"), "[redacted]aaa");
    }
}
