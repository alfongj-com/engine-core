use alloy::{
    consensus::{EthereumTypedTransaction, TxEip4844Variant},
    dyn_abi::TypedData,
    eips::eip7702::SignedAuthorization,
    primitives::{Address, ChainId, U256},
    rpc::types::Authorization,
};
use serde::{Deserialize, Serialize};
use serde_json;
use std::time::Duration;
use thiserror::Error;

use crate::{auth::ThirdwebAuth, error::SerializableReqwestError};
use engine_aa_types::{UserOpError, VersionedUserOp};

/// Authentication token for IAW operations
pub type AuthToken = String;

/// Error types for IAW operations
#[derive(
    Error,
    Debug,
    Clone,
    serde::Serialize,
    serde::Deserialize,
    schemars::JsonSchema,
    utoipa::ToSchema,
)]
#[serde(tag = "type", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum IAWError {
    #[error("API error: {message}")]
    ApiError { message: String },
    #[error("Serialization error: {message}")]
    SerializationError { message: String },
    #[error("Network error: {error}")]
    NetworkError {
        #[from]
        error: SerializableReqwestError,
    },
    #[error("Authentication error: {0}")]
    AuthError(String),
    #[error("Thirdweb error: {0}")]
    ThirdwebError(#[from] crate::error::ThirdwebError),
    #[error("Unexpected error: {0}")]
    UnexpectedError(String),
    #[error("UserOp error: {0}")]
    UserOpError(#[from] UserOpError),
}

impl From<serde_json::Error> for IAWError {
    fn from(err: serde_json::Error) -> Self {
        IAWError::SerializationError {
            message: err.to_string(),
        }
    }
}

impl From<reqwest::Error> for IAWError {
    fn from(err: reqwest::Error) -> Self {
        IAWError::NetworkError {
            error: SerializableReqwestError::from(err),
        }
    }
}

/// Message format for signing operations
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub enum MessageFormat {
    #[default]
    Text,
    Hex,
}

/// Response data for message signing operations
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SignMessageData {
    pub signature: String,
}

/// Response data for typed data signing operations
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SignTypedDataData {
    pub signature: String,
}

/// Response data for transaction signing operations
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SignTransactionData {
    pub signature: String,
}

/// Response data for authorization signing operations
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SignAuthorizationData {
    pub signed_authorization: SignedAuthorization,
}

/// Response data for userop signing operations
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SignUserOpData {
    pub signature: String,
}

/// Response structure from the IAW sign-authorization API
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SignAuthorizationApiResponse {
    pub address: Address,
    pub chain_id: String,
    pub nonce: String,
    pub r: String,
    pub s: String,
    pub y_parity: String,
}

impl SignAuthorizationApiResponse {
    /// Convert the API response into a SignedAuthorization
    fn into_signed_authorization(self) -> Result<SignedAuthorization, IAWError> {
        // Parse the numeric fields
        let chain_id: u64 = self
            .chain_id
            .parse()
            .map_err(|e| IAWError::SerializationError {
                message: format!("Invalid chainId: {e}"),
            })?;

        let nonce: u64 = self
            .nonce
            .parse()
            .map_err(|e| IAWError::SerializationError {
                message: format!("Invalid nonce: {e}"),
            })?;

        let r: U256 = self.r.parse().map_err(|e| IAWError::SerializationError {
            message: format!("Invalid r value: {e}"),
        })?;

        let s: U256 = self.s.parse().map_err(|e| IAWError::SerializationError {
            message: format!("Invalid s value: {e}"),
        })?;

        let y_parity: bool = match self.y_parity.as_str() {
            "0" => false,
            "1" => true,
            _ => {
                return Err(IAWError::SerializationError {
                    message: format!("Invalid yParity value: {}", self.y_parity),
                });
            }
        };

        // Create the Authorization (from alloy::rpc::types)
        let authorization = Authorization {
            chain_id: U256::from(chain_id),
            address: self.address,
            nonce,
        };

        // Create the SignedAuthorization using the correct constructor
        let signed_authorization = SignedAuthorization::new_unchecked(
            authorization,
            if y_parity { 1u8 } else { 0u8 },
            r,
            s,
        );

        Ok(signed_authorization)
    }
}

/// Client for interacting with the IAW (In-App Wallet) service
#[derive(Clone)]
pub struct IAWClient {
    base_url: String,
    http_client: reqwest::Client,
}

impl IAWClient {
    /// Create a new IAWClient with the given base URL
    pub fn new(base_url: impl Into<String>) -> Result<Self, IAWError> {
        let http_client = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .connect_timeout(Duration::from_secs(10))
            .pool_idle_timeout(Duration::from_secs(90))
            .pool_max_idle_per_host(10)
            .http2_keep_alive_interval(Duration::from_secs(20))
            .http2_keep_alive_timeout(Duration::from_secs(5))
            .http2_keep_alive_while_idle(true)
            .build()
            .map_err(IAWError::from)?;

        Ok(Self {
            base_url: base_url.into(),
            http_client,
        })
    }

    /// Create a new IAWClient with a custom HTTP client
    pub fn with_http_client(base_url: impl Into<String>, http_client: reqwest::Client) -> Self {
        Self {
            base_url: base_url.into(),
            http_client,
        }
    }

    /// Build authentication headers for IAW service requests.
    fn build_headers(
        auth_token: &str,
        thirdweb_auth: &ThirdwebAuth,
    ) -> Result<reqwest::header::HeaderMap, IAWError> {
        let mut headers = thirdweb_auth.to_header_map()?;
        let mut auth_header = reqwest::header::HeaderValue::from_str(&format!(
            "Bearer embedded-wallet-token:{auth_token}"
        ))
        .map_err(|_| IAWError::AuthError("Invalid auth token format".to_string()))?;
        auth_header.set_sensitive(true);
        headers.insert(reqwest::header::AUTHORIZATION, auth_header);
        Ok(headers)
    }

    async fn post_json<T: Serialize + ?Sized>(
        &self,
        endpoint: &str,
        action: &str,
        auth_token: &str,
        thirdweb_auth: &ThirdwebAuth,
        payload: &T,
    ) -> Result<reqwest::Response, IAWError> {
        let headers = Self::build_headers(auth_token, thirdweb_auth)?;
        let url = format!("{}/api/v1/enclave-wallet/{endpoint}", self.base_url);
        let response = self
            .http_client
            .post(&url)
            .headers(headers)
            .json(payload)
            .send()
            .await?;

        if !response.status().is_success() {
            return Err(IAWError::ApiError {
                message: format!("Failed to {action} - {}", response.status()),
            });
        }

        Ok(response)
    }

    async fn post_signature<T: Serialize + ?Sized>(
        &self,
        endpoint: &str,
        action: &str,
        auth_token: &str,
        thirdweb_auth: &ThirdwebAuth,
        payload: &T,
    ) -> Result<String, IAWError> {
        let response = self
            .post_json(endpoint, action, auth_token, thirdweb_auth, payload)
            .await?;
        let signed_response: SignatureResponse = response.json().await?;
        extract_signature(signed_response)
    }

    /// Sign a message with an EOA
    pub async fn sign_message(
        &self,
        auth_token: &AuthToken,
        thirdweb_auth: &ThirdwebAuth,
        message: &str,
        _from: Address,
        _chain_id: Option<ChainId>,
        format: Option<MessageFormat>,
    ) -> Result<SignMessageData, IAWError> {
        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct MessagePayload<'a> {
            message: &'a str,
            is_raw: bool,
        }
        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct Request<'a> {
            message_payload: MessagePayload<'a>,
        }

        let is_raw = match format.unwrap_or_default() {
            MessageFormat::Hex => true,
            MessageFormat::Text => false,
        };
        let payload = Request {
            message_payload: MessagePayload { message, is_raw },
        };
        let signature = self
            .post_signature(
                "sign-message",
                "sign message",
                auth_token,
                thirdweb_auth,
                &payload,
            )
            .await?;

        Ok(SignMessageData { signature })
    }

    /// Sign a typed data structure with an EOA
    pub async fn sign_typed_data(
        &self,
        auth_token: &AuthToken,
        thirdweb_auth: &ThirdwebAuth,
        typed_data: &TypedData,
        _from: Address,
    ) -> Result<SignTypedDataData, IAWError> {
        let signature = self
            .post_signature(
                "sign-typed-data",
                "sign typed data",
                auth_token,
                thirdweb_auth,
                typed_data,
            )
            .await?;

        Ok(SignTypedDataData { signature })
    }

    /// Sign a transaction with an EOA
    pub async fn sign_transaction(
        &self,
        auth_token: &AuthToken,
        thirdweb_auth: &ThirdwebAuth,
        transaction: &EthereumTypedTransaction<TxEip4844Variant>,
    ) -> Result<SignTransactionData, IAWError> {
        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct Request<'a> {
            transaction_payload: &'a EthereumTypedTransaction<TxEip4844Variant>,
        }

        let payload = Request {
            transaction_payload: transaction,
        };
        let signature = self
            .post_signature(
                "sign-transaction",
                "sign transaction",
                auth_token,
                thirdweb_auth,
                &payload,
            )
            .await?;

        Ok(SignTransactionData { signature })
    }

    /// Sign an authorization with an EOA
    pub async fn sign_authorization(
        &self,
        auth_token: &AuthToken,
        thirdweb_auth: &ThirdwebAuth,
        _from: Address,
        authorization: &Authorization,
    ) -> Result<SignAuthorizationData, IAWError> {
        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct Request {
            address: Address,
            chain_id: U256,
            nonce: String,
        }

        let payload = Request {
            address: authorization.address,
            chain_id: authorization.chain_id,
            nonce: authorization.nonce.to_string(),
        };
        let response = self
            .post_json(
                "sign-authorization",
                "sign authorization",
                auth_token,
                thirdweb_auth,
                &payload,
            )
            .await?;

        let body = response.bytes().await?;
        let api_response: SignAuthorizationApiResponse =
            serde_json::from_slice(&body).map_err(|e| IAWError::SerializationError {
                message: format!("Failed to parse sign authorization response: {e}"),
            })?;

        let signed_authorization = api_response.into_signed_authorization()?;

        Ok(SignAuthorizationData {
            signed_authorization,
        })
    }

    /// Sign a user operation with an EOA
    pub async fn sign_userop(
        &self,
        auth_token: AuthToken,
        thirdweb_auth: ThirdwebAuth,
        userop: VersionedUserOp,
        entrypoint: Address,
        _from: Address,
        chain_id: ChainId,
    ) -> Result<SignUserOpData, IAWError> {
        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct UserOpMessagePayload<'a> {
            message: &'a str,
            is_raw: bool,
            chain_id: ChainId,
            original_message: String,
        }
        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct Request<'a> {
            message_payload: UserOpMessagePayload<'a>,
        }

        let hash = userop.hash_with_custom_entrypoint(chain_id, entrypoint)?;
        let userop_hash = format!("{hash:#x}");
        tracing::info!("Computed userop hash: {}", userop_hash);

        let payload = Request {
            message_payload: UserOpMessagePayload {
                message: &userop_hash,
                is_raw: true,
                chain_id,
                original_message: serde_json::to_string(&userop).map_err(|e| {
                    IAWError::SerializationError {
                        message: e.to_string(),
                    }
                })?,
            },
        };
        let signature = self
            .post_signature(
                "sign-message",
                "sign userop",
                &auth_token,
                &thirdweb_auth,
                &payload,
            )
            .await?;

        Ok(SignUserOpData { signature })
    }
}

#[derive(Deserialize)]
struct SignatureResponse {
    signature: Option<serde_json::Value>,
}

fn extract_signature(response: SignatureResponse) -> Result<String, IAWError> {
    response
        .signature
        .and_then(|v| match v {
            serde_json::Value::String(s) => Some(s),
            _ => None,
        })
        .ok_or_else(|| IAWError::ApiError {
            message: "No signature in response".to_string(),
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_headers_marks_authorization_sensitive() {
        let headers = IAWClient::build_headers(
            "my-wallet-token",
            &ThirdwebAuth::SecretKey("my-secret".into()),
        )
        .unwrap();
        let auth = headers
            .get(reqwest::header::AUTHORIZATION)
            .expect("Authorization header should be set");
        assert_eq!(
            auth.to_str().unwrap(),
            "Bearer embedded-wallet-token:my-wallet-token"
        );
        assert!(auth.is_sensitive());
    }

    #[test]
    fn extract_signature_maps_non_string_and_missing_values_to_api_error() {
        let valid: SignatureResponse =
            serde_json::from_str(r#"{"signature":"0xdeadbeef"}"#).unwrap();
        assert_eq!(extract_signature(valid).unwrap(), "0xdeadbeef");

        for body in [
            r#"{"signature":123}"#,
            r#"{"signature":null}"#,
            r#"{"signature":{}}"#,
            r#"{}"#,
        ] {
            let parsed: SignatureResponse = serde_json::from_str(body).unwrap();
            assert!(
                matches!(extract_signature(parsed), Err(IAWError::ApiError { .. })),
                "expected ApiError for body {body}"
            );
        }
    }
}
