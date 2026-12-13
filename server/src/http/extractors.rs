use aws_arn::known;
use axum::{
    Json,
    extract::{FromRequestParts, rejection::JsonRejection},
    http::request::Parts,
};
use engine_core::{
    chain::RpcCredentials,
    credentials::{AwsKmsCredential, KmsClientCache, SigningCredential},
    error::EngineError,
};
use thirdweb_core::auth::ThirdwebAuth;

use crate::http::{error::ApiEngineError, server::EngineServerState};

// Header name constants
const HEADER_THIRDWEB_SECRET_KEY: &str = "x-thirdweb-secret-key";
const HEADER_THIRDWEB_CLIENT_ID: &str = "x-thirdweb-client-id";
const HEADER_THIRDWEB_SERVICE_KEY: &str = "x-thirdweb-service-key";
const HEADER_WALLET_ACCESS_TOKEN: &str = "x-wallet-access-token";
const HEADER_AWS_KMS_ARN: &str = "x-aws-kms-arn";
const HEADER_AWS_ACCESS_KEY_ID: &str = "x-aws-access-key-id";
const HEADER_AWS_SECRET_ACCESS_KEY: &str = "x-aws-secret-access-key";
const HEADER_ENGINE_ACCESS_TOKEN: &str = "x-engine-access-token";
const HEADER_DIAGNOSTIC_ACCESS_PASSWORD: &str = "x-diagnostic-access-password";
const HEADER_ECOSYSTEM_ID: &str = "x-ecosystem-id";
const HEADER_ECOSYSTEM_PARTNER_ID: &str = "x-ecosystem-partner-id";

fn extract_ecosystem_headers(parts: &Parts) -> (Option<String>, Option<String>) {
    let ecosystem_id = parts
        .headers
        .get(HEADER_ECOSYSTEM_ID)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let ecosystem_partner_id = parts
        .headers
        .get(HEADER_ECOSYSTEM_PARTNER_ID)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    (ecosystem_id, ecosystem_partner_id)
}

/// Extractor for RPC credentials from headers
pub struct RpcCredentialsExtractor(pub RpcCredentials);

impl<S> FromRequestParts<S> for RpcCredentialsExtractor
where
    S: Send + Sync,
{
    type Rejection = ApiEngineError;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        // try secret key first
        let secret_key = parts
            .headers
            .get(HEADER_THIRDWEB_SECRET_KEY)
            .and_then(|v| v.to_str().ok());

        if let Some(secret_key) = secret_key {
            return Ok(RpcCredentialsExtractor(RpcCredentials::Thirdweb(
                ThirdwebAuth::SecretKey(secret_key.to_string()),
            )));
        }

        // Configured provider access uses the same authenticated operator token.
        // Do not require the EVM key here: the signing extractor validates its own backend.
        if !parts.headers.contains_key(HEADER_THIRDWEB_CLIENT_ID)
            && !parts.headers.contains_key(HEADER_THIRDWEB_SERVICE_KEY)
            && let Some(provided) =
                SigningCredentialsExtractor::get_header_value(parts, "x-engine-signing-token")
        {
            verify_environment_token(
                &std::env::var("ENGINE_SIGNING_TOKEN").unwrap_or_default(),
                provided,
            )?;
            return Ok(Self(RpcCredentials::Configured));
        }

        // if not, try client id and service key
        let client_id = parts
            .headers
            .get(HEADER_THIRDWEB_CLIENT_ID)
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| {
                ApiEngineError(EngineError::ValidationError {
                    message: "Missing x-thirdweb-client-id header".to_string(),
                })
            })?;

        let service_key = parts
            .headers
            .get(HEADER_THIRDWEB_SERVICE_KEY)
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| {
                ApiEngineError(EngineError::ValidationError {
                    message: "Missing x-thirdweb-service-key header".to_string(),
                })
            })?;

        let (ecosystem_id, ecosystem_partner_id) = extract_ecosystem_headers(parts);

        Ok(RpcCredentialsExtractor(RpcCredentials::Thirdweb(
            ThirdwebAuth::ClientIdServiceKey(thirdweb_core::auth::ThirdwebClientIdAndServiceKey {
                client_id: client_id.to_string(),
                service_key: service_key.to_string(),
                ecosystem_id,
                ecosystem_partner_id,
            }),
        )))
    }
}

/// Extractor for optional RPC credentials from headers
pub struct OptionalRpcCredentialsExtractor(pub Option<RpcCredentials>);

impl<S> FromRequestParts<S> for OptionalRpcCredentialsExtractor
where
    S: Send + Sync,
{
    type Rejection = ApiEngineError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        match RpcCredentialsExtractor::from_request_parts(parts, state).await {
            Ok(RpcCredentialsExtractor(creds)) => Ok(OptionalRpcCredentialsExtractor(Some(creds))),
            Err(_) => Ok(OptionalRpcCredentialsExtractor(None)),
        }
    }
}

/// Extractor for signing credentials from headers
pub struct SigningCredentialsExtractor(pub SigningCredential);

impl FromRequestParts<EngineServerState> for SigningCredentialsExtractor {
    type Rejection = ApiEngineError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &EngineServerState,
    ) -> Result<Self, Self::Rejection> {
        reject_ambiguous_signer_headers(parts)?;
        if parts.headers.contains_key("x-engine-signing-token") {
            let provided =
                Self::get_header_value(parts, "x-engine-signing-token").unwrap_or_default();
            let configured = std::env::var("ENGINE_SIGNING_TOKEN").unwrap_or_default();
            verify_environment_token(&configured, provided)?;
            return Ok(Self(SigningCredential::environment()?));
        }

        // Possessing arbitrary provider header strings is not Engine access.
        // Gate legacy backends before parsing them or admitting durable work.
        verify_access_token(
            &std::env::var("ENGINE_ACCESS_TOKEN").unwrap_or_default(),
            Self::get_header_value(parts, HEADER_ENGINE_ACCESS_TOKEN).unwrap_or_default(),
        )?;

        // Try AWS KMS credentials first (with cache)
        if let Some(aws_kms) =
            Self::try_extract_aws_kms_with_cache(parts, state.kms_client_cache.clone())?
        {
            return Ok(SigningCredentialsExtractor(SigningCredential::AwsKms(
                aws_kms,
            )));
        }

        // Try IAW credentials second
        if let Some(iaw) = Self::try_extract_iaw(parts)? {
            return Ok(SigningCredentialsExtractor(SigningCredential::Iaw {
                auth_token: iaw.0,
                thirdweb_auth: iaw.1,
            }));
        }

        // No valid credentials found
        Err(ApiEngineError(EngineError::ValidationError {
            message: "Missing valid authentication credentials. Provide x-engine-signing-token for the configured local signer, or x-engine-access-token plus AWS KMS headers (x-aws-kms-arn, x-aws-access-key-id, x-aws-secret-access-key), IAW credentials (x-wallet-access-token + x-thirdweb-client-id + x-thirdweb-service-key)".to_string(),
        }))
    }
}

/// Pool routes accept only the operator token. Do not consult a default
/// signing key or allow a client-supplied backend, signer or RPC credential.
pub struct PoolAuth;

impl<S: Send + Sync> FromRequestParts<S> for PoolAuth {
    type Rejection = ApiEngineError;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        Self::verify(
            parts,
            &std::env::var("ENGINE_SIGNING_TOKEN").unwrap_or_default(),
        )
    }
}

impl PoolAuth {
    fn verify(parts: &Parts, configured: &str) -> Result<Self, ApiEngineError> {
        reject_ambiguous_signer_headers(parts)?;
        let mut tokens = parts.headers.get_all("x-engine-signing-token").iter();
        let token = tokens
            .next()
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default();
        verify_environment_token(configured, token)?;
        if tokens.next().is_some()
            || [
                HEADER_THIRDWEB_SECRET_KEY,
                HEADER_THIRDWEB_CLIENT_ID,
                HEADER_THIRDWEB_SERVICE_KEY,
                HEADER_ENGINE_ACCESS_TOKEN,
                HEADER_ECOSYSTEM_ID,
                HEADER_ECOSYSTEM_PARTNER_ID,
            ]
            .iter()
            .any(|header| parts.headers.contains_key(*header))
        {
            return Err(EngineError::ValidationError {
                message:
                    "Pool requests require exactly one signing token and no provider credentials"
                        .into(),
            }
            .into());
        }
        Ok(Self)
    }
}

/// The Solana API intentionally does not reuse EVM key selection.
pub struct SolanaSigningCredentialsExtractor(pub SigningCredential);

impl<S: Send + Sync> FromRequestParts<S> for SolanaSigningCredentialsExtractor {
    type Rejection = ApiEngineError;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        reject_ambiguous_signer_headers(parts)?;
        let provided =
            SigningCredentialsExtractor::get_header_value(parts, "x-engine-signing-token")
                .unwrap_or_default();
        verify_environment_token(
            &std::env::var("ENGINE_SIGNING_TOKEN").unwrap_or_default(),
            provided,
        )?;
        Ok(Self(SigningCredential::solana_environment()?))
    }
}

impl SigningCredentialsExtractor {
    /// Extract header value as string
    fn get_header_value<'a>(parts: &'a Parts, header_name: &str) -> Option<&'a str> {
        parts.headers.get(header_name).and_then(|v| v.to_str().ok())
    }

    /// Try to extract AWS KMS credentials from headers with cache
    fn try_extract_aws_kms_with_cache(
        parts: &Parts,
        kms_cache: KmsClientCache,
    ) -> Result<Option<AwsKmsCredential>, ApiEngineError> {
        let arn = Self::get_header_value(parts, HEADER_AWS_KMS_ARN);
        let access_key_id = Self::get_header_value(parts, HEADER_AWS_ACCESS_KEY_ID);
        let secret_access_key = Self::get_header_value(parts, HEADER_AWS_SECRET_ACCESS_KEY);

        match (arn, access_key_id, secret_access_key) {
            (Some(arn), Some(access_key_id), Some(secret_access_key)) => {
                let (key_id, region) = Self::parse_kms_arn(arn)?;
                Ok(Some(AwsKmsCredential::new(
                    access_key_id.to_string(),
                    secret_access_key.to_string(),
                    key_id,
                    region,
                    kms_cache,
                )))
            }
            _ => Ok(None),
        }
    }

    /// Parse and validate KMS ARN, returning (key_id, region)
    fn parse_kms_arn(arn: &str) -> Result<(String, String), ApiEngineError> {
        let parsed_arn: aws_arn::ResourceName = arn.parse().map_err(|e| {
            ApiEngineError(EngineError::ValidationError {
                message: format!("Invalid AWS ARN format: {e}"),
            })
        })?;

        // Validate it's a KMS service
        if parsed_arn.service != known::Service::KeyManagement.into() {
            return Err(ApiEngineError(EngineError::ValidationError {
                message: format!("ARN must be for KMS service, got: {}", parsed_arn.service),
            }));
        }

        // Extract and validate key ID
        let key_id = parsed_arn
            .resource
            .path_split()
            .last()
            .map(|id| id.to_string())
            .ok_or_else(|| {
                ApiEngineError(EngineError::ValidationError {
                    message: "KMS ARN must contain a valid key ID in the resource part".to_string(),
                })
            })?;

        // Extract and validate region
        let region = parsed_arn.region.ok_or_else(|| {
            ApiEngineError(EngineError::ValidationError {
                message: "KMS ARN must contain a valid region".to_string(),
            })
        })?;

        Ok((key_id, region.to_string()))
    }

    /// Try to extract IAW credentials from headers, returning (auth_token, thirdweb_auth)
    fn try_extract_iaw(parts: &Parts) -> Result<Option<(String, ThirdwebAuth)>, ApiEngineError> {
        let wallet_token = Self::get_header_value(parts, HEADER_WALLET_ACCESS_TOKEN);

        if let Some(wallet_token) = wallet_token {
            let client_id =
                Self::get_header_value(parts, HEADER_THIRDWEB_CLIENT_ID).ok_or_else(|| {
                    ApiEngineError(EngineError::ValidationError {
                        message:
                            "Missing x-thirdweb-client-id header when using x-wallet-access-token"
                                .to_string(),
                    })
                })?;

            let service_key = Self::get_header_value(parts, HEADER_THIRDWEB_SERVICE_KEY)
                .ok_or_else(|| {
                    ApiEngineError(EngineError::ValidationError {
                        message:
                            "Missing x-thirdweb-service-key header when using x-wallet-access-token"
                                .to_string(),
                    })
                })?;

            let (ecosystem_id, ecosystem_partner_id) = extract_ecosystem_headers(parts);

            let thirdweb_auth = ThirdwebAuth::ClientIdServiceKey(
                thirdweb_core::auth::ThirdwebClientIdAndServiceKey {
                    client_id: client_id.to_string(),
                    service_key: service_key.to_string(),
                    ecosystem_id,
                    ecosystem_partner_id,
                },
            );

            Ok(Some((wallet_token.to_string(), thirdweb_auth)))
        } else {
            Ok(None)
        }
    }
}

/// Helper to extract ThirdwebAuth from RpcCredentials
impl RpcCredentialsExtractor {
    pub fn into_thirdweb_auth(self) -> Option<ThirdwebAuth> {
        match self.0 {
            RpcCredentials::Thirdweb(auth) => Some(auth),
            RpcCredentials::Configured => None,
        }
    }
}

impl OptionalRpcCredentialsExtractor {
    pub fn into_thirdweb_auth(self) -> Option<ThirdwebAuth> {
        self.0.and_then(|creds| match creds {
            RpcCredentials::Thirdweb(auth) => Some(auth),
            RpcCredentials::Configured => None,
        })
    }
}

/// Custom JSON extractor that converts serde errors to ApiEngineError
pub struct EngineJson<T>(pub T);

impl<T, S> axum::extract::FromRequest<S> for EngineJson<T>
where
    T: serde::de::DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = ApiEngineError;

    async fn from_request(req: axum::extract::Request, state: &S) -> Result<Self, Self::Rejection> {
        match Json::<T>::from_request(req, state).await {
            Ok(Json(data)) => Ok(EngineJson(data)),
            Err(rejection) => {
                let message = match rejection {
                    JsonRejection::JsonDataError(err) => format!("Invalid JSON data: {err}"),
                    JsonRejection::JsonSyntaxError(err) => format!("JSON syntax error: {err}"),
                    JsonRejection::MissingJsonContentType(_) => {
                        "Missing or invalid Content-Type header. Expected application/json"
                            .to_string()
                    }
                    JsonRejection::BytesRejection(err) => {
                        format!("Failed to read request body: {err}")
                    }
                    _ => "Invalid JSON request".to_string(),
                };

                Err(ApiEngineError(EngineError::ValidationError { message }))
            }
        }
    }
}

/// Extractor for diagnostic access authentication
pub struct DiagnosticAuthExtractor;

impl FromRequestParts<EngineServerState> for DiagnosticAuthExtractor {
    type Rejection = ApiEngineError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &EngineServerState,
    ) -> Result<Self, Self::Rejection> {
        // Get the configured diagnostic password from environment
        let config_password = state.diagnostic_access_password.as_ref();

        let config_password = match config_password {
            Some(pass) if !pass.is_empty() => pass,
            _ => {
                return Err(ApiEngineError(EngineError::ValidationError {
                    message: "Diagnostic access is not configured. Set DIAGNOSTIC_ACCESS_PASSWORD environment variable.".to_string(),
                }));
            }
        };

        // Get the password from the request header
        let provided_password = parts
            .headers
            .get(HEADER_DIAGNOSTIC_ACCESS_PASSWORD)
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| {
                ApiEngineError(EngineError::ValidationError {
                    message: "Missing x-diagnostic-access-password header".to_string(),
                })
            })?;

        // Verify the password matches in constant time
        if !constant_time_secret_eq(
            config_password,
            provided_password,
            b"engine-core/diagnostic-auth/v1",
        ) {
            return Err(ApiEngineError(EngineError::ValidationError {
                message: "Invalid diagnostic access password".to_string(),
            }));
        }

        Ok(DiagnosticAuthExtractor)
    }
}

/// Authenticate the process-local signer without storing its token or key in Redis.
fn reject_ambiguous_signer_headers(parts: &Parts) -> Result<(), ApiEngineError> {
    let local = parts.headers.contains_key("x-engine-signing-token");
    let kms = [
        HEADER_AWS_KMS_ARN,
        HEADER_AWS_ACCESS_KEY_ID,
        HEADER_AWS_SECRET_ACCESS_KEY,
    ]
    .iter()
    .any(|header| parts.headers.contains_key(*header));
    let iaw = parts.headers.contains_key(HEADER_WALLET_ACCESS_TOKEN);
    if (local && (kms || iaw)) || (kms && iaw) {
        return Err(ApiEngineError(EngineError::ValidationError {
            message: "Ambiguous signing credentials: choose only the local signer, AWS KMS, or IAW"
                .into(),
        }));
    }
    Ok(())
}

fn verify_environment_token(configured: &str, provided: &str) -> Result<(), ApiEngineError> {
    verify_operator_token(
        configured,
        provided,
        "Invalid or unconfigured environment signing token",
    )
}

fn verify_access_token(configured: &str, provided: &str) -> Result<(), ApiEngineError> {
    verify_operator_token(
        configured,
        provided,
        "Invalid or unconfigured Engine access token for legacy signing",
    )
}

fn constant_time_secret_eq(configured: &str, provided: &str, domain: &[u8]) -> bool {
    use hmac::{Hmac, Mac};
    use sha2::Sha256;
    let Ok(mut expected) = Hmac::<Sha256>::new_from_slice(configured.as_bytes()) else {
        return false;
    };
    expected.update(domain);
    let Ok(mut candidate) = Hmac::<Sha256>::new_from_slice(provided.as_bytes()) else {
        return false;
    };
    candidate.update(domain);
    candidate
        .verify_slice(&expected.finalize().into_bytes())
        .is_ok()
}

fn verify_operator_token(
    configured: &str,
    provided: &str,
    message: &'static str,
) -> Result<(), ApiEngineError> {
    let denied = || {
        ApiEngineError(EngineError::ValidationError {
            message: message.into(),
        })
    };
    if configured.len() < 32 {
        return Err(denied());
    }
    if !constant_time_secret_eq(configured, provided, b"engine-core/operator-auth/v1") {
        return Err(denied());
    }
    Ok(())
}

#[cfg(test)]
mod environment_auth_tests {
    #[test]
    fn pool_auth_requires_one_real_token_and_rejects_mixed_backends() {
        // List the public header spellings independently of the extractor.
        // Any subset can arrive with a valid, absent, invalid or repeated token.
        let other = [
            "x-engine-access-token",
            "x-thirdweb-secret-key",
            "x-thirdweb-client-id",
            "x-thirdweb-service-key",
            "x-ecosystem-id",
            "x-ecosystem-partner-id",
            "x-wallet-access-token",
            "x-aws-kms-arn",
            "x-aws-access-key-id",
            "x-aws-secret-access-key",
        ];
        let valid = "0123456789abcdef0123456789abcdef";
        let wrong = "0123456789abcdef0123456789abcdeg";
        let short = &valid[..31];
        let cases: &[(&str, &[&str], bool)] = &[
            (valid, &[valid], true),
            (valid, &[], false),
            (valid, &[""], false),
            (valid, &[wrong], false),
            (wrong, &[valid], false),
            ("", &[valid], false),
            (short, &[short], false),
            (valid, &[valid, valid], false),
            (valid, &[valid, wrong], false),
            (valid, &[wrong, valid], false),
            (valid, &[valid, valid, valid], false),
        ];
        let mut accepted = 0;
        for subset in 0..(1usize << other.len()) {
            let mut request = axum::http::Request::builder().header("accept", "application/json");
            for (bit, name) in other.iter().enumerate() {
                if subset & (1 << bit) != 0 {
                    request = request.header(*name, valid);
                }
            }
            let (base, _) = request.body(()).unwrap().into_parts();
            for (case, &(configured, provided, token_ok)) in cases.iter().enumerate() {
                let mut parts = base.clone();
                for value in provided {
                    parts
                        .headers
                        .append("x-engine-signing-token", value.parse().unwrap());
                }
                let allowed = super::PoolAuth::verify(&parts, configured).is_ok();
                assert_eq!(
                    allowed,
                    subset == 0 && token_ok,
                    "headers={subset:#x}, case={case}"
                );
                accepted += usize::from(allowed);
            }
        }
        assert_eq!(accepted, 1);
    }

    use super::verify_environment_token;
    #[test]
    fn environment_signing_requires_a_configured_matching_token() {
        let token = "local-test-token-with-at-least-32-bytes";
        assert!(verify_environment_token(token, token).is_ok());
        for candidate in ["", "wrong", "local-test-token-with-at-least-32-byteX"] {
            assert!(verify_environment_token(token, candidate).is_err());
        }
        for configured in ["", "short"] {
            assert!(verify_environment_token(configured, configured).is_err());
        }
    }
}
