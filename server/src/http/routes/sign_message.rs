use axum::{
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Json},
};
use engine_aa_core::signer::SmartAccountSigner;
use engine_core::signer::MessageFormat;
use engine_core::{
    chain::ThirdwebChain,
    credentials::SigningCredential,
    signer::{AccountSigner, SigningOptions},
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::http::{
    error::ApiEngineError,
    extractors::{EngineJson, SigningCredentialsExtractor},
    routes::build_smart_account_signer,
    server::EngineServerState,
    types::{BatchResultItem, BatchResults},
};

// ===== REQUEST/RESPONSE TYPES =====
/// Individual message to sign
#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct MessageInput {
    /// The message to sign
    pub message: String,
    /// Message format (text or hex)
    #[serde(default = "default_message_format")]
    #[schema(value_type = MessageFormatDef)]
    pub format: MessageFormat,
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, utoipa::ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum MessageFormatDef {
    Text,
    Hex,
}

/// Request to sign messages
#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SignMessageRequest {
    /// Configuration options for signing
    pub signing_options: SigningOptions,
    /// List of messages to sign
    #[schema(max_items = 100)]
    pub params: Vec<MessageInput>,
}

/// Data returned from successful signing
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SignResultData {
    /// The resulting signature
    pub signature: String,
    /// The data that was signed (original message)
    pub signed_data: String,
}

// ===== ROUTE HANDLER =====

#[utoipa::path(
    post,
    operation_id = "signMessage",
    path = "/sign/message",
    tag = "Signature",
    request_body(content = SignMessageRequest, description = "Sign message request", content_type = "application/json"),
    responses(
        (status = 200, description = "Successfully signed messages", body = BatchResults<SignResultData>, content_type = "application/json"),
    ),
    params(
        ("x-thirdweb-client-id" = Option<String>, Header, description = "Thirdweb client ID, passed along with the service key"),
        ("x-thirdweb-service-key" = Option<String>, Header, description = "Thirdweb service key, passed when using the client ID"),
        ("x-thirdweb-secret-key" = Option<String>, Header, description = "Thirdweb secret key, passed standalone"),

    )
)]
/// Sign Message
///
/// Sign messages using either EOA or Smart Account
pub async fn sign_message(
    State(state): State<EngineServerState>,
    SigningCredentialsExtractor(signing_credential): SigningCredentialsExtractor,
    EngineJson(request): EngineJson<SignMessageRequest>,
) -> Result<impl IntoResponse, ApiEngineError> {
    crate::batch::validate_size(request.params.len())?;

    if request.params.is_empty() {
        return Ok((StatusCode::OK, Json(BatchResults { result: Vec::new() })));
    }

    let results: Vec<BatchResultItem<SignResultData>> = match &request.signing_options {
        SigningOptions::Eoa(eoa_options) => {
            let sign_futures = request.params.iter().map(|message_input| {
                sign_single_eoa_message(&state, &signing_credential, eoa_options, message_input)
            });
            crate::batch::collect(sign_futures.collect()).await
        }
        SigningOptions::ERC4337(smart_account_options) => {
            match build_smart_account_signer(&state, &signing_credential, smart_account_options)
                .await
            {
                Ok(smart_signer) => {
                    let sign_futures = request.params.iter().map(|message_input| {
                        sign_single_smart_account_message(&smart_signer, message_input)
                    });
                    crate::batch::collect(sign_futures.collect()).await
                }
                Err(error) => (0..request.params.len())
                    .map(|_| BatchResultItem::failure(error.clone()))
                    .collect(),
            }
        }
    };

    Ok((StatusCode::OK, Json(BatchResults { result: results })))
}

// ===== HELPER FUNCTIONS =====

async fn sign_single_eoa_message(
    state: &EngineServerState,
    signing_credential: &SigningCredential,
    eoa_options: &engine_core::signer::EoaSigningOptions,
    message_input: &MessageInput,
) -> BatchResultItem<SignResultData> {
    let result = state
        .eoa_signer
        .sign_message(
            eoa_options.clone(),
            &message_input.message,
            message_input.format,
            signing_credential,
        )
        .await;

    match result {
        Ok(signature) => BatchResultItem::success(SignResultData {
            signature,
            signed_data: message_input.message.clone(),
        }),
        Err(e) => BatchResultItem::failure(e),
    }
}

async fn sign_single_smart_account_message(
    smart_signer: &SmartAccountSigner<ThirdwebChain>,
    message_input: &MessageInput,
) -> BatchResultItem<SignResultData> {
    match smart_signer
        .sign_message(&message_input.message, message_input.format)
        .await
    {
        Ok(signature) => BatchResultItem::success(SignResultData {
            signature,
            signed_data: message_input.message.clone(),
        }),
        Err(e) => BatchResultItem::failure(e),
    }
}

fn default_message_format() -> MessageFormat {
    MessageFormat::Text
}
