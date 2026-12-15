use super::*;
use alloy::{
    consensus::{SignableTransaction, TxEip1559, TxEip7702},
    eips::eip7702::Authorization,
    primitives::{Address, Bytes, TxKind, U256},
    signers::{SignerSync, local::PrivateKeySigner},
};
use engine_core::{
    chain::RpcCredentials,
    credentials::SigningCredential,
    transaction::{Transaction7702Data, TransactionTypeData},
};

fn signer() -> PrivateKeySigner {
    "1111111111111111111111111111111111111111111111111111111111111111"
        .parse()
        .unwrap()
}
fn signed(tx: TypedTransaction, signer: &PrivateKeySigner) -> Signed<TypedTransaction> {
    let signature = signer.sign_hash_sync(&tx.signature_hash()).unwrap();
    tx.into_signed(signature)
}
fn plain(sender: Address) -> TxEip1559 {
    TxEip1559 {
        chain_id: 31337,
        nonce: 4,
        gas_limit: 21000,
        max_fee_per_gas: 10,
        max_priority_fee_per_gas: 1,
        to: TxKind::Call(sender),
        value: U256::ZERO,
        input: Bytes::new(),
        access_list: Default::default(),
    }
}
fn request(sender: Address) -> EoaTransactionRequest {
    EoaTransactionRequest {
        transaction_id: "intent".into(),
        chain_id: 31337,
        from: sender,
        to: Some(sender),
        value: U256::ZERO,
        data: Bytes::new(),
        gas_limit: None,
        webhook_options: vec![],
        signing_credential: SigningCredential::Environment { address: sender },
        rpc_credentials: RpcCredentials::Configured,
        transaction_type_data: None,
    }
}

#[test]
fn signed_noop_cannot_hide_chain_signer_recipient_value_calldata_or_authorization_changes() {
    let signer = signer();
    let sender = signer.address();
    let base = plain(sender);
    assert!(validate_noop_wire(31337, sender, &signed(base.clone().into(), &signer)).is_ok());
    let mut candidates = vec![];
    let mut changed = base.clone();
    changed.chain_id = 1;
    candidates.push(changed);
    let mut changed = base.clone();
    changed.to = TxKind::Call(Address::repeat_byte(2));
    candidates.push(changed);
    let mut changed = base.clone();
    changed.value = U256::from(1);
    candidates.push(changed);
    let mut changed = base.clone();
    changed.input = Bytes::from_static(&[1, 2, 3, 4]);
    candidates.push(changed);
    for candidate in candidates {
        assert!(validate_noop_wire(31337, sender, &signed(candidate.into(), &signer)).is_err());
    }
    let other = PrivateKeySigner::random();
    assert!(validate_noop_wire(31337, sender, &signed(base.into(), &other)).is_err());
    let authorization = Authorization {
        chain_id: U256::from(31337),
        address: Address::repeat_byte(9),
        nonce: 0,
    };
    let auth_signature = signer
        .sign_hash_sync(&authorization.signature_hash())
        .unwrap();
    let delegated = TxEip7702 {
        chain_id: 31337,
        nonce: 4,
        gas_limit: 100000,
        max_fee_per_gas: 10,
        max_priority_fee_per_gas: 1,
        to: sender,
        value: U256::ZERO,
        input: Bytes::new(),
        access_list: Default::default(),
        authorization_list: vec![authorization.into_signed(auth_signature)],
    };
    assert!(validate_noop_wire(31337, sender, &signed(delegated.into(), &signer)).is_err());
}

#[test]
fn eoa_wire_requires_exact_authorization_intent_and_valid_signer() {
    let signer = signer();
    let sender = signer.address();
    let mut request = request(sender);
    let auth = Authorization {
        chain_id: U256::from(31337),
        address: Address::repeat_byte(9),
        nonce: 0,
    };
    let signature = signer.sign_hash_sync(&auth.signature_hash()).unwrap();
    let auth = auth.into_signed(signature);
    let tx = TxEip7702 {
        chain_id: 31337,
        nonce: 4,
        gas_limit: 100000,
        max_fee_per_gas: 10,
        max_priority_fee_per_gas: 1,
        to: sender,
        value: U256::ZERO,
        input: Bytes::new(),
        access_list: Default::default(),
        authorization_list: vec![auth.clone()],
    };
    let signed_tx = signed(tx.clone().into(), &signer);
    assert!(
        validate_eoa_wire(&request, &signed_tx).is_err(),
        "an unrequested delegation changes authority"
    );
    request.transaction_type_data = Some(TransactionTypeData::Eip7702(Transaction7702Data {
        authorization_list: Some(vec![auth]),
        max_fee_per_gas: None,
        max_priority_fee_per_gas: None,
    }));
    assert!(
        validate_eoa_wire(&request, &signed_tx).is_err(),
        "even an exact self-authorization can consume another reserved nonce"
    );
    let foreign = PrivateKeySigner::random();
    let auth = Authorization {
        chain_id: U256::from(31337),
        address: sender,
        nonce: 0,
    };
    let sig = foreign.sign_hash_sync(&auth.signature_hash()).unwrap();
    let mut tx = tx;
    tx.authorization_list = vec![auth.into_signed(sig)];
    let Some(TransactionTypeData::Eip7702(data)) = &mut request.transaction_type_data else {
        unreachable!()
    };
    data.authorization_list = Some(tx.authorization_list.clone());
    let signed_tx = signed(tx.into(), &signer);
    assert!(validate_eoa_wire(&request, &signed_tx).is_ok());
    assert!(
        validate_eoa_wire(&request, &signed(plain(sender).into(), &signer)).is_err(),
        "requested delegation cannot disappear"
    );
    request.value = U256::from(1);
    assert!(validate_eoa_wire(&request, &signed_tx).is_err());
}

/// Recipient delegation is not permission to remove signed authorizations for
/// that recipient or for other authorities in the same admitted transaction.
#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn builder_preserves_authorizations_even_when_recipient_is_already_delegated() {
    use crate::{
        eoa::{EoaExecutorStore, worker::EoaExecutorWorker},
        metrics::EoaMetrics,
        webhook::{WebhookJobHandler, WebhookRetryConfig},
    };
    use alloy::providers::ProviderBuilder;
    use engine_core::{chain::ThirdwebChainConfig, signer::EoaSigner};
    use serde_json::{Value, json};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };
    use twmq::redis::AsyncCommands;

    let target = Address::repeat_byte(9);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let server = tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut bytes = Vec::new();
            let (start, length) = loop {
                let mut buffer = [0u8; 4096];
                let read = stream.read(&mut buffer).await.unwrap();
                assert!(read > 0);
                bytes.extend_from_slice(&buffer[..read]);
                if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                    let length = String::from_utf8_lossy(&bytes[..end])
                        .lines()
                        .find_map(|line| {
                            let (key, value) = line.split_once(':')?;
                            key.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().unwrap())
                        })
                        .unwrap();
                    break (end + 4, length);
                }
            };
            while bytes.len() < start + length {
                let mut buffer = [0u8; 4096];
                let read = stream.read(&mut buffer).await.unwrap();
                assert!(read > 0);
                bytes.extend_from_slice(&buffer[..read]);
            }
            let request: Value = serde_json::from_slice(&bytes[start..start + length]).unwrap();
            observed.fetch_add(1, Ordering::SeqCst);
            assert_eq!(request["method"], "eth_getCode");
            let reply = json!({"jsonrpc":"2.0", "id":request["id"],
                "result":format!("0xef0100{}", hex::encode(target))})
            .to_string();
            stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",reply.len(),reply).as_bytes()).await.unwrap();
        }
    });
    let client = twmq::redis::Client::open(
        std::env::var("TEST_REDIS_URL").expect("select disposable Redis"),
    )
    .unwrap();
    let redis = client.get_connection_manager().await.unwrap();
    let namespace = format!("auth-intent:{}", uuid::Uuid::new_v4());
    let key = signer();
    let sender = key.address();
    let recipient = PrivateKeySigner::random();
    let other_authority = PrivateKeySigner::random();
    let store = EoaExecutorStore::new(redis.clone(), Some(namespace.clone()), sender, 31337, 3600)
        .acquire_eoa_lock_aggressively("auth-owner", EoaMetrics::new(10, 60, 60), &client)
        .await
        .unwrap();
    let webhook_name = format!("{namespace}:webhooks");
    let webhooks = Arc::new(
        twmq::Queue::builder()
            .redis_connection_manager(redis.clone(), client.clone())
            .name(webhook_name.clone())
            .handler(
                WebhookJobHandler::new(
                    crate::webhook::WebhookDestinationPolicy::default(),
                    Arc::new(WebhookRetryConfig::default()),
                )
                .unwrap(),
            )
            .build()
            .await
            .unwrap(),
    );
    let mut chain = ThirdwebChainConfig {
        secret_key: "unused",
        client_id: "unused",
        chain_id: 31337,
        rpc_base_url: "invalid",
        bundler_base_url: "invalid",
        paymaster_base_url: "invalid",
    }
    .to_chain()
    .unwrap();
    chain.provider = ProviderBuilder::new()
        .disable_recommended_fillers()
        .connect_http(url.parse().unwrap());
    let worker = EoaExecutorWorker {
        store,
        chain,
        eoa: sender,
        chain_id: 31337,
        noop_signing_credential: SigningCredential::PrivateKey(key.clone()),
        max_inflight: 1,
        broadcast_concurrency: 32,
        preparation_concurrency: 32,
        max_recycled_nonces: 1,
        webhook_queue: webhooks,
        signer: Arc::new(EoaSigner::new(
            thirdweb_core::iaw::IAWClient::new("http://127.0.0.1:1").unwrap(),
        )),
        kms_client_cache: moka::future::Cache::new(1),
    };
    let mut request = request(sender);
    request.to = Some(recipient.address());
    request.gas_limit = Some(100_000);
    request.signing_credential = SigningCredential::PrivateKey(key);
    let authorizations: Vec<_> = [&recipient, &other_authority]
        .into_iter()
        .map(|authority| {
            let auth = Authorization {
                chain_id: U256::from(31337),
                address: target,
                nonce: 2,
            };
            let signature = authority.sign_hash_sync(&auth.signature_hash()).unwrap();
            auth.into_signed(signature)
        })
        .collect();
    request.transaction_type_data = Some(TransactionTypeData::Eip7702(Transaction7702Data {
        authorization_list: Some(authorizations.clone()),
        max_fee_per_gas: Some(10),
        max_priority_fee_per_gas: Some(1),
    }));
    let typed = worker.build_typed_transaction(&request, 4).await.unwrap();
    assert_eq!(typed.authorization_list(), Some(authorizations.as_slice()));
    let signed = worker
        .sign_transaction(typed, &request.signing_credential)
        .await
        .unwrap();
    validate_eoa_wire(&request, &signed).unwrap();
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "building immutable authorizations must not depend on recipient code"
    );
    server.abort();
    worker.store.release_eoa_lock().await.unwrap();
    let mut conn = redis;
    for pattern in [format!("{namespace}:*"), format!("twmq:{webhook_name}:*")] {
        let keys: Vec<String> = conn.keys(pattern).await.unwrap();
        if !keys.is_empty() {
            let _: () = conn.del(keys).await.unwrap();
        }
    }
}

#[test]
fn deserialized_cached_hash_cannot_redefine_eoa_or_noop_identity() {
    let signer = signer();
    let valid = signed(plain(signer.address()).into(), &signer);
    let mut encoded = serde_json::to_value(&valid).unwrap();
    encoded["hash"] = serde_json::json!(alloy::primitives::B256::repeat_byte(99));
    let tampered: Signed<TypedTransaction> = serde_json::from_value(encoded).unwrap();
    assert_ne!(
        tampered.hash(),
        valid.hash(),
        "fixture must exercise unchecked cached-hash deserialization"
    );
    assert!(validate_eoa_wire(&request(signer.address()), &tampered).is_err());
    assert!(validate_noop_wire(31337, signer.address(), &tampered).is_err());
    assert!(validate_eoa_wire(&request(signer.address()), &valid).is_ok());
}

#[test]
fn pending_publication_requeues_eoa_without_releasing_the_attempt() {
    use crate::eoa::worker::error::is_retryable_preparation_error;
    use twmq::job::{JobError, RequeuePosition};

    // This is the same typed path used by the signing and broadcast gates.
    // Preparation must retain pending work; completion must NACK rather than
    // converting an unfinished publication into a terminal transaction failure.
    let error = eoa_journal_error(recovery::RecoveryError::PublicationPending);
    assert!(is_retryable_preparation_error(&error));
    let encoded = serde_json::to_value(&error).unwrap();
    assert_eq!(encoded["errorCode"], "RECOVERY_PENDING");
    let retained: EoaExecutorWorkerError = serde_json::from_value(encoded).unwrap();
    assert!(matches!(
        retained.handle(),
        JobError::Nack {
            error: EoaExecutorWorkerError::RecoveryPending { .. },
            delay: Some(delay),
            position: RequeuePosition::Last,
        } if delay == Duration::from_secs(2)
    ));
}

#[test]
fn publication_retry_bypasses_slow_polling_only_for_the_typed_state() {
    use twmq::job::{JobError, RequeuePosition};

    // An aged AA confirmation normally polls once an hour. Its journal
    // publication still retries promptly, retaining the same confirmation job.
    let pending = from_journal_error(recovery::RecoveryError::PublicationPending);
    assert!(matches!(
        nack(pending, Duration::from_secs(3600), |error| error),
        JobError::Nack {
            error: EngineError::RecoveryPending { .. },
            delay: Some(delay),
            position: RequeuePosition::Last,
        } if delay == Duration::from_secs(2)
    ));
    for error in [
        recovery::RecoveryError::Storage,
        recovery::RecoveryError::Conflict,
        recovery::RecoveryError::RecoveryRequired("Redis rollback"),
        recovery::RecoveryError::Missing,
        recovery::RecoveryError::Locked,
        recovery::RecoveryError::Busy,
        recovery::RecoveryError::Invalid("configuration"),
    ] {
        let bridged = from_journal_error(error);
        assert!(!matches!(bridged, EngineError::RecoveryPending { .. }));
        assert!(matches!(
            nack(bridged, Duration::from_secs(3600), |error| error),
            JobError::Nack { delay: Some(delay), .. }
                if delay == Duration::from_secs(3600)
        ));
    }
    // Provider text cannot opt into the publication recovery path.
    let fake = EngineError::InternalError {
        message: recovery::RecoveryError::PublicationPending.to_string(),
    };
    assert!(matches!(
        nack(fake.clone(), Duration::from_secs(3600), |error| error),
        JobError::Nack { delay: Some(delay), .. }
            if delay == Duration::from_secs(3600)
    ));
    assert!(matches!(
        eoa_error(fake),
        EoaExecutorWorkerError::RecoveryRequired { .. }
    ));
}

#[test]
fn signed_transactions_revalidate_the_admitted_gas_limit_and_fee_caps() {
    use alloy::consensus::TxLegacy;
    use engine_core::transaction::{Transaction1559Data, TransactionLegacyData};

    let signer = signer();
    let sender = signer.address();
    let mut request = request(sender);
    let base = plain(sender);
    let tx = signed(base.clone().into(), &signer);
    let legacy = TxLegacy {
        chain_id: Some(base.chain_id),
        nonce: base.nonce,
        gas_limit: base.gas_limit,
        gas_price: base.max_fee_per_gas,
        to: base.to,
        ..Default::default()
    };
    let old = signed(legacy.clone().into(), &signer);
    for signed in [&tx, &old] {
        for gas in [Some(20_999), Some(21_000), Some(21_001), None] {
            request.gas_limit = gas;
            assert_eq!(
                validate_eoa_wire(&request, signed).is_ok(),
                gas.is_none_or(|v| v == 21_000),
                "signed gas must match the explicit limit"
            );
        }
    }
    for price in [0, 9, 10, 11, u128::MAX] {
        request.transaction_type_data = Some(TransactionTypeData::Legacy(TransactionLegacyData {
            gas_price: Some(price),
        }));
        assert_eq!(validate_eoa_wire(&request, &old).is_ok(), price >= 10);
        assert!(validate_eoa_wire(&request, &tx).is_err());
    }
    for total in [None, Some(0), Some(9), Some(10), Some(11), Some(u128::MAX)] {
        for priority in [None, Some(0), Some(1), Some(u128::MAX)] {
            let dynamic = Transaction1559Data {
                max_fee_per_gas: total,
                max_priority_fee_per_gas: priority,
            };
            let authorization = Transaction7702Data {
                max_fee_per_gas: total,
                max_priority_fee_per_gas: priority,
                authorization_list: None,
            };
            for mode in [
                TransactionTypeData::Eip1559(dynamic),
                TransactionTypeData::Eip7702(authorization),
            ] {
                request.transaction_type_data = Some(mode);
                assert_eq!(
                    validate_eoa_wire(&request, &tx).is_ok(),
                    total.is_none_or(|cap| 10 <= cap) && priority.is_none_or(|cap| 1 <= cap)
                );
                assert_eq!(
                    validate_eoa_wire(&request, &old).is_ok(),
                    total.is_none() && priority.is_none()
                );
            }
        }
    }
    request.transaction_type_data = None;
    let mut invalid = base.clone();
    invalid.max_priority_fee_per_gas = 11;
    let invalid = signed(invalid.into(), &signer);
    assert!(validate_eoa_wire(&request, &invalid).is_err());
    assert!(validate_noop_wire(31337, sender, &invalid).is_err());
    let mut unrequested = base.clone();
    unrequested.access_list.0.push(Default::default());
    let unrequested = signed(unrequested.into(), &signer);
    assert!(validate_eoa_wire(&request, &unrequested).is_err());
    assert!(validate_noop_wire(31337, sender, &unrequested).is_err());
}
