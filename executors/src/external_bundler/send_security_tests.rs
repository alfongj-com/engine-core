use super::*;
use crate::retry::is_retryable_rpc_error;
use alloy::{
    primitives::B256,
    rpc::{client::RpcClient, types::UserOperation},
};
use engine_core::{chain::ThirdwebChainConfig, rpc_clients::BundlerClient};
use serde_json::{Value, json};
use std::sync::Mutex;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn interrupted_cancellation_completes_only_proven_unsigned_work() {
    use engine_core::recovery::{RecoveryJournal, admission_fingerprint};
    use twmq::redis::AsyncCommands;
    let token = uuid::Uuid::new_v4().simple().to_string();
    let namespace = format!("cancelled_worker_{token}");
    let directory = std::env::temp_dir().join(&namespace);
    let path = directory.join("journal.sqlite");
    let url = std::env::var("TEST_REDIS_URL").expect("select disposable Redis");
    RecoveryJournal::initialize(&path, &url, Some(namespace.clone()))
        .await
        .unwrap();
    let journal = RecoveryJournal::open(&path, &url, Some(namespace.clone()))
        .await
        .unwrap();
    let payload = json!({"transactionId":"cancelled","chainId":31337,"pregeneratedNonce":"0x1"});
    journal
        .reserve_admission(
            "erc4337",
            "cancelled",
            &admission_fingerprint("erc4337", &payload).unwrap(),
            payload.clone(),
        )
        .await
        .unwrap();
    assert!(
        validate_send_admission(&journal, "cancelled", &payload)
            .await
            .is_ok()
    );
    journal.cancel_unbroadcast("cancelled").await.unwrap();
    drop(journal);
    let journal = RecoveryJournal::open(&path, &url, Some(namespace.clone()))
        .await
        .unwrap();
    assert!(matches!(
        validate_send_admission(&journal, "cancelled", &payload).await,
        Err(JobError::Fail(ExternalBundlerSendError::UserCancelled))
    ));
    assert!(matches!(
        validate_send_admission(
            &journal,
            "cancelled",
            &json!({"transactionId":"cancelled","chainId":31337,"pregeneratedNonce":"0x2"})
        )
        .await,
        Err(JobError::Nack { .. })
    ));
    let attempted = json!({"transactionId":"attempted","chainId":31337,"pregeneratedNonce":"0x1"});
    journal
        .reserve_admission(
            "erc4337",
            "attempted",
            &admission_fingerprint("erc4337", &attempted).unwrap(),
            attempted.clone(),
        )
        .await
        .unwrap();
    journal.before_broadcast("erc4337", "attempted", "erc4337:31337:0x1111111111111111111111111111111111111111:0x2222222222222222222222222222222222222222:0", json!({"wire":"retained"})).await.unwrap();
    assert!(!journal.cancel_unbroadcast("attempted").await.unwrap());
    assert!(
        validate_send_admission(&journal, "attempted", &attempted)
            .await
            .is_ok()
    );
    let client = twmq::redis::Client::open(url).unwrap();
    let mut redis = client.get_connection_manager().await.unwrap();
    let keys: Vec<String> = redis.keys(format!("{namespace}:*")).await.unwrap();
    let _: () = redis.del(keys).await.unwrap();
    assert!(
        matches!(
            validate_send_admission(&journal, "cancelled", &payload).await,
            Err(JobError::Nack { .. })
        ),
        "a continuity failure is never proof of cancellation"
    );
    drop(journal);
    std::fs::remove_dir_all(directory).unwrap();
}

fn operation() -> VersionedUserOp {
    VersionedUserOp::V0_6(UserOperation {
        sender: Address::repeat_byte(5),
        nonce: U256::from(7),
        init_code: Bytes::new(),
        call_data: Bytes::from_static(&[1, 2, 3, 4]),
        call_gas_limit: U256::from(100_000),
        verification_gas_limit: U256::from(200_000),
        pre_verification_gas: U256::from(30_000),
        max_fee_per_gas: U256::from(10),
        max_priority_fee_per_gas: U256::from(1),
        paymaster_and_data: Bytes::new(),
        signature: Bytes::from(vec![1; 65]),
    })
}

#[tokio::test]
async fn submitted_operation_survives_error_mismatched_hash_and_retry_budget() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let operation = operation();
    let entrypoint = Address::repeat_byte(4);
    let expected = operation
        .hash_with_custom_entrypoint(31337, entrypoint)
        .unwrap();
    let requests = Arc::new(Mutex::new(Vec::<Value>::new()));
    let observed = requests.clone();
    let task = tokio::spawn(async move {
        for result in [
            json!({"error":{"code":-32000,"message":"AA25 invalid account nonce"}}),
            json!({"result":B256::repeat_byte(99)}),
            json!({"result":expected}),
        ] {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut bytes = vec![];
            let (start, len) = loop {
                let mut buffer = [0; 4096];
                let n = socket.read(&mut buffer).await.unwrap();
                assert!(n > 0);
                bytes.extend_from_slice(&buffer[..n]);
                if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                    let len = String::from_utf8_lossy(&bytes[..end])
                        .lines()
                        .find_map(|line| {
                            let (k, v) = line.split_once(':')?;
                            k.eq_ignore_ascii_case("content-length")
                                .then(|| v.trim().parse::<usize>().unwrap())
                        })
                        .unwrap();
                    break (end + 4, len);
                }
            };
            while bytes.len() < start + len {
                let mut buffer = [0; 4096];
                let n = socket.read(&mut buffer).await.unwrap();
                assert!(n > 0);
                bytes.extend_from_slice(&buffer[..n]);
            }
            let request: Value = serde_json::from_slice(&bytes[start..start + len]).unwrap();
            assert_eq!(request["method"], "eth_sendUserOperation");
            observed.lock().unwrap().push(request["params"].clone());
            let mut result = result;
            result["jsonrpc"] = json!("2.0");
            result["id"] = request["id"].clone();
            let body = result.to_string();
            socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",body.len(),body).as_bytes()).await.unwrap();
        }
    });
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
    chain.bundler_client = BundlerClient {
        inner: RpcClient::new_http(url.parse().unwrap()),
    };
    let account = DeterminedSmartAccount {
        address: Address::repeat_byte(5),
    };
    for attempts in [100, 1000] {
        assert!(
            matches!(
                send_built_userop(
                    &chain,
                    &account,
                    U256::from(7),
                    &operation,
                    entrypoint,
                    None,
                    attempts
                )
                .await,
                Err(JobError::Nack { .. })
            ),
            "even a nonce error after dispatch is not proof of failure"
        );
    }
    assert_eq!(
        send_built_userop(
            &chain,
            &account,
            U256::from(7),
            &operation,
            entrypoint,
            None,
            1001
        )
        .await
        .unwrap_or_else(|_| panic!("matching locally computed hash must succeed"))
        .as_ref(),
        expected.as_slice()
    );
    task.await.unwrap();
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    assert!(
        requests.windows(2).all(|pair| pair[0] == pair[1]),
        "reconciliation retries keep the exact supplied operation and nonce"
    );
}

fn send_data(id: &str) -> ExternalBundlerSendJobData {
    ExternalBundlerSendJobData {
        transaction_id: id.to_owned(),
        chain_id: 31337,
        transactions: Vec::new(),
        execution_options: serde_json::from_value(json!({
            "signerAddress": Address::ZERO,
            "entrypointAddress": Address::repeat_byte(4),
            "entrypointVersion": "0.6",
            "smartAccountAddress": Address::repeat_byte(5),
        }))
        .unwrap(),
        signing_credential: SigningCredential::Environment {
            address: Address::ZERO,
        },
        webhook_options: Vec::new(),
        rpc_credentials: RpcCredentials::Configured,
        pregenerated_nonce: Some(U256::from(7)),
    }
}

#[test]
fn identity_comes_from_the_operation_and_throttles_remain_retryable() {
    let op = operation();
    let (sender, nonce) = op.sender_and_nonce();
    let entrypoint = Address::repeat_byte(4);
    let hash = |sender, nonce| checked_hash(&op, sender, nonce, 31337, entrypoint);
    assert_eq!(
        hash(sender, nonce).unwrap(),
        op.hash_with_custom_entrypoint(31337, entrypoint).unwrap()
    );
    assert!(hash(Address::ZERO, nonce).is_err());
    assert!(hash(sender, U256::MAX).is_err());

    let nested = |kind| EngineError::PaymasterError {
        kind,
        chain_id: 31337,
        rpc_url: "test".into(),
        message: "unavailable".into(),
    };
    for status in [400, 401, 403, 408, 429, 502, 503] {
        let temporary = matches!(status, 408 | 429 | 502 | 503);
        let kind = RpcErrorKind::TransportHttpError {
            status,
            body: String::new(),
        };
        assert_eq!(is_retryable_rpc_error(&kind), temporary);
        assert_eq!(
            is_build_error_retryable(&EngineError::RpcError {
                kind: kind.clone(),
                chain_id: 31337,
                rpc_url: "test".into(),
                message: "RPC".into()
            }),
            temporary
        );
        assert_eq!(is_build_error_retryable(&nested(kind)), temporary);
    }
    for status in [408, 429, 502, 503] {
        let err = nested(RpcErrorKind::TransportHttpError {
            status,
            body: json!({"policy_id":"test","reason":"temporary"}).to_string(),
        });
        assert!(is_external_bundler_error_retryable(&map_build_error(
            &err, sender, nonce, None
        )));
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn userop_unsigned_failure_excludes_a_stale_grant_and_survives_process_death() {
    use engine_core::recovery::{RecoveryJournal, admission_fingerprint};
    use twmq::redis::AsyncCommands;
    const CHILD: &str = "ENGINE_TEST_USEROP_FAILURE_CUT";
    let child = std::env::var(CHILD)
        .ok()
        .map(|s| uuid::Uuid::parse_str(&s).unwrap());
    let token = child.unwrap_or_else(uuid::Uuid::new_v4);
    let namespace = format!("userop_failure_{}", token.simple());
    let directory = std::env::temp_dir().join(&namespace);
    let path = directory.join("journal.sqlite");
    let url = std::env::var("TEST_REDIS_URL").expect("select disposable Redis");
    let data = send_data("build-failed");
    let id = &data.transaction_id;
    let payload = serde_json::to_value(&data).unwrap();
    let rejection = || ExternalBundlerSendError::UserOpBuildFailed {
        account_address: Address::repeat_byte(5),
        nonce_used: U256::from(7),
        had_deployment_lock: true,
        deployment_lock_id: Some("obsolete-token".into()),
        stage: "BUILDING".into(),
        message: "transient-diagnostics".into(),
        inner_error: Some(EngineError::ValidationError {
            message: "private-details".into(),
        }),
    };
    let replay = format!(
        "erc4337:31337:{:#x}:{:#x}:7",
        Address::repeat_byte(4),
        Address::repeat_byte(5)
    );
    let wire = || {
        json!({"chainId":31337,"sender":Address::repeat_byte(5),
        "entrypoint":Address::repeat_byte(4),"nonce":U256::from(7),"userOperation":operation()})
    };
    if child.is_some() {
        RecoveryJournal::initialize(&path, &url, Some(namespace.clone()))
            .await
            .unwrap();
        let journal = RecoveryJournal::open(&path, &url, Some(namespace))
            .await
            .unwrap();
        journal
            .reserve_admission(
                "erc4337",
                id,
                &admission_fingerprint("erc4337", &payload).unwrap(),
                payload,
            )
            .await
            .unwrap();
        let claim = || CheckedSend::claim(journal.clone(), &data);
        let stale = claim().await.ok().unwrap();
        let failed = claim().await.ok().unwrap().reject(rejection()).await;
        assert!(matches!(
            failed,
            JobError::Fail(ExternalBundlerSendError::UserOpBuildFailed { .. })
        ));
        assert!(stale.preflight(&replay).await.is_err());
        assert!(stale.authorize(&replay, wire()).await.is_err());
        // No Redis fail hook, graceful owner close or destructor.
        std::process::exit(42);
    }
    let process=std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact","external_bundler::send::security_tests::userop_unsigned_failure_excludes_a_stale_grant_and_survives_process_death","--ignored","--nocapture"])
        .env(CHILD,token.to_string()).output().unwrap();
    assert_eq!(
        process.status.code(),
        Some(42),
        "{} {}",
        String::from_utf8_lossy(&process.stdout),
        String::from_utf8_lossy(&process.stderr)
    );
    let journal = RecoveryJournal::open(&path, &url, Some(namespace.clone()))
        .await
        .unwrap();
    assert!(matches!(
        CheckedSend::claim(journal.clone(), &data).await,
        Err(JobError::Fail(
            ExternalBundlerSendError::UserOpBuildFailed {
                deployment_lock_id: None,
                inner_error: None,
                ..
            }
        ))
    ));
    let reason = journal
        .userop_preparation_failure(id, &payload)
        .await
        .unwrap()
        .unwrap();
    for private in ["obsolete-token", "transient-diagnostics", "private-details"] {
        assert!(!reason.to_string().contains(private));
    }
    let mut other = data.clone();
    other.pregenerated_nonce = Some(U256::from(8));
    assert!(matches!(
        CheckedSend::claim(journal.clone(), &other).await,
        Err(JobError::Nack { .. })
    ));

    let sent = send_data("attempt-won");
    let payload = serde_json::to_value(&sent).unwrap();
    journal
        .reserve_admission(
            "erc4337",
            "attempt-won",
            &admission_fingerprint("erc4337", &payload).unwrap(),
            payload.clone(),
        )
        .await
        .unwrap();
    let check = || CheckedSend::claim(journal.clone(), &sent);
    let stale = check().await.ok().unwrap();
    check()
        .await
        .ok()
        .unwrap()
        .authorize(&replay, wire())
        .await
        .unwrap();
    assert!(matches!(
        stale.reject(rejection()).await,
        JobError::Nack { .. }
    ));
    assert!(matches!(
        check().await.ok().unwrap().reject(rejection()).await,
        JobError::Nack { .. }
    ));
    assert!(!journal.cancel_unbroadcast("attempt-won").await.unwrap());
    assert!(
        journal
            .userop_preparation_failure("attempt-won", &payload)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        journal
            .terminal_evidence("erc4337", "attempt-won")
            .await
            .unwrap()
            .is_none()
    );
    drop(journal);
    let mut redis = twmq::redis::Client::open(url)
        .unwrap()
        .get_connection_manager()
        .await
        .unwrap();
    let keys: Vec<String> = redis.keys(format!("{namespace}:*")).await.unwrap();
    let _: () = redis.del(keys).await.unwrap();
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn deployment_probe_retries_node_errors_but_keeps_permanent_http_errors() {
    let classify = |kind| {
        deployment_error(
            31337,
            EngineError::RpcError {
                kind,
                chain_id: 31337,
                rpc_url: "test".into(),
                message: "lookup".into(),
            },
        )
    };
    let kind = RpcErrorKind::ErrorResp(engine_core::error::RpcErrorResponse {
        code: -32000,
        message: "header not found".into(),
        data: None,
    });
    assert!(!is_retryable_rpc_error(&kind));
    assert!(matches!(classify(kind), JobError::Nack { .. }));
    assert!(matches!(
        classify(RpcErrorKind::TransportHttpError {
            status: 403,
            body: String::new()
        }),
        JobError::Fail(_)
    ));
}
