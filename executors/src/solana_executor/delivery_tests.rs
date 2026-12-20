//! The same worker, Redis fence, RPC adapter and authenticated QUIC streams
//! as production. Only the cluster and the provider responses are fixtures.
use super::*;
use crate::solana_executor::leaders::tests::{packet, warm};
use solana_rpc_client_api::client_error::ErrorKind;

async fn routed() -> (Fixture, TransactionLock, quinn::Endpoint, quinn::Connection) {
    let mut f = Fixture::new().await;
    f.handler.rpc_cache = Arc::new(
        (*f.handler.rpc_cache)
            .clone()
            .with_leader_routing([SolanaChainId::SolanaLocal]),
    );
    let lock = f.seed().await;
    let (server, peer) = warm(&f.handler.rpc_cache.leaders).await;
    (f, lock, server, peer)
}

async fn quiet(peer: &quinn::Connection) {
    assert!(
        tokio::time::timeout(Duration::from_millis(60), peer.accept_uni())
            .await
            .is_err()
    );
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn leader_and_rpc_receive_one_identical_persisted_attempt_without_an_extra_credit() {
    let (f, lock, _server, peer) = routed().await;
    let (client, seen, server) = rpc(vec![
        status(Value::Null),
        reply("getBlockHeight", json!(100)),
        reply("sendTransaction", json!(f.attempt.signature.to_string())),
    ])
    .await;
    let outcome = f
        .handler
        .execute_transaction(&client, &f.data, &lock, 1)
        .await;
    assert!(matches!(
        assert_nack(outcome),
        SolanaExecutorError::TransactionSent { .. }
    ));
    finish(server).await;
    let stored = f.stored(&lock).await;
    assert_eq!(stored.broadcast_attempts, 1);
    assert_eq!(stored.signature, f.attempt.signature);
    let wire = stored.signed_transaction.unwrap();
    let sent = &seen.lock().unwrap()[2]["params"].clone();
    assert_eq!(sent[0], wire);
    assert_eq!(sent[1]["maxRetries"], 0);
    assert_eq!(sent[1]["skipPreflight"], false);
    assert_eq!(
        packet(&peer).await,
        base64::engine::general_purpose::STANDARD
            .decode(&wire)
            .unwrap()
    );
    // The next immediate reconciliation can read status, not send to either destination.
    let (client, _, server) = rpc(vec![
        status(Value::Null),
        reply("getBlockHeight", json!(100)),
    ])
    .await;
    let outcome = f
        .handler
        .execute_transaction(&client, &f.data, &lock, 2)
        .await;
    assert!(matches!(
        assert_nack(outcome),
        SolanaExecutorError::NotYetConfirmed { .. }
    ));
    finish(server).await;
    quiet(&peer).await;
    assert_eq!(f.stored(&lock).await.broadcast_attempts, 1);
    lock.release().await.unwrap();
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn leader_delivery_waits_for_signed_preflight_and_cannot_hide_a_lost_rpc_reply() {
    let (f, lock, _server, peer) = routed().await;
    let router = f
        .handler
        .rpc_cache
        .leaders
        .get(SolanaChainId::SolanaLocal)
        .unwrap();
    let expected = f.attempt.signature.to_string();
    let wire = SolanaExecutorJobHandler::validated_attempt_wire(&f.data, &f.attempt)
        .ok()
        .unwrap();
    let (client, seen, server) = rpc(vec![reply(
        "simulateTransaction",
        json!({"context":{"slot":10},"value":{"err":null}}),
    )])
    .await;
    let delayed = async {
        assert_eq!(packet(&peer).await, wire.bytes);
        Err(ErrorKind::Custom("lost primary reply".into()).into())
    };
    let result = router
        .dispatch(
            delayed,
            &client,
            &wire,
            CommitmentLevel::Processed,
            &expected,
            &lock,
        )
        .await;
    assert!(result.is_err());
    finish(server).await;
    assert_eq!(
        seen.lock().unwrap()[0]["params"],
        json!([wire.encoded, {
            "encoding":"base64", "sigVerify":true, "replaceRecentBlockhash":false, "commitment":"processed"
        }])
    );
    quiet(&peer).await;
    lock.release().await.unwrap();
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn leader_delivery_withholds_bytes_after_rejection_mismatch_bad_simulation_and_owner_loss() {
    let (f, lock, _server, peer) = routed().await;
    let router = f
        .handler
        .rpc_cache
        .leaders
        .get(SolanaChainId::SolanaLocal)
        .unwrap();
    let wire = SolanaExecutorJobHandler::validated_attempt_wire(&f.data, &f.attempt)
        .ok()
        .unwrap();
    let expected = f.attempt.signature.to_string();
    let commitment = CommitmentLevel::Finalized;
    let (client, _, server) = rpc(vec![
        reply(
            "simulateTransaction",
            json!({"context":{"slot":1},"value":{}}),
        ),
        reply(
            "simulateTransaction",
            json!({"context":{"slot":2},"value":{"err":"AccountNotFound"}}),
        ),
    ])
    .await;
    for _ in 0..2 {
        let delayed = async {
            tokio::time::sleep(Duration::from_millis(130)).await;
            Err(ErrorKind::Custom("send never acknowledged".into()).into())
        };
        assert!(
            router
                .dispatch(delayed, &client, &wire, commitment, &expected, &lock)
                .await
                .is_err()
        );
    }
    finish(server).await;
    let rejected = async { Err(ErrorKind::Custom("preflight failed".into()).into()) };
    assert!(
        router
            .dispatch(rejected, &client, &wire, commitment, &expected, &lock)
            .await
            .is_err()
    );
    let wrong = async { Ok("other".into()) };
    assert_eq!(
        router
            .dispatch(wrong, &client, &wire, commitment, &expected, &lock)
            .await
            .unwrap(),
        "other"
    );
    let lose_lock = async {
        let _: () = f
            .redis
            .clone()
            .del(format!("{}:solana_tx_lock:intent", f.namespace))
            .await
            .unwrap();
        Ok(expected.clone())
    };
    assert_eq!(
        router
            .dispatch(lose_lock, &client, &wire, commitment, &expected, &lock)
            .await
            .unwrap(),
        expected
    );
    quiet(&peer).await;
    f.cleanup().await;
}
