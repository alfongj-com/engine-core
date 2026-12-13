//! Real worker paths, HTTP, SQLite and Redis. Only the oldest retained
//! operation has a receipt. Newer submissions returned no result or lost.
use super::*;
use crate::external_bundler::{deployment::RedisDeploymentCache, send::ExternalBundlerSendHandler};
use engine_aa_types::VersionedUserOp;

async fn sender(f: &Fixture) -> ExternalBundlerSendHandler<Service> {
    let service = Arc::new(Service(f.chain.clone()));
    let lock = RedisDeploymentLock::new(f.client.clone())
        .await
        .unwrap()
        .with_namespace(Some(f.namespace.clone()));
    let confirm = Queue::builder()
        .redis_connection_manager(f.redis.clone(), f.client.clone())
        .name(format!("{}:history-confirm", f.namespace))
        .handler(UserOpConfirmationHandler::new(
            service.clone(),
            lock.clone(),
            f.webhooks.clone(),
            f.registry.clone(),
        ))
        .build()
        .await
        .unwrap();
    ExternalBundlerSendHandler {
        chain_service: service,
        userop_signer: Arc::new(engine_core::userop::UserOpSigner {
            iaw_client: thirdweb_core::iaw::IAWClient::new("http://127.0.0.1:1").unwrap(),
        }),
        deployment_cache: RedisDeploymentCache::new(f.client.clone()).await.unwrap(),
        deployment_lock: lock,
        webhook_queue: f.webhooks.clone(),
        confirm_queue: Arc::new(confirm),
        transaction_registry: f.registry.clone(),
    }
}

fn chain_evidence(job: &UserOpConfirmationJobData, success: bool) -> (Value, Value) {
    let mut data = vec![];
    for value in [7, u64::from(success), 100, 10] {
        data.extend_from_slice(&U256::from(value).to_be_bytes::<32>());
    }
    let mut outer = receipt(true);
    outer["logs"] = json!([{
        "address":job.entrypoint_address,
        "topics":[keccak256("UserOperationEvent(bytes32,address,address,uint256,bool,uint256,uint256)"),
            job.user_op_hash,job.account_address.into_word(),B256::ZERO],
        "data":format!("0x{}",hex::encode(data)), "removed":false,
        "blockHash":B256::repeat_byte(10), "blockNumber":"0xa", "transactionHash":B256::repeat_byte(1),
        "transactionIndex":"0x0", "logIndex":"0x0"
    }]);
    let mut untyped = outer.clone();
    untyped.as_object_mut().unwrap().remove("type");
    let operation = json!({"userOpHash":job.user_op_hash,"entryPoint":job.entrypoint_address,
        "sender":job.account_address,"nonce":"0x7","paymaster":Address::ZERO,
        "actualGasCost":"0x64","actualGasUsed":"0xa","success":success,"logs":[],"receipt":untyped});
    (outer, operation)
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn older_hash_wins_after_a_lost_send_response() {
    const CHILD: &str = "ENGINE_TEST_USEROP_HISTORY";
    let Ok(outcome) = std::env::var(CHILD) else {
        for outcome in ["success", "reverted"] {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "finality::tests::userop_history::older_hash_wins_after_a_lost_send_response",
                    "--ignored",
                    "--nocapture",
                ])
                .env(CHILD, outcome)
                .output()
                .unwrap();
            assert!(
                output.status.success()
                    && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
                "{} {}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
        return;
    };
    let f = Fixture::new().await;
    let directory = std::env::temp_dir().join(format!("history-{}", uuid::Uuid::new_v4()));
    let path = directory.join("journal.sqlite");
    let prefix = format!("{}_journal", f.namespace.replace(':', "_"));
    let url = std::env::var("TEST_REDIS_URL").unwrap();
    recovery::RecoveryJournal::initialize(&path, &url, Some(prefix.clone()))
        .await
        .unwrap();
    let journal = recovery::RecoveryJournal::open(&path, &url, Some(prefix.clone()))
        .await
        .unwrap();
    let account = Address::repeat_byte(5);
    let entrypoint = Address::repeat_byte(4);
    let mut queued = job(UserOpConfirmationJobData {
        transaction_id: "intent".into(),
        chain_id: 31337,
        account_address: account,
        user_op_hash: Bytes::new(),
        nonce: U256::from(7),
        entrypoint_address: Some(entrypoint),
        deployment_lock_acquired: false,
        deployment_lock_id: None,
        webhook_options: vec![],
        rpc_credentials: RpcCredentials::Configured,
        original_queued_timestamp: None,
    });
    let send_job = job(seed_userop_journal(&journal, &mut queued.job.data).await);
    let (mut outer, operation) = chain_evidence(&queued.job.data, outcome == "success");
    let first = queued.job.data.user_op_hash.clone();
    let mut hashes = vec![json!(first)];
    let mut wire = journal
        .userop_poll_window("intent", 0)
        .await
        .unwrap()
        .remove(0)
        .user_operation;
    let key = format!("erc4337:31337:{entrypoint:#x}:{account:#x}:7");
    for fee in 11..=14 {
        let VersionedUserOp::V0_6(op) = &mut wire else {
            unreachable!()
        };
        op.max_fee_per_gas = U256::from(fee);
        let hash = wire.hash_with_custom_entrypoint(31337, entrypoint).unwrap();
        journal
            .before_broadcast(
                "erc4337",
                "intent",
                &key,
                json!({
                    "chainId":31337,"sender":account,"entrypoint":entrypoint,
                    "nonce":U256::from(7),"userOperation":wire
                }),
            )
            .await
            .unwrap();
        queued.job.data.user_op_hash = Bytes::copy_from_slice(hash.as_slice());
        hashes.push(json!(hash));
    }
    drop(journal);
    let journal = recovery::RecoveryJournal::open(&path, &url, Some(prefix.clone()))
        .await
        .unwrap();
    recovery::install(journal.clone()).unwrap();
    for turn in [0, 1, 2, 3, 4, u32::MAX] {
        let candidates = journal.userop_poll_window("intent", turn).await.unwrap();
        let observed: Vec<_> = candidates
            .iter()
            .map(|op| json!(op.hash().unwrap()))
            .collect();
        assert_eq!(
            observed,
            [hashes[4].clone(), hashes[(turn % 4) as usize].clone()]
        );
    }
    let worker = sender(&f).await;
    // Even an expired send can recover a receipt, without re-signing,
    // extending any lease or calling eth_sendUserOperation.
    {
        let mut s = f.state.lock().unwrap();
        let _: engine_core::rpc_clients::UserOperationReceipt =
            serde_json::from_value(operation.clone()).unwrap();
        let _: alloy::rpc::types::TransactionReceipt =
            serde_json::from_value(outer.clone()).unwrap();
        s.userop = Some(operation);
        s.match_userop_hash = true;
        s.receipt = Some(outer.clone());
    }
    let sent = worker.process(&send_job).await.unwrap_or_else(|failure| {
        let (JobError::Nack { error, .. } | JobError::Fail(error)) = failure;
        panic!(
            "expected recovered send, got {error}. Lookups {:?}",
            f.state.lock().unwrap().userop_lookups
        );
    });
    assert_eq!(sent.user_op_hash, first);
    assert!(sent.deployment_lock_id.is_none() && !sent.deployment_lock_acquired);
    assert!(
        journal
            .terminal_evidence("erc4337", "intent")
            .await
            .unwrap()
            .is_none()
    );
    {
        let mut s = f.state.lock().unwrap();
        assert_eq!(s.calls, ["eth_getUserOperationReceipt"; 2]);
        assert_eq!(s.userop_lookups, [hashes[4].clone(), hashes[0].clone()]);
        s.match_userop_hash = false;
    }
    // A receipt belonging to a different query must not even promote a send.
    assert_nack(worker.process(&send_job).await);
    f.state.lock().unwrap().match_userop_hash = true;

    let handler = UserOpConfirmationHandler::new(
        Arc::new(Service(f.chain.clone())),
        worker.deployment_lock.clone(),
        f.webhooks.clone(),
        f.registry.clone(),
    );
    let mut changed = queued.clone();
    changed.job.data.user_op_hash = Bytes::from(vec![99; 32]);
    let calls = f.state.lock().unwrap().calls.len();
    assert_nack(handler.process(&changed).await);
    assert_eq!(f.state.lock().unwrap().calls.len(), calls);
    assert_nack(handler.process(&queued).await); // head below inclusion
    {
        let mut s = f.state.lock().unwrap();
        s.head = 20;
        s.receipt.as_mut().unwrap()["logs"] = json!([]);
    }
    assert_nack(handler.process(&queued).await);
    assert!(
        journal
            .terminal_evidence("erc4337", "intent")
            .await
            .unwrap()
            .is_none()
    );
    f.state.lock().unwrap().receipt = Some(outer.take());
    match handler.process(&queued).await {
        Ok(result) if outcome == "success" => assert_eq!(result.user_op_hash, first),
        Err(JobError::Fail(UserOpConfirmationError::TransactionFailed { receipt, .. }))
            if outcome == "reverted" =>
        {
            assert_eq!(receipt.user_op_hash, first)
        }
        _ => panic!("expected older operation to settle"),
    }
    let proof = journal
        .terminal_evidence("erc4337", "intent")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(proof["userOperationHash"], hashes[0]);
    assert_eq!(proof["outcome"], outcome);
    assert_eq!(json!(queued.job.data.user_op_hash), hashes[4]);
    journal.halt_chain(31337, "test").await.unwrap();
    assert!(journal.userop_poll_window("intent", 0).await.is_err());
    let _: () = f
        .redis
        .clone()
        .del(format!("{prefix}:recovery:checkpoint"))
        .await
        .unwrap();
    f.cleanup().await;
    std::fs::remove_dir_all(directory).unwrap();
}
