//! Abort each public mutation after its FULL commit and before the Redis CAS.
use super::{
    tests::{Fixture, admit, request},
    *,
};
use serde_json::json;

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn cancelled_queue_cleanup_requires_exact_unsigned_payload_and_healthy_authority() {
    let f = Fixture::fresh();
    f.initialize().await;
    let j = f.open().await;
    let payload = request("cancelled");
    admit(&j, "erc4337", "cancelled", payload.clone()).await;
    assert!(
        !j.cancelled_unbroadcast_payload("cancelled", &payload)
            .await
            .unwrap()
    );
    assert!(j.cancel_unbroadcast("cancelled").await.unwrap());
    drop(j);
    let j = f.open().await;
    assert!(
        j.cancelled_unbroadcast_payload("cancelled", &payload)
            .await
            .unwrap()
    );
    assert!(matches!(
        j.cancelled_unbroadcast_payload("cancelled", &json!({"changed":true}))
            .await,
        Err(RecoveryError::Conflict)
    ));
    // Fingerprinting deliberately ignores proposed ERC-4337 nonces. Cleanup
    // must still bind the complete persisted payload, including that nonce.
    let mut different_nonce = payload.clone();
    different_nonce["pregeneratedNonce"] = json!("0x1");
    assert!(matches!(
        j.cancelled_unbroadcast_payload("cancelled", &different_nonce)
            .await,
        Err(RecoveryError::Conflict)
    ));
    let attempted = request("attempted");
    admit(&j, "erc4337", "attempted", attempted.clone()).await;
    j.before_broadcast(
        "erc4337", "attempted",
        "erc4337:31337:0x1111111111111111111111111111111111111111:0x2222222222222222222222222222222222222222:0",
        json!({"wire":"retained"}),
    ).await.unwrap();
    j.db(|conn| {
        conn.execute(
            "UPDATE admissions SET state='quarantined' WHERE id='attempted'",
            [],
        )?;
        Ok(())
    })
    .await
    .unwrap();
    assert!(
        !j.cancelled_unbroadcast_payload("attempted", &attempted)
            .await
            .unwrap()
    );
    // Even inconsistent legacy evidence with no replay key cannot discard a
    // retained attempt. This is a negative fixture, never a repair procedure.
    j.db(|conn| {
        conn.execute(
            "UPDATE admissions SET replay_key=NULL WHERE id='attempted'",
            [],
        )?;
        Ok(())
    })
    .await
    .unwrap();
    assert!(
        !j.cancelled_unbroadcast_payload("attempted", &attempted)
            .await
            .unwrap()
    );
    let foreign = request("foreign");
    admit(&j, "eoa", "foreign", foreign.clone()).await;
    assert!(matches!(
        j.cancelled_unbroadcast_payload("foreign", &foreign).await,
        Err(RecoveryError::Conflict)
    ));
    assert!(
        !j.cancelled_unbroadcast_payload("missing", &request("missing"))
            .await
            .unwrap()
    );
    j.halt("cancellation cleanup fixture").await;
    assert!(matches!(
        j.cancelled_unbroadcast_payload("cancelled", &payload).await,
        Err(RecoveryError::RecoveryRequired(_))
    ));
    drop(j);
    f.cleanup(&[]).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn cancelled_mutations_finish_mirroring_and_retain_owner_and_serialization() {
    for operation in [
        "admission",
        "attempt",
        "terminal",
        "checkpoint",
        "chain_halt",
        "cancellation",
    ] {
        let f = Fixture::fresh();
        f.initialize().await;
        let j = f.open().await;
        let replay = "evm:31337:0x1111111111111111111111111111111111111111:0";
        let hash = alloy::primitives::B256::repeat_byte(1);
        if operation != "admission" {
            admit(
                &j,
                if operation == "cancellation" {
                    "erc4337"
                } else {
                    "eoa"
                },
                "a",
                request("a"),
            )
            .await;
        }
        if operation == "terminal" {
            j.before_broadcast(
                "eoa",
                "a",
                replay,
                json!({"transactionHash":hash,"wire":"fixture"}),
            )
            .await
            .unwrap();
        }
        let prior = RecoveryJournal::status(&f.path).unwrap().checkpoint;
        let (entered, entering) = tokio::sync::oneshot::channel();
        let (resume, resuming) = tokio::sync::oneshot::channel();
        *j.before_mirror.lock().unwrap() = Some((entered, resuming));
        let caller_journal = j.clone();
        let caller = tokio::spawn(async move {
            match operation {
                "admission" => { admit(&caller_journal, "eoa", "a", request("a")).await; Ok(()) }
                "attempt" => caller_journal.before_broadcast("eoa", "a", replay, json!({"transactionHash":hash,"wire":"fixture"})).await,
                "terminal" => caller_journal.record_terminal("eoa", "a", json!({"chainId":31337,"transactionHash":hash,"outcome":"success","finality":{"blockNumber":10,"blockHash":"0xdef","checkpointNumber":12,"checkpointHash":"head","policy":{"mode":"finalized"}}})).await,
                "checkpoint" => caller_journal.commit_checkpoint(31337, None, crate::finality::FinalityEvidence {
                    block_number:10, block_hash:alloy::primitives::B256::repeat_byte(10),
                    checkpoint_number:12, checkpoint_hash:alloy::primitives::B256::repeat_byte(12),
                    policy:crate::finality::FinalityPolicy::Finalized,
                }).await.map(|_| ()),
                "chain_halt" => caller_journal.halt_chain(31337, "fixture").await,
                "cancellation" => caller_journal.cancel_unbroadcast("a").await.map(|cancelled| assert!(cancelled)),
                _ => unreachable!(),
            }
        });
        tokio::time::timeout(Duration::from_secs(5), entering)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            RecoveryJournal::status(&f.path).unwrap().checkpoint,
            prior + 1
        );
        caller.abort();
        assert!(matches!(caller.await, Err(error) if error.is_cancelled()));
        assert!(
            j.serial.try_lock().is_err(),
            "{operation} released serialization before mirror"
        );
        if operation == "admission" {
            assert_eq!(
                j.admission_slots.available_permits(),
                MAX_CONCURRENT_ADMISSIONS - 1
            );
        }
        let weak = Arc::downgrade(&j);
        drop(j);
        assert!(matches!(
            owner_lock(&f.path, false),
            Err(RecoveryError::Locked)
        ));
        let observer = weak
            .upgrade()
            .expect("detached mutation retains journal owner");
        let health = tokio::spawn(async move { observer.ensure_healthy().await });
        resume.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), health)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        // Opening a fresh handle also verifies the marker exactly equals the
        // independent authority, with no reattach/recover or new namespace.
        let reopened = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match RecoveryJournal::open(
                    &f.path,
                    &f.url,
                    RecoveryJournal::status(&f.path).unwrap().namespace,
                )
                .await
                {
                    Ok(j) => break j,
                    Err(RecoveryError::Locked) => tokio::task::yield_now().await,
                    Err(error) => panic!("{operation}: {error}"),
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(
            reopened.admission_slots.available_permits(),
            MAX_CONCURRENT_ADMISSIONS
        );
        assert_eq!(
            RecoveryJournal::status(&f.path).unwrap().checkpoint,
            prior + 1
        );
        if operation == "chain_halt" {
            assert!(reopened.check_chain_healthy(31337).await.is_err());
        }
        if operation == "cancellation" {
            assert_eq!(
                reopened.admission_state("erc4337", "a").await.unwrap(),
                Some(AdmissionState::Quarantined)
            );
        }
        drop(reopened);
        f.cleanup(&[]).await;
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn cancellation_and_broadcast_have_one_durable_winner_across_restart() {
    const REPLAY: &str = "erc4337:31337:0x1111111111111111111111111111111111111111:0x2222222222222222222222222222222222222222:0";
    for cancel_first in [true, false] {
        let f = Fixture::fresh();
        f.initialize().await;
        let j = f.open().await;
        admit(&j, "erc4337", "race", request("race")).await;
        let prior = RecoveryJournal::status(&f.path).unwrap().checkpoint;
        let (entered, entering) = tokio::sync::oneshot::channel();
        let (resume, resuming) = tokio::sync::oneshot::channel();
        *j.before_mirror.lock().unwrap() = Some((entered, resuming));
        let operation = |journal: Arc<RecoveryJournal>, cancel| async move {
            if cancel {
                journal.cancel_unbroadcast("race").await
            } else {
                journal
                    .before_broadcast("erc4337", "race", REPLAY, json!({"wire":"original"}))
                    .await
                    .map(|()| false)
            }
        };
        let first = tokio::spawn(operation(j.clone(), cancel_first));
        tokio::time::timeout(Duration::from_secs(5), entering)
            .await
            .unwrap()
            .unwrap();
        // First authority mutation is FULL-committed but Redis publication is
        // deliberately blocked. The competing action cannot use a stale read.
        let second = tokio::spawn(operation(j.clone(), !cancel_first));
        assert!(!second.is_finished());
        resume.send(()).unwrap();
        let first = first.await.unwrap();
        let second = second.await.unwrap();
        if cancel_first {
            assert!(first.unwrap());
            assert!(matches!(second, Err(RecoveryError::RecoveryRequired(_))));
        } else {
            assert!(!first.unwrap());
            assert!(
                !second.unwrap(),
                "broadcast must prevent queue cancellation"
            );
        }
        assert_eq!(
            RecoveryJournal::status(&f.path).unwrap().checkpoint,
            prior + 1
        );
        drop(j);
        let j = f.open().await;
        let record = j.admission("erc4337", "race").await.unwrap().unwrap();
        assert_eq!(
            record.state,
            if cancel_first {
                AdmissionState::Quarantined
            } else {
                AdmissionState::Admitted
            }
        );
        assert_eq!(record.replay_key.is_some(), !cancel_first);
        assert_eq!(
            RecoveryJournal::status(&f.path).unwrap().attempts,
            u64::from(!cancel_first)
        );
        assert_eq!(j.cancel_unbroadcast("race").await.unwrap(), cancel_first);
        assert_eq!(
            RecoveryJournal::status(&f.path).unwrap().checkpoint,
            prior + 1,
            "retry must not mutate authority"
        );
        assert!(
            j.reserve_admission(
                "erc4337",
                "race",
                &admission_fingerprint("erc4337", &request("race")).unwrap(),
                request("race")
            )
            .await
            .is_ok()
                != cancel_first
        );
        drop(j);
        f.cleanup(&[]).await;
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn cancelled_db_task_retains_owner_until_its_blocking_closure_finishes() {
    let f = Fixture::fresh();
    f.initialize().await;
    let j = f.open().await;
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (resume, resuming) = std::sync::mpsc::channel();
    let caller = tokio::spawn(async move {
        j.db(move |conn| {
            let _ = entered.send(());
            resuming.recv_timeout(Duration::from_secs(5)).unwrap();
            control(conn).map(|_| ())
        })
        .await
    });
    tokio::time::timeout(Duration::from_secs(5), entering)
        .await
        .unwrap()
        .unwrap();
    caller.abort();
    assert!(matches!(caller.await, Err(error) if error.is_cancelled()));
    assert!(matches!(
        owner_lock(&f.path, false),
        Err(RecoveryError::Locked)
    ));
    resume.send(()).unwrap();
    let owner = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match owner_lock(&f.path, false) {
                Ok(owner) => break owner,
                Err(RecoveryError::Locked) => tokio::task::yield_now().await,
                Err(error) => panic!("{error}"),
            }
        }
    })
    .await
    .unwrap();
    drop(owner);
    let j = f.open().await;
    j.ensure_healthy().await.unwrap();
    drop(j);
    f.cleanup(&[]).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn graceful_shutdown_drains_cancelled_mutations_through_redis_publication() {
    let f = Fixture::fresh();
    f.initialize().await;
    let j = f.open().await;
    // On this current-thread runtime, the spawned task cannot be polled until
    // we yield. Registration must already prevent a shutdown write guard.
    let mut unpolled = Box::pin(j.run_owned(|_| async { Ok(()) }));
    std::future::poll_fn(|cx| {
        assert!(unpolled.as_mut().poll(cx).is_pending());
        assert!(j.owned_operations.try_write().is_err());
        std::task::Poll::Ready(())
    })
    .await;
    drop(unpolled);
    j.drain_mutations().await;
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (resume, resuming) = tokio::sync::oneshot::channel();
    *j.before_mirror.lock().unwrap() = Some((entered, resuming));
    let caller_journal = j.clone();
    let caller = tokio::spawn(async move {
        admit(&caller_journal, "eoa", "shutdown", request("shutdown")).await
    });
    tokio::time::timeout(Duration::from_secs(5), entering)
        .await
        .unwrap()
        .unwrap();
    caller.abort();
    assert!(matches!(caller.await, Err(error) if error.is_cancelled()));
    let mut drain = Box::pin(j.drain_mutations());
    std::future::poll_fn(|cx| {
        assert!(
            drain.as_mut().poll(cx).is_pending(),
            "shutdown returned before the cancelled mutation published Redis"
        );
        std::task::Poll::Ready(())
    })
    .await;
    resume.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), drain)
        .await
        .unwrap();
    j.ensure_healthy().await.unwrap();
    assert!(j.admission("eoa", "shutdown").await.unwrap().is_some());
    drop(j);
    let j = f.open().await;
    j.ensure_healthy().await.unwrap();
    drop(j);
    f.cleanup(&[]).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn detached_sql_holds_its_dispatch_slot_until_the_blocking_query_exits() {
    let f = Fixture::fresh();
    f.initialize().await;
    let j = f.open().await;
    let other_slots = j
        .db_slots
        .clone()
        .acquire_many_owned((DB_DISPATCH_LIMIT - 1) as u32)
        .await
        .unwrap();
    let (entered, started) = tokio::sync::oneshot::channel();
    let (resume, pause) = std::sync::mpsc::channel();
    let owner = j.clone();
    let read = tokio::spawn(async move {
        owner
            .db(move |_| {
                entered.send(()).unwrap();
                pause
                    .recv_timeout(std::time::Duration::from_secs(10))
                    .unwrap();
                Ok(())
            })
            .await
    });
    started.await.unwrap();
    read.abort();
    assert!(read.await.unwrap_err().is_cancelled());
    assert_eq!(j.db_slots.available_permits(), 0);
    let mut next = Box::pin(j.db(|_| Ok(7)));
    assert!(
        next.as_mut()
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
            .is_pending()
    );
    resume.send(()).unwrap();
    assert_eq!(next.await.unwrap(), 7);
    drop(other_slots);
    assert_eq!(j.db_slots.available_permits(), DB_DISPATCH_LIMIT);
    drop(j);
    f.cleanup(&[]).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn full_queue_retry_checks_continuity_after_reading_terminal_metadata() {
    use twmq::redis::AsyncCommands;
    for lose_marker in [false, true] {
        let f = Fixture::fresh();
        f.initialize().await;
        let j = f.open().await;
        let payload = request("saturated");
        admit(&j, "eoa", "saturated", payload.clone()).await;
        let fingerprint = admission_fingerprint("eoa", &payload).unwrap();
        let (entered, entering) = tokio::sync::oneshot::channel();
        let (resume, resuming) = tokio::sync::oneshot::channel();
        *j.before_mirror.lock().unwrap() = Some((entered, resuming));
        let owner = j.clone();
        let write = tokio::spawn(async move {
            owner
                .record_eoa_preparation_failure(
                    "saturated",
                    &payload,
                    json!({"reason":"permanent"}),
                )
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), entering)
            .await
            .unwrap()
            .unwrap();
        // SQLite already shows terminal, while publication is still blocked.
        assert_eq!(
            j.admission_state("eoa", "saturated").await.unwrap(),
            Some(AdmissionState::Terminal)
        );

        // Occupy every DB slot. A health-first read would subscribe before
        // seeing any metadata and could race an intervening SQL commit.
        let db = j
            .db_slots
            .clone()
            .acquire_many_owned(DB_DISPATCH_LIMIT as u32)
            .await
            .unwrap();
        let mut retry = Box::pin(j.retry_state("eoa", "saturated", &fingerprint));
        std::future::poll_fn(|cx| {
            assert!(retry.as_mut().poll(cx).is_pending());
            assert_eq!(
                j.probes.lock().unwrap().receiver_count(),
                0,
                "continuity check preceded metadata"
            );
            std::task::Poll::Ready(())
        })
        .await;
        drop(db);
        let subscribed = async {
            while j.probes.lock().unwrap().receiver_count() == 0 {
                tokio::task::yield_now().await;
            }
        };
        tokio::select! {
            _ = &mut retry => panic!("read returned before publication"),
            r = tokio::time::timeout(Duration::from_secs(5),subscribed) => r.unwrap()
        }
        if lose_marker {
            let mut redis = redis_connection(&f.url).await.unwrap();
            let key = j.db(|db| Ok(control(db)?.key())).await.unwrap();
            let removed: u32 = redis.del(key).await.unwrap();
            assert_eq!(removed, 1);
        }
        resume.send(()).unwrap();
        let published = tokio::time::timeout(Duration::from_secs(5), write)
            .await
            .unwrap()
            .unwrap();
        let result = tokio::time::timeout(Duration::from_secs(5), retry)
            .await
            .unwrap();
        if lose_marker {
            assert!(published.is_err());
            assert!(result.is_err());
        } else {
            assert!(published.unwrap().is_some());
            assert_eq!(result.unwrap(), Some(AdmissionState::Terminal));
            assert!(matches!(
                j.retry_state("solana", "saturated", &fingerprint).await,
                Err(RecoveryError::Conflict)
            ));
        }
        drop(j);
        f.cleanup(&[]).await;
    }
}
