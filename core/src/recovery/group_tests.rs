use super::super::{
    projection_tests::kill_action_at,
    tests::{Fixture, admit, request},
};
use super::*;
use alloy::primitives::B256;
use serde_json::json;
use tokio::task::JoinHandle;

fn key(nonce: u64) -> String {
    format!("evm:31337:0x1111111111111111111111111111111111111111:{nonce}")
}

fn attempt(nonce: u64) -> Value {
    json!({"transactionHash": B256::repeat_byte(nonce as u8), "signedTransaction": format!("wire-{nonce}")})
}

fn wire(id: &str, nonce: u64) -> Broadcast {
    Broadcast::new("eoa", id, &key(nonce), &request(id), attempt(nonce)).unwrap()
}

fn proof(nonce: u64) -> Value {
    json!({"chainId":31337, "transactionHash":B256::repeat_byte(nonce as u8),
        "outcome":"success","finality":{"blockNumber":10,"blockHash":"0xdef",
        "checkpointNumber":11,"checkpointHash":"hash-11","policy":{"mode":"finalized"}}})
}

async fn queued(group: &Group, count: usize) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let waiting = group
                .waiting
                .lock()
                .unwrap()
                .values()
                .map(VecDeque::len)
                .sum::<usize>();
            if waiting == count {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("calls must register before releasing the serial lock");
}

fn submit(
    j: &Arc<RecoveryJournal>,
    id: &str,
    payload: Value,
) -> JoinHandle<Result<AdmissionReservation>> {
    let j = j.clone();
    let id = id.to_owned();
    tokio::spawn(async move {
        let fingerprint = admission_fingerprint("eoa", &payload)?;
        j.reserve_admission("eoa", &id, &fingerprint, payload).await
    })
}

#[test]
fn packing_is_bounded_isolated_and_fifo_even_for_an_oversized_singleton() {
    let group = Group::default();
    let a = fairness::ChainScope::Evm(1);
    let b = fairness::ChainScope::Evm(2);
    for (chain, rows, bytes) in [
        (a, 1, MAX_BYTES + 1),
        (b, 3, 3),
        (a, 64, 4),
        (a, 64, 5),
        (a, 1, 6),
        (a, 3, MAX_BYTES),
    ] {
        group
            .waiting
            .lock()
            .unwrap()
            .entry(chain)
            .or_default()
            .push_back(Entry {
                operation: Operation::Broadcast(vec!["test".to_owned(); rows]),
                bytes,
                apply: Box::new(|_| Ok(Change::Unchanged(()))),
                reply: oneshot::channel().0,
            });
    }
    let take = |chain| {
        group
            .take(chain)
            .into_iter()
            .map(|e| e.bytes)
            .collect::<Vec<_>>()
    };
    assert_eq!(take(a), [MAX_BYTES + 1]);
    assert_eq!(take(a), [4, 5]);
    assert_eq!(take(b), [3]);
    assert_eq!(take(a), [6]);
    assert_eq!(take(a), [MAX_BYTES]);
    assert!(group.waiting.lock().unwrap().is_empty());
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn same_id_conflicts_are_local_and_cancelled_callers_keep_capacity_until_ack() {
    let f = Fixture::fresh();
    f.initialize().await;
    let j = f.open().await;
    let serial = j.serial.lock().await;
    let (entered, paused) = oneshot::channel();
    let (resume, resumed) = oneshot::channel();
    *j.before_ack.lock().unwrap() = Some((entered, resumed));
    let first = submit(&j, "a", request("a"));
    queued(&j.group, 1).await;
    let same = submit(&j, "a", request("a"));
    let bad = submit(&j, "a", request("changed"));
    let other = submit(&j, "b", request("b"));
    queued(&j.group, 4).await;
    drop(serial);
    tokio::time::timeout(Duration::from_secs(5), paused)
        .await
        .unwrap()
        .unwrap();
    assert!(
        !first.is_finished() && !same.is_finished() && !bad.is_finished() && !other.is_finished()
    );
    let state = RecoveryJournal::status(&f.path).unwrap();
    assert_eq!(
        (state.admissions, state.checkpoint, state.projection_pending),
        (2, 1, true)
    );
    first.abort();
    assert!(first.await.is_err());
    assert_eq!(
        j.admission_slots.available_permits(),
        MAX_CONCURRENT_ADMISSIONS - 4
    );
    let close = tokio::spawn({
        let j = j.clone();
        async move { j.close_and_drain().await }
    });
    tokio::task::yield_now().await;
    assert!(!close.is_finished());
    resume.send(()).unwrap();
    assert_eq!(same.await.unwrap().unwrap().payload, request("a"));
    assert!(matches!(bad.await.unwrap(), Err(RecoveryError::Conflict)));
    assert_eq!(other.await.unwrap().unwrap().payload, request("b"));
    close.await.unwrap();
    assert_eq!(
        j.admission_slots.available_permits(),
        MAX_CONCURRENT_ADMISSIONS
    );
    assert!(matches!(
        submit(&j, "late", request("late")).await.unwrap(),
        Err(RecoveryError::Busy)
    ));
    drop(j);
    let j = f.open().await;
    assert_eq!(
        j.admission("eoa", "a").await.unwrap().unwrap().payload,
        request("a")
    );
    assert!(!RecoveryJournal::status(&f.path).unwrap().projection_pending);
    drop(j);
    f.cleanup(&[]).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn failed_range_rolls_back_its_prefix_and_cannot_steal_a_peer_nonce() {
    let f = Fixture::fresh();
    f.initialize().await;
    let j = f.open().await;
    for id in ["a", "b", "c", "d"] {
        admit(&j, "eoa", id, request(id)).await;
    }
    let serial = j.serial.lock().await;
    let submit = |values| {
        let j = j.clone();
        tokio::spawn(async move { j.before_broadcast_batch(values).await })
    };
    let conflict = submit(vec![wire("a", 1), wire("b", 1)]);
    queued(&j.group, 1).await;
    let winner = submit(vec![wire("c", 1), wire("d", 2)]);
    queued(&j.group, 2).await;
    let loser = submit(vec![wire("b", 2)]);
    queued(&j.group, 3).await;
    drop(serial);
    assert!(matches!(
        conflict.await.unwrap(),
        Err(RecoveryError::Conflict)
    ));
    winner.await.unwrap().unwrap();
    assert!(matches!(loser.await.unwrap(), Err(RecoveryError::Conflict)));
    let state = RecoveryJournal::status(&f.path).unwrap();
    assert_eq!((state.checkpoint, state.attempts), (5, 2));
    for id in ["a", "b"] {
        assert!(
            j.admission("eoa", id)
                .await
                .unwrap()
                .unwrap()
                .replay_key
                .is_none()
        );
    }
    let changed = Broadcast::new("eoa", "a", &key(3), &request("wrong"), attempt(3)).unwrap();
    assert!(matches!(
        j.before_broadcast_batch(vec![changed]).await,
        Err(RecoveryError::Conflict)
    ));
    assert!(j.before_broadcast_batch(vec![]).await.is_err());
    assert!(
        j.before_broadcast_batch((0..65).map(|_| wire("c", 1)).collect())
            .await
            .is_err()
    );
    j.before_broadcast_batch(vec![wire("c", 1), wire("d", 2)])
        .await
        .unwrap();
    assert_eq!(RecoveryJournal::status(&f.path).unwrap().checkpoint, 5);
    // An exact hash belonging to a *different* reservation or projected nonce
    // must not participate in terminal cleanup.
    assert!(
        !j.record_eoa_terminal("eoa", "c", &key(2), proof(1))
            .await
            .unwrap()
    );
    assert!(
        !j.record_eoa_terminal("eoa", "c", &key(1), proof(2))
            .await
            .unwrap()
    );
    assert!(
        j.record_eoa_terminal("eoa", "c", &key(1), proof(1))
            .await
            .unwrap()
    );
    assert_eq!(RecoveryJournal::status(&f.path).unwrap().terminal, 1);
    assert!(j.before_broadcast_batch(vec![wire("c", 1)]).await.is_err());
    drop(j);
    f.cleanup(&[]).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn sqlite_error_rolls_back_the_whole_group_and_latches_the_safety_gate() {
    let f = Fixture::fresh();
    f.initialize().await;
    let j = f.open().await;
    j.db(|c| {
        c.execute_batch(
            "CREATE TRIGGER fail_second BEFORE INSERT ON admissions WHEN NEW.id='b'
                         BEGIN SELECT RAISE(ABORT,'injected group storage fault'); END;",
        )?;
        Ok(())
    })
    .await
    .unwrap();
    let serial = j.serial.lock().await;
    let first = submit(&j, "a", request("a"));
    queued(&j.group, 1).await;
    let second = submit(&j, "b", request("b"));
    queued(&j.group, 2).await;
    drop(serial);
    for result in [first, second] {
        assert!(matches!(
            result.await.unwrap(),
            Err(RecoveryError::RecoveryRequired(_))
        ));
    }
    let state = RecoveryJournal::status(&f.path).unwrap();
    assert_eq!(
        (state.admissions, state.checkpoint, state.halted),
        (0, 0, true)
    );
    assert!(j.ensure_healthy().await.is_err());
    drop(j);
    f.cleanup(&[]).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn conflicting_terminal_in_same_group_retains_both_witnesses_without_a_success_reply() {
    let f = Fixture::fresh();
    f.initialize().await;
    let j = f.open().await;
    admit(&j, "eoa", "a", request("a")).await;
    j.before_broadcast_batch(vec![wire("a", 1)]).await.unwrap();
    let serial = j.serial.lock().await;
    let submit = |value| {
        let j = j.clone();
        tokio::spawn(async move { j.record_eoa_terminal("eoa", "a", &key(1), value).await })
    };
    let first = submit(proof(1));
    queued(&j.group, 1).await;
    let mut reverted = proof(1);
    reverted["outcome"] = json!("reverted");
    let second = submit(reverted);
    queued(&j.group, 2).await;
    drop(serial);
    for reply in [first, second] {
        assert!(matches!(
            reply.await.unwrap(),
            Err(RecoveryError::RecoveryRequired(
                "terminal evidence conflict"
            ))
        ));
    }
    let state = RecoveryJournal::status(&f.path).unwrap();
    assert!(state.halted && state.projection_pending);
    assert_eq!(
        j.terminal_evidence("eoa", "a").await.unwrap().unwrap(),
        proof(1)
    );
    let count: i64 = connection(&f.path, true)
        .unwrap()
        .query_row(
            "SELECT count(*) FROM terminal_evidence WHERE id='a'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 2);
    drop(j);
    assert!(
        RecoveryJournal::open(&f.path, &f.url, state.namespace)
            .await
            .is_err()
    );
    f.cleanup(&[]).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL; subprocess SIGKILL"]
async fn grouped_attempts_reopen_as_one_complete_checkpoint_at_every_crash_cut() {
    for cut in [
        "after_authority_commit",
        "after_redis_apply",
        "before_ack",
        "after_ack",
    ] {
        let f = Fixture::fresh();
        f.initialize().await;
        let j = f.open().await;
        for id in ["a", "b", "c"] {
            admit(&j, "eoa", id, request(id)).await;
        }
        drop(j);
        kill_action_at(&f, cut, "group").await;
        let state = RecoveryJournal::status(&f.path).unwrap();
        assert_eq!(
            (state.attempts, state.checkpoint, state.projection_pending),
            (3, 4, cut != "after_ack")
        );
        let j = f.open().await;
        let wires = crash_group();
        j.before_broadcast_batch(wires).await.unwrap();
        let state = RecoveryJournal::status(&f.path).unwrap();
        assert_eq!(
            (state.attempts, state.checkpoint, state.projection_pending),
            (3, 4, false)
        );
        for (index, id) in ["a", "b", "c"].into_iter().enumerate() {
            let nonce = index as u64 + 1;
            assert_eq!(
                j.latest_eoa_attempt(id, &key(nonce)).await.unwrap(),
                Some(attempt(nonce))
            );
        }
        drop(j);
        f.cleanup(&[]).await;
    }
}

pub(in crate::recovery) fn crash_group() -> Vec<Broadcast> {
    vec![wire("a", 1), wire("b", 2), wire("c", 3)]
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn disjoint_phases_share_one_checkpoint_but_a_range_fences_every_id() {
    let f = Fixture::fresh();
    f.initialize().await;
    let j = f.open().await;
    for id in ["a", "b", "c", "d", "e"] {
        admit(&j, "eoa", id, request(id)).await;
    }
    j.before_broadcast_batch(vec![wire("c", 3)]).await.unwrap();
    let serial = j.serial.lock().await;
    let (entered, paused) = oneshot::channel();
    let (resume, resumed) = oneshot::channel();
    *j.before_ack.lock().unwrap() = Some((entered, resumed));
    let new = submit(&j, "fresh", request("fresh"));
    let range = tokio::spawn({
        let j = j.clone();
        async move {
            j.before_broadcast_batch(vec![wire("a", 1), wire("b", 2)])
                .await
        }
    });
    let settle = tokio::spawn({
        let j = j.clone();
        async move { j.record_eoa_terminal("eoa", "c", &key(3), proof(3)).await }
    });
    let reject = tokio::spawn({
        let j = j.clone();
        async move {
            j.record_eoa_preparation_failure("d", &request("d"), json!({"reason":"invalid"}))
                .await
        }
    });
    let prepare = tokio::spawn({
        let j = j.clone();
        async move {
            j.validate_eoa_preparation("e", &key(5), &request("e"))
                .await
        }
    });
    queued(&j.group, 5).await;
    // The *last* ID in the range must prevent settlement in the same group.
    let later = tokio::spawn({
        let j = j.clone();
        async move { j.record_eoa_terminal("eoa", "b", &key(2), proof(2)).await }
    });
    queued(&j.group, 6).await;
    let tail = submit(&j, "last", request("last"));
    queued(&j.group, 7).await;
    drop(serial);
    tokio::time::timeout(Duration::from_secs(5), paused)
        .await
        .unwrap()
        .unwrap();
    let state = RecoveryJournal::status(&f.path).unwrap();
    assert_eq!(
        (
            state.checkpoint,
            state.admissions,
            state.attempts,
            state.terminal
        ),
        (7, 6, 3, 2)
    );
    assert!(state.projection_pending);
    assert!(
        !new.is_finished()
            && !range.is_finished()
            && !settle.is_finished()
            && !reject.is_finished()
            && !prepare.is_finished()
            && !later.is_finished()
            && !tail.is_finished()
    );
    queued(&j.group, 2).await;
    resume.send(()).unwrap();
    assert_eq!(new.await.unwrap().unwrap().payload, request("fresh"));
    range.await.unwrap().unwrap();
    assert!(settle.await.unwrap().unwrap());
    assert_eq!(
        reject.await.unwrap().unwrap(),
        Some(json!({"reason":"invalid"}))
    );
    prepare.await.unwrap().unwrap();
    assert!(later.await.unwrap().unwrap());
    assert_eq!(tail.await.unwrap().unwrap().payload, request("last"));
    let state = RecoveryJournal::status(&f.path).unwrap();
    assert_eq!(
        (
            state.checkpoint,
            state.admissions,
            state.attempts,
            state.terminal
        ),
        (8, 7, 3, 3)
    );
    assert!(!state.projection_pending);
    drop(j);
    f.cleanup(&[]).await;
}

fn point(height: u8) -> crate::finality::FinalityEvidence {
    crate::finality::FinalityEvidence {
        block_number: 1,
        block_hash: B256::repeat_byte(1),
        checkpoint_number: height.into(),
        checkpoint_hash: B256::repeat_byte(height),
        policy: crate::finality::FinalityPolicy::Finalized,
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn checkpoint_guards_see_prior_savepoints_and_wait_for_the_common_ack() {
    let f = Fixture::fresh();
    f.initialize().await;
    let j = f.open().await;
    assert!(j.commit_checkpoint(1, None, point(10)).await.unwrap());
    let serial = j.serial.lock().await;
    let (entered, paused) = oneshot::channel();
    let (resume, resumed) = oneshot::channel();
    *j.before_ack.lock().unwrap() = Some((entered, resumed));
    let propose = |chain, old, next| {
        let j = j.clone();
        tokio::spawn(async move { j.commit_checkpoint(chain, old, point(next)).await })
    };
    let reuse = propose(1, Some(point(10)), 10);
    queued(&j.group, 1).await;
    let advance = propose(1, Some(point(10)), 11);
    queued(&j.group, 2).await;
    let stale = propose(1, Some(point(10)), 12);
    let peer = propose(2, None, 20);
    let admission = submit(&j, "tx", request("tx"));
    queued(&j.group, 5).await;
    drop(serial);
    tokio::time::timeout(Duration::from_secs(5), paused)
        .await
        .unwrap()
        .unwrap();
    for task in [&reuse, &advance, &stale, &peer] {
        assert!(!task.is_finished());
    }
    assert!(!admission.is_finished());
    let state = RecoveryJournal::status(&f.path).unwrap();
    assert_eq!(
        (state.admissions, state.checkpoint, state.projection_pending),
        (1, 2, true)
    );
    advance.abort();
    assert!(advance.await.is_err());
    resume.send(()).unwrap();
    assert!(reuse.await.unwrap().unwrap());
    assert!(!stale.await.unwrap().unwrap());
    assert!(peer.await.unwrap().unwrap());
    admission.await.unwrap().unwrap();
    j.drain_mutations().await;
    drop(j);
    let j = f.open().await;
    assert_eq!(j.load_checkpoint(1).await.unwrap(), Some(point(11)));
    assert_eq!(j.load_checkpoint(2).await.unwrap(), Some(point(20)));
    assert_eq!(RecoveryJournal::status(&f.path).unwrap().checkpoint, 2);
    drop(j);
    f.cleanup(&[]).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn checkpoint_fork_takes_an_exclusive_turn_and_blocks_a_waiting_broadcast() {
    let f = Fixture::fresh();
    f.initialize().await;
    let j = f.open().await;
    admit(&j, "eoa", "tx", request("tx")).await;
    assert!(j.commit_checkpoint(31337, None, point(10)).await.unwrap());
    let fork = |height| crate::finality::FinalityEvidence {
        checkpoint_hash: B256::repeat_byte(99),
        ..point(height)
    };
    // Suspected conflict with a stale observation can neither halt nor
    // overwrite the durable winner.
    assert!(
        !j.commit_checkpoint(31337, Some(point(9)), fork(9))
            .await
            .unwrap()
    );
    assert_eq!(j.load_checkpoint(31337).await.unwrap(), Some(point(10)));
    let serial = j.serial.lock().await;
    let halt = tokio::spawn({
        let j = j.clone();
        async move { j.commit_checkpoint(31337, Some(point(10)), fork(10)).await }
    });
    // Wait until the conflicting comparison owns the one lane, parked on
    // the serial lock. Its proposal must not enter the ordinary group.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            tokio::select! {
                biased;
                permit = j.fairness.acquire() => drop(permit),
                _ = std::future::ready(()) => break,
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(j.group.waiting.lock().unwrap().is_empty());
    let send = tokio::spawn({
        let j = j.clone();
        async move { j.before_broadcast_batch(vec![wire("tx", 1)]).await }
    });
    queued(&j.group, 1).await;
    drop(serial);
    assert!(matches!(
        halt.await.unwrap(),
        Err(RecoveryError::RecoveryRequired(_))
    ));
    assert!(matches!(
        send.await.unwrap(),
        Err(RecoveryError::RecoveryRequired(_))
    ));
    j.drain_mutations().await;
    drop(j);
    let j = f.open().await;
    assert!(j.check_chain_healthy(31337).await.is_err());
    j.check_chain_healthy(1).await.unwrap();
    let state = RecoveryJournal::status(&f.path).unwrap();
    assert_eq!(
        (state.checkpoint, state.attempts, state.projection_pending),
        (3, 0, false)
    );
    drop(j);
    f.cleanup(&[]).await;
}

#[test]
fn a_turn_serves_its_own_prefix_then_at_most_one_disjoint_scoped_neighbor() {
    use crate::execution_options::solana::SolanaChainId;
    use fairness::ChainScope::{Evm, Solana, Unknown};
    let group = Group::default();
    let local = Solana(SolanaChainId::SolanaLocal);
    let add = |chain, operation, bytes| {
        group
            .waiting
            .lock()
            .unwrap()
            .entry(chain)
            .or_default()
            .push_back(Entry {
                operation,
                bytes,
                apply: Box::new(|_| Ok(Change::Unchanged(()))),
                reply: oneshot::channel().0,
            });
    };
    let take = |chain| {
        group
            .take(chain)
            .into_iter()
            .map(|entry| entry.bytes)
            .collect::<Vec<_>>()
    };
    add(Unknown, Operation::Admission("busy".into()), 1);
    add(
        Evm(1),
        Operation::Broadcast(vec!["head".into(), "tail".into()]),
        2,
    );
    add(Evm(1), Operation::Admission("a".into()), 3);
    add(Evm(2), Operation::Admission("b".into()), 4);
    add(Evm(2), Operation::Terminal("tail".into()), 5);
    add(Evm(2), Operation::Admission("c".into()), 6);
    add(local, Operation::Admission("sol".into()), 7);
    assert!(take(Evm(3)).is_empty());
    // Stop at the last-member conflict. Do not skip it to reach "c" or Solana.
    assert_eq!(take(Evm(1)), [2, 3, 4]);
    add(Evm(1), Operation::Admission("sol".into()), 8);
    assert_eq!(take(Evm(1)), [8, 5, 6]);
    add(Evm(1), Operation::Admission("sol".into()), 9);
    add(Evm(1), Operation::Admission("d".into()), 10);
    // Same phase, same ID, different chain. The peer has to wait.
    assert_eq!(take(local), [7]);
    add(local, Operation::Admission("e".into()), 11);
    assert_eq!(take(Unknown), [1]);
    // Wrap to the first scoped queue. Never mix with the unscoped fallback.
    add(Unknown, Operation::Admission("pending".into()), 12);
    assert_eq!(take(local), [11, 9, 10]);
    assert_eq!(take(Unknown), [12]);
    assert!(group.waiting.lock().unwrap().is_empty());
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn scoped_peers_share_one_durable_turn_and_keep_independent_replies() {
    let f = Fixture::fresh();
    f.initialize().await;
    let j = f.open().await;
    let serial = j.serial.lock().await;
    let (entered, paused) = oneshot::channel();
    let (resume, resumed) = oneshot::channel();
    *j.before_ack.lock().unwrap() = Some((entered, resumed));
    let reserve = |chain, id: &'static str| {
        let j = j.clone();
        tokio::spawn(fairness::scope(
            fairness::ChainScope::Evm(chain),
            async move {
                let mut payload = request(id);
                payload["chainId"] = json!(chain);
                let fingerprint = admission_fingerprint("eoa", &payload)?;
                j.reserve_admission("eoa", id, &fingerprint, payload).await
            },
        ))
    };
    let a = reserve(1, "a");
    let b = reserve(10, "b");
    queued(&j.group, 2).await;
    drop(serial);
    tokio::time::timeout(Duration::from_secs(5), paused)
        .await
        .unwrap()
        .unwrap();
    let state = RecoveryJournal::status(&f.path).unwrap();
    assert_eq!(
        (state.admissions, state.checkpoint, state.projection_pending),
        (2, 1, true)
    );
    assert!(!a.is_finished() && !b.is_finished());
    a.abort();
    assert!(a.await.is_err());
    resume.send(()).unwrap();
    assert_eq!(b.await.unwrap().unwrap().payload["chainId"], 10);
    j.drain_mutations().await;
    assert_eq!(
        j.admission("eoa", "a").await.unwrap().unwrap().payload["chainId"],
        1
    );
    assert_eq!(RecoveryJournal::status(&f.path).unwrap().checkpoint, 1);
    drop(j);
    f.cleanup(&[]).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn later_contradiction_never_commits_unrelated_grants() {
    let f = Fixture::fresh();
    f.initialize().await;
    let j = f.open().await;
    for id in ["existing", "waiting"] {
        admit(&j, "eoa", id, request(id)).await;
    }
    j.before_broadcast_batch(vec![wire("existing", 1)])
        .await
        .unwrap();
    assert!(
        j.record_eoa_terminal("eoa", "existing", &key(1), proof(1))
            .await
            .unwrap()
    );
    let before = RecoveryJournal::status(&f.path).unwrap();
    let serial = j.serial.lock().await;
    let fresh = submit(&j, "fresh", request("fresh"));
    queued(&j.group, 1).await;
    let grant = tokio::spawn({
        let j = j.clone();
        async move { j.before_broadcast_batch(vec![wire("waiting", 2)]).await }
    });
    queued(&j.group, 2).await;
    let conflict = tokio::spawn({
        let j = j.clone();
        async move {
            let mut evidence = proof(1);
            evidence["outcome"] = json!("reverted");
            j.record_eoa_terminal("eoa", "existing", &key(1), evidence)
                .await
        }
    });
    queued(&j.group, 3).await;
    drop(serial);
    assert!(matches!(
        fresh.await.unwrap(),
        Err(RecoveryError::RecoveryRequired(_))
    ));
    assert!(matches!(
        grant.await.unwrap(),
        Err(RecoveryError::RecoveryRequired(_))
    ));
    assert!(matches!(
        conflict.await.unwrap(),
        Err(RecoveryError::RecoveryRequired(_))
    ));
    let state = RecoveryJournal::status(&f.path).unwrap();
    assert!(state.halted);
    assert_eq!(
        (state.attempts, state.admissions, state.checkpoint),
        (before.attempts, before.admissions, before.checkpoint)
    );
    assert!(
        j.admission("eoa", "waiting")
            .await
            .unwrap()
            .unwrap()
            .replay_key
            .is_none()
    );
    drop(j);
    f.cleanup(&[]).await;
}
