//! Real process-kill cuts through the production checkpoint protocol.
use super::{
    tests::{Fixture, admit, request},
    *,
};
use serde_json::json;
use std::process::{Command, Stdio};
use twmq::redis::AsyncCommands;

/// Compiled only into the unit-test executable. The parent kills this process
/// after the exact production phase; the release server has no fault switch.
pub(super) async fn crash_cut(point: &str) {
    if std::env::var("ENGINE_TEST_PROJECTION_CUT").ok().as_deref() != Some(point) {
        return;
    }
    let marker = std::env::var_os("ENGINE_TEST_PROJECTION_MARKER").unwrap();
    fs::write(&marker, point).unwrap();
    File::open(&marker).unwrap().sync_all().unwrap();
    std::future::pending::<()>().await;
}

fn replay() -> &'static str {
    "evm:31337:0x1111111111111111111111111111111111111111:0"
}
fn attempt() -> Value {
    json!({"wire":"original-exact-wire", "transactionHash":alloy::primitives::B256::repeat_byte(7)})
}

async fn reopen(f: &Fixture) -> Result<Arc<RecoveryJournal>> {
    RecoveryJournal::open(&f.path, &f.url, RecoveryJournal::status(&f.path)?.namespace).await
}

#[tokio::test]
#[ignore = "child process for projection crash cuts"]
async fn projection_crash_child() {
    let Some(path) = std::env::var_os("ENGINE_TEST_PROJECTION_PATH") else {
        return;
    };
    let path = PathBuf::from(path);
    let action =
        std::env::var("ENGINE_TEST_PROJECTION_ACTION").unwrap_or_else(|_| "broadcast".into());
    if action == "reattach" {
        RecoveryJournal::reattach(
            &path,
            &std::env::var("TEST_REDIS_URL").unwrap(),
            RecoveryJournal::status(&path).unwrap().namespace,
        )
        .await
        .unwrap();
        fs::write(
            path.with_file_name("caller-received-permission"),
            b"admin-returned",
        )
        .unwrap();
        return;
    }
    let journal = RecoveryJournal::open(
        &path,
        &std::env::var("TEST_REDIS_URL").unwrap(),
        RecoveryJournal::status(&path).unwrap().namespace,
    )
    .await
    .unwrap();
    if action == "worker_session" {
        journal.worker_session().await.unwrap();
    } else if action == "group" {
        journal
            .before_broadcast_batch(group::tests::crash_group())
            .await
            .unwrap();
    } else if action == "solana_recovery" {
        let payload: Value =
            serde_json::from_slice(&fs::read(path.with_file_name("solana-job.json")).unwrap())
                .unwrap();
        let attempt: Value =
            serde_json::from_slice(&fs::read(path.with_file_name("solana-attempt.json")).unwrap())
                .unwrap();
        assert!(matches!(
            journal
                .before_solana_recovery_broadcast("solana-recovery-cut", &payload, &attempt)
                .await
                .unwrap(),
            SolanaRecoveryBroadcast::Granted { .. }
        ));
    } else {
        journal
            .before_broadcast("eoa", "crash-attempt", replay(), attempt())
            .await
            .unwrap();
    }
    // This file stands for permission returned to the actual caller. None of
    // the requested cuts may reach it before the parent kills the process.
    fs::write(
        path.with_file_name("caller-received-permission"),
        b"returned",
    )
    .unwrap();
}

async fn kill_at(f: &Fixture, point: &str) {
    kill_action_at(f, point, "broadcast").await;
}

pub(super) async fn kill_action_at(f: &Fixture, point: &str, action: &str) {
    let marker = f.path.with_file_name("phase-reached");
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "recovery::projection_tests::projection_crash_child",
            "--ignored",
            "--nocapture",
        ])
        .env("ENGINE_TEST_PROJECTION_PATH", &f.path)
        .env("ENGINE_TEST_PROJECTION_CUT", point)
        .env("ENGINE_TEST_PROJECTION_ACTION", action)
        .env("ENGINE_TEST_PROJECTION_MARKER", &marker)
        .env("TEST_REDIS_URL", &f.url)
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let reached = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if marker.exists() {
                break;
            }
            assert!(
                child.try_wait().unwrap().is_none(),
                "child exited before crash cut {point}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    // Always reap a child, including a missed phase, before reporting failure.
    let _ = child.kill();
    child.wait().unwrap();
    reached.expect("production checkpoint phase was not reached");
    assert!(!f.path.with_file_name("caller-received-permission").exists());
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL; subprocess SIGKILL"]
async fn every_commit_apply_ack_crash_cut_reopens_without_new_identity() {
    for point in [
        "after_authority_commit",
        "after_redis_apply",
        "before_ack",
        "after_ack",
    ] {
        let f = Fixture::fresh();
        f.initialize().await;
        let j = f.open().await;
        admit(&j, "eoa", "crash-attempt", request("crash-attempt")).await;
        let before = RecoveryJournal::status(&f.path).unwrap().checkpoint;
        drop(j);
        kill_at(&f, point).await;
        let conn = connection(&f.path, true).unwrap();
        let current = control(&conn).unwrap();
        assert_eq!(current.checkpoint, before + 1);
        assert_eq!(
            projection::load(&conn, &current).unwrap().is_some(),
            point != "after_ack"
        );
        drop(conn);
        let j = reopen(&f).await.unwrap();
        j.ensure_healthy().await.unwrap();
        assert_eq!(
            j.latest_eoa_attempt("crash-attempt", replay())
                .await
                .unwrap(),
            Some(attempt())
        );
        j.before_broadcast("eoa", "crash-attempt", replay(), attempt())
            .await
            .unwrap();
        assert_eq!(
            RecoveryJournal::status(&f.path).unwrap().checkpoint,
            before + 1,
            "exact wire retry is read-only after recovery"
        );
        assert!(
            j.before_broadcast(
                "eoa",
                "crash-attempt",
                "evm:31337:0x1111111111111111111111111111111111111111:1",
                attempt()
            )
            .await
            .is_err()
        );
        drop(j);
        f.cleanup(&[]).await;
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn acknowledged_predecessor_rollback_is_never_repaired() {
    let f = Fixture::fresh();
    f.initialize().await;
    let j = f.open().await;
    let previous = j.db(|c| control(c)).await.unwrap();
    admit(&j, "eoa", "one", request("one")).await;
    let _: () = j
        .redis
        .clone()
        .set(previous.key(), previous.token())
        .await
        .unwrap();
    assert!(j.ensure_healthy().await.is_err());
    assert_eq!(
        RecoveryJournal::status(&f.path)
            .unwrap()
            .halt_reason
            .as_deref(),
        Some("Redis checkpoint mismatch")
    );
    drop(j);
    assert!(reopen(&f).await.is_err());
    f.cleanup(&[]).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn canceled_blocking_mutation_keeps_exclusive_process_ownership() {
    let f = Fixture::fresh();
    f.initialize().await;
    let j = f.open().await;
    let worker = j.clone();
    let (entered, ready) = tokio::sync::oneshot::channel();
    let (release, held) = std::sync::mpsc::channel();
    let task = tokio::spawn(async move {
        let _guard = worker.serial_guard("test_mutation").await;
        worker
            .db(move |conn| {
                let tx = conn.transaction()?;
                advance(&tx)?;
                let _ = entered.send(());
                held.recv_timeout(Duration::from_secs(10))
                    .map_err(|_| RecoveryError::Storage)?;
                commit_transaction(tx)
            })
            .await
    });
    ready.await.unwrap();
    task.abort();
    let _ = task.await;
    drop(j);
    assert!(
        matches!(owner_lock(&f.path, false), Err(RecoveryError::Locked)),
        "blocking SQLite work must retain the owner after its async caller is gone"
    );
    release.send(()).unwrap();
    let j = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match reopen(&f).await {
                Ok(j) => break j,
                Err(RecoveryError::Locked) => tokio::time::sleep(Duration::from_millis(10)).await,
                Err(error) => panic!("unexpected recovery failure: {error}"),
            }
        }
    })
    .await
    .unwrap();
    j.ensure_healthy().await.unwrap();
    assert_eq!(RecoveryJournal::status(&f.path).unwrap().checkpoint, 1);
    drop(j);
    f.cleanup(&[]).await;
}

// Restore the schema1 layout; authority, bindings and history remain.
async fn make_legacy(f: &Fixture) {
    let conn = connection(&f.path, false).unwrap();
    conn.execute_batch("BEGIN IMMEDIATE; DROP TABLE solana_recovery; DROP TABLE projection_pending; UPDATE control SET schema_version=1; COMMIT;").unwrap();
    let current = control(&conn).unwrap();
    let mut redis = redis_connection(&f.url).await.unwrap();
    let _: () = redis.set(current.key(), current.token()).await.unwrap();
}

async fn stage_pending(j: &Arc<RecoveryJournal>) -> Control {
    j.db(|conn| {
        let tx = conn.transaction()?;
        let transition = advance(&tx)?;
        commit_transaction(tx)?;
        Ok(transition.previous)
    })
    .await
    .unwrap()
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL; subprocess SIGKILL"]
async fn legacy_migration_crash_cuts_preserve_history_and_complete_exact_transition() {
    for point in [
        "after_migration_commit",
        "after_redis_apply",
        "before_ack",
        "after_ack",
    ] {
        let f = Fixture::fresh();
        f.initialize().await;
        let j = f.open().await;
        admit(&j, "eoa", "crash-attempt", request("crash-attempt")).await;
        j.before_broadcast("eoa", "crash-attempt", replay(), attempt())
            .await
            .unwrap();
        let before = RecoveryJournal::status(&f.path).unwrap();
        drop(j);
        make_legacy(&f).await;
        assert_eq!(RecoveryJournal::status(&f.path).unwrap().schema, 1);
        let export = f.path.with_file_name("legacy-export.json");
        RecoveryJournal::export(&f.path, &export).unwrap();
        let legacy: Value = serde_json::from_slice(&fs::read(export).unwrap()).unwrap();
        assert_eq!(legacy["status"]["schema"], 1);
        assert_eq!(legacy["projection_pending"], Value::Null);
        kill_at(&f, point).await;
        let after = RecoveryJournal::status(&f.path).unwrap();
        assert_eq!(after.schema, SCHEMA);
        assert_eq!(after.checkpoint, before.checkpoint);
        assert_eq!(after.projection_pending, point != "after_ack");
        let j = reopen(&f).await.unwrap();
        j.ensure_healthy().await.unwrap();
        assert!(!RecoveryJournal::status(&f.path).unwrap().projection_pending);
        assert_eq!(
            j.latest_eoa_attempt("crash-attempt", replay())
                .await
                .unwrap(),
            Some(attempt())
        );
        j.before_broadcast("eoa", "crash-attempt", replay(), attempt())
            .await
            .unwrap();
        assert_eq!(
            RecoveryJournal::status(&f.path).unwrap().checkpoint,
            before.checkpoint
        );
        drop(j);
        f.cleanup(&[]).await;
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn unhealthy_legacy_migration_does_not_create_pending_or_advance_schema() {
    for fault in ["missing", "old", "halted", "run"] {
        let f = Fixture::fresh();
        f.initialize().await;
        let j = f.open().await;
        admit(&j, "eoa", "a", request("a")).await;
        drop(j);
        make_legacy(&f).await;
        let conn = connection(&f.path, false).unwrap();
        let mut current = control(&conn).unwrap();
        let mut redis = redis_connection(&f.url).await.unwrap();
        match fault {
            "missing" => {
                let _: () = redis.del(current.key()).await.unwrap();
            }
            "old" => {
                current.checkpoint -= 1;
                let _: () = redis.set(current.key(), current.token()).await.unwrap();
            }
            "halted" => {
                conn.execute(
                    "UPDATE control SET halted=1,reason='operator quarantine'",
                    [],
                )
                .unwrap();
            }
            "run" => {
                conn.execute("UPDATE control SET run_id='different-process'", [])
                    .unwrap();
            }
            _ => unreachable!(),
        }
        drop(conn);
        assert!(reopen(&f).await.is_err(), "{fault}");
        let state = RecoveryJournal::status(&f.path).unwrap();
        assert_eq!(state.schema, 1);
        assert!(!state.projection_pending);
        assert!(state.halted);
        let conn = connection(&f.path, true).unwrap();
        let tables: i64 = conn
            .query_row(
                "SELECT count(*) FROM sqlite_schema WHERE name='projection_pending'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(tables, 0);
        drop(conn);
        f.cleanup(&[]).await;
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn pending_marker_contradictions_and_run_change_stay_fenced() {
    for fault in ["missing", "foreign", "earlier", "run"] {
        let f = Fixture::fresh();
        f.initialize().await;
        let j = f.open().await;
        admit(&j, "eoa", "a", request("a")).await;
        let old = stage_pending(&j).await;
        match fault {
            "missing" => {
                let _: () = j.redis.clone().del(old.key()).await.unwrap();
            }
            "foreign" => {
                let _: () = j
                    .redis
                    .clone()
                    .set(old.key(), "v2:foreign:1:2")
                    .await
                    .unwrap();
            }
            "earlier" => {
                let mut older = old;
                older.checkpoint -= 1;
                let _: () = j
                    .redis
                    .clone()
                    .set(older.key(), older.token())
                    .await
                    .unwrap();
            }
            "run" => {
                j.db(|conn| { conn.execute_batch("BEGIN; UPDATE control SET run_id='different-process'; UPDATE projection_pending SET run_id='different-process'; COMMIT")?; Ok(()) }).await.unwrap();
            }
            _ => unreachable!(),
        }
        assert!(j.ensure_healthy().await.is_err(), "{fault}");
        let state = RecoveryJournal::status(&f.path).unwrap();
        assert!(state.halted && state.projection_pending);
        drop(j);
        assert!(reopen(&f).await.is_err());
        assert!(
            RecoveryJournal::reattach(&f.path, &f.url, state.namespace)
                .await
                .is_err()
        );
        f.cleanup(&[]).await;
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn malformed_pending_and_ack_storage_failure_never_grant_permission() {
    for fault in ["previous", "target", "key", "run", "ack"] {
        let f = Fixture::fresh();
        f.initialize().await;
        let j = f.open().await;
        stage_pending(&j).await;
        j.db(move |conn| {
            let sql = match fault {
                "previous" => "UPDATE projection_pending SET previous_token='invalid'",
                "target" => "UPDATE projection_pending SET target_token='invalid'",
                "key" => "UPDATE projection_pending SET redis_key='foreign:key'",
                "run" => "UPDATE projection_pending SET run_id='different-process'",
                "ack" => "CREATE TRIGGER reject_ack BEFORE DELETE ON projection_pending BEGIN SELECT RAISE(ABORT,'test ack failure'); END",
                _ => unreachable!(),
            };
            conn.execute_batch(sql)?;
            Ok(())
        }).await.unwrap();
        assert!(j.ensure_healthy().await.is_err(), "{fault}");
        let conn = connection(&f.path, true).unwrap();
        assert!(control(&conn).unwrap().halted);
        let retained: i64 = conn
            .query_row("SELECT count(*) FROM projection_pending", [], |r| r.get(0))
            .unwrap();
        assert_eq!(retained, 1);
        drop(conn);
        drop(j);
        assert!(reopen(&f).await.is_err());
        f.cleanup(&[]).await;
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn pending_predecessor_requires_explicit_recovery_and_quarantines_attempts() {
    {
        let f = Fixture::fresh();
        f.initialize().await;
        let j = f.open().await;
        admit(&j, "eoa", "a", request("a")).await;
        j.before_broadcast("eoa", "a", replay(), attempt())
            .await
            .unwrap();
        let old = stage_pending(&j).await;
        let mut target = old.clone();
        target.checkpoint += 1;
        drop(j);
        assert!(
            RecoveryJournal::reattach(&f.path, &f.url, old.namespace.clone())
                .await
                .is_err()
        );
        let export = f.path.with_file_name("pending-export.json");
        RecoveryJournal::export(&f.path, &export).unwrap();
        let pending: Value = serde_json::from_slice(&fs::read(export).unwrap()).unwrap();
        assert_eq!(pending["projection_pending"]["previous_token"], old.token());
        assert_eq!(
            pending["projection_pending"]["target_token"],
            target.token()
        );
        let namespace = format!("recovered_{}", uuid::Uuid::new_v4().simple());
        let recovered = RecoveryJournal::recover(&f.path, &f.url, Some(namespace.clone()))
            .await
            .unwrap();
        assert_eq!(recovered.schema, SCHEMA);
        assert_eq!(recovered.epoch, old.epoch + 1);
        assert!(!recovered.projection_pending);
        assert_eq!(recovered.quarantined, 1);
        let j = reopen(&f).await.unwrap();
        assert!(
            j.before_broadcast("eoa", "a", replay(), attempt())
                .await
                .is_err()
        );
        drop(j);
        f.cleanup(&[&namespace]).await;
    }
}

#[path = "projection_transport_tests.rs"]
mod transport;

#[path = "projection_reattach_tests.rs"]
mod reattach;

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn cancelled_health_acknowledgement_is_owned_and_drained() {
    let f = Fixture::fresh();
    f.initialize().await;
    let j = f.open().await;
    stage_pending(&j).await;
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (resume, resuming) = tokio::sync::oneshot::channel();
    *j.before_ack.lock().unwrap() = Some((entered, resuming));
    let health_journal = j.clone();
    let health = tokio::spawn(async move { health_journal.ensure_healthy().await });
    tokio::time::timeout(Duration::from_secs(5), entering)
        .await
        .unwrap()
        .unwrap();
    health.abort();
    assert!(health.await.unwrap_err().is_cancelled());
    assert!(j.serial.try_lock().is_err());
    assert!(RecoveryJournal::status(&f.path).unwrap().projection_pending);
    let mut drained = Box::pin(j.drain_mutations());
    std::future::poll_fn(|cx| {
        assert!(std::future::Future::poll(drained.as_mut(), cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    resume.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), drained)
        .await
        .unwrap();
    assert!(!RecoveryJournal::status(&f.path).unwrap().projection_pending);
    j.ensure_healthy().await.unwrap();
    drop(j);
    f.cleanup(&[]).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn close_waits_for_owned_repair_and_permanently_rejects_new_registration() {
    let f = Fixture::fresh();
    f.initialize().await;
    let j = f.open().await;
    stage_pending(&j).await;
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (resume, resuming) = tokio::sync::oneshot::channel();
    *j.before_ack.lock().unwrap() = Some((entered, resuming));
    let health_journal = j.clone();
    let health = tokio::spawn(async move { health_journal.ensure_healthy().await });
    tokio::time::timeout(Duration::from_secs(5), entering)
        .await
        .unwrap()
        .unwrap();
    health.abort();
    assert!(health.await.unwrap_err().is_cancelled());
    let mut closing = Box::pin(j.close_and_drain());
    poll_pending_once(closing.as_mut()).await;
    assert!(RecoveryJournal::status(&f.path).unwrap().projection_pending);
    resume.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), closing)
        .await
        .expect("close must wait for the canceled caller's owned acknowledgement");
    let status = RecoveryJournal::status(&f.path).unwrap();
    assert!(!status.projection_pending);
    assert!(!status.halted);
    assert!(matches!(j.ensure_healthy().await, Err(RecoveryError::Busy)));
    // Neither a subsequent reusable barrier nor another close reopens it.
    j.drain_mutations().await;
    j.close_and_drain().await;
    let payload = request("after-close");
    let fingerprint = admission_fingerprint("eoa", &payload).unwrap();
    assert!(matches!(
        j.reserve_admission("eoa", "after-close", &fingerprint, payload)
            .await,
        Err(RecoveryError::Busy)
    ));
    assert_eq!(RecoveryJournal::status(&f.path).unwrap().admissions, 0);
    assert!(matches!(j.ensure_healthy().await, Err(RecoveryError::Busy)));
    drop(j);
    let reopened = f.open().await;
    reopened.ensure_healthy().await.unwrap();
    drop(reopened);
    f.cleanup(&[]).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn detached_probe_released_after_close_cannot_repair_or_change_checkpoint() {
    for wait_on_lane in [false, true] {
        let f = Fixture::fresh();
        f.initialize().await;
        let j = f.open().await;
        let old = stage_pending(&j).await;
        let before = serde_json::to_value(RecoveryJournal::status(&f.path).unwrap()).unwrap();
        let chain = fairness::ChainScope::Evm(1);
        let gate = if wait_on_lane {
            fairness::scope(chain, j.fairness.acquire()).await
        } else {
            j.health_slots
                .clone()
                .acquire_many_owned(MAX_CONCURRENT_HEALTH_CHECKS as u32)
                .await
                .unwrap()
        };
        let (finished, result) = tokio::sync::oneshot::channel();
        let probe_journal = j.clone();
        let mut probe = Box::pin(fairness::scope(chain, async move {
            let _ = finished.send(probe_journal.ensure_healthy().await);
        }));
        poll_pending_once(probe.as_mut()).await;
        assert!(j.owned_operations.try_write().is_ok());
        // Match the HTTP timeout: the outer probe stays alive without a join
        // handle, but it has not registered journal-owned work yet.
        drop(tokio::spawn(probe));
        j.close_and_drain().await;
        assert!(*j.owned_operations.try_read().unwrap());
        // Release it only after the close writer has been dropped, exercising
        // the gap that a transient write barrier alone cannot exclude.
        drop(gate);
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(2), result)
                .await
                .unwrap()
                .unwrap(),
            Err(RecoveryError::Busy)
        ));
        assert_eq!(
            serde_json::to_value(RecoveryJournal::status(&f.path).unwrap()).unwrap(),
            before
        );
        assert_eq!(
            j.redis.clone().get::<_, String>(old.key()).await.unwrap(),
            old.token(),
            "the late probe must not publish the pending checkpoint"
        );
        assert_eq!(
            j.health_slots.available_permits(),
            MAX_CONCURRENT_HEALTH_CHECKS
        );
        assert!(matches!(j.ensure_healthy().await, Err(RecoveryError::Busy)));
        drop(j);
        f.cleanup(&[]).await;
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn legacy_inventory_is_read_only_and_incomplete_or_unknown_schemas_are_rejected() {
    let f = Fixture::fresh();
    f.initialize().await;
    make_legacy(&f).await;
    let conn = connection(&f.path, true).unwrap();
    let before = control(&conn).unwrap();
    let revision: i64 = conn
        .pragma_query_value(None, "data_version", |row| row.get(0))
        .unwrap();
    let status = RecoveryJournal::status(&f.path).unwrap();
    assert_eq!(status.schema, 1);
    let export = f.path.with_file_name("inventory.json");
    RecoveryJournal::export(&f.path, &export).unwrap();
    assert_eq!(
        conn.pragma_query_value::<i64, _>(None, "data_version", |row| row.get(0))
            .unwrap(),
        revision,
        "inventory commands must not migrate or commit authority"
    );
    assert_eq!(control(&conn).unwrap().schema, 1);
    assert_eq!(
        conn.query_row::<i64, _, _>(
            "SELECT count(*) FROM sqlite_schema WHERE name='projection_pending'",
            [],
            |row| row.get(0)
        )
        .unwrap(),
        0
    );
    let mut redis = redis_connection(&f.url).await.unwrap();
    assert_eq!(
        redis.get::<_, String>(before.key()).await.unwrap(),
        before.token()
    );
    drop(conn);
    f.cleanup(&[]).await;

    for fault in ["unknown", "legacy_missing_table", "current_missing_pending"] {
        let f = Fixture::fresh();
        f.initialize().await;
        if fault == "legacy_missing_table" {
            make_legacy(&f).await;
        }
        let conn = connection(&f.path, false).unwrap();
        let namespace = control(&conn).unwrap().namespace;
        conn.execute_batch(match fault {
            "unknown" => "UPDATE control SET schema_version=99",
            "legacy_missing_table" => "DROP TABLE attempts",
            "current_missing_pending" => "DROP TABLE projection_pending",
            _ => unreachable!(),
        })
        .unwrap();
        drop(conn);
        assert!(RecoveryJournal::status(&f.path).is_err(), "{fault}");
        let export = f.path.with_file_name("invalid-export.json");
        assert!(RecoveryJournal::export(&f.path, &export).is_err());
        assert!(!export.exists());
        assert!(
            RecoveryJournal::open(&f.path, &f.url, namespace)
                .await
                .is_err(),
            "{fault}"
        );
        f.cleanup(&[]).await;
    }
}

/// Poll a caller through its ready gates without allowing it to finish.
/// This makes semaphore admission/cancellation assertions independent of timers.
async fn poll_pending_once<F: std::future::Future>(mut future: std::pin::Pin<&mut F>) {
    std::future::poll_fn(|cx| {
        assert!(future.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn cancelled_health_callers_cannot_create_unbounded_owned_tasks() {
    let f = Fixture::fresh();
    f.initialize().await;
    let j = f.open().await;
    let held = j.serial.lock().await;
    // Distinct chain lanes can occupy all health slots. Each detached operation
    // retains both its lane and slot even after its caller disappears.
    for id in 1..=MAX_CONCURRENT_HEALTH_CHECKS as u64 {
        let mut caller = Box::pin(fairness::scope(
            fairness::ChainScope::Evm(id),
            j.ensure_healthy(),
        ));
        poll_pending_once(caller.as_mut()).await;
        drop(caller);
    }
    assert_eq!(j.health_slots.available_permits(), 0);
    let retained = Arc::strong_count(&j);
    // Another lane can wait for global capacity, but cancellation before spawn
    // must release that lane and must not register more detached work.
    for _ in 0..(MAX_CONCURRENT_HEALTH_CHECKS * 4) {
        let mut waiting = Box::pin(j.ensure_healthy());
        poll_pending_once(waiting.as_mut()).await;
        drop(waiting);
    }
    assert_eq!(Arc::strong_count(&j), retained);
    assert_eq!(j.health_slots.available_permits(), 0);
    let health_lane = tokio::time::timeout(Duration::from_secs(1), j.fairness.acquire_health())
        .await
        .expect("cancelled capacity waiters must release their health lane");
    drop(health_lane);
    let mut drained = Box::pin(j.drain_mutations());
    poll_pending_once(drained.as_mut()).await;
    drop(held);
    tokio::time::timeout(Duration::from_secs(10), drained)
        .await
        .unwrap();
    assert_eq!(
        j.health_slots.available_permits(),
        MAX_CONCURRENT_HEALTH_CHECKS
    );
    j.ensure_healthy().await.unwrap();
    drop(j);
    f.cleanup(&[]).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn unscoped_health_progresses_while_the_mutation_fallback_is_occupied() {
    let f = Fixture::fresh();
    f.initialize().await;
    let j = f.open().await;
    let mutation_lane = j.fairness.acquire().await;
    tokio::time::timeout(Duration::from_secs(2), j.ensure_healthy())
        .await
        .expect("unscoped health must not queue behind the mutation fallback")
        .unwrap();
    assert_eq!(
        j.health_slots.available_permits(),
        MAX_CONCURRENT_HEALTH_CHECKS
    );
    drop(mutation_lane);
    drop(j);
    f.cleanup(&[]).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn draining_rejects_health_registration_and_releases_a_lane_needed_by_owned_mutation() {
    for use_overflow in [false, true] {
        let f = Fixture::fresh();
        f.initialize().await;
        let j = f.open().await;
        // Exercise both a dedicated EVM lane and the shared overflow lane.
        let mut occupied = Vec::new();
        if use_overflow {
            for id in 1..=32 {
                occupied.push(
                    fairness::scope(fairness::ChainScope::Evm(id), j.fairness.acquire()).await,
                );
            }
        }
        let chain = fairness::ChainScope::Evm(100);
        let slots = j
            .health_slots
            .clone()
            .acquire_many_owned(MAX_CONCURRENT_HEALTH_CHECKS as u32)
            .await
            .unwrap();
        let mut health = Box::pin(fairness::scope(chain, j.ensure_healthy()));
        poll_pending_once(health.as_mut()).await;
        assert!(j.owned_operations.try_write().is_ok());

        // Health owns the lane but cannot register until capacity is released.
        // This mutation registers now, then waits for that same lane. Cancel its
        // caller to require the shutdown barrier to retain and finish the work.
        let payload = request("drain-race");
        let fingerprint = admission_fingerprint("eoa", &payload).unwrap();
        let mut mutation = Box::pin(fairness::scope(
            chain,
            j.reserve_admission("eoa", "drain-race", &fingerprint, payload),
        ));
        poll_pending_once(mutation.as_mut()).await;
        drop(mutation);
        assert!(j.owned_operations.try_write().is_err());
        let mut drained = Box::pin(j.drain_mutations());
        poll_pending_once(drained.as_mut()).await;

        // A waiting read registration would deadlock: health holds the lane,
        // mutation holds a read guard, and the writer waits for the mutation.
        drop(slots);
        let result = tokio::time::timeout(Duration::from_secs(2), health.as_mut())
            .await
            .expect("health registration must fail promptly behind a drain writer");
        assert!(matches!(result, Err(RecoveryError::Busy)));
        drop(health);
        tokio::time::timeout(Duration::from_secs(5), drained)
            .await
            .expect("the already owned mutation must complete before drain returns");
        let status = RecoveryJournal::status(&f.path).unwrap();
        assert_eq!(status.admissions, 1);
        assert!(!status.projection_pending);
        assert!(!status.halted);
        assert_eq!(
            j.health_slots.available_permits(),
            MAX_CONCURRENT_HEALTH_CHECKS
        );
        assert_eq!(
            j.admission_slots.available_permits(),
            MAX_CONCURRENT_ADMISSIONS
        );
        drop(occupied);
        j.ensure_healthy().await.unwrap();
        drop(j);
        f.cleanup(&[]).await;
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn hot_chain_health_waiters_cannot_reserve_capacity_ahead_of_a_peer() {
    let f = Fixture::fresh();
    f.initialize().await;
    let j = f.open().await;
    let held = j.serial.lock().await;
    let hot_chain =
        fairness::ChainScope::Solana(crate::execution_options::solana::SolanaChainId::SolanaLocal);
    let mut hot = Box::pin(fairness::scope(hot_chain, j.ensure_healthy()));
    poll_pending_once(hot.as_mut()).await;
    assert_eq!(
        j.health_slots.available_permits(),
        MAX_CONCURRENT_HEALTH_CHECKS - 1
    );
    let retained = Arc::strong_count(&j);
    // Keep more hot-chain callers alive than the global capacity. They must
    // wait before reserving a slot or registering a journal-owned operation.
    let mut waiting = Vec::new();
    for _ in 0..(MAX_CONCURRENT_HEALTH_CHECKS * 2) {
        let mut caller = Box::pin(fairness::scope(hot_chain, j.ensure_healthy()));
        poll_pending_once(caller.as_mut()).await;
        waiting.push(caller);
    }
    assert_eq!(
        j.health_slots.available_permits(),
        MAX_CONCURRENT_HEALTH_CHECKS - 1
    );
    assert_eq!(Arc::strong_count(&j), retained);

    let mut peer = Box::pin(fairness::scope(
        fairness::ChainScope::Evm(1),
        j.ensure_healthy(),
    ));
    poll_pending_once(peer.as_mut()).await;
    assert_eq!(
        j.health_slots.available_permits(),
        MAX_CONCURRENT_HEALTH_CHECKS - 2
    );
    assert_eq!(
        Arc::strong_count(&j),
        retained + 1,
        "the peer must enter owned work despite the hot chain's live backlog"
    );
    // Cancellation on either side of admission has different ownership:
    // queued callers leave immediately; admitted repairs remain in the drain.
    drop(waiting);
    drop(hot);
    drop(peer);
    assert_eq!(
        j.health_slots.available_permits(),
        MAX_CONCURRENT_HEALTH_CHECKS - 2
    );
    let mut drained = Box::pin(j.drain_mutations());
    poll_pending_once(drained.as_mut()).await;
    drop(held);
    tokio::time::timeout(Duration::from_secs(10), drained)
        .await
        .unwrap();
    assert_eq!(
        j.health_slots.available_permits(),
        MAX_CONCURRENT_HEALTH_CHECKS
    );
    for chain in [hot_chain, fairness::ChainScope::Evm(1)] {
        tokio::time::timeout(
            Duration::from_secs(1),
            fairness::scope(chain, j.ensure_healthy()),
        )
        .await
        .expect("the chain lane must be released after detached repair completes")
        .unwrap();
    }
    drop(j);
    f.cleanup(&[]).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn rollback_between_observation_and_acknowledgement_does_not_return_send_permission() {
    let f = Fixture::fresh();
    f.initialize().await;
    let j = f.open().await;
    admit(&j, "eoa", "a", request("a")).await;
    let previous = j.db(|conn| control(conn)).await.unwrap();
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (resume, resuming) = tokio::sync::oneshot::channel();
    *j.before_ack.lock().unwrap() = Some((entered, resuming));
    let broadcaster = j.clone();
    let result = tokio::spawn(async move {
        broadcaster
            .before_broadcast("eoa", "a", replay(), attempt())
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), entering)
        .await
        .unwrap()
        .unwrap();
    let _: () = j
        .redis
        .clone()
        .set(previous.key(), previous.token())
        .await
        .unwrap();
    resume.send(()).unwrap();
    assert!(
        result.await.unwrap().is_err(),
        "post-ack fence must deny send permission"
    );
    let state = RecoveryJournal::status(&f.path).unwrap();
    assert!(
        !state.projection_pending,
        "acknowledgement committed before final observation"
    );
    assert!(state.halted);
    assert_eq!(
        state.halt_reason.as_deref(),
        Some("Redis checkpoint mismatch")
    );
    assert_eq!(state.attempts, 1);
    drop(j);
    assert!(reopen(&f).await.is_err());
    f.cleanup(&[]).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn health_snapshot_covers_only_earlier_waiters_and_never_caches_a_success() {
    let f = Fixture::fresh();
    f.initialize().await;
    let j = f.open().await;
    let old = stage_pending(&j).await;
    let (entered, entering) = tokio::sync::oneshot::channel();
    let (resume, resuming) = tokio::sync::oneshot::channel();
    *j.before_ack.lock().unwrap() = Some((entered, resuming));
    let held = j.serial.lock().await;
    let chain = fairness::ChainScope::Evm(1);
    let mut first = Box::pin(fairness::scope(chain, j.ensure_healthy()));
    poll_pending_once(first.as_mut()).await;
    // Force concurrent probes to remain behind the same lane until the
    // snapshot is frozen. No additional journal owners should be registered.
    let mut probes = Vec::new();
    for _ in 0..64 {
        let mut peer = Box::pin(fairness::scope(chain, j.ensure_healthy()));
        poll_pending_once(peer.as_mut()).await;
        probes.push(peer);
    }
    assert_eq!(j.probes.lock().unwrap().receiver_count(), 65);
    drop(held);
    tokio::time::timeout(Duration::from_secs(5), entering)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(j.probes.lock().unwrap().receiver_count(), 0);
    let mut late = Box::pin(fairness::scope(chain, j.ensure_healthy()));
    poll_pending_once(late.as_mut()).await;
    assert_eq!(j.probes.lock().unwrap().receiver_count(), 1);
    resume.send(()).unwrap();
    first.await.unwrap();
    // Redis changes after the first observation. Old waiters are covered by
    // that observation. The later subscriber MUST make a new observation.
    let _: () = j.redis.clone().del(old.key()).await.unwrap();
    for peer in probes {
        peer.await.unwrap();
    }
    assert!(late.await.is_err());
    assert!(RecoveryJournal::status(&f.path).unwrap().halted);
    drop(j);
    f.cleanup(&[]).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn publish_checks_the_actual_primary_run_before_writing_or_accepting_a_retry() {
    let f = Fixture::fresh();
    f.initialize().await;
    let j = f.open().await;
    let old = stage_pending(&j).await;
    let current = j.db(|db| control(db)).await.unwrap();
    let mut redis = j.redis.clone();
    for token in [old.token(), current.token()] {
        let _: () = redis.set(current.key(), &token).await.unwrap();
        let result: i32 = redis::Script::new(PUBLISH_CHECKPOINT_SCRIPT)
            .key(current.key())
            .arg(old.token())
            .arg(current.token())
            .arg("stale-run")
            .invoke_async(&mut redis)
            .await
            .unwrap();
        assert_eq!(result, -2);
        assert_eq!(redis.get::<_, String>(current.key()).await.unwrap(), token);
        assert!(RecoveryJournal::status(&f.path).unwrap().projection_pending);
    }
    j.ensure_healthy().await.unwrap();
    assert!(!RecoveryJournal::status(&f.path).unwrap().projection_pending);
    drop(j);
    f.cleanup(&[]).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn pending_probes_share_the_same_full_fence_as_a_mutation_owner() {
    let f = Fixture::fresh();
    f.initialize().await;
    let j = f.open().await;
    let slots = j
        .health_slots
        .clone()
        .acquire_many_owned(MAX_CONCURRENT_HEALTH_CHECKS as u32)
        .await
        .unwrap();
    let mut probe = Box::pin(j.ensure_healthy());
    poll_pending_once(probe.as_mut()).await;
    // The probe cannot register a health owner. A mutation must make the
    // observation for it. A subscriber arriving later gets its own check.
    admit(&j, "eoa", "earlier", request("earlier")).await;
    tokio::time::timeout(Duration::from_secs(1), probe)
        .await
        .unwrap()
        .unwrap();
    let mut late = Box::pin(j.ensure_healthy());
    poll_pending_once(late.as_mut()).await;
    let current = j.db(|db| control(db)).await.unwrap();
    let _: () = j.redis.clone().del(current.key()).await.unwrap();
    let payload = request("later");
    let fingerprint = admission_fingerprint("eoa", &payload).unwrap();
    let failed = j
        .reserve_admission("eoa", "later", &fingerprint, payload)
        .await;
    assert!(matches!(failed, Err(RecoveryError::RecoveryRequired(_))));
    assert!(
        tokio::time::timeout(Duration::from_secs(1), late)
            .await
            .unwrap()
            .is_err()
    );
    assert!(j.admission("eoa", "later").await.unwrap().is_none());
    drop(slots);
    drop(j);
    f.cleanup(&[]).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn probes_waiting_during_a_write_can_share_its_full_ack_recheck() {
    for healthy in [true, false] {
        let f = Fixture::fresh();
        f.initialize().await;
        let j = f.open().await;
        let slots = j
            .health_slots
            .clone()
            .acquire_many_owned(MAX_CONCURRENT_HEALTH_CHECKS as u32)
            .await
            .unwrap();
        let (entered, entering) = tokio::sync::oneshot::channel();
        let (resume, resuming) = tokio::sync::oneshot::channel();
        *j.before_ack.lock().unwrap() = Some((entered, resuming));
        let writer = tokio::spawn({
            let j = j.clone();
            async move {
                let payload = request("first");
                let hash = admission_fingerprint("eoa", &payload).unwrap();
                j.reserve_admission("eoa", "first", &hash, payload).await
            }
        });
        tokio::time::timeout(Duration::from_secs(5), entering)
            .await
            .unwrap()
            .unwrap();
        let mut probe = Box::pin(j.ensure_healthy());
        poll_pending_once(probe.as_mut()).await;
        // The initial read and the first observation of the published marker
        // both predate this probe. Neither can satisfy it.
        let current = j.db(|db| control(db)).await.unwrap();
        if !healthy {
            let _: () = j.redis.clone().del(current.key()).await.unwrap();
        }
        resume.send(()).unwrap();
        assert_eq!(writer.await.unwrap().is_ok(), healthy);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), probe)
                .await
                .unwrap()
                .is_ok(),
            healthy
        );
        assert_eq!(RecoveryJournal::status(&f.path).unwrap().halted, !healthy);
        drop(slots);
        drop(j);
        f.cleanup(&[]).await;
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn status_waits_for_continuity_and_keeps_the_first_winning_evidence() {
    use alloy::primitives::B256;
    for healthy in [true, false] {
        let f = Fixture::fresh();
        f.initialize().await;
        let j = f.open().await;
        let mut input = request("a");
        input["signingCredential"] = json!(crate::credentials::SigningCredential::EvmPool {
            pool: "pay".into(),
            address: alloy::primitives::Address::repeat_byte(0x11),
            finality: crate::finality::FinalityPolicy::Finalized,
        });
        admit(&j, "eoa", "a", input).await;
        j.before_broadcast("eoa", "a", replay(), attempt())
            .await
            .unwrap();
        let latest = B256::repeat_byte(8);
        j.before_broadcast(
            "eoa",
            "a",
            replay(),
            json!({"transactionHash":latest,"wire":"replacement"}),
        )
        .await
        .unwrap();
        let mut evidence = super::tests::terminal("success", 11);
        evidence["transactionHash"] = attempt()["transactionHash"].clone();
        let (entered, paused) = tokio::sync::oneshot::channel();
        let (resume, resumed) = tokio::sync::oneshot::channel();
        *j.before_ack.lock().unwrap() = Some((entered, resumed));
        let writer = tokio::spawn({
            let j = j.clone();
            let original = evidence.clone();
            async move { j.record_eoa_terminal("eoa", "a", replay(), original).await }
        });
        tokio::time::timeout(Duration::from_secs(5), paused)
            .await
            .unwrap()
            .unwrap();
        let state = RecoveryJournal::status(&f.path).unwrap();
        assert!(state.projection_pending && state.terminal == 1);
        let reader = tokio::spawn({
            let j = j.clone();
            async move { j.pool_execution_snapshot("pay", "a").await }
        });
        let page = tokio::spawn({
            let j = j.clone();
            async move {
                j.pool_execution_page("pay".into(), vec!["a".into(), "missing".into(), "a".into()])
                    .await
            }
        });
        // Wait until both readers have captured their SQL snapshots and subscribed
        // to a *subsequent* continuity check.
        tokio::time::timeout(Duration::from_secs(5), async {
            while j.probes.lock().unwrap().receiver_count() < 2 {
                assert!(!page.is_finished());
                assert!(!reader.is_finished());
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!reader.is_finished());
        if !healthy {
            let key = j.db(|conn| Ok(control(conn)?.key())).await.unwrap();
            let _: () = j.redis.clone().del(key).await.unwrap();
        }
        resume.send(()).unwrap();
        let grant = writer.await.unwrap();
        let snapshot = reader.await.unwrap();
        let page = page.await.unwrap();
        if healthy {
            assert!(grant.unwrap());
            let snapshot = snapshot.unwrap().unwrap();
            assert_eq!(snapshot.admission.state, AdmissionState::Terminal);
            assert_eq!(snapshot.latest_evm_hash, Some(latest));
            assert_eq!(snapshot.terminal, Some(evidence));
            let ExecutionPage::Ready(rows) = page.unwrap() else {
                panic!("unexpected page limit")
            };
            assert_eq!(rows.len(), 3);
            assert!(rows[1].is_none());
            for index in [0, 2] {
                let row = rows[index].as_ref().unwrap();
                assert_eq!(row.admission.state, AdmissionState::Terminal);
                assert_eq!(row.latest_evm_hash, snapshot.latest_evm_hash);
                assert_eq!(row.terminal, snapshot.terminal);
            }
        } else {
            assert!(grant.is_err() && snapshot.is_err() && page.is_err());
        }
        drop(j);
        f.cleanup(&[]).await;
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn pool_snapshot_filters_before_rust_payload_and_evidence_decoding() {
    let fixture = Fixture::fresh();
    fixture.initialize().await;
    let journal = fixture.open().await;
    let mut input = request("other");
    input["signingCredential"] = json!(crate::credentials::SigningCredential::EvmPool {
        pool: "elsewhere".into(),
        address: alloy::primitives::Address::repeat_byte(0x11),
        finality: crate::finality::FinalityPolicy::Finalized,
    });
    admit(&journal, "eoa", "other", input).await;
    // Valid SQLite JSON, with an unrelated field exceeding serde_json's
    // recursion limit. Decoding even one out-of-scope row would fail.
    journal.db(|conn| {
        let nested = format!("{}0{}", "[".repeat(150), "]".repeat(150));
        conn.execute("UPDATE admissions SET payload=json_set(payload,'$.extra',json(?)) WHERE id='other'", [nested])?;
        Ok(())
    }).await.unwrap();
    assert!(
        journal
            .pool_execution_snapshot("pay", "other")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        journal
            .pool_execution_snapshot("elsewhere", "other")
            .await
            .is_err()
    );
}
