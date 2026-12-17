//! A live lock is necessary but does not permit rewriting history.
use super::*;

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn attempt_update_compares_every_field_without_lua_integer_rounding() {
    let mut f = Fixture::new().await;
    let large = 1_u64 << 54;
    f.attempt.sent_at = large;
    f.attempt.blockhash_last_valid_height = Some(large);
    f.attempt.last_broadcast_at = large;
    f.attempt.broadcast_attempts = 3;
    f.attempt.reconciliation_checks = 11;
    let lock = f.seed().await;
    let storage = &f.handler.storage;
    for fault in 0..16 {
        let mut next = f.attempt.clone();
        match fault {
            0 => next.sent_at += 1,
            1 => next.blockhash_last_valid_height = Some(large + 1),
            2 => next.blockhash_last_valid_height = None,
            3 => next.last_broadcast_at -= 1,
            4 => next.last_broadcast_at += 1,
            5 => next.reconciliation_checks -= 1,
            6 => next.reconciliation_checks += 2,
            7 => next.reconciliation_checks = 0,
            8 => next.submission_attempt_number += 1,
            9 => next.signature = solana_signature::Signature::default(),
            10 => next.blockhash = Hash::new_unique(),
            11 => next.signed_transaction = None,
            12 => next.restored_from_journal = true,
            13 => {
                next.broadcast_attempts += 1;
                next.last_broadcast_at += 1_999;
            }
            14 => {
                next.broadcast_attempts += 2;
                next.last_broadcast_at += 2_000;
            }
            _ => {
                next.broadcast_attempts += 1;
                next.last_broadcast_at += 2_000;
                next.reconciliation_checks += 1;
            }
        }
        assert!(
            storage
                .update_attempt("intent", &next, &lock)
                .await
                .is_err(),
            "fault {fault}"
        );
        assert_eq!(f.stored(&lock).await, f.attempt);
    }
    let mut sent = f.attempt.clone();
    sent.broadcast_attempts += 1;
    sent.last_broadcast_at += 2_000;
    storage
        .advance("intent", &f.attempt, &sent, &lock)
        .await
        .unwrap();
    assert_eq!(f.stored(&lock).await, sent);
    assert!(
        storage
            .resume_reconciliation("intent", &lock)
            .await
            .unwrap()
    );
    sent.reconciliation_checks = 0;
    assert_eq!(f.stored(&lock).await, sent);
    lock.release().await.unwrap();
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn stale_compare_cannot_spend_a_second_credit_or_erase_a_concurrent_check() {
    let mut f = Fixture::new().await;
    f.attempt.restored_from_journal = true;
    let lock = f.seed().await;
    let storage = &f.handler.storage;
    let mut checked = f.attempt.clone();
    checked.reconciliation_checks = 1;
    let mut sent = f.attempt.clone();
    // Two earlier durable grants were burned before Redis caught up.
    sent.broadcast_attempts = 3;
    sent.last_broadcast_at = 9_000;
    let (check, send) = tokio::join!(
        storage.advance("intent", &f.attempt, &checked, &lock),
        storage.advance("intent", &f.attempt, &sent, &lock),
    );
    assert_ne!(check.is_ok(), send.is_ok());
    let winner = if check.is_ok() { &checked } else { &sent };
    assert_eq!(f.stored(&lock).await, *winner);

    // A lost reply cannot recover permission by repeating the same CAS.
    assert!(
        storage
            .advance("intent", &f.attempt, winner, &lock)
            .await
            .is_err()
    );
    let mut both = sent.clone();
    both.reconciliation_checks = 1;
    storage
        .advance("intent", winner, &both, &lock)
        .await
        .unwrap();
    assert_eq!(f.stored(&lock).await, both);
    lock.release().await.unwrap();
    f.cleanup().await;
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn only_equivalent_legacy_bytes_allow_a_second_compare() {
    let f = Fixture::new().await;
    let lock = f.seed().await;
    let storage = &f.handler.storage;
    let mut conn = f.redis.clone();
    let key = storage.attempt_key("intent");
    let mut next = f.attempt.clone();
    next.reconciliation_checks = 1;
    let mut legacy = serde_json::to_value(&f.attempt).unwrap();
    for field in [
        "reconciliation_checks",
        "last_broadcast_at",
        "broadcast_attempts",
    ] {
        legacy.as_object_mut().unwrap().remove(field).unwrap();
    }
    let mut changed = legacy.clone();
    changed["sent_at"] = json!(f.attempt.sent_at + 1);
    let mut unknown = legacy.clone();
    unknown["unsupported_version"] = json!(2);
    for bad in [changed.to_string(), unknown.to_string(), "{".into()] {
        let _: () = conn.set(&key, &bad).await.unwrap();
        assert!(
            storage
                .advance("intent", &f.attempt, &next, &lock)
                .await
                .is_err()
        );
        assert_eq!(conn.get::<_, String>(&key).await.unwrap(), bad);
    }
    let _: () = conn
        .set(&key, serde_json::to_string_pretty(&legacy).unwrap())
        .await
        .unwrap();
    storage
        .advance("intent", &f.attempt, &next, &lock)
        .await
        .unwrap();
    assert_eq!(f.stored(&lock).await, next);
    let _: () = conn.del(&key).await.unwrap();
    let mut newer = next.clone();
    newer.reconciliation_checks += 1;
    assert!(
        storage
            .advance("intent", &next, &newer, &lock)
            .await
            .is_err()
    );
    assert!(!storage.has_attempt("intent").await.unwrap());
    lock.release().await.unwrap();
    f.cleanup().await;
}
