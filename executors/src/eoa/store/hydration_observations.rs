//! Two queue entries, every observed combination of request scope and slot
//! integrity. Exercise the production Redis readers without a running worker.
use super::*;
use crate::eoa::store::{SubmittedTransactionDehydrated, SubmittedTransactionHydrated};

async fn load(
    store: &EoaExecutorStore,
    lane: &str,
) -> Result<Vec<(String, String)>, TransactionStoreError> {
    Ok(match lane {
        "pending" => store
            .peek_pending_transactions(2)
            .await?
            .into_iter()
            .map(|tx| (tx.transaction_id, tx.user_request.transaction_id))
            .collect(),
        "borrowed" => {
            let rows = store.peek_borrowed_transactions().await?;
            store
                .hydrate_all(rows)
                .await?
                .into_iter()
                .map(|tx| (tx.data.transaction_id, tx.user_request.transaction_id))
                .collect()
        }
        "submitted" => {
            let rows = store.get_all_submitted_transactions().await?;
            store
                .hydrate_all_submitted(rows)
                .await?
                .into_iter()
                .map(|tx| {
                    let SubmittedTransactionHydrated::Real(row) = tx else {
                        panic!("unexpected NOOP")
                    };
                    (row.data.transaction_id, row.user_request.transaction_id)
                })
                .collect()
        }
        _ => panic!("unexpected lane"),
    })
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn projected_reads() {
    let cases: Vec<(&str, &str, &str, &str, usize)> = serde_json::from_str(include_str!(
        "../../../../formal/hydration-observations.json"
    ))
    .unwrap();
    assert_eq!(cases.len(), 136);
    let fixture = Fixture::new().await;
    let store = fixture.owner().await;
    let mut conn = fixture.shared.clone();
    let ids = ["a", "b"];
    let rows = [borrowed("a", 0), borrowed("b", 1)];
    let requests = ids.map(|id| {
        let mut row = pending(id).user_request;
        row.signing_credential = SigningCredential::Environment { address: row.from };
        row.rpc_credentials = RpcCredentials::Configured;
        row
    });
    let keys = [
        store.pending_transactions_zset_name(),
        store.borrowed_transactions_hashmap_name(),
        store.submitted_transactions_zset_name(),
        store.transaction_data_key_name("a"),
        store.transaction_data_key_name("b"),
        store.optimistic_transaction_count_key_name(),
        store.last_transaction_count_key_name(),
        store.eoa_lock_key_name(),
    ];
    let [pending, busy, submitted, _, _, cursor, consumed, _] = &keys;
    let mut blocked = 0;
    let mut total = 0;
    for &(lane, a, b, answer, returned) in &cases {
        let mut seed = twmq::redis::pipe();
        seed.del(&keys[..5]).set(cursor, 2).set(consumed, 0);
        for (i, mode) in [a, b].into_iter().enumerate() {
            let id = ids[i];
            let mut row = rows[i].clone();
            let mut request = requests[i].clone();
            match mode {
                "ok" | "missing" | "malformed" => {}
                "field" => row.transaction_id = ids[1 - i].to_string(),
                "hash" => row.hash = rows[1 - i].hash.clone(),
                "id" => request.transaction_id = ids[1 - i].to_string(),
                "chain" => request.chain_id += 1,
                "wallet" => request.from = Address::repeat_byte(7),
                _ => panic!("unexpected observation"),
            }
            let key = &keys[i + 3];
            seed.hset(key, "created_at", 1);
            if mode != "missing" {
                let raw = if mode == "malformed" {
                    "{".to_owned()
                } else {
                    serde_json::to_string(&request).unwrap()
                };
                seed.hset(key, "user_request", raw);
            }
            match lane {
                "pending" => {
                    seed.zadd(pending, id, i);
                }
                "borrowed" => {
                    seed.hset(busy, id, serde_json::to_string(&row).unwrap());
                }
                "submitted" => {
                    let (member, nonce) =
                        SubmittedTransactionDehydrated::from(row).to_redis_string_with_nonce();
                    seed.zadd(submitted, member, nonce);
                }
                _ => panic!("unexpected lane"),
            }
        }
        seed.query_async::<()>(&mut conn).await.unwrap();
        let snapshot = snapshot_claim(&mut conn, &keys).await;
        let actual = load(&store, lane).await;
        total += 1;
        assert_eq!(
            snapshot_claim(&mut conn, &keys).await,
            snapshot,
            "read changed {lane} entries {a}/{b}"
        );
        assert_eq!(actual.is_ok(), answer == "ready", "{lane} entries {a}/{b}");
        assert_eq!(actual.as_ref().map_or(0, Vec::len), returned);
        if [a, b].iter().any(|mode| matches!(*mode, "field" | "hash")) {
            assert!(matches!(
                store.clean_and_get_recycled_nonces().await,
                Err(TransactionStoreError::TransactionConflict { .. })
            ));
            assert_eq!(snapshot_claim(&mut conn, &keys).await, snapshot);
        }
        for (i, mode) in [a, b].into_iter().enumerate() {
            let intact = matches!(mode, "ok" | "field" | "hash");
            assert_eq!(store.get_transaction_data(ids[i]).await.is_ok(), intact);
            assert_eq!(
                matches!(
                    store.get_transaction_request_and_created_at(ids[i]).await,
                    Ok(Some(_))
                ),
                intact
            );
        }
        let mut delivered = if let Ok(valid) = actual {
            valid
        } else {
            blocked += 1;
            // Restore the exact payload and any contradictory cached member.
            // Do not recreate a pending entry deleted by the previous read.
            let mut repair = twmq::redis::pipe();
            for (i, mode) in [a, b].into_iter().enumerate() {
                repair.hset(
                    &keys[i + 3],
                    "user_request",
                    serde_json::to_string(&requests[i]).unwrap(),
                );
                if matches!(mode, "field" | "hash") {
                    repair.hset(busy, ids[i], serde_json::to_string(&rows[i]).unwrap());
                }
            }
            repair.query_async::<()>(&mut conn).await.unwrap();
            let repaired = snapshot_claim(&mut conn, &keys).await;
            let valid = load(&store, lane).await.unwrap();
            total += 1;
            assert_eq!(snapshot_claim(&mut conn, &keys).await, repaired);
            valid
        };
        delivered.sort();
        assert_eq!(delivered, ids.map(|id| (id.to_string(), id.to_string())));
    }
    assert_eq!((blocked, total), (133, 269));
    drop(store);
    fixture.cleanup().await;
    if let Some(directory) = std::env::var_os("ENGINE_TLC_HYDRATION") {
        std::fs::write(
            std::path::Path::new(&directory).join("hydrations"),
            format!("{} {}", cases.len(), total),
        )
        .unwrap();
    }
}
