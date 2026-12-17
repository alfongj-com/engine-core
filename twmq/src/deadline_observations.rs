//! Replay all distinct QueueDeadline polls against both production scripts.
//! Only housekeeping is in scope. There are no loans or asynchronous hooks.
use super::*;
use std::time::Duration;

type Poll = (u64, u64, u8, u64, u8, u8, u64, &'static str);

// Four millisecond boundaries per model second, including the first and
// last millisecond. Place each odd tick halfway through the previous ms.
// This preserves every comparison to a deadline or whole-second clock.
fn instant(epoch: u64, tick: u64) -> Duration {
    let next = tick + tick % 2;
    let ms = [0, 1, 501, 999][(next / 2 % 4) as usize];
    Duration::new(epoch + next / 8, ms * 1_000_000) - Duration::from_micros(500 * (tick % 2))
}

async fn partition(
    conn: &mut ConnectionManager,
    delayed: &str,
    ready: &str,
    failed: &str,
    cancellations: &str,
    expected: &[Poll],
) {
    type Lists = (Vec<usize>, Vec<usize>, Vec<usize>, usize);
    let (waiting, pending, cancelled, left): Lists = redis::pipe()
        .zrange(delayed, 0, -1)
        .lrange(ready, 0, -1)
        .lrange(failed, 0, -1)
        .scard(cancellations)
        .del(&[delayed, ready, failed][..])
        .ignore()
        .query_async(conn)
        .await
        .unwrap();
    assert_eq!(left, 0);
    let mut phases = vec![None; expected.len()];
    for (phase, ids) in [
        ("delayed", waiting),
        ("ready", pending),
        ("cancelled", cancelled),
    ] {
        for id in ids {
            assert_eq!(
                phases[id].replace(phase),
                None,
                "duplicate {:?}",
                expected[id]
            );
        }
    }
    for (phase, row) in phases.iter().zip(expected) {
        assert_eq!(*phase, Some(row.7), "{row:?}");
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn projected_deadlines() {
    let one = crate::lease_tests::queue().await;
    let lanes = queue().await;
    let mut conn = lanes.redis.clone();
    let keys = one.keys();
    let lane_delayed = lanes.lane_delayed_zset_name("a");
    let lane_ready = lanes.lane_pending_list_name("a");
    let lane_failed = lanes.failed_list_name();
    let lane_cancel = lanes.pending_cancellation_set_name();
    let _: () = conn.zadd(lanes.lanes_zset_name(), "a", 0).await.unwrap();

    let mut table = Vec::new();
    for epoch in [1_800_000_000, (1 << 43) - 4] {
        let mut rows = Vec::new();
        for now in 0..=24 {
            for legacy in 0..=1 {
                let clock = instant(epoch, now);
                let reader = if legacy == 1 {
                    Duration::from_secs(clock.as_secs())
                } else {
                    clock
                };
                let cutoff = crate::deadline::score(reader.as_millis());
                let mut cases = Vec::new();
                let mut stage = redis::pipe();
                for start in 0..=now.min(7) {
                    let sample = instant(epoch, start);
                    for (delay, old) in (0..=17).map(|n| (n, 0)).chain([(8, 1), (16, 1)]) {
                        let due = if old == 1 { delay } else { start + delay };
                        let target = instant(epoch, due);
                        let score = if old == 1 {
                            target.as_secs().to_string()
                        } else {
                            crate::delay_score(sample, target - sample).unwrap()
                        };
                        let rounded = due + due % 2;
                        let encoded = instant(epoch, rounded);
                        assert_eq!(score.parse::<f64>().unwrap(), encoded.as_secs_f64());
                        for cancel in 0..=1 {
                            let id = cases.len().to_string();
                            let phase = if cancel == 1 {
                                "cancelled"
                            } else if reader.as_millis() >= encoded.as_millis() {
                                "ready"
                            } else {
                                "delayed"
                            };
                            cases.push((start, delay, old, now, legacy, cancel, rounded, phase));
                            stage
                                .zadd(&keys.delayed_zset, &id, &score)
                                .ignore()
                                .zadd(&lane_delayed, &id, &score)
                                .ignore()
                                .hset(lanes.job_meta_hash_name(&id), "lane_id", "a")
                                .ignore();
                            if cancel == 1 {
                                stage
                                    .sadd(&keys.pending_cancellation_set, &id)
                                    .ignore()
                                    .sadd(&lane_cancel, &id)
                                    .ignore();
                            }
                        }
                    }
                }
                let _: () = stage.query_async(&mut conn).await.unwrap();
                // Exactly enough slots for cancellations. No leases can be issued.
                let cancel_slots = cases.len() / 2;
                let _: redis::Value = crate::POP_BATCH_SCRIPT
                    .key(one.name())
                    .key(&keys.delayed_zset)
                    .key(&keys.pending_list)
                    .key(&keys.active_hash)
                    .key(&keys.job_data_hash)
                    .key(&keys.pending_cancellation_set)
                    .key(&keys.failed_list)
                    .key(&keys.dedupe_set)
                    .arg(&cutoff)
                    .arg("poll")
                    .arg(cancel_slots)
                    .arg(60)
                    .arg("1")
                    .arg(0)
                    .invoke_async(&mut conn)
                    .await
                    .unwrap();
                let _: redis::Value = MULTILANE_POP_BATCH_SCRIPT
                    .key(lanes.lanes_zset_name())
                    .key(lanes.job_data_hash_name())
                    .key(&lane_cancel)
                    .key(&lane_failed)
                    .key(&lanes.keys.dedupe_set)
                    .arg(lanes.queue_id())
                    .arg(reader.as_secs())
                    .arg(cancel_slots)
                    .arg(60)
                    .arg("poll")
                    .arg(&cutoff)
                    .arg(0)
                    .invoke_async(&mut conn)
                    .await
                    .unwrap();
                partition(
                    &mut conn,
                    &keys.delayed_zset,
                    &keys.pending_list,
                    &keys.failed_list,
                    &keys.pending_cancellation_set,
                    &cases,
                )
                .await;
                partition(
                    &mut conn,
                    &lane_delayed,
                    &lane_ready,
                    &lane_failed,
                    &lane_cancel,
                    &cases,
                )
                .await;
                rows.extend(cases);
            }
        }
        rows.sort_unstable();
        assert_eq!(rows.len(), 13_760);
        if table.is_empty() {
            table = rows;
        } else {
            assert_eq!(table, rows);
        }
    }
    cleanup(&mut conn, &format!("twmq_multilane:{}", lanes.queue_id())).await;
    cleanup(&mut conn, &format!("twmq:{}", one.name())).await;
    if let Some(directory) = std::env::var_os("ENGINE_TLC_DEADLINES") {
        std::fs::write(
            std::path::PathBuf::from(directory).join("deadlines.json"),
            serde_json::to_vec(&table).unwrap(),
        )
        .unwrap();
    }
}
