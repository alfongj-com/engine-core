use crate::{
    generation::LeaseGeneration,
    lease_tests::{Handler, cleanup, queue},
    *,
};
use std::{collections::HashSet, num::NonZeroU64};

fn generation(deployment: u128, epoch: u64, number: u64) -> LeaseGeneration {
    LeaseGeneration::new(
        Arc::new(()),
        deployment,
        NonZeroU64::new(epoch).unwrap(),
        NonZeroU64::new(number).unwrap(),
    )
}

fn bind(queue: &mut Arc<Queue<Handler>>, number: u64) {
    let q = Arc::get_mut(queue).unwrap();
    q.options.lease_duration = Duration::from_secs(600);
    q.set_lease_generation(generation(42, 2, number));
}

#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL"]
async fn only_a_new_owner_can_replace_a_live_lease_and_run_the_hook() {
    let mut old = queue().await;
    bind(&mut old, 1);
    old.push(JobOptions::new(7).with_id("restart"))
        .await
        .unwrap();
    let first = old.pop_batch_jobs(1).await.unwrap().pop().unwrap();
    let mut conn = old.redis.clone();
    let first_key = old.lease_key_name(first.id(), &first.lease_token);
    assert!(conn.ttl::<_, i64>(&first_key).await.unwrap() > 550);
    assert_eq!(
        conn.get::<_, String>(&first_key).await.unwrap(),
        generation(42, 2, 1).stamp
    );
    assert!(old.pop_batch_jobs(1).await.unwrap().is_empty());

    let mut new = Arc::new(
        Queue::new(
            &crate::lease_tests::redis_url(),
            old.name(),
            Some(old.options.clone()),
            Handler {
                counter: old.handler.counter.clone(),
            },
        )
        .await
        .unwrap(),
    );
    bind(&mut new, 2);
    let polls = (0..32).map(|_| new.pop_batch_jobs(1));
    let mut claims: Vec<_> = futures::future::join_all(polls)
        .await
        .into_iter()
        .flat_map(Result::unwrap)
        .collect();
    assert_eq!(claims.len(), 1);
    let live = claims.pop().unwrap();
    assert_ne!(first.lease_token, live.lease_token);
    assert!(!conn.exists::<_, bool>(&first_key).await.unwrap());
    // A delayed pop and completion from the first owner cannot undo this.
    assert!(old.pop_batch_jobs(1).await.unwrap().is_empty());
    old.complete_job(&first, Ok(9)).await.unwrap();
    assert_eq!(new.count(JobStatus::Active).await.unwrap(), 1);
    assert_eq!(
        conn.get::<_, Option<u64>>(&new.handler.counter)
            .await
            .unwrap(),
        None
    );
    new.complete_job(&live, Ok(7)).await.unwrap();
    assert_eq!(new.count(JobStatus::Success).await.unwrap(), 1);
    assert_eq!(conn.get::<_, u64>(&new.handler.counter).await.unwrap(), 1);
    cleanup(&mut conn, &format!("twmq:{}", new.name())).await;
}

async fn install(conn: &mut ConnectionManager, key: &str, label: &str, n: u64) {
    let mut prior = generation(42, 2, n - 1).stamp;
    let tail = prior.len() - 16;
    match label {
        "expired" | "type" => {
            conn.del::<_, ()>(&key).await.unwrap();
            if label == "type" {
                conn.hset::<_, _, _, ()>(key, "wrong", "type")
                    .await
                    .unwrap();
            }
            return;
        }
        "old" | "persistent" => {}
        "same" => prior = generation(42, 2, n).stamp,
        "next" => prior = generation(42, 2, n + 1).stamp,
        "foreign" => prior = generation(41, 2, n - 1).stamp,
        "epoch" => prior = generation(42, 1, n - 1).stamp,
        "legacy" => prior = "1".to_string(),
        "empty" => prior.clear(),
        "zero" => prior.replace_range(tail.., "0000000000000000"),
        "width" => prior.truncate(prior.len() - 1),
        "digit" => prior.replace_range(tail.., "000000000000000!"),
        "upper" => prior.replace_range(tail.., "000000000000000A"),
        "prefix" => prior.replace_range(0..1, "s"),
        _ => panic!("unknown case {label}"),
    }
    if label == "persistent" {
        conn.set::<_, _, ()>(key, prior).await.unwrap();
    } else {
        conn.set_ex::<_, _, ()>(key, prior, 600).await.unwrap();
    }
}

/// Compare every observed WorkerGeneration lease decision against the
/// actual Lua pop. Use adjacent serials around 2^53 and across a hex carry.
#[tokio::test]
#[ignore = "requires disposable Redis in TEST_REDIS_URL; model replay"]
async fn projected_lease_decisions() {
    let cases: Vec<(usize, String, usize)> =
        serde_json::from_str(include_str!("../../formal/generation-observations.json")).unwrap();
    assert_eq!(cases.len(), 60);
    let mut matched = 0;
    let mut replaced = 0;
    for (actor, n) in [17, (1u64 << 53) + 1, 1u64 << 60, i64::MAX as u64 - 1]
        .into_iter()
        .enumerate()
    {
        let mut q = queue().await;
        if actor > 0 {
            bind(&mut q, n);
        }
        let mut conn = q.redis.clone();
        let mut must_take = HashSet::new();
        let mut ids = HashSet::new();
        for (_, label, take) in cases.iter().filter(|row| row.0 == actor) {
            assert!(ids.insert(label.clone()));
            if *take == 1 {
                must_take.insert(label.clone());
            }
            q.push(JobOptions::new(7).with_id(label)).await.unwrap();
        }
        let stale = q.pop_batch_jobs(15).await.unwrap();
        assert_eq!(stale.len(), ids.len());
        for job in &stale {
            install(
                &mut conn,
                &q.lease_key_name(job.id(), &job.lease_token),
                job.id(),
                n,
            )
            .await;
        }
        let fresh = q.pop_batch_jobs(15).await.unwrap();
        let claimed: HashSet<_> = fresh.iter().map(|job| job.id().to_owned()).collect();
        assert_eq!(fresh.len(), claimed.len());
        assert_eq!(claimed, must_take);
        for job in &stale {
            let key = q.lease_key_name(job.id(), &job.lease_token);
            let held = conn.exists::<_, bool>(key).await.unwrap();
            assert_ne!(
                held,
                claimed.contains(job.id()),
                "actor {actor}, label {}",
                job.id()
            );
            let current: String = conn
                .hget(q.job_meta_hash_name(job.id()), "lease_token")
                .await
                .unwrap();
            assert_eq!(held, current == job.lease_token);
            matched += 1;
        }
        assert!(q.pop_batch_jobs(15).await.unwrap().is_empty());
        replaced += fresh.len();
        cleanup(&mut conn, &format!("twmq:{}", q.name())).await;
    }
    assert_eq!((matched, replaced), (60, 7));
    if let Some(dir) = std::env::var_os("ENGINE_TLC_GENERATION") {
        std::fs::write(
            std::path::Path::new(&dir).join("generation"),
            format!("{matched} {replaced}"),
        )
        .unwrap();
    }
}
