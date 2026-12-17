//! Replay CheckpointRace through the real journal. Each worker has an
//! admission and an attempted wire. The checkpoint model starts after signing
//! and abstracts the provider, so its receipt and hash names are test inputs.
use alloy::primitives::B256;
use engine_core::{
    finality::{FinalityEvidence, FinalityPolicy},
    recovery::{RecoveryError, RecoveryJournal, admission_fingerprint},
};
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{env, fs, path::Path, sync::Arc};
use twmq::redis::{AsyncCommands, Client, aio::MultiplexedConnection};
use uuid::Uuid;

const CHAIN: u64 = 31337;
const IDS: [&str; 2] = ["first", "second"];

// Corresponds to Point in CheckpointObservations.tla. Use a common
// receipt strictly below the covered block so the two hashes are independent.
fn evidence(point: u8) -> FinalityEvidence {
    let (height, hash) = match point {
        1 => (11, 1),
        2 => (11, 2),
        3 | 5 => (12, 3),
        4 => (13, 4),
        other => panic!("unknown checkpoint {other}"),
    };
    FinalityEvidence {
        block_number: 10,
        block_hash: B256::repeat_byte(10),
        checkpoint_number: height,
        checkpoint_hash: B256::repeat_byte(hash),
        policy: if point == 5 {
            FinalityPolicy::Depth { confirmations: 2 }
        } else {
            FinalityPolicy::Finalized
        },
    }
}

fn key(worker: u8) -> String {
    format!("evm:{CHAIN}:0x1111111111111111111111111111111111111111:{worker}")
}

fn receipt(worker: u8, point: u8) -> Value {
    json!({"chainId": CHAIN, "transactionHash": B256::repeat_byte(worker),
           "outcome": "success", "finality": evidence(point)})
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Verb {
    Read,
    Compare,
    Detect,
    Settle,
    Restart,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Reply {
    Ok,
    Retry,
    Conflict,
    Blocked,
}

type View = [u8; 4];
type Trace = Vec<(Command, View)>;
type Orders = [(Reply, Reply, View); 2];
type Race = ([Command; 2], Orders);
type Scheduled = (Trace, [Command; 2], Orders);

#[derive(Clone, Copy, Debug, Deserialize)]
struct Command(Verb, u8, u8);

impl Command {
    async fn issue(self, view: View, journal: &Arc<RecoveryJournal>) -> Reply {
        let Self(verb, worker, candidate) = self;
        let result = match verb {
            Verb::Read => {
                let tip = journal.load_checkpoint(CHAIN).await.unwrap();
                assert_eq!(tip, (view[0] != 0).then(|| evidence(view[0])));
                return Reply::Ok;
            }
            Verb::Compare => {
                let prior = view[1 + worker as usize] - 1;
                journal
                    .commit_checkpoint(
                        CHAIN,
                        (prior != 0).then(|| evidence(prior)),
                        evidence(candidate),
                    )
                    .await
            }
            Verb::Settle => {
                let proof = view[1 + worker as usize] - 6;
                let id = IDS[worker as usize - 1];
                journal
                    .record_eoa_terminal("eoa", id, &key(worker), receipt(worker, proof))
                    .await
            }
            Verb::Detect => journal
                .halt_chain(CHAIN, "model conflict")
                .await
                .map(|_| true),
            Verb::Restart => unreachable!(),
        };
        match result {
            Ok(true) => Reply::Ok,
            Ok(false) if matches!(verb, Verb::Compare) => Reply::Retry,
            Err(RecoveryError::RecoveryRequired("chain finality checkpoint conflicts")) => {
                Reply::Conflict
            }
            Err(RecoveryError::RecoveryRequired(
                "chain finality conflict requires reconciliation",
            )) => Reply::Blocked,
            other => panic!("{self:?} from {view:?}: {other:?}"),
        }
    }
}

// Read both stores independently. The journal may group successful writes,
// but all returned calls must be covered by one acknowledged checkpoint.
async fn audit(file: &Path, ns: &str, redis: &mut MultiplexedConnection, view: View) -> i64 {
    let (token, checkpoint) = {
        let db = Connection::open_with_flags(file, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        let tip: Option<String> = db
            .query_row(
                "SELECT evidence FROM chain_checkpoints WHERE chain_id='31337'",
                [],
                |r| r.get(0),
            )
            .optional()
            .unwrap();
        assert_eq!(
            tip.map(|s| serde_json::from_str::<FinalityEvidence>(&s).unwrap()),
            (view[0] != 0).then(|| evidence(view[0]))
        );
        let halted: u8 = db
            .query_row(
                "SELECT count(*) FROM chain_halts WHERE chain_id='31337'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(halted, view[1]);
        for (i, id) in IDS.iter().enumerate() {
            let worker = i as u8 + 1;
            let (state, binding): (String, String) = db
                .query_row(
                    "SELECT state,replay_key FROM admissions WHERE id=? AND kind='eoa'",
                    [id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            assert_eq!(binding, key(worker));
            let settled = view[2 + i] > 11;
            assert_eq!(state, if settled { "terminal" } else { "admitted" });
            let mut stmt = db
                .prepare("SELECT evidence FROM terminal_evidence WHERE id=?")
                .unwrap();
            let records = stmt
                .query_map([id], |r| r.get::<_, String>(0))
                .unwrap()
                .map(|s| serde_json::from_str::<Value>(&s.unwrap()).unwrap())
                .collect::<Vec<_>>();
            let expected = settled.then(|| receipt(worker, view[2 + i] - 11));
            assert_eq!(records, expected.as_slice());
        }
        let (version, deployment, checkpoint): (i64, String, i64) = db
            .query_row(
                "SELECT schema_version,deployment,checkpoint FROM control
             WHERE namespace=? AND epoch=1 AND NOT halted
               AND (SELECT count(*) FROM attempts)=2
               AND NOT EXISTS (SELECT 1 FROM projection_pending)",
                [ns],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        (
            format!("v{version}:{deployment}:1:{checkpoint}"),
            checkpoint,
        )
    };
    let observed: String = redis
        .get(format!("{ns}:recovery:checkpoint"))
        .await
        .unwrap();
    assert_eq!(observed, token);
    checkpoint
}

// Read, retry, reuse and restart are stutters in durable state. Only the
// checkpoint, the halt bit and the two terminal writes advance continuity.
fn changes(before: View, after: View) -> i64 {
    i64::from(before[0] != after[0])
        + i64::from(before[1] != after[1])
        + (2..4)
            .filter(|i| before[*i] <= 11 && after[*i] > 11)
            .count() as i64
}

async fn compete(view: View, race: Race, journal: &Arc<RecoveryJournal>) -> (View, bool) {
    let (commands, outcomes) = race;
    let start = Arc::new(tokio::sync::Barrier::new(2));
    let [a, b] = commands.map(|command| {
        let start = start.clone();
        let journal = journal.clone();
        tokio::spawn(async move {
            start.wait().await;
            command.issue(view, &journal).await
        })
    });
    let replies = (a.await.unwrap(), b.await.unwrap());
    let (_, _, expected) = outcomes
        .into_iter()
        .find(|(x, y, _)| replies == (*x, *y))
        .unwrap_or_else(|| {
            panic!(
                "no legal order {view:?}, {commands:?}, replies {replies:?}, expected {outcomes:?}"
            )
        });
    // If the conflict commits first, an explicit halt is still acknowledged
    // in its own transaction, a stutter in the model's already halted view.
    let repeated = commands.iter().any(|c| matches!(c.0, Verb::Detect))
        && [replies.0, replies.1].contains(&Reply::Conflict);
    (expected, repeated)
}

async fn replay(trace: Trace, race: Option<Race>, url: &str, mut redis: MultiplexedConnection) {
    let ns = format!("fence_{}", Uuid::new_v4().simple());
    let directory = env::temp_dir().join(&ns);
    let file = directory.join("journal");
    RecoveryJournal::initialize(&file, url, Some(ns.clone()))
        .await
        .unwrap();
    let mut journal = RecoveryJournal::open(&file, url, Some(ns.clone()))
        .await
        .unwrap();
    for (worker, id) in (1..=2).zip(IDS) {
        let payload = json!({"transactionId":id,"chainId":CHAIN,"from":"0x1111111111111111111111111111111111111111","value":"1"});
        let digest = admission_fingerprint("eoa", &payload).unwrap();
        journal
            .reserve_admission("eoa", id, &digest, payload)
            .await
            .unwrap();
        journal
            .before_broadcast(
                "eoa",
                id,
                &key(worker),
                json!({"wire":id,"transactionHash":B256::repeat_byte(worker)}),
            )
            .await
            .unwrap();
    }
    let mut view = [0; 4];
    let mut checkpoint = 4; // two admissions and two grants, in serial order
    for (command, target) in trace {
        if matches!(command.0, Verb::Restart) {
            journal.close_and_drain().await;
            drop(journal);
            journal = RecoveryJournal::open(&file, url, Some(ns.clone()))
                .await
                .unwrap();
        } else {
            let reply = command.issue(view, &journal).await;
            let expected = match command {
                Command(Verb::Compare, _, _) if target[1] != 0 => Reply::Conflict,
                Command(Verb::Compare, i, _) if target[1 + i as usize] == 0 => Reply::Retry,
                _ => Reply::Ok,
            };
            assert_eq!(reply, expected, "{command:?} from {view:?} to {target:?}");
        }
        checkpoint += changes(view, target);
        view = target;
        assert_eq!(audit(&file, &ns, &mut redis, view).await, checkpoint);
    }
    if let Some(pair) = race {
        let (expected, repeated) = compete(view, pair, &journal).await;
        let writes = changes(view, expected) + i64::from(repeated);
        let observed = audit(&file, &ns, &mut redis, expected).await;
        // Independent changes may group. A halt always commits alone.
        let minimum = if expected[1] != 0 {
            writes
        } else {
            writes.min(1)
        };
        assert!((checkpoint + minimum..=checkpoint + writes).contains(&observed));
        view = expected;
        journal.close_and_drain().await;
        drop(journal);
        journal = RecoveryJournal::open(&file, url, Some(ns.clone()))
            .await
            .unwrap();
        assert_eq!(audit(&file, &ns, &mut redis, view).await, observed);
    }
    if view[1] != 0 {
        assert!(matches!(
            journal.load_checkpoint(CHAIN).await,
            Err(RecoveryError::RecoveryRequired(
                "chain finality conflict requires reconciliation"
            ))
        ));
        // A halt on this chain must not halt an unrelated network.
        journal.check_chain_healthy(1).await.unwrap();
    }
    journal.close_and_drain().await;
    drop(journal);
    fs::remove_dir_all(directory).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "python3 formal/replay.py exports the TLC commands and owns Redis"]
async fn checkpoint_interleavings() {
    let dir = std::path::PathBuf::from(env::var_os("ENGINE_TLC_CHECKPOINTS").unwrap());
    let (paths, races): (Vec<Trace>, Vec<Scheduled>) =
        serde_json::from_slice(&fs::read(dir.join("checkpoints.json")).unwrap()).unwrap();
    let counts = (paths.len(), races.len());
    assert_eq!(counts, (1168, 865));
    let url = env::var("TEST_REDIS_URL").unwrap();
    let conn = Client::open(url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    let cases = paths
        .into_iter()
        .map(|p| (p, None))
        .chain(races.into_iter().map(|(p, a, b)| (p, Some((a, b)))));
    for (trace, race) in cases {
        if tasks.len() >= 6 {
            tasks.join_next().await.unwrap().unwrap();
        }
        let url = url.clone();
        let redis = conn.clone();
        tasks.spawn(async move {
            tokio::time::timeout(
                std::time::Duration::from_secs(30),
                replay(trace, race, &url, redis),
            )
            .await
            .unwrap();
        });
    }
    while let Some(result) = tasks.join_next().await {
        result.unwrap();
    }
    fs::write(
        dir.join("checkpoints-replayed"),
        format!("{} {}", counts.0, counts.1),
    )
    .unwrap();
}
