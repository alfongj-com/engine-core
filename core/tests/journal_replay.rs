//! Conformance test driven by TLC output, via python3 formal/replay.py.
//! The witness labels are representative. The journal only receives chain
//! evidence after the executor has verified the real signatures and receipts.
use alloy::primitives::{Address, B256};
use engine_core::{
    credentials::SigningCredential,
    finality::FinalityPolicy,
    recovery::{Broadcast, RecoveryError, RecoveryJournal, admission_fingerprint},
};
use rusqlite::{Connection, OpenFlags};
use serde::Deserialize;
use serde_json::{Value, json};
use solana_pubkey::Pubkey;
use solana_signature::Signature;
use std::{env, fs, path::Path, sync::Arc};
use twmq::redis::{AsyncCommands, Client, aio::MultiplexedConnection};
use uuid::Uuid;

#[derive(Debug, Copy, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Phase {
    Ready,
    Bound,
    Rejected,
    Settled,
    Quarantined,
}

#[derive(Debug, Clone, Eq, PartialEq, Deserialize)]
struct Intent {
    phase: Phase,
    key: u8,
    first: u8,
    second: u8,
    proof: u8,
}

impl Intent {
    fn wires(&self) -> impl Iterator<Item = u8> {
        [(1, self.first), (2, self.second)]
            .into_iter()
            .filter_map(|(wire, bit)| (bit == 1).then_some(wire))
    }
}

// Field order follows the observer in formal/JournalEdges.tla.
#[derive(Debug, Deserialize)]
struct State {
    chain: String,
    payer: u8,
    halted: u8,
    intents: [Intent; 2],
}

#[derive(Clone)]
struct Request {
    id: &'static str,
    kind: &'static str,
    payload: Value,
}

impl Request {
    fn new(chain: &str, payer: u8, id: &'static str) -> Self {
        let pool = "payments".to_string();
        let (kind, payload) = match chain {
            "evm" => {
                let address = Address::repeat_byte(payer);
                let credential = SigningCredential::EvmPool {
                    pool,
                    address,
                    finality: FinalityPolicy::Finalized,
                };
                (
                    "eoa",
                    json!({"transactionId":id, "chainId":31337, "from":address, "signingCredential":credential}),
                )
            }
            "solana" => {
                let public_key = Pubkey::new_from_array([payer; 32]);
                let credential = SigningCredential::SolanaPool { pool, public_key };
                (
                    "solana",
                    json!({"transactionId":id, "chainId":"local", "signingCredential":credential}),
                )
            }
            _ => panic!("unexpected model chain"),
        };
        Self { id, kind, payload }
    }

    fn binding(&self, key: u8) -> String {
        if self.kind == "eoa" {
            format!(
                "evm:31337:{}:{key}",
                self.payload["from"].as_str().unwrap().to_lowercase()
            )
        } else {
            format!("solana:local:{}", Signature::from([key; 64]))
        }
    }

    fn hash(&self, key: u8, wire: u8) -> B256 {
        B256::repeat_byte(32 * u8::from(self.id == "b") + 4 * key + wire)
    }

    fn attempt(&self, key: u8, wire: u8) -> Value {
        let label = format!("{}-{key}-{wire}", self.id);
        if self.kind == "eoa" {
            json!({"transactionHash":self.hash(key,wire),"signedTransaction":label})
        } else {
            let signature = Signature::from([key; 64]).to_string();
            json!({"chainId":"local","signature":signature,
                "attempt":{"signature":signature,"signed_transaction":label}})
        }
    }

    fn broadcast(&self, key: u8, wire: u8) -> Broadcast {
        Broadcast::new(
            self.kind,
            self.id,
            &self.binding(key),
            &self.payload,
            self.attempt(key, wire),
        )
        .unwrap()
    }

    fn receipt(&self, intent: &Intent, outcome: &str) -> Value {
        if self.kind == "eoa" {
            json!({"chainId":31337,"transactionHash":self.hash(intent.key,intent.proof),
                   "outcome":outcome,"finality":{"blockNumber":10,"blockHash":"block",
                   "checkpointNumber":20,"checkpointHash":"checkpoint","policy":{"mode":"finalized"}}})
        } else {
            json!({"chainId":"local","signature":Signature::from([intent.key;64]).to_string(),
                   "slot":9,"commitment":"finalized","outcome":outcome})
        }
    }

    async fn apply(&self, j: &Arc<RecoveryJournal>, old: &Intent, new: &Intent) -> bool {
        match new.phase {
            Phase::Bound => {
                let wire = new.wires().find(|w| !old.wires().any(|v| v == *w)).unwrap();
                match j
                    .before_broadcast_batch(vec![self.broadcast(new.key, wire)])
                    .await
                {
                    Ok(()) => true,
                    Err(
                        RecoveryError::Conflict
                        | RecoveryError::RecoveryRequired("transaction is terminal or quarantined"),
                    ) => false,
                    Err(e) => panic!("unexpected authorization error: {e:?}"),
                }
            }
            Phase::Rejected => {
                let error = json!({"reason":"rejected"});
                let saved = if self.kind == "eoa" {
                    j.record_eoa_preparation_failure(self.id, &self.payload, error.clone())
                        .await
                } else {
                    j.record_solana_preparation_failure(self.id, &self.payload, error.clone())
                        .await
                };
                let Some(saved) = saved.unwrap() else {
                    return false;
                };
                assert_eq!(saved, error);
                true
            }
            Phase::Settled => {
                j.record_terminal(self.kind, self.id, self.receipt(new, "success"))
                    .await
                    .unwrap();
                true
            }
            _ => panic!("unexpected individual transition {old:?} -> {new:?}"),
        }
    }

    // Also probe exclusions omitted from the positive graph. A settled or
    // quarantined ID must stay closed even when the exact wire is presented.
    async fn probe(&self, j: &Arc<RecoveryJournal>, state: &State, index: usize) {
        let current = &state.intents[index];
        let other = &state.intents[1 - index];
        let same_lane = self.kind == "solana" || state.payer == 1;
        if state.halted == 1 {
            let wire = self.broadcast(current.key.max(1), current.wires().next().unwrap_or(1));
            assert!(matches!(
                j.before_broadcast_batch(vec![wire]).await,
                Err(RecoveryError::RecoveryRequired(_))
            ));
            return;
        }
        if current.phase == Phase::Settled {
            j.record_terminal(self.kind, self.id, self.receipt(current, "success"))
                .await
                .unwrap();
        }
        let (key, wire) = match current.phase {
            Phase::Ready if same_lane && other.key != 0 => (other.key, 1),
            Phase::Ready => {
                assert!(matches!(
                    j.record_terminal(self.kind, self.id, self.receipt(current, "success"))
                        .await,
                    Err(RecoveryError::RecoveryRequired(
                        "confirmation has no recorded broadcast attempt"
                    ))
                ));
                return;
            }
            Phase::Bound => {
                for wire in current.wires() {
                    j.before_broadcast_batch(vec![self.broadcast(current.key, wire)])
                        .await
                        .unwrap();
                }
                if self.kind == "solana" {
                    let replacement =
                        self.broadcast(current.key, 3 - current.wires().next().unwrap());
                    assert!(matches!(
                        j.before_broadcast_batch(vec![replacement]).await,
                        Err(RecoveryError::Conflict)
                    ));
                }
                (3 - current.key, 1)
            }
            _ => (current.key.max(1), current.wires().next().unwrap_or(1)),
        };
        let result = j
            .before_broadcast_batch(vec![self.broadcast(key, wire)])
            .await;
        if matches!(current.phase, Phase::Ready | Phase::Bound) {
            assert!(matches!(result, Err(RecoveryError::Conflict)));
        } else {
            assert!(matches!(
                result,
                Err(RecoveryError::RecoveryRequired(
                    "transaction is terminal or quarantined"
                ))
            ));
        }
    }

    // Read the rows independently. Do not project the measured state through
    // the Rust phase machine or the implementation's receipt decoder.
    fn audit(&self, db: &Connection, expected: &Intent, conflict: bool) {
        let (state, key, payload): (String, Option<String>, String) = db
            .query_row(
                "SELECT state,replay_key,payload FROM admissions WHERE id=? AND kind=?",
                [self.id, self.kind],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(
            state,
            match expected.phase {
                Phase::Ready | Phase::Bound => "admitted",
                Phase::Rejected | Phase::Settled => "terminal",
                Phase::Quarantined => "quarantined",
            }
        );
        assert_eq!(key, (expected.key != 0).then(|| self.binding(expected.key)));
        assert_eq!(
            serde_json::from_str::<Value>(&payload).unwrap(),
            self.payload
        );
        let mut attempts = db
            .prepare("SELECT replay_key,payload FROM attempts WHERE id=?")
            .unwrap();
        let mut rows = attempts.query([self.id]).unwrap();
        let mut wanted: Vec<_> = expected
            .wires()
            .map(|w| self.attempt(expected.key, w))
            .collect();
        while let Some(row) = rows.next().unwrap() {
            assert_eq!(row.get::<_, String>(0).unwrap(), self.binding(expected.key));
            let wire: Value = serde_json::from_str(&row.get::<_, String>(1).unwrap()).unwrap();
            let position = wanted
                .iter()
                .position(|v| *v == wire)
                .expect("unexpected or duplicate signed wire");
            wanted.remove(position);
        }
        assert!(wanted.is_empty());
        let mut proofs = db
            .prepare("SELECT evidence FROM terminal_evidence WHERE id=? ORDER BY sequence")
            .unwrap();
        let actual: Vec<Value> = proofs
            .query_map([self.id], |row| row.get::<_, String>(0))
            .unwrap()
            .map(|text| serde_json::from_str(&text.unwrap()).unwrap())
            .collect();
        let mut wanted = match expected.phase {
            Phase::Settled => vec![self.receipt(expected, "success")],
            Phase::Rejected => vec![
                json!({"kind":format!("{}_preparation_failure",self.kind),"error":{"reason":"rejected"}}),
            ],
            _ => vec![],
        };
        if conflict {
            wanted.push(self.receipt(expected, "reverted"));
        }
        assert_eq!(actual, wanted);
    }
}

fn namespace() -> String {
    format!("replay_{}", Uuid::new_v4().simple())
}

// Each candidate is the target of one enabled write, applied by itself.
// Outcomes are the two possible orders, with the observed grant bits for
// both callers. SQLite and Redis must agree with the *same* ordering.
#[derive(Debug, Deserialize)]
struct Race {
    candidates: [State; 2],
    outcomes: [(bool, bool, State); 2],
}

impl Race {
    async fn compete(
        &self,
        source: &State,
        requests: &[Request; 2],
        journal: &Arc<RecoveryJournal>,
    ) -> (&State, i64) {
        let start = Arc::new(tokio::sync::Barrier::new(2));
        let [a, b] = self.candidates.each_ref().map(|to| {
            let i = source
                .intents
                .iter()
                .zip(&to.intents)
                .position(|(x, y)| x != y)
                .unwrap();
            assert_eq!(source.intents[1 - i], to.intents[1 - i]);
            let job = requests[i].clone();
            let old = source.intents[i].clone();
            let new = to.intents[i].clone();
            let start = start.clone();
            let journal = journal.clone();
            tokio::spawn(async move {
                start.wait().await;
                job.apply(&journal, &old, &new).await
            })
        });
        let replies = (a.await.unwrap(), b.await.unwrap());
        let (_, _, expected) = self
            .outcomes
            .iter()
            .find(|(a, b, _)| replies == (*a, *b))
            .unwrap_or_else(|| {
                panic!("no legal order for {source:?}, replies={replies:?}, {self:?}")
            });
        // An identical request is a stutter after the first decision.
        let distinct = self.candidates[0].intents != self.candidates[1].intents;
        (
            expected,
            if distinct && replies == (true, true) {
                2
            } else {
                1
            },
        )
    }
}

async fn replay(
    trace: Vec<State>,
    race: Option<Race>,
    url: &str,
    mut redis: MultiplexedConnection,
) {
    let mut ns = namespace();
    let directory = env::temp_dir().join(&ns);
    let file = directory.join("journal");
    RecoveryJournal::initialize(&file, url, Some(ns.clone()))
        .await
        .unwrap();
    let mut journal = RecoveryJournal::open(&file, url, Some(ns.clone()))
        .await
        .unwrap();
    let initial = &trace[0];
    let requests = [
        Request::new(&initial.chain, 1, "a"),
        Request::new(&initial.chain, initial.payer, "b"),
    ];
    for r in &requests {
        let hash = admission_fingerprint(r.kind, &r.payload).unwrap();
        journal
            .reserve_admission(r.kind, r.id, &hash, r.payload.clone())
            .await
            .unwrap();
    }
    let (mut epoch, mut checkpoint) = (1i64, 2i64);
    for step in 0..trace.len() + usize::from(race.is_some()) {
        let mut conflict = None;
        let mut extra = 0;
        let state = if let Some(state) = trace.get(step) {
            state
        } else {
            let (expected, changes) = race
                .as_ref()
                .unwrap()
                .compete(trace.last().unwrap(), &requests, &journal)
                .await;
            // Distinct changes may share a durable checkpoint or get
            // their own. Denied contenders and retries cannot advance it.
            checkpoint += 1;
            extra = changes - 1;
            journal.close_and_drain().await;
            drop(journal);
            journal = RecoveryJournal::open(&file, url, Some(ns.clone()))
                .await
                .unwrap();
            expected
        };
        if step > 0 && step < trace.len() {
            let old = &trace[step - 1];
            if state.halted == 1 {
                // The model preserves the first proof, without identifying the
                // conflicting caller. Choose the first settled intent.
                let i = state
                    .intents
                    .iter()
                    .position(|s| s.phase == Phase::Settled)
                    .unwrap();
                conflict = Some(i);
                let r = &requests[i];
                let opposite = r.receipt(&state.intents[i], "reverted");
                assert!(matches!(
                    journal.record_terminal(r.kind, r.id, opposite).await,
                    Err(RecoveryError::RecoveryRequired(
                        "terminal evidence conflict"
                    ))
                ));
            } else {
                let i = state
                    .intents
                    .iter()
                    .zip(&old.intents)
                    .position(|(x, y)| x != y)
                    .unwrap();
                if state.intents[i].phase == Phase::Quarantined {
                    journal.close_and_drain().await;
                    drop(journal);
                    ns = namespace();
                    RecoveryJournal::recover(&file, url, Some(ns.clone()))
                        .await
                        .unwrap();
                    journal = RecoveryJournal::open(&file, url, Some(ns.clone()))
                        .await
                        .unwrap();
                    epoch += 1;
                    checkpoint = 0;
                } else {
                    assert!(
                        requests[i]
                            .apply(&journal, &old.intents[i], &state.intents[i])
                            .await
                    );
                    checkpoint += 1;
                }
            }
        }
        for (i, r) in requests.iter().enumerate() {
            r.probe(&journal, state, i).await;
        }
        let token = {
            let db = Connection::open_with_flags(&file, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
            let (version, deployment, observed): (i64, String, i64) = db
                .query_row(
                    "SELECT schema_version,deployment,checkpoint FROM control
                 WHERE namespace=? AND epoch=? AND checkpoint BETWEEN ? AND ? AND halted=?
                   AND (SELECT count(*) FROM admissions)=2
                   AND NOT EXISTS (SELECT 1 FROM projection_pending)",
                    rusqlite::params![ns, epoch, checkpoint, checkpoint + extra, state.halted],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .unwrap_or_else(|e| panic!("invalid control after step {step}, {state:?}: {e}"));
            for (i, r) in requests.iter().enumerate() {
                r.audit(&db, &state.intents[i], conflict == Some(i));
            }
            format!("v{version}:{deployment}:{epoch}:{observed}")
        };
        let observed: String = redis
            .get(format!("{ns}:recovery:checkpoint"))
            .await
            .unwrap();
        assert_eq!(observed, token);
    }
    journal.close_and_drain().await;
    drop(journal);
    fs::remove_dir_all(directory).unwrap();
}

// The runner owns and destroys this Redis process. Give each path an
// independent directory and namespace. Bound concurrent databases and sockets.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "python3 formal/replay.py exports and checks the TLC traces and owns Redis"]
async fn every_projected_write() {
    let file = env::var("ENGINE_TLC_TRACES").unwrap();
    let url = env::var("TEST_REDIS_URL").unwrap();
    let redis = Client::open(url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let paths: Vec<Vec<State>> = serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
    let count = paths.len();
    assert_eq!(count, 1616);
    let races: Vec<(Vec<State>, Race)> =
        serde_json::from_slice(&fs::read(Path::new(&file).with_file_name("races.json")).unwrap())
            .unwrap();
    let pair_count = races.len();
    assert_eq!(pair_count, 3156);
    let cases = paths
        .into_iter()
        .map(|p| (p, None))
        .chain(races.into_iter().map(|(p, pair)| (p, Some(pair))));
    let mut tasks = tokio::task::JoinSet::new();
    for (index, (path, race)) in cases.enumerate() {
        if tasks.len() >= 6 {
            tasks.join_next().await.unwrap().unwrap();
        }
        let url = url.clone();
        let conn = redis.clone();
        tasks.spawn(async move {
            tokio::time::timeout(
                std::time::Duration::from_secs(30),
                replay(path, race, &url, conn),
            )
            .await
            .unwrap_or_else(|_| panic!("trace {index} timed out"));
        });
    }
    while let Some(task) = tasks.join_next().await {
        task.unwrap();
    }
    fs::write(
        Path::new(&file).with_file_name("replayed"),
        format!("{count} {pair_count}"),
    )
    .unwrap();
}
