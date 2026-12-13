//! Exercise every completed five-position result set observed by TLC. Drive
//! production dispatch and real RPC parsing, stopping before Redis applies it.
use super::*;

fn stage_replies(fixture: &Fixture, included: u8, matched: u8, foreign: bool) {
    let mut state = fixture.state.lock().unwrap();
    state.acknowledgements.clear();
    state.reject.clear();
    state.receipts.clear();
    state.wires.clear();
    state.rpc_methods.clear();
    for (i, tx) in fixture.prepared.iter().enumerate() {
        let mask = 1 << i;
        if included & mask != 0 {
            state.receipts.insert(tx.hash.clone(), receipt(&tx.hash));
        } else if matched & mask == 0 {
            if foreign {
                let other = fixture.prepared[(i + 1) % 5].hash.clone();
                state.acknowledgements.insert(i, other);
            } else {
                state.reject.insert(i);
            }
        }
    }
}

fn compare(
    fixture: &Fixture,
    context: SendContext,
    sent: u8,
    ack: u8,
    results: &[SubmissionResult],
) -> (usize, usize) {
    let state = fixture.state.lock().unwrap();
    let mut actual = 0;
    for (i, _) in &state.wires {
        assert_eq!(actual & (1 << i), 0, "duplicate send");
        actual |= 1 << i;
    }
    let reads = state
        .rpc_methods
        .iter()
        .filter(|s| s.as_str() == "eth_getTransactionReceipt")
        .count();
    assert_eq!(
        reads,
        if context == SendContext::Rebroadcast {
            5
        } else {
            0
        }
    );
    assert_eq!(actual, sent);
    assert_eq!(results.len(), 5);
    for (i, result) in results.iter().enumerate() {
        let bit = 1 << i;
        let expected = &fixture.prepared[i];
        assert_eq!(result.transaction_id(), expected.transaction_id);
        assert_eq!(result.transaction.nonce, i as u64);
        assert_eq!(result.transaction.transaction_hash, expected.hash);
        match result.result {
            SubmissionResultType::Success => assert_eq!((sent & bit, ack & bit), (bit, bit)),
            SubmissionResultType::Uncertain => assert_eq!((sent & bit, ack & bit), (bit, 0)),
            SubmissionResultType::Reconcile => assert_eq!((sent & bit, ack & bit), (0, 0)),
        }
    }
    (reads, state.wires.len())
}

#[tokio::test]
#[ignore = "requires disposable TEST_REDIS_URL; replay modeled dispatch outputs through local RPC"]
async fn projected_groups() {
    if !child("dispatch_observations::projected_groups") {
        return;
    }
    tokio::time::timeout(Duration::from_secs(180), async {
        let cases: Vec<[u8; 4]> = serde_json::from_str(include_str!(
            "../../../../formal/dispatch-observations.json"
        ))
        .unwrap();
        assert_eq!(cases.len(), 243);
        let fixture = Fixture::new(5, 2).await;
        fixture.reserve_all().await;
        let ledger = fixture.directory.join("journal.sqlite");
        let before = RecoveryJournal::status(&ledger).unwrap();
        assert_eq!(before.attempts, 0);
        for r in &fixture.replies {
            r.add_permits(550);
        }
        let (mut runs, mut probes, mut sends) = (0, 0, 0);
        for [included, matched, sent, ack] in cases {
            for context in [SendContext::InitialBroadcast, SendContext::Rebroadcast] {
                if context == SendContext::InitialBroadcast && included != 0 {
                    continue;
                }
                // Non-matching outcomes are equivalent in the projection.
                // Exercise both foreign valid hashes and RPC errors.
                for foreign in [true, false] {
                    stage_replies(&fixture, included, matched, foreign);
                    let results = fixture
                        .worker
                        .dispatch_reserved_transactions(&fixture.prepared, context)
                        .await
                        .unwrap();
                    let (lookups, wires) = compare(&fixture, context, sent, ack, &results);
                    probes += lookups;
                    sends += wires;
                    runs += 1;
                }
            }
        }
        assert_eq!((runs, probes, sends), (550, 2430, 1940));
        fixture.retained(5).await;
        let after = RecoveryJournal::status(&ledger).unwrap();
        // Repeated checks reuse all five wires. The first three grants are
        // the only ones that can change the durable generation.
        assert_eq!(after.checkpoint - before.checkpoint, 3);
        fixture.cleanup().await;
        if let Some(dir) = std::env::var_os("ENGINE_TLC_DISPATCH") {
            std::fs::write(
                std::path::Path::new(&dir).join("dispatch"),
                format!("{runs} {probes} {sends}"),
            )
            .unwrap();
        }
    })
    .await
    .expect("all dispatch reply combinations should complete");
}
