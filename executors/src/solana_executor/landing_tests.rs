use super::policy::{MAX_DATA, MAX_UNITS};
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use engine_core::{
    credentials::SigningCredential,
    execution_options::solana::{
        CommitmentLevel, SolanaExecutionOptions, SolanaTransactionOptions,
    },
};
use engine_solana_core::transaction::{
    InstructionDataEncoding, SolanaAccountMeta, decode_transaction_wire,
};
use serde_json::{Value, json};
use solana_rpc_client::{
    rpc_client::RpcClientConfig,
    rpc_sender::{RpcSender, RpcTransportStats},
};
use solana_rpc_client_api::{client_error::Result as ClientResult, request::RpcRequest};
use std::sync::atomic::{AtomicUsize, Ordering};

fn job(payer: Pubkey, recipient: Pubkey, fee: SolanaPriorityFee) -> SolanaExecutorJobData {
    let ix = SolanaInstructionData {
        program_id: Pubkey::default(),
        accounts: vec![
            SolanaAccountMeta {
                pubkey: payer,
                is_signer: true,
                is_writable: true,
            },
            SolanaAccountMeta {
                pubkey: recipient,
                is_signer: false,
                is_writable: true,
            },
        ],
        data: "02000000e803000000000000".into(),
        encoding: InstructionDataEncoding::Hex,
    };
    SolanaExecutorJobData {
        transaction_id: "pay-01".into(),
        signing_credential: SigningCredential::SolanaPool {
            pool: "payments".into(),
            public_key: payer,
        },
        transaction: SolanaTransactionOptions {
            input: SolanaTransactionInput::new_with_instructions(vec![ix]),
            execution_options: SolanaExecutionOptions {
                signer_address: payer,
                chain_id: SolanaChainId::SolanaLocal,
                commitment: CommitmentLevel::Finalized,
                max_blockhash_retries: 0,
                priority_fee: Some(fee),
                compute_unit_limit: None,
            },
        },
        webhook_options: vec![],
    }
}

fn instructions(job: &SolanaExecutorJobData) -> &[SolanaInstructionData] {
    let SolanaTransactionInput::Instructions(input) = &job.transaction.input else {
        panic!()
    };
    &input.instructions
}

#[test]
fn clipping_is_maximal_and_rounding_cannot_break_caps() {
    for units in [1, 3, 999, 999_999, 1_000_000, 1_000_001, MAX_UNITS] {
        for cap in [0, 1, 100, 3_511, u64::MAX / 1_000_000, u64::MAX] {
            for wanted in [0, 1, 1_000_000, 7_000_000, u64::MAX] {
                let price = policy::quote(units, wanted, cap).unwrap();
                let charge = |p| (u128::from(units) * u128::from(p)).div_ceil(1_000_000);
                assert!(price <= wanted && charge(price) <= u128::from(cap));
                assert!(price == wanted || charge(price + 1) > u128::from(cap));
            }
        }
    }
    assert_eq!(policy::quote(0, 1, 1), None);
    assert_eq!(policy::quote(MAX_UNITS + 1, 1, 1), None);
    assert_eq!(policy::simulation_limit(u64::MAX), None);
    assert_eq!(policy::simulation_limit(1_399_999), Some(MAX_UNITS));
}

#[test]
fn signed_message_guard_binds_budget_payer_and_memo() {
    let payer = Pubkey::new_unique();
    let fee = SolanaPriorityFee::Adaptive {
        target_slots: 2,
        max_lamports: 1,
    };
    let mut data = job(payer, Pubkey::new_unique(), fee);
    data.transaction.execution_options.compute_unit_limit = Some(20_000);
    let tx = |id, payer, units, price| {
        adaptive_transaction(instructions(&data), id, Budget::probe(Some(units)), price)
            .to_versioned_transaction(payer, Hash::new_unique())
            .unwrap()
    };
    assert!(matches_request(&data, &tx("pay-01", payer, 20_000, 50)));
    for invalid in [
        tx("pay-01", payer, 20_000, 51),
        tx("pay-01", payer, 19_999, 50),
        tx("pay-01", Pubkey::new_unique(), 20_000, 50),
        tx("pay-02", payer, 20_000, 50),
    ] {
        assert!(!matches_request(&data, &invalid));
    }
    let mut changed = tx("pay-01", payer, 20_000, 50);
    let solana_message::VersionedMessage::V0(message) = &mut changed.message else {
        panic!()
    };
    message.instructions.swap(0, 1);
    assert!(!matches_request(&data, &changed));
}

#[test]
fn data_limit_is_tied_to_the_simulated_transaction_shape() {
    let payer = Pubkey::new_unique();
    let fee = SolanaPriorityFee::Adaptive {
        target_slots: 1,
        max_lamports: 500,
    };
    let data = job(payer, Pubkey::new_unique(), fee);
    let tx = |bytes| {
        adaptive_transaction(
            instructions(&data),
            &data.transaction_id,
            Budget {
                units: 12_345,
                data: bytes,
            },
            5555,
        )
        .to_versioned_transaction(payer, Hash::new_unique())
        .unwrap()
    };
    for bytes in [None, Some(0), Some(1_048_575), Some(MAX_DATA + 1)] {
        assert!(!matches_request(&data, &tx(bytes)));
    }
    let mut explicit = data.clone();
    explicit.transaction.execution_options.compute_unit_limit = Some(12_345);
    assert!(matches_request(&explicit, &tx(None)));
    assert!(!matches_request(&explicit, &tx(Some(MAX_DATA))));
    let mut actual = tx(Some(1_048_576));
    assert!(matches_request(&data, &actual));
    let solana_message::VersionedMessage::V0(message) = &mut actual.message else {
        panic!()
    };
    message.instructions[2].data[0] = 2;
    assert!(!matches_request(&data, &actual));
}

#[test]
fn market_uses_the_compiled_payer_and_merged_writable_metas() {
    let payer = Pubkey::new_unique();
    let writable = Pubkey::new_unique();
    let read = Pubkey::new_unique();
    let meta = |pubkey, is_writable| SolanaAccountMeta {
        pubkey,
        is_writable,
        is_signer: false,
    };
    let ix = SolanaInstructionData {
        program_id: Pubkey::new_unique(),
        accounts: vec![
            meta(writable, false),
            meta(read, false),
            meta(writable, true),
            meta(writable, true),
        ],
        data: "".into(),
        encoding: InstructionDataEncoding::Hex,
    };
    let tx = preflight_instructions(&[ix], "id", payer, None, None).unwrap();
    let mut expected = vec![payer, writable];
    expected.sort_unstable();
    assert_eq!(
        Market::from_message(SolanaChainId::SolanaLocal, &tx).1,
        expected
    );
}

#[test]
fn floors_use_nearest_rank_and_discard_future_and_stale_samples() {
    let sample = |slot, prioritization_fee| RpcPrioritizationFee {
        slot,
        prioritization_fee,
    };
    let history = [
        sample(81, 1),
        sample(80, u64::MAX),
        sample(100, 2),
        sample(99, 3),
        sample(98, 4),
        sample(101, 1000),
    ];
    assert_eq!(recent_floor(&history, 100, 2, Feedback::default()), 4);
    assert_eq!(recent_floor(&history, 100, 4, Feedback::default()), 3);
    assert_eq!(recent_floor(&history, 100, 8, Feedback::default()), 2);
    assert_eq!(recent_floor(&history, 200, 1, Feedback::default()), 0);
}

#[test]
fn feedback_changes_rank_without_chasing_or_discounting_a_stable_market() {
    let market = |constant| {
        (1..=20u64)
            .map(|slot| RpcPrioritizationFee {
                slot,
                prioritization_fee: if constant { 250_000 } else { slot * 1000 },
            })
            .collect::<Vec<_>>()
    };
    let (flat, changing) = (market(true), market(false));
    let mut early = Feedback::default();
    let mut late = Feedback::default();
    for slot in 1..=40 {
        early.observe(slot, slot + 1, 2);
        late.observe(slot, slot + 3, 2);
        for state in [early, late] {
            assert_eq!(recent_floor(&flat, 20, 2, state), 250_000);
            assert_eq!(recent_floor(&[], 20, 2, state), 0);
            assert_eq!(recent_floor(&changing, 50, 2, state), 0);
        }
    }
    assert_eq!(recent_floor(&changing, 20, 2, early), 14_000);
    assert_eq!(recent_floor(&changing, 20, 2, late), 20_000);
}

#[derive(Default)]
struct Calls {
    simulations: AtomicUsize,
    prices: Mutex<Vec<Vec<String>>>,
    history: Mutex<Option<Value>>,
    peers: Mutex<Value>,
    receipts: Mutex<std::collections::HashMap<String, Value>>,
    lookups: AtomicUsize,
    reads: AtomicUsize,
}

struct Stub(Arc<Calls>, bool);

#[async_trait::async_trait]
impl RpcSender for Stub {
    async fn send(&self, request: RpcRequest, params: Value) -> ClientResult<Value> {
        Ok(match request {
            RpcRequest::SimulateTransaction => {
                assert_eq!(params[1]["sigVerify"], false);
                let wire = STANDARD.decode(params[0].as_str().unwrap()).unwrap();
                let tx = decode_transaction_wire(&wire).unwrap();
                assert_eq!(tx.signatures, [Signature::default()]);
                let ix = tx.message.instructions();
                assert_eq!(ix[0].data[1..], MAX_UNITS.to_le_bytes());
                assert_eq!(ix[1].data[1..], 0u64.to_le_bytes());
                assert_eq!(ix[2].data[0], 4);
                assert_eq!(ix[2].data[1..], MAX_DATA.to_le_bytes());
                assert_eq!(ix.last().unwrap().data, b"ec:pay-01");
                self.0.simulations.fetch_add(1, Ordering::SeqCst);
                let error = self.1.then_some("AccountNotFound");
                json!({"context":{"slot":80},"value":{"unitsConsumed":12001,"loadedAccountsDataSize":600000,"err":error}})
            }
            RpcRequest::GetRecentPrioritizationFees => {
                self.0
                    .prices
                    .lock()
                    .unwrap()
                    .push(serde_json::from_value(params[0].clone()).unwrap());
                self.0
                    .history
                    .lock()
                    .unwrap()
                    .clone()
                    .unwrap_or_else(|| json!([{"slot":99,"prioritizationFee":100_000}]))
            }
            RpcRequest::GetSignaturesForAddress => {
                assert_eq!(params[1]["commitment"], "confirmed");
                assert_eq!(params[1]["limit"], 16);
                self.0.lookups.fetch_add(1, Ordering::SeqCst);
                if self.1 {
                    std::future::pending::<()>().await;
                }
                self.0.peers.lock().unwrap().clone()
            }
            RpcRequest::GetTransaction => {
                assert_eq!(params[1]["commitment"], "confirmed");
                assert_eq!(params[1]["encoding"], "base64");
                assert_eq!(params[1]["maxSupportedTransactionVersion"], 0);
                self.0.reads.fetch_add(1, Ordering::SeqCst);
                self.0.receipts.lock().unwrap()[params[0].as_str().unwrap()].clone()
            }
            RpcRequest::GetSlot => {
                assert_eq!(params[0]["commitment"], "processed");
                json!(100)
            }
            _ => panic!("unexpected RPC {request}"),
        })
    }
    fn get_transport_stats(&self) -> RpcTransportStats {
        RpcTransportStats::default()
    }
    fn url(&self) -> String {
        "fixture".into()
    }
}

#[tokio::test]
async fn concurrent_quotes_share_reads_but_never_share_payer_or_spending_caps() {
    let calls = Arc::new(Calls::default());
    let rpc = RpcClient::new_sender(Stub(calls.clone(), false), RpcClientConfig::default());
    let landing = Landing::new();
    let payer = Pubkey::new_unique();
    let recipient = Pubkey::new_unique();
    let fee = SolanaPriorityFee::Adaptive {
        target_slots: 2,
        max_lamports: 2000,
    };
    let first = job(payer, recipient, fee);
    let quote = || landing.prepare(&rpc, &first, instructions(&first), Hash::new_unique());
    let (a, b) = tokio::join!(quote(), quote());
    let (tx, Some(obs)) = a.ok().unwrap() else {
        panic!()
    };
    assert!(b.is_ok());
    assert!(matches_request(&first, &tx));
    assert_eq!(
        tx.message.instructions()[2].data[1..],
        1_200_000u32.to_le_bytes()
    );
    assert_eq!(obs.units, 13_202);
    assert_eq!(obs.price, 100_000);
    assert_eq!(calls.simulations.load(Ordering::SeqCst), 1);
    assert_eq!(calls.prices.lock().unwrap().len(), 1);
    let original = obs.controller.clone();
    // A failed receipt consumes the observation without training this market.
    let failed = Signature::from([8; 64]);
    landing
        .track(SolanaChainId::SolanaLocal, failed, obs.clone())
        .await;
    landing
        .finalized(SolanaChainId::SolanaLocal, failed, 110, false, 1)
        .await;
    landing
        .finalized(SolanaChainId::SolanaLocal, failed, 110, true, 1)
        .await;
    assert_eq!(original.lock().unwrap().feedback, Feedback::default());
    let sig = Signature::from([7; 64]);
    let local = SolanaChainId::SolanaLocal;
    landing.track(local, sig, obs).await;
    landing
        .finalized(SolanaChainId::SolanaDevnet, sig, 110, true, 1)
        .await;
    assert_eq!(original.lock().unwrap().feedback, Feedback::default());
    landing.finalized(local, sig, 103, true, 1).await;
    landing.finalized(local, sig, 101, true, 1).await;
    assert_eq!(original.lock().unwrap().feedback.level, 3);
    let small = SolanaPriorityFee::Adaptive {
        max_lamports: 1,
        target_slots: 2,
    };
    let next = job(payer, recipient, small);
    let (tx, obs) = landing
        .prepare(&rpc, &next, instructions(&next), Hash::new_unique())
        .await
        .ok()
        .unwrap();
    assert!(matches_request(&next, &tx));
    let obs = obs.unwrap();
    assert_eq!(obs.price, 75);
    assert!(!Arc::ptr_eq(&obs.controller, &original));
    let other = Pubkey::new_unique();
    let second = job(other, recipient, fee);
    let (_, obs) = landing
        .prepare(&rpc, &second, instructions(&second), Hash::new_unique())
        .await
        .ok()
        .unwrap();
    let obs = obs.unwrap();
    assert_eq!(obs.price, 100_000);
    assert!(!Arc::ptr_eq(&obs.controller, &original));
    assert_eq!(calls.simulations.load(Ordering::SeqCst), 2);
    let history = calls.prices.lock().unwrap();
    assert_eq!(history.len(), 2);
    for (keys, payer) in history.iter().zip([payer, other]) {
        assert_eq!(keys.len(), 2);
        assert!(keys.contains(&payer.to_string()) && keys.contains(&recipient.to_string()));
    }
}

#[tokio::test]
async fn failed_simulations_never_populate_cache_and_zero_cap_skips_prices() {
    let landing = Landing::new();
    let calls = Arc::new(Calls::default());
    let fee = SolanaPriorityFee::Adaptive {
        target_slots: 2,
        max_lamports: 0,
    };
    let mut data = job(Pubkey::new_unique(), Pubkey::new_unique(), fee);
    let rpc = RpcClient::new_sender(Stub(calls.clone(), true), RpcClientConfig::default());
    for _ in 0..2 {
        assert!(matches!(
            landing
                .prepare(&rpc, &data, instructions(&data), Hash::new_unique())
                .await,
            Err(QuoteError::Unavailable(_))
        ));
    }
    assert_eq!(calls.simulations.load(Ordering::SeqCst), 2);
    data.transaction.execution_options.compute_unit_limit = Some(25_000);
    let (tx, observation) = landing
        .prepare(&rpc, &data, instructions(&data), Hash::new_unique())
        .await
        .ok()
        .unwrap();
    assert!(matches_request(&data, &tx));
    assert!(observation.is_none());
    assert_eq!(calls.simulations.load(Ordering::SeqCst), 2);
    assert!(calls.prices.lock().unwrap().is_empty());
}

#[tokio::test]
async fn malformed_fee_windows_retry_and_program_simulations_do_not_alias() {
    let calls = Arc::new(Calls::default());
    let rpc = RpcClient::new_sender(Stub(calls.clone(), false), RpcClientConfig::default());
    let landing = Landing::new();
    let fee = SolanaPriorityFee::Adaptive {
        target_slots: 2,
        max_lamports: 999,
    };
    let mut data = job(Pubkey::new_unique(), Pubkey::new_unique(), fee);
    let SolanaTransactionInput::Instructions(input) = &mut data.transaction.input else {
        panic!()
    };
    // Identical keys, bytes and ID length are insufficient for arbitrary programs.
    input.instructions[0].program_id = Pubkey::new_unique();
    let quote = || landing.prepare(&rpc, &data, instructions(&data), Hash::new_unique());
    let sample = json!({"slot": 99, "prioritizationFee": 99});
    for invalid in [
        json!([sample, sample]),
        json!(
            (1..=151)
                .map(|slot| json!({"slot":slot,"prioritizationFee":1}))
                .collect::<Vec<_>>()
        ),
        json!([{"slot":99,"prioritizationFee":-1}]),
    ] {
        *calls.history.lock().unwrap() = Some(invalid);
        assert!(matches!(quote().await, Err(QuoteError::Unavailable(_))));
    }
    *calls.history.lock().unwrap() = Some(json!([sample]));
    let before = calls.simulations.load(Ordering::SeqCst);
    for _ in 0..2 {
        let (_, obs) = quote().await.ok().unwrap();
        assert_eq!(obs.unwrap().price, 99);
    }
    assert_eq!(calls.simulations.load(Ordering::SeqCst), before + 2);
    assert_eq!(calls.prices.lock().unwrap().len(), 4);
}

#[test]
fn native_shape_cache_is_specific_to_the_wire_workload() {
    let fee = SolanaPriorityFee::Adaptive {
        target_slots: 2,
        max_lamports: 999,
    };
    let data = job(Pubkey::new_unique(), Pubkey::new_unique(), fee);
    let key = |j: &SolanaExecutorJobData| transfer_key(j, instructions(j));
    let expected = key(&data).unwrap();
    let mut modified = data.clone();
    modified.transaction_id = "pay-02".into();
    assert_eq!(key(&modified).unwrap(), expected);
    modified.transaction_id.push('0');
    assert_ne!(key(&modified).unwrap(), expected);
    modified.transaction_id = "café2".into();
    assert!(key(&modified).is_none());
    modified = data.clone();
    modified.transaction.execution_options.chain_id = SolanaChainId::SolanaMainnet;
    assert_ne!(key(&modified).unwrap(), expected);
    modified = data.clone();
    let SolanaTransactionInput::Instructions(input) = &mut modified.transaction.input else {
        panic!()
    };
    input.instructions[0].data = "02000000e903000000000000".into();
    assert_ne!(key(&modified).unwrap(), expected);
}

#[test]
fn two_worker_model_quotes_bind_to_the_real_wire_guard() {
    // One abstract unit in SolanaLanding equals 100,000 CU. At an integer
    // micro-lamport price the model charge is therefore in tenths of a lamport.
    let payers = [Pubkey::new_unique(), Pubkey::new_unique()];
    let recipient = Pubkey::new_unique();
    for payer in payers {
        for cap in 0..=2 {
            let fee = SolanaPriorityFee::Adaptive {
                target_slots: 2,
                max_lamports: cap,
            };
            let mut data = job(payer, recipient, fee);
            for units in [2u32, 3] {
                let requested = Some(units * 100_000);
                data.transaction.execution_options.compute_unit_limit = requested;
                let budget = Budget::probe(requested);
                for price in [0, 3, 5, 9] {
                    let model_price = price.min(cap * 10 / u64::from(units));
                    assert_eq!(policy::quote(budget.units, price, cap), Some(model_price));
                }
                for price in 0..=9 {
                    for actual in payers {
                        let built = adaptive_transaction(
                            instructions(&data),
                            &data.transaction_id,
                            budget,
                            price,
                        )
                        .to_versioned_transaction(actual, Hash::new_unique())
                        .unwrap();
                        let charge = (price * u64::from(units)).div_ceil(10);
                        assert_eq!(
                            matches_request(&data, &built),
                            actual == payer && charge <= cap
                        );
                    }
                }
            }
        }
    }
}

#[tokio::test]
async fn missing_status_only_influences_future_quotes_in_the_same_market() {
    let calls = Arc::new(Calls::default());
    let rpc = RpcClient::new_sender(Stub(calls, false), RpcClientConfig::default());
    let landing = Landing::new();
    let fee = SolanaPriorityFee::Adaptive {
        target_slots: 2,
        max_lamports: 2_000,
    };
    let first = job(Pubkey::new_unique(), Pubkey::new_unique(), fee);
    let quote = || landing.prepare(&rpc, &first, instructions(&first), Hash::new_unique());
    let (signed_shape, Some(obs)) = quote().await.ok().unwrap() else {
        panic!()
    };
    let controller = obs.controller.clone();
    let sig = Signature::from([12; 64]);
    let chain = SolanaChainId::SolanaLocal;
    landing.track(chain, sig, obs).await;
    for seen in [99, 101, 107, u64::MAX] {
        landing.missing(chain, sig, seen).await;
        assert!(controller.lock().unwrap().stalls.paid.is_none());
    }
    landing.missing(chain, sig, 102).await;
    landing.missing(chain, sig, 106).await;
    let p = controller.lock().unwrap().stalls.paid.unwrap();
    assert_eq!(p.seen, 102);
    assert!(p.active(102, 2, 100_000));
    assert!(!p.active(113, 2, 100_000));
    assert!(!p.active(102, 2, 200_000));
    assert_eq!(p.suggest(100_000, 0), 200_000);
    assert_eq!(p.suggest(100_000, 150_000), 150_000);
    assert_eq!(p.suggest(100_000, 350_000), 350_000);
    assert_eq!(p.suggest(100_000, u64::MAX), 400_000);
    assert_eq!(controller.lock().unwrap().feedback, Feedback::default());
    // Advance the test clock for quotes, retaining only the common RPC price.
    landing.slots.insert(chain, 103).await;
    let (next, obs) = quote().await.ok().unwrap();
    assert!(matches_request(&first, &next));
    assert_eq!(obs.unwrap().price, 2_000_000_000 / 13_202);
    assert_eq!(
        signed_shape.message.instructions()[1].data[1..],
        100_000u64.to_le_bytes()
    );
    let mut heavier = first.clone();
    heavier.transaction.execution_options.compute_unit_limit = Some(100_000);
    let (_, other) = landing
        .prepare(&rpc, &heavier, instructions(&heavier), Hash::new_unique())
        .await
        .ok()
        .unwrap();
    let other = other.unwrap();
    assert_eq!(other.price, 20_000);
    assert!(!Arc::ptr_eq(&other.controller, &controller));
}

#[test]
fn one_shared_account_sample_cannot_erase_a_payer_price() {
    let mut history = (94..97)
        .map(|slot| RpcPrioritizationFee {
            slot,
            prioritization_fee: 3,
        })
        .collect::<Vec<_>>();
    history.push(RpcPrioritizationFee {
        slot: 92,
        prioritization_fee: 4,
    });
    history.push(RpcPrioritizationFee {
        slot: 101,
        prioritization_fee: u64::MAX,
    });
    history.sort_unstable_by_key(|r| r.slot);
    assert_eq!(shared_floor(&history, 100, 88), 88);
    history.push(RpcPrioritizationFee {
        slot: 98,
        prioritization_fee: 5,
    });
    history.push(RpcPrioritizationFee {
        slot: 93,
        prioritization_fee: 1_000,
    });
    history.sort_unstable_by_key(|r| r.slot);
    // Clear an older spike as soon as four fresher readings agree.
    assert_eq!(shared_floor(&history, 100, 88), 5);
    assert_eq!(shared_floor(&history, 100, 2), 2);
}

#[test]
fn admission_rejects_unavailable_cosigners_before_sizing() {
    let payer = Pubkey::new_unique();
    let fee = SolanaPriorityFee::Adaptive {
        target_slots: 1,
        max_lamports: 1,
    };
    let ix = SolanaInstructionData {
        program_id: Pubkey::new_unique(),
        accounts: vec![SolanaAccountMeta {
            pubkey: Pubkey::new_unique(),
            is_writable: false,
            is_signer: true,
        }],
        encoding: InstructionDataEncoding::Base64,
        data: "".into(),
    };
    assert!(
        preflight_instructions(&[ix], "id", payer, None, Some(fee))
            .unwrap_err()
            .contains("only signer")
    );
}

#[tokio::test]
async fn a_shared_price_query_is_reused_across_active_payers() {
    let calls = Arc::new(Calls::default());
    let rpc = RpcClient::new_sender(Stub(calls.clone(), false), RpcClientConfig::default());
    let landing = Landing::new();
    let fee = SolanaPriorityFee::Adaptive {
        target_slots: 2,
        max_lamports: 2_000,
    };
    let recipient = Pubkey::new_unique();
    let chain = SolanaChainId::SolanaLocal;
    let first = job(Pubkey::new_unique(), recipient, fee);
    let second = job(Pubkey::new_unique(), recipient, fee);
    let mut signals = Vec::new();
    for (i, data) in [&first, &second].into_iter().enumerate() {
        let (_, obs) = landing
            .prepare(&rpc, data, instructions(data), Hash::new_unique())
            .await
            .ok()
            .unwrap();
        let obs = obs.unwrap();
        signals.push(obs.controller.clone());
        landing
            .track(chain, Signature::from([i as u8; 64]), obs)
            .await;
    }
    assert!(!Arc::ptr_eq(&signals[0], &signals[1]));
    // Both original history reads are still cached. Only the shared recipient
    // now reports a lower price on four separate recent slots.
    *calls.history.lock().unwrap() = Some(json!(
        (96..100)
            .map(|slot| json!({"slot":slot,"prioritizationFee":1_000}))
            .collect::<Vec<_>>()
    ));
    for data in [&first, &second] {
        let (_, obs) = landing
            .prepare(&rpc, data, instructions(data), Hash::new_unique())
            .await
            .ok()
            .unwrap();
        assert_eq!(obs.unwrap().price, 1_000);
    }
    let keys = calls.prices.lock().unwrap();
    assert_eq!(keys.len(), 3);
    assert_eq!(keys[2], [recipient.to_string()]);
}

fn peer(calls: &Calls, account: Pubkey, price: u64, memo: &str) -> Value {
    use solana_keypair::Keypair;
    use solana_signer::Signer;
    let payer = Keypair::new();
    let data = job(payer.pubkey(), account, SolanaPriorityFee::Auto);
    let mut tx = super::super::worker::transaction_with_memo(
        instructions(&data),
        memo.into(),
        None,
        Some(100_000),
        Some(price),
    )
    .to_versioned_transaction(payer.pubkey(), Hash::new_unique())
    .unwrap();
    let sig = payer.sign_message(&tx.message.serialize());
    tx.signatures[0] = sig;
    let wire = engine_solana_core::transaction::encode_transaction_wire(&tx).unwrap();
    calls.receipts.lock().unwrap().insert(sig.to_string(), json!({
        "slot":101,"transaction":[STANDARD.encode(wire),"base64"],
        "meta":{"err":null,"status":{"Ok":null},"fee":5_000+price.div_ceil(10),"preBalances":[],"postBalances":[]},
        "blockTime":null,"version":0
    }));
    json!({"signature":sig.to_string(),"slot":101,"confirmationStatus":"confirmed","err":null,"blockTime":null,"memo":null})
}

#[tokio::test]
async fn stalled_zero_bids_share_peer_evidence_but_keep_separate_caps() {
    let calls = Arc::new(Calls::default());
    let rpc = RpcClient::new_sender(Stub(calls.clone(), false), RpcClientConfig::default());
    let landing = Landing::new();
    let recipient = Pubkey::new_unique();
    let chain = SolanaChainId::SolanaLocal;
    *calls.history.lock().unwrap() = Some(json!([{"slot":99,"prioritizationFee":0}]));
    let a = peer(&calls, recipient, 100_000, "a");
    let b = peer(&calls, recipient, 400_000, "b");
    *calls.peers.lock().unwrap() = json!([a, b]);
    let make = |max_lamports| {
        job(
            Pubkey::new_unique(),
            recipient,
            SolanaPriorityFee::Adaptive {
                target_slots: 2,
                max_lamports,
            },
        )
    };
    let jobs = [make(2000), make(1), make(2000), make(1999)];
    for (idx, data) in jobs.iter().enumerate() {
        let (wire, obs) = landing
            .prepare(&rpc, data, instructions(data), Hash::new_unique())
            .await
            .ok()
            .unwrap();
        let obs = obs.unwrap();
        assert_eq!(obs.price, 0);
        let id = Signature::from([idx as u8; 64]);
        landing.track(chain, id, obs).await;
        if idx < 2 {
            landing.missing(chain, id, 102).await;
        }
        assert!(matches_request(data, &wire));
        assert_eq!(wire.message.instructions()[1].data[1..], 0u64.to_le_bytes());
    }
    assert_eq!(calls.lookups.load(Ordering::SeqCst), 0);
    landing.slots.insert(chain, 103).await;
    for (data, price) in jobs.iter().zip([100_000, 75, 100_000, 0]) {
        let (wire, obs) = landing
            .prepare(&rpc, data, instructions(data), Hash::new_unique())
            .await
            .ok()
            .unwrap();
        assert!(matches_request(data, &wire));
        assert_eq!(obs.unwrap().price, price);
    }
    assert_eq!(calls.lookups.load(Ordering::SeqCst), 1);
    assert_eq!(calls.reads.load(Ordering::SeqCst), 2);
    assert_eq!(landing.samples.bid(&rpc, chain, recipient, 105).await, 0);
}

#[tokio::test]
async fn peer_hints_require_distinct_verified_fresh_successes_on_the_account() {
    use super::super::landing_samples::Samples;
    let calls = Arc::new(Calls::default());
    let rpc = RpcClient::new_sender(Stub(calls.clone(), false), RpcClientConfig::default());
    let recipient = Pubkey::new_unique();
    let chain = SolanaChainId::SolanaLocal;
    let a = peer(&calls, recipient, 100_000, "a");
    let b = peer(&calls, recipient, 400_000, "b");
    let mut future = b.clone();
    future["slot"] = json!(104);
    let mut stale = b.clone();
    stale["slot"] = json!(99);
    let mut unconfirmed = b.clone();
    unconfirmed["confirmationStatus"] = json!("processed");
    for bad in [
        a.clone(),
        future,
        stale,
        unconfirmed,
        peer(&calls, recipient, 0, "free"),
        peer(&calls, recipient, 400_000, "ec:our-own"),
        peer(&calls, recipient, 400_000, "thirdweb-engine:old"),
        peer(&calls, Pubkey::new_unique(), 400_000, "other"),
    ] {
        *calls.peers.lock().unwrap() = json!([a, bad]);
        assert_eq!(Samples::new().bid(&rpc, chain, recipient, 103).await, 0);
    }
    *calls.peers.lock().unwrap() = json!([a, b]);
    let sig = b["signature"].as_str().unwrap();
    let valid = calls.receipts.lock().unwrap()[sig].clone();
    let wrong =
        calls.receipts.lock().unwrap()[a["signature"].as_str().unwrap()]["transaction"][0].clone();
    let mut tampered = STANDARD
        .decode(valid["transaction"][0].as_str().unwrap())
        .unwrap();
    *tampered.last_mut().unwrap() ^= 1;
    for (path, value) in [
        ("/slot", json!(102)),
        ("/meta/err", json!("AccountNotFound")),
        ("/meta/fee", json!(1)),
        ("/transaction/0", json!("?")),
        ("/transaction/0", wrong),
        ("/transaction/0", json!(STANDARD.encode(tampered))),
    ] {
        let mut invalid = valid.clone();
        *invalid.pointer_mut(path).unwrap() = value;
        calls.receipts.lock().unwrap().insert(sig.into(), invalid);
        assert_eq!(
            Samples::new().bid(&rpc, chain, recipient, 103).await,
            0,
            "{path}"
        );
    }
}

#[tokio::test]
async fn stalled_peer_rpc_costs_one_bounded_lookup_and_cannot_block_signing() {
    use super::super::landing_samples::Samples;
    let calls = Arc::new(Calls::default());
    let rpc = RpcClient::new_sender(Stub(calls.clone(), true), RpcClientConfig::default());
    let samples = Samples::new();
    let account = Pubkey::new_unique();
    let quote = || samples.bid(&rpc, SolanaChainId::SolanaLocal, account, 103);
    tokio::time::timeout(Duration::from_secs(2), async {
        assert_eq!(tokio::join!(quote(), quote()), (0, 0));
        assert_eq!(quote().await, 0);
    })
    .await
    .unwrap();
    assert_eq!(calls.lookups.load(Ordering::SeqCst), 1);
    assert_eq!(calls.reads.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn opposite_transfers_share_a_writable_set_but_not_a_stalled_payer() {
    let calls = Arc::new(Calls::default());
    let rpc = RpcClient::new_sender(Stub(calls.clone(), false), RpcClientConfig::default());
    let landing = Landing::new();
    let chain = SolanaChainId::SolanaLocal;
    let a = Pubkey::new_unique();
    let b = Pubkey::new_unique();
    let fee = SolanaPriorityFee::Adaptive {
        target_slots: 2,
        max_lamports: 10_000,
    };
    let forward = job(a, b, fee);
    let reverse = job(b, a, fee);
    let first = peer(&calls, b, 350_000, "first");
    let second = peer(&calls, b, 400_000, "second");
    *calls.peers.lock().unwrap() = json!([first, second]);
    let (_, obs) = landing
        .prepare(&rpc, &forward, instructions(&forward), Hash::new_unique())
        .await
        .ok()
        .unwrap();
    let obs = obs.unwrap();
    assert_eq!(obs.price, 100_000);
    let sig = Signature::from([33; 64]);
    landing.track(chain, sig, obs).await;
    landing.missing(chain, sig, 102).await;
    landing.slots.insert(chain, 103).await;
    for (data, expected) in [(&forward, 350_000), (&reverse, 100_000)] {
        let (wire, obs) = landing
            .prepare(&rpc, data, instructions(data), Hash::new_unique())
            .await
            .ok()
            .unwrap();
        assert!(matches_request(data, &wire));
        assert_eq!(obs.unwrap().price, expected);
    }
    assert_eq!(calls.lookups.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_shared_stall_requires_the_same_pool_workload_and_verified_prices() {
    let chain = SolanaChainId::SolanaLocal;
    let fee = SolanaPriorityFee::Adaptive {
        target_slots: 2,
        max_lamports: 10_000,
    };
    let recipient = Pubkey::new_unique();
    let original = job(Pubkey::new_unique(), recipient, fee);
    let sibling = job(Pubkey::new_unique(), recipient, fee);
    let mut other_pool = original.clone();
    let SigningCredential::SolanaPool { pool, .. } = &mut other_pool.signing_credential else {
        panic!()
    };
    *pool = "other".into();
    let mut heavy = sibling.clone();
    heavy.transaction.execution_options.compute_unit_limit = Some(65_536);
    let other_key = job(Pubkey::new_unique(), Pubkey::new_unique(), fee);
    for has_evidence in [false, true] {
        let calls = Arc::new(Calls::default());
        let rpc = RpcClient::new_sender(Stub(calls.clone(), false), RpcClientConfig::default());
        let landing = Landing::new();
        if has_evidence {
            let a = peer(&calls, recipient, 350_000, "one");
            let b = peer(&calls, recipient, 500_000, "two");
            *calls.peers.lock().unwrap() = json!([a, b]);
        }
        let (_, obs) = landing
            .prepare(&rpc, &original, instructions(&original), Hash::new_unique())
            .await
            .ok()
            .unwrap();
        let sig = Signature::from([77; 64]);
        landing.track(chain, sig, obs.unwrap()).await;
        landing.missing(chain, sig, 102).await;
        landing.slots.insert(chain, 103).await;
        for (data, same) in [
            (&other_pool, false),
            (&heavy, false),
            (&other_key, false),
            (&sibling, true),
        ] {
            let (_, obs) = landing
                .prepare(&rpc, data, instructions(data), Hash::new_unique())
                .await
                .ok()
                .unwrap();
            let obs = obs.unwrap();
            assert_eq!(calls.lookups.load(Ordering::SeqCst), usize::from(same));
            assert_eq!(
                obs.price,
                if same && has_evidence {
                    350_000
                } else {
                    100_000
                }
            );
            let local = obs.controller.lock().unwrap();
            assert!(local.stalls.paid.is_none());
            assert_eq!(local.feedback, Feedback::default());
        }
    }
}
