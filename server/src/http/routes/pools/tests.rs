use super::*;
use alloy::primitives::Address;
use engine_core::transaction::TransactionTypeData;
use engine_solana_core::transaction::SolanaTransactionInput;
use serde_json::{Value, json};
use solana_pubkey::Pubkey;

#[test]
fn external_ids_are_bounded_unambiguous_and_safe_in_status_paths() {
    for id in ["a", "0", "invoice_1:evm-3.0", &"x".repeat(128)] {
        validate_id(id).unwrap();
    }
    for id in [
        "",
        "noop",
        "__engine_noop:1",
        "..",
        "a/b",
        "a%2Fb",
        "x?z",
        "a b",
        "a\n",
        "emoji🦄",
        &"x".repeat(129),
    ] {
        assert!(validate_id(id).is_err());
    }
}

#[test]
fn evm_transaction_fields_preserve_creation_full_fees_and_explicit_caps() {
    let request = |tx| json!({"chainId":1, "idempotencyKey":"a", "transaction":tx});
    let parse = |value| serde_json::from_value::<EvmPoolRequest>(value);
    let to = Address::repeat_byte(1);
    for tx in [
        json!({}),
        json!({"to":to,"gasLimit":0}),
        json!({"to":to,"gasPrice":4,"maxFeePerGas":5}),
        json!({"to":to,"maxFeePerGas":4,"maxPriorityFeePerGas":5}),
    ] {
        assert!(parse(request(tx)).unwrap().transaction.resolve().is_err());
    }
    for tx in [
        json!({"from":to,"to":to}),
        json!({"to":to,"nonce":1}),
        json!({"to":to,"authorizationList":[]}),
        json!({"to":to,"gasPrice":-1}),
        json!({"to":to,"maxFeePerGas":1.2}),
        json!({"to":to,"data":"not-hex"}),
    ] {
        assert!(parse(request(tx)).is_err());
    }
    let mut body = request(json!({"to":to}));
    body["rpcUrl"] = json!("http://invalid.example");
    assert!(parse(body).is_err());
    let tx = parse(request(
        json!({"data":"0x6000","value":"0x11","maxFeePerGas":9}),
    ))
    .unwrap()
    .transaction
    .resolve()
    .unwrap();
    assert!(tx.to.is_none());
    assert_eq!(tx.data.as_ref(), &[0x60, 0]);
    assert_eq!(tx.value, alloy::primitives::U256::from(17));
    let Some(TransactionTypeData::Eip1559(fees)) = tx.transaction_type_data else {
        panic!()
    };
    assert_eq!(fees.max_fee_per_gas, Some(9));
    assert_eq!(fees.max_priority_fee_per_gas, None);
    let encoded = request(json!({"to":to,"gasPrice":u128::MAX})).to_string();
    let tx = serde_json::from_str::<EvmPoolRequest>(&encoded)
        .unwrap()
        .transaction
        .resolve()
        .unwrap();
    let Some(TransactionTypeData::Legacy(fees)) = tx.transaction_type_data else {
        panic!()
    };
    assert_eq!(fees.gas_price, Some(u128::MAX));
}

fn solana(body: Value) -> Result<SolanaPoolRequest, serde_json::Error> {
    let mut value = body;
    value["idempotencyKey"] = json!("receipt-1");
    value["chainId"] = json!("solana:devnet");
    serde_json::from_value(value)
}

#[test]
fn arbitrary_program_bytes_and_non_signer_metas_survive_payer_resolution() {
    let payer = Pubkey::new_unique();
    let recipient = Pubkey::new_unique();
    let program = Pubkey::new_unique();
    let ix = json!({"programId":program.to_string(),"accounts":[
        {"pubkey":"$payer","isSigner":true,"isWritable":true},
        {"pubkey":recipient.to_string(),"isSigner":false,"isWritable":false}
    ],"encoding":"base64","data":"AAH/"});
    let result = solana(json!({"instructions":[ix],"computeUnitLimit":12345,
         "microLamportsPerUnit":100}))
    .unwrap()
    .resolve(payer)
    .unwrap();
    let SolanaTransactionInput::Instructions(input) = result.input else {
        panic!()
    };
    assert_eq!(input.instructions.len(), 1);
    let resolved = &input.instructions[0];
    assert_eq!(resolved.program_id, program);
    assert_eq!(resolved.accounts[0].pubkey, payer);
    assert!(resolved.accounts[0].is_signer && resolved.accounts[0].is_writable);
    assert_eq!(resolved.accounts[1].pubkey, recipient);
    assert!(!resolved.accounts[1].is_signer && !resolved.accounts[1].is_writable);
    assert_eq!(resolved.data, "AAH/");
    assert_eq!(result.execution_options.signer_address, payer);
    assert_eq!(result.execution_options.compute_unit_limit, Some(12345));
    assert_eq!(result.execution_options.max_blockhash_retries, 0);
    assert!(result.webhook_options.is_empty());
}

#[test]
fn solana_rejects_extra_signers_ambiguous_inputs_and_oversized_compiled_messages() {
    let payer = Pubkey::new_unique();
    let recipient = Pubkey::new_unique().to_string();
    let ix = json!({"programId":Pubkey::new_unique().to_string(),"accounts":[
        {"pubkey":"$payer","isSigner":true,"isWritable":true}
    ],"encoding":"base64","data":"AA=="});
    for plain in [
        json!({"transaction":"AQ=="}),
        json!({"blockhash":"..."}),
        json!({"signerAddress":recipient}),
    ] {
        assert!(solana(plain).is_err());
    }
    for bad in [
        json!({}),
        json!({"instructions":[]}),
        json!({"instructions":[ix],"transfer":{"to":recipient,"lamports":5}}),
        json!({"transfer":{"to":payer.to_string(),"lamports":5}}),
        json!({"transfer":{"to":recipient,"lamports":0}}),
        json!({"instructions":[ix],"computeUnitLimit":0}),
    ] {
        assert!(solana(bad).unwrap().resolve(payer).is_err());
    }
    for (key, signer) in [
        ("$payer".to_owned(), false),
        (recipient, true),
        (payer.to_string(), false),
    ] {
        let mut changed = ix.clone();
        changed["accounts"][0]["pubkey"] = json!(key);
        changed["accounts"][0]["isSigner"] = json!(signer);
        assert!(
            solana(json!({"instructions":[changed]}))
                .unwrap()
                .resolve(payer)
                .is_err()
        );
    }
    for data in ["!".to_string(), "AAAA".repeat(400)] {
        let mut changed = ix.clone();
        changed["data"] = json!(data);
        assert!(
            solana(json!({"instructions":[changed]}))
                .unwrap()
                .resolve(payer)
                .is_err()
        );
    }
}

#[tokio::test]
async fn disconnected_status_reads_hold_the_shared_get_and_page_budget() {
    let held = STATUS_READERS.try_acquire_many(7).unwrap();
    let (entered, started) = tokio::sync::oneshot::channel();
    let (release, finish) = tokio::sync::oneshot::channel();
    let request = tokio::spawn(status_read(async move {
        entered.send(()).unwrap();
        finish.await.unwrap();
        Ok(unknown_transaction())
    }));
    started.await.unwrap();
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    let id = "intent".to_owned();
    let single = pool_status(PoolAuth, Path(("pay".into(), id.clone()))).await;
    let page = pool_statuses(
        PoolAuth,
        Path("pay".into()),
        EngineJson(StatusRequest {
            transaction_ids: vec![id],
        }),
    )
    .await;
    for response in [single, page] {
        let response = response.unwrap_err().into_response();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(response.headers()["retry-after"], "1");
    }
    release.send(()).unwrap();
    let released =
        tokio::time::timeout(std::time::Duration::from_secs(2), STATUS_READERS.acquire())
            .await
            .unwrap()
            .unwrap();
    drop((held, released));
    assert_eq!(STATUS_READERS.available_permits(), 8);
}

#[test]
fn adaptive_fee_is_pinned_to_resolved_payer_and_strictly_validated() {
    use engine_core::execution_options::solana::SolanaPriorityFee;
    let payer = Pubkey::new_unique();
    let receiver = Pubkey::new_unique().to_string();
    let transfer = json!({"to":receiver,"lamports":10});
    let fee = json!({"type":"adaptive","targetSlots":2,"maxLamports":750});
    let base = json!({"transfer":transfer,"priorityFee":fee});
    let resolved = solana(base.clone()).unwrap().resolve(payer).unwrap();
    assert_eq!(resolved.execution_options.signer_address, payer);
    assert!(resolved.execution_options.compute_unit_limit.is_none());
    assert!(matches!(
        resolved.execution_options.priority_fee,
        Some(SolanaPriorityFee::Adaptive {
            target_slots: 2,
            max_lamports: 750
        })
    ));
    assert_eq!(
        serde_json::to_value(&resolved).unwrap()["executionOptions"]["priorityFee"],
        fee
    );
    for bad in [
        json!({"type":"adaptive","maxLamports":750}),
        json!({"type":"adaptive","targetSlots":2}),
        json!({"type":"adaptive","targetSlots":2,"maxLamports":-1}),
        json!({"type":"adaptive","targetSlots":2,"maxLamports":750,"price":1}),
        json!({"type":"auto","maxLamports":750}),
        json!({"type":"percentile","percentile":50,"maxLamports":750}),
    ] {
        assert!(
            solana(json!({"transfer":transfer,"priorityFee":bad})).is_err(),
            "{bad}"
        );
    }
    for patch in [
        json!({"priorityFee":{"type":"adaptive","targetSlots":0,"maxLamports":1}}),
        json!({"priorityFee":{"type":"adaptive","targetSlots":33,"maxLamports":1}}),
        json!({"priorityFee":{"type":"percentile","percentile":101}}),
        json!({"microLamportsPerUnit":1}),
        json!({"computeUnitLimit":1_400_001}),
        json!({"transfer":null,"instructions":[{
            "programId":"ComputeBudget111111111111111111111111111111",
            "accounts":[],"data":"03ffffffffffffffff","encoding":"hex"
        }]}),
    ] {
        let mut body = base.clone();
        body.as_object_mut()
            .unwrap()
            .extend(patch.as_object().unwrap().clone());
        assert!(solana(body).unwrap().resolve(payer).is_err(), "{patch}");
    }
}

#[test]
fn preflight_accounts_for_auto_limit_and_price_before_admission() {
    let payer = Pubkey::new_unique();
    let program = Pubkey::new_unique();
    let mut found_boundary = false;
    for bytes in 880..1100 {
        let mut body = json!({"instructions":[{
            "programId":program.to_string(),"accounts":[],"encoding":"hex","data":"00".repeat(bytes)
        }]});
        if solana(body.clone()).unwrap().resolve(payer).is_ok() {
            body["priorityFee"] = json!({"type":"adaptive","targetSlots":2,"maxLamports":1});
            if solana(body).unwrap().resolve(payer).is_err() {
                found_boundary = true;
                break;
            }
        }
    }
    assert!(found_boundary);
}

#[test]
fn solana_pool_fee_modes_round_trip_without_changing_legacy_prices() {
    use engine_core::execution_options::solana::SolanaPriorityFee;
    let payer = Pubkey::new_unique();
    let to = Pubkey::new_unique().to_string();
    let transfer = json!({"to":to,"lamports":10});
    for fee in [
        json!({"type":"auto"}),
        json!({"type":"percentile","percentile":0}),
        json!({"type":"percentile","percentile":100}),
        json!({"type":"manual","microLamportsPerUnit":u64::MAX}),
        json!({"type":"adaptive","targetSlots":1,"maxLamports":0}),
        json!({"type":"adaptive","targetSlots":32,"maxLamports":u64::MAX}),
    ] {
        let req = solana(json!({"transfer":transfer,"priorityFee":fee,"computeUnitLimit":42_000}))
            .unwrap()
            .resolve(payer)
            .unwrap();
        assert_eq!(req.execution_options.compute_unit_limit, Some(42_000));
        assert_eq!(
            serde_json::to_value(req.execution_options.priority_fee).unwrap(),
            fee
        );
    }
    let request = solana(json!({"transfer":transfer,"microLamportsPerUnit":4000}))
        .unwrap()
        .resolve(payer)
        .unwrap();
    assert_eq!(
        request.execution_options.priority_fee,
        Some(SolanaPriorityFee::Manual {
            micro_lamports_per_unit: 4000
        })
    );
}
