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
