use super::*;
use solana_hash::Hash;
use solana_keypair::Keypair;
use solana_message::Message;
use solana_signer::Signer;

#[test]
fn wire_matches_sdk_bincode_for_legacy_and_v0_and_preserves_signed_messages() {
    let payer = Keypair::new();
    let blockhash = Hash::new_unique();
    let instruction = Instruction {
        program_id: Pubkey::new_unique(),
        accounts: vec![],
        data: vec![0xab; 253],
    };
    for message in [
        VersionedMessage::Legacy(Message::new_with_blockhash(
            std::slice::from_ref(&instruction),
            Some(&payer.pubkey()),
            &blockhash,
        )),
        VersionedMessage::V0(
            v0::Message::try_compile(&payer.pubkey(), &[instruction], &[], blockhash).unwrap(),
        ),
    ] {
        let transaction = VersionedTransaction {
            signatures: vec![payer.sign_message(&message.serialize())],
            message,
        };
        // The pinned Solana RPC SDK serializes transactions with bincode 1.
        let sdk_wire = bincode_legacy::serialize(&transaction).unwrap();
        assert_eq!(encode_transaction_wire(&transaction).unwrap(), sdk_wire);
        let decoded = decode_transaction_wire(&sdk_wire).unwrap();
        assert_eq!(decoded.message.serialize(), transaction.message.serialize());
        assert_eq!(decoded.signatures, transaction.signatures);
        assert!(
            decoded.signatures[0].verify(payer.pubkey().as_ref(), &decoded.message.serialize())
        );
        let preserved = SolanaTransaction {
            input: SolanaTransactionInput::new_with_serialized(Base64Engine.encode(&sdk_wire)),
            compute_unit_limit: None,
            compute_unit_price: None,
        }
        .to_versioned_transaction(payer.pubkey(), Hash::new_unique())
        .unwrap();
        assert_eq!(
            encode_transaction_wire(&preserved).unwrap(),
            sdk_wire,
            "a supplied recent blockhash must not alter serialized signed input"
        );
        let mut trailing = sdk_wire.clone();
        trailing.push(0);
        assert!(decode_transaction_wire(&trailing).is_err());
        assert!(decode_transaction_wire(&sdk_wire[..sdk_wire.len() - 1]).is_err());
    }
}

#[test]
fn malformed_payer_and_signature_counts_are_rejected_without_indexing() {
    let transaction = VersionedTransaction {
        signatures: vec![],
        message: VersionedMessage::Legacy(Message::default()),
    };
    assert!(decode_transaction_wire(&bincode_legacy::serialize(&transaction).unwrap()).is_err());
    let payer = Keypair::new();
    let transaction = VersionedTransaction {
        signatures: vec![],
        message: VersionedMessage::Legacy(Message::new_with_blockhash(
            &[],
            Some(&payer.pubkey()),
            &Hash::new_unique(),
        )),
    };
    assert!(decode_transaction_wire(&bincode_legacy::serialize(&transaction).unwrap()).is_err());
}

#[test]
fn oversized_base64_is_rejected_before_decoding() {
    let payer = Keypair::new();
    let oversized = "!".repeat(MAX_TRANSACTION_BASE64_BYTES + 1);
    let err = SolanaTransaction {
        input: SolanaTransactionInput::new_with_serialized(oversized),
        compute_unit_limit: None,
        compute_unit_price: None,
    }
    .to_versioned_transaction(payer.pubkey(), Hash::new_unique())
    .unwrap_err();
    assert!(matches!(
        err,
        SolanaTransactionError::DeserializationFailed { ref error }
            if error == "Invalid Solana transaction wire bytes"
    ));
}

/// Captured with solana-keypair 3.0.1 and VersionedTransaction::try_new.
/// Keep the digest independent of the signing and encoding implementations
/// under test. Each record starts with its little-endian u32 byte length.
#[test]
fn signed_wire_fingerprint_is_stable_across_signer_upgrades() {
    use sha2::{Digest, Sha256};
    use solana_message::AddressLookupTableAccount;

    let mut digest = Sha256::new();
    let mut cases = 0;
    for seed in 0..12_u8 {
        let payer = Keypair::new_from_array([seed; 32]);
        let cosigner = Keypair::new_from_array([seed + 20; 32]);
        let blockhash = Hash::new_from_array([seed + 40; 32]);
        let payer_address = payer.pubkey();
        for len in [0_usize, 1, 127, 128, 255, 511, 777, 953] {
            for second in [false, true] {
                let mut signers = vec![&payer];
                if second {
                    signers.push(&cosigner);
                }
                let dest = Pubkey::new_from_array([90; 32]);
                let readonly = Pubkey::new_from_array([150; 32]);
                let lookup = AddressLookupTableAccount {
                    key: Pubkey::new_from_array([151; 32]),
                    addresses: vec![dest, readonly],
                };
                let mut accounts = vec![
                    AccountMeta::new(dest, false),
                    AccountMeta::new_readonly(readonly, false),
                    AccountMeta::new(payer_address, true),
                ];
                if second {
                    accounts.push(AccountMeta::new_readonly(cosigner.pubkey(), true));
                }
                let ix = [Instruction {
                    program_id: Pubkey::new_from_array([100; 32]),
                    accounts,
                    data: (0..len).map(|i| (i % 256) as u8).collect(),
                }];
                let messages = [
                    VersionedMessage::Legacy(Message::new_with_blockhash(
                        &ix,
                        Some(&payer_address),
                        &blockhash,
                    )),
                    VersionedMessage::V0(
                        v0::Message::try_compile(&payer_address, &ix, &[], blockhash).unwrap(),
                    ),
                    VersionedMessage::V0(
                        v0::Message::try_compile(&payer_address, &ix, &[lookup], blockhash)
                            .unwrap(),
                    ),
                ];
                for msg in messages {
                    let bytes = msg.serialize();
                    let tx = VersionedTransaction {
                        signatures: signers.iter().map(|s| s.sign_message(&bytes)).collect(),
                        message: msg,
                    };
                    let wire = encode_transaction_wire(&tx).unwrap();
                    let decoded = decode_transaction_wire(&wire).unwrap();
                    assert_eq!(decoded, tx);
                    decoded.verify_and_hash_message().unwrap();
                    assert!(decode_transaction_wire(&wire[..wire.len() - 1]).is_err());
                    let mut trailing = wire.clone();
                    trailing.push(0);
                    assert!(decode_transaction_wire(&trailing).is_err());
                    digest.update((wire.len() as u32).to_le_bytes());
                    digest.update(&wire);
                    cases += 1;
                }
            }
        }
    }
    assert_eq!(cases, 576);
    assert_eq!(
        hex::encode(digest.finalize()),
        "b165dc8892c52e8909b1d3eb15228447791d702936b2d51bef3b5dc640c95e3b"
    );
}

#[test]
fn fresh_packets_include_signatures_and_retained_encoding_obeys_its_own_bound() {
    let payer = Keypair::new();
    let input = |size| SolanaTransaction {
        input: SolanaTransactionInput::new_with_instructions(vec![SolanaInstructionData {
            program_id: Pubkey::new_unique(),
            accounts: vec![],
            data: Base64Engine.encode(vec![5u8; size]),
            encoding: InstructionDataEncoding::Base64,
        }]),
        compute_unit_limit: None,
        compute_unit_price: None,
    };
    let compile = |size| input(size).to_versioned_transaction(payer.pubkey(), Hash::new_unique());
    let overhead = encode_transaction_wire(&compile(256).unwrap())
        .unwrap()
        .len()
        - 256;
    let payload = MAX_PACKET_BYTES - overhead;
    assert_eq!(
        encode_transaction_wire(&compile(payload).unwrap())
            .unwrap()
            .len(),
        MAX_PACKET_BYTES
    );
    assert!(compile(payload + 1).is_err());
    let large = input(MAX_TRANSACTION_WIRE_BYTES);
    let SolanaTransactionInput::Instructions(instructions) = &large.input else {
        unreachable!()
    };
    let raw = large
        .build_from_instructions(
            &instructions.instructions,
            payer.pubkey(),
            Hash::new_unique(),
        )
        .unwrap();
    assert!(encode_transaction_wire(&raw).is_err());
    assert!(decode_transaction_wire(&bincode_legacy::serialize(&raw).unwrap()).is_err());
}

#[test]
fn nonce_advance_is_refused_for_both_fresh_input_forms() {
    let payer = Keypair::new();
    let ix = SolanaInstructionData {
        program_id: Pubkey::default(),
        accounts: vec![],
        data: Base64Engine.encode(4u32.to_le_bytes()),
        encoding: InstructionDataEncoding::Base64,
    };
    let mut tx = SolanaTransaction {
        input: SolanaTransactionInput::new_with_instructions(vec![ix.clone()]),
        compute_unit_limit: None,
        compute_unit_price: None,
    };
    let raw = tx
        .build_from_instructions(&[ix], payer.pubkey(), Hash::new_unique())
        .unwrap();
    assert!(raw.uses_durable_nonce());
    let wire = encode_transaction_wire(&raw).unwrap();
    assert!(decode_transaction_wire(&wire).unwrap().uses_durable_nonce());
    for _ in 0..2 {
        let error = tx
            .to_versioned_transaction(payer.pubkey(), Hash::new_unique())
            .unwrap_err();
        assert!(error.to_string().contains("Durable nonce"));
        tx.input = SolanaTransactionInput::new_with_serialized(Base64Engine.encode(&wire));
    }
}
