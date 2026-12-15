//! A send response can be lost after the bundler accepts the operation. The
//! receipt may then belong to an earlier hash at this same sender and nonce.
use super::*;
use alloy::primitives::{Address, B256, U256};
use engine_aa_types::VersionedUserOp;

/// Exact durable wire format. Do not expose signed contents in diagnostics.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecordedUserOp {
    pub chain_id: u64,
    pub sender: Address,
    pub entrypoint: Address,
    pub nonce: U256,
    pub user_operation: VersionedUserOp,
}

impl RecordedUserOp {
    pub(super) fn decode(payload: &str, key: &str) -> Result<Self> {
        let op: Self = serde_json::from_str(payload).map_err(|error| {
            // Unsupported legacy wire shapes fail identity validation and
            // cannot settle. Invalid SQLite JSON is a separate storage fault.
            if error.is_data() {
                RecoveryError::Conflict
            } else {
                RecoveryError::Storage
            }
        })?;
        if op.user_operation.sender_and_nonce() != (op.sender, op.nonce)
            || key
                != format!(
                    "erc4337:{}:{:#x}:{:#x}:{}",
                    op.chain_id, op.entrypoint, op.sender, op.nonce
                )
        {
            return Err(RecoveryError::Conflict);
        }
        Ok(op)
    }

    pub fn hash(&self) -> Result<B256> {
        self.user_operation
            .hash_with_custom_entrypoint(self.chain_id, self.entrypoint)
            // A decoded v0.7 operation with a gas component wider than
            // 128 bits has no valid packed identity. Refuse that operation
            // without classifying a field range error as a database failure.
            .map_err(|_| RecoveryError::Conflict)
    }
}

impl RecoveryJournal {
    /// Inspect the newest attempt plus one rotating older candidate per poll.
    /// The offset is a scheduling hint only. Neither it nor a receipt grants
    /// permission to broadcast or settle. The terminal write rechecks identity.
    pub async fn userop_poll_window(
        self: &Arc<Self>,
        id: &str,
        turn: u32,
    ) -> Result<Vec<RecordedUserOp>> {
        identity("erc4337", id)?;
        self.ensure_healthy().await?;
        let id = id.to_owned();
        self.db(move |conn| {
            let record = lookup_meta(conn, &id)?
                .ok_or(RecoveryError::RecoveryRequired("untracked user operation"))?;
            if record.kind != "erc4337" || record.state == AdmissionState::Quarantined {
                return Err(RecoveryError::Conflict);
            }
            let key = record.replay_key.as_deref().ok_or(RecoveryError::Conflict)?;
            let chain = key.split(':').nth(1).ok_or(RecoveryError::Storage)?;
            ensure_chain_not_halted(conn, chain)?;
            let count: i64 = conn
                .prepare_cached("SELECT COUNT(*) FROM attempts WHERE id=?")?
                .query_row([&id], |row| row.get(0))?;
            if count < 1 {
                return Err(RecoveryError::Storage);
            }
            let last = count - 1;
            let earlier = (last != 0).then(|| i64::from(turn) % last);
            let mut stmt = conn.prepare_cached(
                "SELECT replay_key,payload FROM attempts WHERE id=? ORDER BY sequence LIMIT 1 OFFSET ?",
            )?;
            std::iter::once(last).chain(earlier).map(|offset| {
                let (stored_key, payload): (String, String) = stmt.query_row(
                    params![&id, offset],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )?;
                if stored_key != key {
                    return Err(RecoveryError::Storage);
                }
                RecordedUserOp::decode(&payload, key)
            }).collect()
        })
        .await
    }
}

#[test]
fn recorded_operation_binds_both_versions_to_the_nested_sender_and_nonce() {
    let (_, key, mut example, proof) = super::tests::userop_fixture("op");
    for v07 in [false, true] {
        if v07 {
            let wire = example["userOperation"].as_object_mut().unwrap();
            wire.remove("initCode").unwrap();
            wire.remove("paymasterAndData").unwrap();
        }
        let op = RecordedUserOp::decode(&example.to_string(), &key).unwrap();
        assert_eq!(matches!(op.user_operation, VersionedUserOp::V0_7(_)), v07);
        let hash = op.hash().unwrap();
        if !v07 {
            assert_eq!(serde_json::json!(hash), proof["userOperationHash"]);
        }
        for (pointer, value) in [
            ("/userOperation/nonce", serde_json::json!("0x8")),
            ("/userOperation/sender", serde_json::json!(Address::ZERO)),
            ("/sender", serde_json::json!(Address::ZERO)),
            ("/nonce", serde_json::json!("0x8")),
            ("/entrypoint", serde_json::json!(Address::ZERO)),
            ("/chainId", serde_json::json!(1)),
        ] {
            let mut changed = example.clone();
            *changed.pointer_mut(pointer).unwrap() = value;
            assert!(
                matches!(
                    RecordedUserOp::decode(&changed.to_string(), &key),
                    Err(RecoveryError::Conflict)
                ),
                "changed {pointer}"
            );
        }
    }
    assert!(matches!(
        RecordedUserOp::decode("{}", &key),
        Err(RecoveryError::Conflict)
    ));
    assert!(matches!(
        RecordedUserOp::decode("{", &key),
        Err(RecoveryError::Storage)
    ));
}

#[test]
fn unrepresentable_v07_packed_gas_is_an_identity_conflict() {
    let (_, key, mut example, _) = super::tests::userop_fixture("op");
    let wire = example["userOperation"].as_object_mut().unwrap();
    wire.remove("initCode").unwrap();
    wire.remove("paymasterAndData").unwrap();
    wire.insert("callGasLimit".into(), serde_json::json!(U256::MAX));
    let op = RecordedUserOp::decode(&example.to_string(), &key).unwrap();
    assert!(matches!(op.hash(), Err(RecoveryError::Conflict)));
}
