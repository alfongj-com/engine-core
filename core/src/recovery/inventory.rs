//! Bounded, consistent inventory for offline projection repair. No send permission.
use super::*;

/// Full payloads may contain credentials. Never log or derive Debug for this type.
pub struct RebuildRecord {
    pub admission: AdmissionRecord,
    pub attempts: Vec<Value>,
}

/// Consistent local snapshot for the authenticated status endpoint. Contains
/// private data and deliberately has no Debug or Serialize implementation.
pub struct ExecutionSnapshot {
    pub admission: AdmissionRecord,
    pub latest_evm_hash: Option<alloy::primitives::B256>,
    pub terminal: Option<Value>,
}

impl RecoveryJournal {
    /// Snapshot the record, latest authorized EVM hash and original terminal
    /// witness under one DB lock. Check continuity afterwards so an in-progress
    /// authority write cannot be reported as acknowledged prematurely.
    pub async fn execution_snapshot(
        self: &Arc<Self>,
        id: &str,
    ) -> Result<Option<ExecutionSnapshot>> {
        let id = id.to_owned();
        let snapshot = self.db(move |conn| {
            let Some(admission) = lookup(conn, &id)? else { return Ok(None); };
            if !matches!(admission.kind.as_str(), "eoa" | "solana") {
                return Ok(None);
            }
            let latest_evm_hash = if admission.kind == "eoa" && admission.replay_key.is_some() {
                let hash: String = conn.prepare_cached(
                    "SELECT json_extract(payload,'$.transactionHash') FROM attempts WHERE id=? ORDER BY sequence DESC LIMIT 1",
                )?.query_row([&id], |r| r.get(0))?;
                Some(hash.parse().map_err(|_| RecoveryError::Storage)?)
            } else { None };
            let terminal = if admission.state == AdmissionState::Terminal {
                let body: String = conn.prepare_cached(
                    "SELECT evidence FROM terminal_evidence WHERE id=? ORDER BY sequence LIMIT 1",
                )?.query_row([&id], |r| r.get(0))?;
                Some(serde_json::from_str(&body).map_err(|_| RecoveryError::Storage)?)
            } else { None };
            Ok(Some(ExecutionSnapshot { admission, latest_evm_hash, terminal }))
        }).await?;
        self.ensure_healthy().await?;
        Ok(snapshot)
    }

    /// Startup check under the exclusive journal owner, before workers start.
    /// The partial index excludes terminal history. Stream one public
    /// credential at a time and never return the rest of the payload.
    pub async fn check_pool_assignments(&self, pools: &crate::pools::SignerPools) -> Result<()> {
        let available = pools.addresses();
        self.db(move |conn| {
            let mut statement = conn.prepare(
                "SELECT kind, json_extract(payload,'$.signingCredential') FROM admissions
                 WHERE state='admitted' AND kind IN ('eoa','solana') AND (
                    json_type(payload,'$.signingCredential.EvmPool') IS NOT NULL OR
                    json_type(payload,'$.signingCredential.SolanaPool') IS NOT NULL)",
            )?;
            let mut rows = statement.query([])?;
            while let Some(row) = rows.next()? {
                let kind: String = row.get(0)?;
                let credential: crate::credentials::SigningCredential = serde_json::from_str(
                    &row.get::<_, String>(1)?,
                ).map_err(|_| RecoveryError::Storage)?;
                let found = match credential {
                    crate::credentials::SigningCredential::EvmPool { pool, address } if kind == "eoa" =>
                        available.iter().any(|p| p.name == pool && p.evm.contains(&address.to_string())),
                    crate::credentials::SigningCredential::SolanaPool { pool, public_key } if kind == "solana" =>
                        available.iter().any(|p| p.name == pool && p.solana.contains(&public_key.to_string())),
                    _ => false,
                };
                if !found {
                    return Err(RecoveryError::RecoveryRequired(
                        "an active transaction requires a missing pool signer. Restore its original key and pool name",
                    ));
                }
            }
            Ok(())
        }).await
    }

    /// Enumerate only admitted work. The offline caller holds this journal's
    /// exclusive owner lock and must not start workers/HTTP while repairing.
    /// A page is bounded by 16 intents, 64 attempts per intent and 32 MiB total.
    pub async fn rebuild_page(
        self: &Arc<Self>,
        after: Option<String>,
    ) -> Result<Vec<RebuildRecord>> {
        self.ensure_healthy().await?;
        let page = self.db(move |conn| {
            let tx = conn.transaction()?;
            let ids = {
                let mut statement = tx.prepare(
                    "SELECT id FROM admissions WHERE state='admitted' AND (?1 IS NULL OR id>?1) ORDER BY id LIMIT 16",
                )?;
                statement.query_map([after], |row| row.get::<_, String>(0))?
                    .collect::<std::result::Result<Vec<_>, _>>()?
            };
            let mut page = Vec::new();
            let mut bytes = 0usize;
            for id in ids {
                let admission = lookup(&tx, &id)?.ok_or(RecoveryError::Storage)?;
                if admission.fingerprint != admission_fingerprint(&admission.kind, &admission.payload)? {
                    return Err(RecoveryError::Storage);
                }
                let mut size = canonical(&admission.payload)?.len();
                let mut statement = tx.prepare(
                    "SELECT replay_key,digest,payload FROM attempts WHERE id=? ORDER BY sequence LIMIT 65",
                )?;
                let rows = statement.query_map([&id], |row| Ok((
                    row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?,
                )))?;
                let mut attempts = Vec::new();
                for row in rows {
                    let (key, digest, encoded) = row?;
                    if attempts.len() == 64 {
                        return Err(RecoveryError::RecoveryRequired("intent exceeds offline repair history bound; export for reconciliation"));
                    }
                    if admission.replay_key.as_deref() != Some(key.as_str())
                        || format!("{:x}", Sha256::digest(encoded.as_bytes())) != digest {
                        return Err(RecoveryError::Storage);
                    }
                    let attempt: Value = serde_json::from_str(&encoded).map_err(|_| RecoveryError::Storage)?;
                    if canonical(&attempt)? != encoded { return Err(RecoveryError::Storage); }
                    size = size.checked_add(encoded.len()).ok_or(RecoveryError::Storage)?;
                    if size > 32 * 1024 * 1024 {
                        return Err(RecoveryError::RecoveryRequired("intent exceeds offline repair byte bound; export for reconciliation"));
                    }
                    attempts.push(attempt);
                }
                if admission.replay_key.is_some() != !attempts.is_empty() {
                    return Err(RecoveryError::Storage);
                }
                if !page.is_empty() && bytes + size > 32 * 1024 * 1024 { break; }
                bytes += size;
                page.push(RebuildRecord { admission, attempts });
            }
            Ok(page)
        }).await?;
        self.ensure_healthy().await?;
        Ok(page)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::recovery::tests::{Fixture, admit, request};
    use serde_json::json;

    #[tokio::test]
    #[ignore = "requires disposable Redis in TEST_REDIS_URL"]
    async fn rebuild_inventory_pages_only_live_intents_without_changing_authority() {
        let fixture = Fixture::fresh();
        fixture.initialize().await;
        let journal = fixture.open().await;
        for n in 0..20 {
            let id = format!("item-{n:02}");
            admit(&journal, "eoa", &id, request(&id)).await;
        }
        let key = "evm:31337:0x1111111111111111111111111111111111111111:0";
        let hash = alloy::primitives::B256::repeat_byte(3);
        journal
            .before_broadcast("eoa", "item-00", key, json!({"transactionHash":hash}))
            .await
            .unwrap();
        journal
            .record_terminal(
                "eoa",
                "item-00",
                json!({"chainId":31337,"transactionHash":hash,"outcome":"success"}),
            )
            .await
            .unwrap();
        admit(
            &journal,
            "erc4337",
            "cancelled",
            json!({"credential":"private"}),
        )
        .await;
        journal.cancel_unbroadcast("cancelled").await.unwrap();
        let before = RecoveryJournal::status(&fixture.path).unwrap().checkpoint;
        let first = journal.rebuild_page(None).await.unwrap();
        assert_eq!(first.len(), 16);
        assert_eq!(first[0].admission.id, "item-01");
        let second = journal
            .rebuild_page(Some(first.last().unwrap().admission.id.clone()))
            .await
            .unwrap();
        assert_eq!(second.len(), 3);
        assert_eq!(second.last().unwrap().admission.id, "item-19");
        assert!(
            journal
                .rebuild_page(Some("item-19".into()))
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            RecoveryJournal::status(&fixture.path).unwrap().checkpoint,
            before
        );
        drop(journal);
        fixture.cleanup(&[]).await;
    }

    #[tokio::test]
    #[ignore = "requires disposable Redis in TEST_REDIS_URL"]
    async fn rebuild_inventory_refuses_corrupt_or_oversized_attempt_history() {
        let fixture = Fixture::fresh();
        fixture.initialize().await;
        let journal = fixture.open().await;
        admit(&journal, "eoa", "intent", request("intent")).await;
        let key = "evm:31337:0x1111111111111111111111111111111111111111:0";
        for n in 0..65 {
            journal
                .before_broadcast(
                    "eoa",
                    "intent",
                    key,
                    json!({"transactionHash":alloy::primitives::B256::repeat_byte(n)}),
                )
                .await
                .unwrap();
        }
        assert!(matches!(
            journal.rebuild_page(None).await,
            Err(RecoveryError::RecoveryRequired(_))
        ));
        journal
            .db(|db| {
                db.execute("DELETE FROM attempts WHERE sequence>1", [])?;
                Ok(())
            })
            .await
            .unwrap();
        let page = journal.rebuild_page(None).await.unwrap();
        assert_eq!(page[0].attempts.len(), 1);
        journal
            .db(|db| {
                db.execute("UPDATE attempts SET digest='corrupt'", [])?;
                Ok(())
            })
            .await
            .unwrap();
        assert!(matches!(
            journal.rebuild_page(None).await,
            Err(RecoveryError::Storage)
        ));
        drop(journal);
        fixture.cleanup(&[]).await;
    }
    #[tokio::test]
    #[ignore = "requires disposable Redis in TEST_REDIS_URL"]
    async fn active_assignments_block_key_removal_while_growth_and_terminal_retirement_are_safe() {
        use crate::{credentials::SigningCredential, pools::SignerPools};
        let f = Fixture::fresh();
        f.initialize().await;
        let journal = f.open().await;
        let path = f.path.with_file_name("members.pool.json");
        let next = f.path.with_file_name("next.pool.json");
        let members = SignerPools::generate(&path, "pay", 1, 1, None).unwrap();
        let evm = SigningCredential::EvmPool {
            pool: "pay".into(),
            address: members[0].evm[0].parse().unwrap(),
        };
        let payer = SigningCredential::SolanaPool {
            pool: "pay".into(),
            public_key: members[0].solana[0].parse().unwrap(),
        };
        let a = json!({"signingCredential":evm});
        admit(&journal, "eoa", "a", a.clone()).await;
        assert!(
            journal
                .check_pool_assignments(&SignerPools::default())
                .await
                .is_err()
        );
        journal
            .check_pool_assignments(&SignerPools::read(&path).unwrap())
            .await
            .unwrap();
        journal
            .record_eoa_preparation_failure("a", &a, json!({"message":"permanent"}))
            .await
            .unwrap()
            .unwrap();
        journal
            .check_pool_assignments(&SignerPools::default())
            .await
            .unwrap();
        admit(&journal, "solana", "b", json!({"signingCredential":payer})).await;
        assert!(
            journal
                .check_pool_assignments(&SignerPools::default())
                .await
                .is_err()
        );
        SignerPools::generate(&next, "pay", 1, 1, Some(&path)).unwrap();
        journal
            .check_pool_assignments(&SignerPools::read(&next).unwrap())
            .await
            .unwrap();
        drop(journal);
        std::fs::remove_file(path).unwrap();
        std::fs::remove_file(next).unwrap();
        f.cleanup(&[]).await;
    }
}
