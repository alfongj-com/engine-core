//! Bounded, consistent inventory for offline projection repair. No send permission.
use super::*;
use crate::{credentials::SigningCredential, finality::FinalityPolicy};
use std::collections::HashMap;

/// SQLite quick_check does not verify cross-table execution authority.
/// Check under the exclusive owner before workers, offline recovery or
/// reattachment. Never infer a fresh intent from a dangling attempt.
/// IN can use the terminal index or materialize it once on a legacy ledger.
pub(super) fn validate_active_history(conn: &Connection) -> Result<()> {
    let inconsistent = || {
        RecoveryError::RecoveryRequired(
            "inconsistent recovery history. Preserve both stores for offline inspection",
        )
    };
    if conn.prepare("PRAGMA foreign_key_check")?.exists([])? {
        return Err(inconsistent());
    }
    let mut statement = conn.prepare(
        "SELECT a.kind='solana', a.replay_key IS NOT NULL,
                (SELECT COUNT(*) FROM attempts t WHERE t.id=a.id),
                EXISTS(SELECT 1 FROM attempts t WHERE t.id=a.id
                       AND t.replay_key IS NOT a.replay_key),
                a.id IN (SELECT id FROM terminal_evidence)
         FROM admissions a WHERE a.state='admitted'",
    )?;
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        let history = policy::ActiveHistory {
            solana: row.get(0)?,
            bound: row.get(1)?,
            attempts: row
                .get::<_, i64>(2)?
                .try_into()
                .map_err(|_| RecoveryError::Storage)?,
            other_key: row.get(3)?,
            terminal: row.get(4)?,
        };
        if !history.consistent() {
            return Err(inconsistent());
        }
    }
    if control(conn)?.schema >= 3
        && conn
            .prepare(
                "SELECT 1 FROM solana_recovery r JOIN admissions a ON a.id=r.id
                 WHERE a.kind!='solana' OR NOT EXISTS (
                     SELECT 1 FROM attempts t WHERE t.id=r.id AND t.digest=r.attempt_digest
                 ) LIMIT 1",
            )?
            .exists([])?
    {
        return Err(inconsistent());
    }
    Ok(())
}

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

/// A page counts every requested position, including repeated IDs. A caller
/// can split a large page or use the unpaged read for a large single ID.
pub const MAX_STATUS_IDS: usize = 32;

pub enum ExecutionPage {
    Ready(Vec<Option<ExecutionSnapshot>>),
    SplitRequired,
}

// Bound input to JSON deserialization at a single journal turn. Charge
// only matching pool records. Use the same ordering as execution_snapshot.
const SNAPSHOT_COST: &str = "
    SELECT octet_length(a.payload),
           CASE WHEN a.kind='eoa' AND a.replay_key IS NOT NULL THEN
               (SELECT octet_length(payload) FROM attempts WHERE id=a.id ORDER BY sequence DESC LIMIT 1)
               ELSE 0 END,
           CASE WHEN a.state='terminal' THEN
               (SELECT octet_length(evidence) FROM terminal_evidence WHERE id=a.id ORDER BY sequence LIMIT 1)
               ELSE 0 END
      FROM admissions AS a WHERE a.id=?1 AND
          ((a.kind='eoa' AND json_extract(a.payload,'$.signingCredential.EvmPool.pool')=?2)
           OR (a.kind='solana' AND json_extract(a.payload,'$.signingCredential.SolanaPool.pool')=?2))";

fn read_execution(conn: &Connection, id: &str) -> Result<Option<ExecutionSnapshot>> {
    let Some(admission) = lookup(conn, id)? else {
        return Ok(None);
    };
    if !matches!(admission.kind.as_str(), "eoa" | "solana") {
        return Ok(None);
    }
    let latest_evm_hash = if admission.kind == "eoa" && admission.replay_key.is_some() {
        let hash: String = conn.prepare_cached(
                    "SELECT json_extract(payload,'$.transactionHash') FROM attempts WHERE id=? ORDER BY sequence DESC LIMIT 1",
                )?.query_row([id], |r| r.get(0))?;
        Some(hash.parse().map_err(|_| RecoveryError::Storage)?)
    } else {
        None
    };
    let terminal = if admission.state == AdmissionState::Terminal {
        let body: String = conn
            .prepare_cached(
                "SELECT evidence FROM terminal_evidence WHERE id=? ORDER BY sequence LIMIT 1",
            )?
            .query_row([id], |r| r.get(0))?;
        Some(serde_json::from_str(&body).map_err(|_| RecoveryError::Storage)?)
    } else {
        None
    };
    Ok(Some(ExecutionSnapshot {
        admission,
        latest_evm_hash,
        terminal,
    }))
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
        let snapshot = self.db(move |conn| read_execution(conn, &id)).await?;
        self.ensure_healthy().await?;
        Ok(snapshot)
    }

    /// An individual pool read can exceed the page byte budget. Check
    /// the exact same scope predicate inside the snapshot before decoding
    /// an admission, any of its attempts or terminal evidence in Rust.
    pub async fn pool_execution_snapshot(
        self: &Arc<Self>,
        pool: &str,
        id: &str,
    ) -> Result<Option<ExecutionSnapshot>> {
        let (pool, id) = (pool.to_owned(), id.to_owned());
        let snapshot = self
            .db(move |conn| {
                if !conn.prepare_cached(SNAPSHOT_COST)?.exists([&id, &pool])? {
                    return Ok(None);
                }
                read_execution(conn, &id)?
                    .ok_or(RecoveryError::Storage)
                    .map(Some)
            })
            .await?;
        self.ensure_healthy().await?;
        Ok(snapshot)
    }

    /// Capture an ordered page under the owner's DB lock. Never give a
    /// caller provisional data or expose a prefix if any read fails.
    pub async fn pool_execution_page(
        self: &Arc<Self>,
        pool: String,
        ids: Vec<String>,
    ) -> Result<ExecutionPage> {
        if !(1..=MAX_STATUS_IDS).contains(&ids.len()) {
            return Err(RecoveryError::Invalid("Invalid status page length"));
        }
        let page = self
            .db(move |conn| {
                let mut cost = conn.prepare_cached(SNAPSHOT_COST)?;
                let mut remaining = 1024 * 1024;
                let mut snapshots = Vec::with_capacity(ids.len());
                for id in ids {
                    let bytes = cost
                        .query_row([&id, &pool], |r| {
                            Ok([r.get::<_, u32>(0)?, r.get(1)?, r.get(2)?])
                        })
                        .optional()?;
                    let Some(bytes) = bytes else {
                        snapshots.push(None);
                        continue;
                    };
                    let Some(left) = policy::charge_status(remaining, bytes) else {
                        return Ok(ExecutionPage::SplitRequired);
                    };
                    remaining = left;
                    let snapshot = read_execution(conn, &id)?.ok_or(RecoveryError::Storage)?;
                    snapshots.push(Some(snapshot));
                }
                Ok(ExecutionPage::Ready(snapshots))
            })
            .await?;
        self.ensure_healthy().await?;
        Ok(page)
    }

    /// Before workers start, require every live pool member and configured
    /// network endpoint for recoverable work (EOA, Solana, and ERC-4337).
    pub async fn check_execution_config(
        &self,
        pools: &crate::pools::SignerPools,
        policies: HashMap<u64, FinalityPolicy>,
    ) -> Result<()> {
        self.check_execution_config_mode(pools, policies, false)
            .await
    }

    /// Before offline queue rebuild (`--rebuild-queues`), apply the same checks
    /// except attempted ERC-4337 records, which offline rebuild leaves for
    /// separate reconciliation rather than re-queuing.
    pub async fn check_execution_config_for_rebuild(
        &self,
        pools: &crate::pools::SignerPools,
        policies: HashMap<u64, FinalityPolicy>,
    ) -> Result<()> {
        self.check_execution_config_mode(pools, policies, true)
            .await
    }

    async fn check_execution_config_mode(
        &self,
        pools: &crate::pools::SignerPools,
        policies: HashMap<u64, FinalityPolicy>,
        offline_rebuild: bool,
    ) -> Result<()> {
        let available = pools.addresses();
        self.db(move |conn| {
            // Only public fields cross the SQL boundary. Use -> rather than
            // json_extract for chain IDs to preserve all unsigned 64 bits.
            let mut statement = conn.prepare(
                "SELECT kind,
                        CASE WHEN json_type(payload,'$.signingCredential.EvmPool') IS NOT NULL
                               OR json_type(payload,'$.signingCredential.SolanaPool') IS NOT NULL
                               OR json_type(payload,'$.signingCredential.SolanaEnvironment') IS NOT NULL
                             THEN payload -> '$.signingCredential' END,
                        payload -> '$.chainId'
                 FROM admissions
                 WHERE state='admitted' AND kind IN ('eoa','erc4337','solana') AND (
                    json_type(payload,'$.signingCredential.EvmPool') IS NOT NULL OR
                    json_type(payload,'$.signingCredential.SolanaPool') IS NOT NULL OR
                    json_type(payload,'$.signingCredential.SolanaEnvironment') IS NOT NULL OR
                    (json_type(payload,'$.signingCredential.Iaw') IS NULL AND (
                        json_extract(payload,'$.rpcCredentials')='Configured' OR
                        json_type(payload,'$.rpcCredentials.Thirdweb') IS NOT NULL
                    ) AND (
                        kind='eoa' OR
                        (kind='erc4337' AND (?1 = 0 OR NOT EXISTS (
                            SELECT 1 FROM attempts WHERE attempts.id = admissions.id
                        )))
                    )))",
            )?;
            let mut rows = statement.query([i64::from(offline_rebuild)])?;
            let mut fixed_key = None;
            while let Some(row) = rows.next()? {
                let kind: String = row.get(0)?;
                let credential: Option<SigningCredential> = row.get::<_, Option<String>>(1)?
                    .map(|body| serde_json::from_str(&body))
                    .transpose().map_err(|_| RecoveryError::Storage)?;
                let pinned = match credential {
                    Some(SigningCredential::EvmPool { pool, address, finality }) if kind == "eoa"
                        && available.iter().any(|p| p.name == pool && p.evm.contains(&address.to_string())) =>
                            Some(finality),
                    Some(SigningCredential::SolanaPool { pool, public_key }) if kind == "solana"
                        && available.iter().any(|p| p.name == pool && p.solana.contains(&public_key.to_string())) =>
                            continue,
                    Some(SigningCredential::SolanaEnvironment { public_key }) if kind == "solana" => {
                        let configured = fixed_key.get_or_insert_with(|| match SigningCredential::solana_environment() {
                            Ok(SigningCredential::SolanaEnvironment { public_key }) => Some(public_key),
                            _ => None,
                        });
                        if *configured != Some(public_key) {
                            return Err(RecoveryError::RecoveryRequired(
                                "active Solana work requires the original ENGINE_SOLANA_KEYPAIR_FILE",
                            ));
                        }
                        continue;
                    }
                    None if matches!(kind.as_str(), "eoa" | "erc4337") => None,
                    _ => return Err(RecoveryError::RecoveryRequired(
                        "an active transaction requires a missing pool signer. Restore its original key and pool name",
                    )),
                };
                let chain: u64 = serde_json::from_str(&row.get::<_,String>(2)?)
                    .map_err(|_| RecoveryError::Storage)?;
                let configured = policies.get(&chain).ok_or(RecoveryError::RecoveryRequired(
                    "active EVM work requires a missing configured endpoint",
                ))?;
                if pinned.is_some_and(|policy| policy != *configured) {
                    return Err(RecoveryError::RecoveryRequired(
                        "active pool assignment requires its original EVM finality policy",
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
                    "SELECT replay_key,digest,payload FROM attempts WHERE id=? ORDER BY sequence LIMIT ?",
                )?;
                let rows = statement.query_map(params![id, MAX_REBUILD_ATTEMPTS as i64 + 1], |row| Ok((
                    row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?,
                )))?;
                let mut attempts = Vec::new();
                for row in rows {
                    let (key, digest, encoded) = row?;
                    if attempts.len() == MAX_REBUILD_ATTEMPTS {
                        return Err(RecoveryError::RecoveryRequired("intent exceeds offline repair history bound; export for reconciliation"));
                    }
                    if admission.replay_key.as_deref() != Some(key.as_str())
                        || format!("{:x}", Sha256::digest(encoded.as_bytes())) != digest {
                        return Err(RecoveryError::Storage);
                    }
                    let attempt: Value = serde_json::from_str(&encoded).map_err(|_| RecoveryError::Storage)?;
                    if canonical(&attempt)? != encoded { return Err(RecoveryError::Storage); }
                    size = size.checked_add(encoded.len()).ok_or(RecoveryError::Storage)?;
                    if size > MAX_REBUILD_BYTES {
                        return Err(RecoveryError::RecoveryRequired("intent exceeds offline repair byte bound; export for reconciliation"));
                    }
                    attempts.push(attempt);
                }
                if admission.replay_key.is_some() != !attempts.is_empty() {
                    return Err(RecoveryError::Storage);
                }
                if !page.is_empty() && bytes + size > MAX_REBUILD_BYTES { break; }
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
    async fn a_pool_admission_and_terminal_must_agree_with_the_network_policy() {
        use crate::finality::FinalityEvidence;
        use crate::recovery::tests::{key, terminal};
        use alloy::primitives::{Address, B256};
        let f = Fixture::fresh();
        f.initialize().await;
        let j = f.open().await;
        let depth = FinalityPolicy::Depth { confirmations: 2 };
        let payload = |id: &str, finality: FinalityPolicy| {
            let mut intent = request(id);
            intent["rpcCredentials"] = json!("Configured");
            intent["signingCredential"] = json!(SigningCredential::EvmPool {
                pool: "pay".into(),
                address: Address::repeat_byte(0x11),
                finality,
            });
            intent
        };
        let original = payload("a", depth);
        admit(&j, "eoa", "a", original.clone()).await;
        let replay = key(3);
        j.before_broadcast(
            "eoa",
            "a",
            &replay,
            json!({"transactionHash":B256::repeat_byte(1)}),
        )
        .await
        .unwrap();
        let mut proof = terminal("success", 11);
        // Even a seemingly stronger policy is a different contract.
        assert!(
            j.record_eoa_terminal("eoa", "a", &replay, proof.clone())
                .await
                .is_err()
        );
        assert_eq!(
            j.admission_state("eoa", "a").await.unwrap(),
            Some(AdmissionState::Admitted)
        );
        assert_eq!(j.terminal_evidence("eoa", "a").await.unwrap(), None);
        let checkpoint = FinalityEvidence {
            block_number: 10,
            block_hash: B256::repeat_byte(10),
            checkpoint_number: 11,
            checkpoint_hash: B256::repeat_byte(11),
            policy: depth,
        };
        assert!(
            j.commit_checkpoint(31337, None, checkpoint.clone())
                .await
                .unwrap()
        );
        proof["finality"] = json!(checkpoint);
        assert!(
            j.record_eoa_terminal("eoa", "a", &replay, proof)
                .await
                .unwrap()
        );
        let new = payload("b", FinalityPolicy::Finalized);
        let fingerprint = admission_fingerprint("eoa", &new).unwrap();
        assert!(
            j.reserve_admission("eoa", "b", &fingerprint, new)
                .await
                .is_err()
        );
        assert!(j.admission("eoa", "b").await.unwrap().is_none());
        j.halt_chain(31337, "fixture").await.unwrap();
        let other = payload("c", depth);
        let fingerprint = admission_fingerprint("eoa", &other).unwrap();
        assert!(
            j.reserve_admission("eoa", "c", &fingerprint, other)
                .await
                .is_err()
        );
        assert!(j.admission("eoa", "c").await.unwrap().is_none());
        assert!(admit(&j, "eoa", "a", original).await.terminal);
        drop(j);
        f.cleanup(&[]).await;
    }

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
            json!({"credential":"private","chainId":31337}),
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
        for n in 0..MAX_REBUILD_ATTEMPTS as u8 {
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
        assert_eq!(
            journal.rebuild_page(None).await.unwrap()[0].attempts.len(),
            MAX_REBUILD_ATTEMPTS
        );
        assert!(matches!(
            journal
                .before_broadcast("eoa", "intent", key, json!({"wire":"extra"}))
                .await,
            Err(RecoveryError::Conflict)
        ));
        // A legacy database can already exceed this limit.
        journal
            .db(|db| {
                db.execute(
                    "INSERT INTO attempts(id,replay_key,digest,payload)
                        SELECT id,replay_key,'legacy-overflow',payload FROM attempts LIMIT 1",
                    [],
                )?;
                Ok(())
            })
            .await
            .unwrap();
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
            finality: FinalityPolicy::Finalized,
        };
        let payer = SigningCredential::SolanaPool {
            pool: "pay".into(),
            public_key: members[0].solana[0].parse().unwrap(),
        };
        let a = json!({"signingCredential":evm,"chainId":u64::MAX,"rpcCredentials":"Configured"});
        let policies = HashMap::from([(u64::MAX, FinalityPolicy::Finalized)]);
        admit(&journal, "eoa", "a", a.clone()).await;
        assert!(
            journal
                .check_execution_config(&SignerPools::default(), policies.clone())
                .await
                .is_err()
        );
        journal
            .check_execution_config(&SignerPools::read(&path).unwrap(), policies.clone())
            .await
            .unwrap();
        for wrong in [
            HashMap::new(),
            HashMap::from([(u64::MAX, FinalityPolicy::Depth { confirmations: 2 })]),
        ] {
            assert!(
                journal
                    .check_execution_config(&SignerPools::read(&path).unwrap(), wrong)
                    .await
                    .is_err()
            );
        }
        journal
            .record_eoa_preparation_failure("a", &a, json!({"message":"permanent"}))
            .await
            .unwrap()
            .unwrap();
        journal
            .check_execution_config(&SignerPools::default(), policies.clone())
            .await
            .unwrap();
        admit(&journal, "solana", "b", json!({"signingCredential":payer})).await;
        assert!(
            journal
                .check_execution_config(&SignerPools::default(), policies.clone())
                .await
                .is_err()
        );
        SignerPools::generate(&next, "pay", 1, 1, Some(&path)).unwrap();
        journal
            .check_execution_config(&SignerPools::read(&next).unwrap(), HashMap::new())
            .await
            .unwrap();
        // The legacy environment-signer route has no pinned policy, but
        // its explicit provider must still exist when restarting.
        admit(
            &journal,
            "eoa",
            "c",
            json!({"chainId":1,"rpcCredentials":"Configured"}),
        )
        .await;
        assert!(
            journal
                .check_execution_config(&SignerPools::read(&next).unwrap(), HashMap::new())
                .await
                .is_err()
        );
        journal
            .check_execution_config(
                &SignerPools::read(&next).unwrap(),
                HashMap::from([(1, FinalityPolicy::Finalized)]),
            )
            .await
            .unwrap();
        // Retired IAW-signed EOA admissions on unconfigured chains cannot resume signing
        // and must not block startup for unrelated healthy chains.
        let retired_iaw = json!({
            "chainId": 137,
            "signingCredential": {"Iaw": {"authToken": "retired-token"}},
            "rpcCredentials": {"Thirdweb": {"SecretKey": "retired-key"}}
        });
        let retired_iaw_fp = admission_fingerprint("eoa", &retired_iaw).unwrap();
        let retired_iaw_encoded = canonical(&retired_iaw).unwrap();
        journal
            .db(move |conn| {
                conn.execute(
                    "INSERT INTO admissions(id,kind,fingerprint,payload,state) VALUES('retired-iaw','eoa',?,?,'admitted')",
                    params![retired_iaw_fp, retired_iaw_encoded],
                )?;
                Ok(())
            })
            .await
            .unwrap();
        journal
            .check_execution_config(
                &SignerPools::read(&next).unwrap(),
                HashMap::from([(1, FinalityPolicy::Finalized)]),
            )
            .await
            .unwrap();
        // Recoverable AWS KMS EOA admissions with legacy Thirdweb RPC still require
        // an explicit configured endpoint for their chain before workers start.
        let legacy_kms = json!({
            "chainId": 137,
            "signingCredential": {
                "AwsKms": {
                    "awsAccessKeyId": "AKIAEXAMPLE",
                    "awsSecretAccessKey": "secret",
                    "keyId": "key-1",
                    "region": "us-east-1"
                }
            },
            "rpcCredentials": {"Thirdweb": {"SecretKey": "retired-key"}}
        });
        let legacy_kms_fp = admission_fingerprint("eoa", &legacy_kms).unwrap();
        let legacy_kms_encoded = canonical(&legacy_kms).unwrap();
        journal
            .db(move |conn| {
                conn.execute(
                    "INSERT INTO admissions(id,kind,fingerprint,payload,state) VALUES('legacy-kms','eoa',?,?,'admitted')",
                    params![legacy_kms_fp, legacy_kms_encoded],
                )?;
                Ok(())
            })
            .await
            .unwrap();
        assert!(
            journal
                .check_execution_config(
                    &SignerPools::read(&next).unwrap(),
                    HashMap::from([(1, FinalityPolicy::Finalized)]),
                )
                .await
                .is_err()
        );
        journal
            .check_execution_config(
                &SignerPools::read(&next).unwrap(),
                HashMap::from([
                    (1, FinalityPolicy::Finalized),
                    (137, FinalityPolicy::Finalized),
                ]),
            )
            .await
            .unwrap();
        // Retired IAW-signed ERC-4337 admissions on an unconfigured chain also must not
        // block startup for unrelated healthy chains.
        let retired_iaw_4337 = json!({
            "chainId": 8453,
            "signingCredential": {"Iaw": {"authToken": "retired-4337-token"}},
            "rpcCredentials": {"Thirdweb": {"SecretKey": "retired-key"}},
            "pregeneratedNonce": "0x1"
        });
        let retired_iaw_4337_fp = admission_fingerprint("erc4337", &retired_iaw_4337).unwrap();
        let retired_iaw_4337_encoded = canonical(&retired_iaw_4337).unwrap();
        journal
            .db(move |conn| {
                conn.execute(
                    "INSERT INTO admissions(id,kind,fingerprint,payload,state) VALUES('retired-iaw-4337','erc4337',?,?,'admitted')",
                    params![retired_iaw_4337_fp, retired_iaw_4337_encoded],
                )?;
                Ok(())
            })
            .await
            .unwrap();
        journal
            .check_execution_config(
                &SignerPools::read(&next).unwrap(),
                HashMap::from([
                    (1, FinalityPolicy::Finalized),
                    (137, FinalityPolicy::Finalized),
                ]),
            )
            .await
            .unwrap();
        // Active AWS KMS ERC-4337 user operations (both Configured and legacy Thirdweb RPC)
        // must surface missing endpoints at startup/repair, pass when restored, and stop
        // requiring the endpoint once terminal.
        for (id, rpc_creds) in [
            ("kms-4337-configured", json!("Configured")),
            (
                "kms-4337-legacy",
                json!({"Thirdweb": {"SecretKey": "retired-key"}}),
            ),
        ] {
            let payload = json!({
                "chainId": 8453,
                "signingCredential": {
                    "AwsKms": {
                        "awsAccessKeyId": "AKIAEXAMPLE",
                        "awsSecretAccessKey": "secret",
                        "keyId": "key-1",
                        "region": "us-east-1"
                    }
                },
                "rpcCredentials": rpc_creds,
                "pregeneratedNonce": "0x1"
            });
            let fp = admission_fingerprint("erc4337", &payload).unwrap();
            let encoded = canonical(&payload).unwrap();
            let id_owned = id.to_string();
            journal
                .db(move |conn| {
                    conn.execute(
                        "INSERT INTO admissions(id,kind,fingerprint,payload,state) VALUES(?,'erc4337',?,?,'admitted')",
                        params![id_owned, fp, encoded],
                    )?;
                    Ok(())
                })
                .await
                .unwrap();
            assert!(
                journal
                    .check_execution_config(
                        &SignerPools::read(&next).unwrap(),
                        HashMap::from([
                            (1, FinalityPolicy::Finalized),
                            (137, FinalityPolicy::Finalized),
                        ]),
                    )
                    .await
                    .is_err(),
                "unattempted KMS ERC-4337 {id} must require chain 8453 at startup"
            );
            assert!(
                journal
                    .check_execution_config_for_rebuild(
                        &SignerPools::read(&next).unwrap(),
                        HashMap::from([
                            (1, FinalityPolicy::Finalized),
                            (137, FinalityPolicy::Finalized),
                        ]),
                    )
                    .await
                    .is_err(),
                "unattempted KMS ERC-4337 {id} must require chain 8453 during offline rebuild"
            );
            journal
                .check_execution_config(
                    &SignerPools::read(&next).unwrap(),
                    HashMap::from([
                        (1, FinalityPolicy::Finalized),
                        (137, FinalityPolicy::Finalized),
                        (8453, FinalityPolicy::Finalized),
                    ]),
                )
                .await
                .unwrap();
            // Once an ERC-4337 operation has a recorded broadcast attempt, worker
            // startup still requires its endpoint while offline rebuild leaves it
            // for separate reconciliation instead of blocking unrelated queues.
            let id_attempt = id.to_string();
            journal
                .db(move |conn| {
                    conn.execute(
                        "INSERT INTO attempts(id,replay_key,digest,payload) VALUES(?,'erc4337:8453:0x0000000071727de22e5e9d8baf0edac6f37da032:0x1111111111111111111111111111111111111111:1','d1','{}')",
                        params![id_attempt],
                    )?;
                    Ok(())
                })
                .await
                .unwrap();
            assert!(
                journal
                    .check_execution_config(
                        &SignerPools::read(&next).unwrap(),
                        HashMap::from([
                            (1, FinalityPolicy::Finalized),
                            (137, FinalityPolicy::Finalized),
                        ]),
                    )
                    .await
                    .is_err(),
                "attempted KMS ERC-4337 {id} must still require chain 8453 at worker startup"
            );
            journal
                .check_execution_config_for_rebuild(
                    &SignerPools::read(&next).unwrap(),
                    HashMap::from([
                        (1, FinalityPolicy::Finalized),
                        (137, FinalityPolicy::Finalized),
                    ]),
                )
                .await
                .unwrap();
            let id_done = id.to_string();
            journal
                .db(move |conn| {
                    conn.execute(
                        "UPDATE admissions SET state='terminal' WHERE id=?",
                        params![id_done],
                    )?;
                    Ok(())
                })
                .await
                .unwrap();
            journal
                .check_execution_config(
                    &SignerPools::read(&next).unwrap(),
                    HashMap::from([
                        (1, FinalityPolicy::Finalized),
                        (137, FinalityPolicy::Finalized),
                    ]),
                )
                .await
                .unwrap();
        }
        drop(journal);
        std::fs::remove_file(path).unwrap();
        std::fs::remove_file(next).unwrap();
        f.cleanup(&[]).await;
    }
}
