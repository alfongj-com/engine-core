//! A public snapshot for operators draining a signer. No signing authority.
use super::*;
use crate::{credentials::SigningCredential, pools::PoolAddresses};
use std::collections::BTreeMap;

#[derive(Debug, Default, Serialize, utoipa::ToSchema, Eq, PartialEq)]
pub struct MemberActivity {
    /// Only existing assignments can still use this address.
    pub draining: bool,
    /// Admitted with no durable replay key.
    pub admitted: u64,
    /// Has a durable replay key, with no terminal outcome.
    pub attempted: u64,
    /// Unresolved work held out of automatic execution.
    pub quarantined: u64,
}

#[derive(Debug, Serialize, utoipa::ToSchema, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PoolActivity {
    pub name: String,
    /// Public sender to counts across EVM networks.
    pub evm: BTreeMap<String, MemberActivity>,
    /// Public payer to counts across Solana clusters.
    pub solana: BTreeMap<String, MemberActivity>,
    /// Quarantines whose signer is no longer installed in this pool.
    pub uninstalled_quarantined: u64,
}

// Pin both partial indexes. A deployment can have millions of settled IDs.
// One SELECT gives both families the same SQLite snapshot. Only pooled public
// credentials enter the aggregate. No raw admission or transaction ID leaves it.
const ACTIVITY: &str = "
    WITH work(kind, credential, phase) AS (
        SELECT kind, payload -> '$.signingCredential', replay_key IS NOT NULL
        FROM admissions INDEXED BY live_admission_ids
        WHERE state='admitted' AND kind IN ('eoa','solana')
        UNION ALL
        SELECT kind, payload -> '$.signingCredential', 2
        FROM admissions INDEXED BY quarantined_admission_ids
        WHERE state='quarantined' AND kind IN ('eoa','solana')
    )
    SELECT kind, credential, phase, count(*) FROM work
    WHERE json_extract(credential,'$.EvmPool.pool')=?1
       OR json_extract(credential,'$.SolanaPool.pool')=?1
    GROUP BY kind, credential, phase";

impl PoolActivity {
    fn read(conn: &Connection, roster: PoolAddresses) -> Result<Self> {
        let members = |keys: Vec<String>| {
            keys.into_iter()
                .map(|address| {
                    let draining = roster.draining.contains(&address);
                    (
                        address,
                        MemberActivity {
                            draining,
                            ..Default::default()
                        },
                    )
                })
                .collect()
        };
        let mut result = Self {
            name: roster.name,
            evm: members(roster.evm),
            solana: members(roster.solana),
            uninstalled_quarantined: 0,
        };
        let mut query = conn.prepare_cached(ACTIVITY)?;
        let mut rows = query.query([&result.name])?;
        while let Some(row) = rows.next()? {
            let kind: String = row.get(0)?;
            let public: SigningCredential = serde_json::from_str(&row.get::<_, String>(1)?)
                .map_err(|_| RecoveryError::Storage)?;
            let phase: u8 = row.get(2)?;
            let count = u64::try_from(row.get::<_, i64>(3)?).map_err(|_| RecoveryError::Storage)?;
            let member = match public {
                SigningCredential::EvmPool { pool, address, .. }
                    if pool == result.name && kind == "eoa" =>
                {
                    result.evm.get_mut(&address.to_string())
                }
                SigningCredential::SolanaPool { pool, public_key }
                    if pool == result.name && kind == "solana" =>
                {
                    result.solana.get_mut(&public_key.to_string())
                }
                _ => return Err(RecoveryError::Storage),
            };
            let total = match (member, phase) {
                (Some(m), 0) => &mut m.admitted,
                (Some(m), 1) => &mut m.attempted,
                (Some(m), 2) => &mut m.quarantined,
                (None, 2) => &mut result.uninstalled_quarantined,
                // A missing *live* signer would also prevent startup. Never
                // report an idle pool when its roster is inconsistent.
                _ => return Err(RecoveryError::Storage),
            };
            *total = total.checked_add(count).ok_or(RecoveryError::Storage)?;
        }
        Ok(result)
    }
}

impl RecoveryJournal {
    /// One aggregate at a time per journal. A detached blocking query owns
    /// the slot until it finishes, even if the HTTP client disconnects.
    pub async fn pool_activity(self: &Arc<Self>, roster: PoolAddresses) -> Result<PoolActivity> {
        let slot = self
            .activity_slot
            .clone()
            .try_acquire_owned()
            .map_err(|_| RecoveryError::Busy)?;
        let snapshot = self
            .db(move |conn| {
                let _slot = slot;
                PoolActivity::read(conn, roster)
            })
            .await?;
        self.ensure_healthy().await?;
        Ok(snapshot)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::finality::FinalityPolicy;
    use rusqlite::StatementStatus;

    #[test]
    fn activity_aggregates_networks_and_skips_settled_history() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("
            CREATE TABLE admissions(id TEXT PRIMARY KEY, kind TEXT, state TEXT, replay_key TEXT, payload TEXT);
            CREATE TABLE attempts(id TEXT, sequence INTEGER);
            CREATE TABLE terminal_evidence(id TEXT, sequence INTEGER);
        ").unwrap();
        conn.execute_batch(HISTORY_INDEX_SQL).unwrap();
        let key = alloy::primitives::Address::repeat_byte(11);
        let roster = || PoolAddresses {
            name: "pay".into(),
            evm: vec![key.to_string()],
            solana: vec![],
            draining: vec![key.to_string()],
        };
        let payload = |chain: u64, finality| {
            let credential = SigningCredential::EvmPool {
                pool: "pay".into(),
                address: key,
                finality,
            };
            serde_json::json!({"chainId":chain,"signingCredential":credential}).to_string()
        };
        let a = payload(1, FinalityPolicy::Finalized);
        let b = payload(u64::MAX, FinalityPolicy::Depth { confirmations: 3 });
        conn.execute(
            r#"
            INSERT INTO admissions VALUES
              ('first','eoa','admitted',NULL,?1),
              ('second','eoa','admitted',NULL,?2),
              ('third','eoa','admitted','first-key',?2),
              ('fourth','eoa','quarantined','other-key',?1),
              ('legacy','eoa','admitted',NULL,'{"extra":"private"}'),
              ('unrelated','erc4337','admitted',NULL,?1)
        "#,
            params![a, b],
        )
        .unwrap();
        let before = PoolActivity::read(&conn, roster()).unwrap();
        assert_eq!(
            before.evm[&key.to_string()],
            MemberActivity {
                draining: true,
                admitted: 2,
                attempted: 1,
                quarantined: 1,
            }
        );
        // Compare deterministic SQL work, independent of machine speed.
        let steps = || {
            let mut stmt = conn.prepare(ACTIVITY).unwrap();
            let mut rows = stmt.query(["pay"]).unwrap();
            while rows.next().unwrap().is_some() {}
            drop(rows);
            stmt.get_status(StatementStatus::VmStep)
        };
        let cost = steps();
        conn.execute(
            "
            WITH RECURSIVE seq(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM seq WHERE i<100000)
            INSERT INTO admissions SELECT i,'eoa','terminal',NULL,?1 FROM seq
        ",
            [&a],
        )
        .unwrap();
        let after = PoolActivity::read(&conn, roster()).unwrap();
        assert_eq!(before, after);
        assert_eq!(cost, steps());
        let mut explain = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {ACTIVITY}"))
            .unwrap();
        let plan = explain
            .query_map(["pay"], |r| r.get::<_, String>(3))
            .unwrap()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap()
            .join(" ");
        for index in ["live_admission_ids", "quarantined_admission_ids"] {
            assert!(plan.contains(index), "{plan}");
        }
    }

    #[tokio::test]
    #[ignore = "requires disposable Redis in TEST_REDIS_URL"]
    async fn a_detached_activity_scan_retains_its_single_slot() {
        use std::task::{Context, Poll, Waker};
        let f = super::super::tests::Fixture::fresh();
        f.initialize().await;
        let journal = f.open().await;
        let roster = || PoolAddresses {
            name: "pay".into(),
            evm: vec![],
            solana: vec![],
            draining: vec![],
        };
        {
            let _hold = journal.db.lock().unwrap();
            let mut cx = Context::from_waker(Waker::noop());
            let mut first = Box::pin(journal.pool_activity(roster()));
            assert!(first.as_mut().poll(&mut cx).is_pending());
            drop(first);
            assert_eq!(journal.db_slots.available_permits(), DB_DISPATCH_LIMIT - 1);
            let mut next = Box::pin(journal.pool_activity(roster()));
            assert!(matches!(
                next.as_mut().poll(&mut cx),
                Poll::Ready(Err(RecoveryError::Busy))
            ));
        }
        let ready = tokio::time::timeout(Duration::from_secs(5), journal.activity_slot.acquire())
            .await
            .unwrap()
            .unwrap();
        drop(ready);
        assert!(journal.pool_activity(roster()).await.is_ok());
        drop(journal);
        f.cleanup(&[]).await;
    }
}
