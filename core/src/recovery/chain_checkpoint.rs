//! EVM chain checkpoints and durable per-chain halts. Callers verify
//! canonicality before proposing a checkpoint. Settlement and broadcast
//! each check the halt again inside their own journal transaction.
use super::*;
use crate::finality::{
    FinalityEvidence,
    decision::{Checkpoint, Prior, checkpoint},
};

impl RecoveryJournal {
    pub async fn check_chain_healthy(self: &Arc<Self>, chain_id: u64) -> Result<()> {
        self.ensure_healthy().await?;
        self.db(move |c| ensure_chain_not_halted(c, &chain_id.to_string()))
            .await
    }
    pub async fn load_checkpoint(
        self: &Arc<Self>,
        chain_id: u64,
    ) -> Result<Option<FinalityEvidence>> {
        self.ensure_healthy().await?;
        self.db(move |c| {
            let chain_key = chain_id.to_string();
            ensure_chain_not_halted(c, &chain_key)?;
            load_chain_checkpoint(c, chain_id)
        })
        .await
    }
    /// Compare-and-swap the prior evidence whose canonicality the caller checked.
    /// A concurrent advancement requires another chain check, never a blind overwrite.
    pub async fn commit_checkpoint(
        self: &Arc<Self>,
        chain_id: u64,
        expected: Option<FinalityEvidence>,
        evidence: FinalityEvidence,
    ) -> Result<bool> {
        if evidence.block_number > evidence.checkpoint_number
            || (evidence.block_number == evidence.checkpoint_number
                && evidence.block_hash != evidence.checkpoint_hash)
            || evidence.policy.validate(chain_id).is_err()
        {
            return Err(RecoveryError::Invalid("invalid finality checkpoint"));
        }
        // The candidate only applies if the entire checked prior is still
        // current. A stale candidate must retry, even a suspected conflict.
        let prior = expected.as_ref().map(|old| Prior {
            height: old.checkpoint_number,
            same_hash: old.checkpoint_hash == evidence.checkpoint_hash,
            same_policy: old.policy == evidence.policy,
        });
        let candidate = checkpoint(prior, evidence.checkpoint_number);
        self.run_owned(move |journal| async move {
            // A possible chain halt always takes its own serial turn. It can
            // never share an authority commit with a broadcast or settlement.
            let exclusive = candidate.exclusive().then(Group::default);
            let group = exclusive.as_ref().unwrap_or(&journal.group);
            let charge = size_of_val(&expected) + size_of_val(&evidence);
            let chain_key = chain_id.to_string();
            let operation = Operation::Checkpoint(chain_key.clone());
            let apply = move |conn: &Connection| {
                ensure_chain_not_halted(conn, &chain_key)?;
                let current = load_chain_checkpoint(conn, chain_id)?;
                let result = candidate.compare(current == expected);
                match result {
                    Checkpoint::Retry | Checkpoint::Reuse => return Ok(Change::Unchanged(result)),
                    Checkpoint::Halt => {
                        record_halt(conn, &chain_key)?;
                    }
                    Checkpoint::Advance => {
                        let encoded = serde_json::to_string(&evidence).map_err(|_| RecoveryError::Storage)?;
                        conn.prepare_cached(
                            "INSERT INTO chain_checkpoints(chain_id,evidence) VALUES(?,?) ON CONFLICT(chain_id) DO UPDATE SET evidence=excluded.evidence",
                        )?.execute(params![chain_key, encoded])?;
                    }
                }
                Ok(Change::Changed(result))
            };
            match group.submit(&journal, operation, charge, apply).await? {
                Checkpoint::Retry => Ok(false),
                Checkpoint::Reuse | Checkpoint::Advance => Ok(true),
                Checkpoint::Halt => Err(RecoveryError::RecoveryRequired(
                    "chain finality checkpoint conflicts",
                )),
            }
        }).await
    }

    pub async fn halt_chain(self: &Arc<Self>, chain_id: u64, _reason: &str) -> Result<()> {
        self.run_owned(move |journal| async move {
            let _guard = journal.serial_guard("chain_halt").await;
            journal.healthy_locked().await?;
            let result = journal
                .db(move |conn| {
                    let tx = conn.transaction()?;
                    record_halt(&tx, &chain_id.to_string())?;
                    let transition = advance(&tx)?;
                    commit_transaction(tx)?;
                    Ok(transition)
                })
                .await;
            let transition = journal.storage_result(result).await?;
            journal.mirror(transition).await
        })
        .await
    }
}

pub(super) fn ensure_chain_not_halted(conn: &Connection, chain: &str) -> Result<()> {
    let halted: bool = conn
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM chain_halts WHERE chain_id=?)")?
        .query_row([chain], |row| row.get(0))?;
    if halted {
        return Err(RecoveryError::RecoveryRequired(
            "chain finality conflict requires reconciliation",
        ));
    }
    Ok(())
}

pub(super) fn load_chain_checkpoint(
    conn: &Connection,
    chain_id: u64,
) -> Result<Option<FinalityEvidence>> {
    let body: Option<String> = conn
        .prepare_cached("SELECT evidence FROM chain_checkpoints WHERE chain_id=?")?
        .query_row([chain_id.to_string()], |r| r.get(0))
        .optional()?;
    body.map(|body| serde_json::from_str(&body).map_err(|_| RecoveryError::Storage))
        .transpose()
}

fn record_halt(conn: &Connection, chain: &str) -> Result<()> {
    conn.execute(
        "INSERT OR IGNORE INTO chain_halts VALUES(?,'finality checkpoint conflict')",
        [chain],
    )?;
    Ok(())
}
