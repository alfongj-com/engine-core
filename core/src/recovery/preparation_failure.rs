//! Negative terminal evidence before any wire has been authorized. A rejected
//! intent must never be reconstructed into executable work after Redis loss.
use super::*;

const WITNESS_KIND: &str = "eoa_preparation_failure";
const USEROP_WITNESS_KIND: &str = "erc4337_preparation_failure";
const SOLANA_WITNESS_KIND: &str = "solana_preparation_failure";

/// Keep the journal encoding and the public status decoder in agreement.
pub fn is_preparation_failure(kind: &str, evidence: &Value) -> bool {
    matches!(
        (kind, evidence["kind"].as_str()),
        ("eoa", Some(WITNESS_KIND))
            | ("erc4337", Some(USEROP_WITNESS_KIND))
            | ("solana", Some(SOLANA_WITNESS_KIND))
    ) && evidence["error"].is_object()
}

fn attempted(conn: &Connection, id: &str) -> Result<bool> {
    Ok(conn
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM attempts WHERE id=?)")?
        .query_row([id], |row| row.get(0))?)
}

pub(super) fn retained_failure(
    conn: &Connection,
    record: &AdmissionRecord,
) -> Result<Option<Value>> {
    let phase = record.state.phase(record.replay_key.is_some());
    if phase.decide(Action::Reject {
        attempted: attempted(conn, &record.id)?,
    }) != Decision::Reuse
    {
        return Ok(None);
    }
    let encoded: String = conn
        .prepare_cached(
            "SELECT evidence FROM terminal_evidence WHERE id=? ORDER BY sequence LIMIT 1",
        )?
        .query_row([&record.id], |row| row.get(0))?;
    let mut evidence: Value = serde_json::from_str(&encoded).map_err(|_| RecoveryError::Storage)?;
    if !matches!(
        evidence["kind"].as_str(),
        Some(WITNESS_KIND | USEROP_WITNESS_KIND | SOLANA_WITNESS_KIND)
    ) {
        // A different decision still forbids execution but is not this proof.
        return Ok(None);
    }
    if !is_preparation_failure(&record.kind, &evidence) {
        return Err(RecoveryError::Storage);
    }
    Ok(Some(evidence["error"].take()))
}

impl RecoveryJournal {
    /// Commit a trusted executor's permanent preparation failure before its
    /// Redis status/webhook. None means an attempt or another terminal state won:
    /// the caller must retain reconciliation, never publish this failure.
    /// Repeats return the first failure unchanged, including after a crash.
    pub async fn record_eoa_preparation_failure(
        self: &Arc<Self>,
        id: &str,
        payload: &Value,
        error: Value,
    ) -> Result<Option<Value>> {
        self.preparation_failure("eoa", id, payload, Some(error))
            .await
    }

    /// Retry only a matching no-attempt failure projection.
    pub async fn eoa_preparation_failure(
        self: &Arc<Self>,
        id: &str,
        payload: &Value,
    ) -> Result<Option<Value>> {
        self.preparation_failure("eoa", id, payload, None).await
    }

    pub async fn record_solana_preparation_failure(
        self: &Arc<Self>,
        id: &str,
        payload: &Value,
        error: Value,
    ) -> Result<Option<Value>> {
        self.preparation_failure("solana", id, payload, Some(error))
            .await
    }

    pub async fn solana_preparation_failure(
        self: &Arc<Self>,
        id: &str,
        payload: &Value,
    ) -> Result<Option<Value>> {
        self.preparation_failure("solana", id, payload, None).await
    }

    /// An ERC-4337 build error can be terminal only if no signed operation
    /// has been authorized. This competes with broadcast and cancellation
    /// under the same journal guard and compares the generated nonce too.
    pub async fn record_userop_preparation_failure(
        self: &Arc<Self>,
        id: &str,
        payload: &Value,
        error: Value,
    ) -> Result<Option<Value>> {
        self.preparation_failure("erc4337", id, payload, Some(error))
            .await
    }

    pub async fn userop_preparation_failure(
        self: &Arc<Self>,
        id: &str,
        payload: &Value,
    ) -> Result<Option<Value>> {
        self.preparation_failure("erc4337", id, payload, None).await
    }

    async fn preparation_failure(
        self: &Arc<Self>,
        kind: &'static str,
        id: &str,
        payload: &Value,
        error: Option<Value>,
    ) -> Result<Option<Value>> {
        identity(kind, id)?;
        let witness = match kind {
            "eoa" => WITNESS_KIND,
            "erc4337" => USEROP_WITNESS_KIND,
            "solana" => SOLANA_WITNESS_KIND,
            _ => return Err(RecoveryError::Invalid("unsupported preparation failure")),
        };
        let proof = if let Some(error) = error {
            if !error.is_object() {
                return Err(RecoveryError::Invalid(
                    "preparation failure needs structured evidence",
                ));
            }
            let encoded = canonical(&serde_json::json!({"kind":witness,"error":error}))?;
            Some((encoded, error))
        } else {
            None
        };
        let fingerprint = admission_fingerprint(kind, payload)?;
        let (id, payload) = (id.to_owned(), canonical(payload)?);
        let bytes = payload.len() + proof.as_ref().map_or(0, |p| p.0.len());
        self.run_owned(move |journal| async move {
            journal
                .group
                .submit(
                    &journal,
                    Operation::Failure(id.clone()),
                    bytes,
                    move |conn| {
                        let record = lookup(conn, &id)?
                            .ok_or(RecoveryError::RecoveryRequired("untracked failure"))?;
                        if record.kind != kind
                            || record.fingerprint != fingerprint
                            || canonical(&record.payload)? != payload
                        {
                            return Err(RecoveryError::Conflict);
                        }
                        if record.state == AdmissionState::Terminal {
                            return Ok(Change::Unchanged(retained_failure(conn, &record)?));
                        }
                        let Some((encoded, error)) = proof else {
                            return Ok(Change::Unchanged(None));
                        };
                        let phase = record.state.phase(record.replay_key.is_some());
                        if phase.decide(Action::Reject {
                            attempted: attempted(conn, &id)?,
                        }) != Decision::Write(Phase::Rejected)
                        {
                            return Ok(Change::Unchanged(None));
                        }
                        // A stale RPC may have supplied this negative observation.
                        // Never let it make unsigned work terminal after a halt.
                        // Retained evidence can still be projected above.
                        if kind != "solana" {
                            let chain = record.payload["chainId"]
                                .as_u64()
                                .ok_or(RecoveryError::Conflict)?;
                            ensure_chain_not_halted(conn, &chain.to_string())?;
                        }
                        conn.prepare_cached(
                            "INSERT INTO terminal_evidence(id,evidence) VALUES(?,?)",
                        )?
                        .execute(params![id, encoded])?;
                        conn.prepare_cached("UPDATE admissions SET state='terminal' WHERE id=?")?
                            .execute([id])?;
                        Ok(Change::Changed(Some(error)))
                    },
                )
                .await
        })
        .await
    }
}

#[cfg(test)]
#[path = "preparation_failure_tests.rs"]
mod tests;
