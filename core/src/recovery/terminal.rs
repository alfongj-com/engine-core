//! Evidence belongs to one recorded attempt. EOA receipt cleanup additionally
//! binds the Redis wallet and nonce inside the same transaction.
use super::*;

impl RecoveryJournal {
    /// Only a trusted chain reconciliation path may supply terminal evidence.
    /// A null receipt or nonce progress cannot supply a terminal outcome.
    pub async fn record_terminal(
        self: &Arc<Self>,
        kind: &str,
        id: &str,
        evidence: Value,
    ) -> Result<()> {
        self.terminal(kind, id, None, evidence).await.map(|_| ())
    }

    /// False means this receipt does not have a matching durable reservation.
    /// Leave it submitted and continue reconciling other candidates. Storage,
    /// continuity and contradictory-evidence failures still stop the cycle.
    pub async fn record_eoa_terminal(
        self: &Arc<Self>,
        kind: &str,
        id: &str,
        expected_replay_key: &str,
        evidence: Value,
    ) -> Result<bool> {
        if !matches!(kind, "eoa" | "eoa_noop") {
            return Err(RecoveryError::Invalid("expected an EOA terminal witness"));
        }
        validate_replay_key(kind, expected_replay_key)?;
        self.terminal(kind, id, Some(expected_replay_key.to_owned()), evidence)
            .await
    }

    async fn terminal(
        self: &Arc<Self>,
        kind: &str,
        id: &str,
        expected: Option<String>,
        evidence: Value,
    ) -> Result<bool> {
        identity(kind, id)?;
        let normalized = terminal_identity(&evidence)?;
        let encoded = canonical(&evidence)?;
        let (kind, id) = (kind.to_owned(), id.to_owned());
        self.run_owned(move |journal| async move {
            journal.group.submit(&journal, Operation::Terminal(id.clone()), encoded.len(), move |conn| {
                let record = lookup_meta(conn, &id)?;
                if let Some(key) = &expected
                    && !record.as_ref().is_some_and(|record| {
                        record.kind == kind
                            && record.state != AdmissionState::Quarantined
                            && record.replay_key.as_ref() == Some(key)
                    })
                {
                    return Ok(Change::Unchanged(false));
                }
                let record = record.ok_or(RecoveryError::RecoveryRequired("untracked terminal observation"))?;
                if record.kind != kind {
                    return Err(RecoveryError::Conflict);
                }
                if expected.is_some() {
                    match attempt_identity_matches(conn, &record, &evidence) {
                        Ok(true) => {}
                        Ok(false) | Err(RecoveryError::Conflict) => return Ok(Change::Unchanged(false)),
                        Err(error) => return Err(error),
                    }
                } else {
                    validate_attempt_identity_in_db(conn, &record, &evidence)?;
                }
                if kind == "eoa" {
                    let pinned: Option<String> = conn.prepare_cached(
                        "SELECT payload -> '$.signingCredential.EvmPool.finality' FROM admissions WHERE id=?",
                    )?.query_row([&id], |row| row.get(0))?;
                    if let Some(encoded) = pinned {
                        let policy: crate::finality::FinalityPolicy = serde_json::from_str(&encoded)
                            .map_err(|_| RecoveryError::Storage)?;
                        if crate::finality::FinalityPolicy::deserialize(&evidence["finality"]["policy"]).ok() != Some(policy) {
                            return Err(RecoveryError::RecoveryRequired(
                                "receipt does not meet the admitted pool finality policy",
                            ));
                        }
                    }
                }
                let phase = record.state.phase(record.replay_key.is_some());
                let agrees = if phase == Phase::Settled {
                    let previous: String = conn
                        .prepare_cached("SELECT evidence FROM terminal_evidence WHERE id=? ORDER BY sequence LIMIT 1")?
                        .query_row([&id], |row| row.get(0))?;
                    let previous: Value = serde_json::from_str(&previous).map_err(|_| RecoveryError::Storage)?;
                    terminal_identity(&previous)? == normalized
                } else {
                    false
                };
                let decision = phase.decide(Action::Settle { agrees });
                match decision {
                    Decision::Reuse => return Ok(Change::Unchanged(true)),
                    Decision::Write(Phase::Settled) | Decision::Halt => {}
                    _ => return Err(RecoveryError::RecoveryRequired("unauthorized terminal witness")),
                }
                conn.prepare_cached("INSERT INTO terminal_evidence(id,evidence) VALUES(?,?)")?
                    .execute(params![id, encoded])?;
                if decision == Decision::Halt {
                    return Ok(Change::Halt);
                }
                conn.prepare_cached("UPDATE admissions SET state='terminal' WHERE id=?")?
                    .execute([id])?;
                Ok(Change::Changed(true))
            }).await
        }).await
    }
}
