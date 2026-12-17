//! Replay ownership, pre-sign checks and exact wire persistence. The same SQL
//! predicates apply to a singleton, a concurrent group and an ordered EOA range.
use super::*;

/// A validated encoding, not permission to send. No Debug: the payload may
/// contain credentials and the wire can be replayable.
pub struct Broadcast {
    kind: String,
    id: String,
    key: String,
    payload: Option<ExactPayload>,
    encoded: String,
    digest: String,
}

struct ExactPayload {
    encoded: String,
    fingerprint: String,
}

impl ExactPayload {
    fn new(kind: &str, payload: &Value) -> Result<Self> {
        let encoded = canonical(payload)?;
        let fingerprint = if fingerprint_skip_key(kind).is_none() {
            hash_canonical_fingerprint(kind, &encoded)
        } else {
            admission_fingerprint(kind, payload)?
        };
        Ok(Self {
            encoded,
            fingerprint,
        })
    }

    fn check(&self, conn: &Connection, record: &AdmissionMeta) -> Result<()> {
        if record.fingerprint != self.fingerprint {
            return Err(RecoveryError::Conflict);
        }
        // The journal stores canonical JSON. Compare the complete encoding,
        // including generated fields excluded from retry fingerprints.
        let same: bool = conn
            .prepare_cached("SELECT payload=? FROM admissions WHERE id=?")?
            .query_row(params![self.encoded, record.id], |row| row.get(0))?;
        if !same {
            return Err(RecoveryError::Conflict);
        }
        Ok(())
    }
}

fn check_binding(
    conn: &Connection,
    kind: &str,
    id: &str,
    key: &str,
    payload: Option<&ExactPayload>,
) -> Result<AdmissionMeta> {
    let record = lookup_meta(conn, id)?
        .ok_or(RecoveryError::RecoveryRequired("untracked signing intent"))?;
    if record.kind != kind || record.replay_key.as_ref().is_some_and(|old| old != key) {
        return Err(RecoveryError::Conflict);
    }
    if record
        .state
        .phase(record.replay_key.is_some())
        .decide(Action::Prepare)
        != Decision::Reuse
    {
        return Err(RecoveryError::RecoveryRequired(
            "transaction is terminal or quarantined",
        ));
    }
    if let Some(payload) = payload {
        payload.check(conn, &record)?;
    }
    let owner: Option<String> = conn
        .prepare_cached("SELECT id FROM admissions WHERE replay_key=?")?
        .query_row([key], |row| row.get(0))
        .optional()?;
    if owner.as_ref().is_some_and(|owner| owner != id) {
        return Err(RecoveryError::Conflict);
    }
    if kind != "solana" {
        let chain = key
            .split(':')
            .nth(1)
            .ok_or(RecoveryError::Invalid("missing replay chain"))?;
        ensure_chain_not_halted(conn, chain)?;
    }
    Ok(record)
}

impl Broadcast {
    pub fn new(
        kind: &str,
        id: &str,
        replay_key: &str,
        admitted_payload: &Value,
        attempt: Value,
    ) -> Result<Self> {
        let mut request = Self::wire(kind, id, replay_key, attempt)?;
        request.payload = Some(ExactPayload::new(kind, admitted_payload)?);
        Ok(request)
    }

    fn wire(kind: &str, id: &str, replay_key: &str, attempt: Value) -> Result<Self> {
        identity(kind, id)?;
        validate_replay_key(kind, replay_key)?;
        let encoded = canonical(&attempt)?;
        let digest = format!("{:x}", Sha256::digest(encoded.as_bytes()));
        Ok(Self {
            kind: kind.to_owned(),
            id: id.to_owned(),
            key: replay_key.to_owned(),
            payload: None,
            encoded,
            digest,
        })
    }

    fn bytes(&self) -> usize {
        self.encoded.len() + self.payload.as_ref().map_or(0, |p| p.encoded.len())
    }

    fn bind(self, conn: &Connection) -> Result<bool> {
        let Self {
            kind,
            id,
            key,
            payload,
            encoded,
            digest,
        } = self;
        let record = check_binding(conn, &kind, &id, &key, payload.as_ref())?;
        if kind == "solana" && solana_projection::recovery_mode(conn, &id)? {
            return Err(RecoveryError::RecoveryRequired(
                "restored Solana intent requires a durable recovery broadcast claim",
            ));
        }
        let existing: Option<(String, String)> = conn
            .prepare_cached("SELECT replay_key,payload FROM attempts WHERE id=? AND digest=?")?
            .query_row(params![id, digest], |row| Ok((row.get(0)?, row.get(1)?)))
            .optional()?;
        if let Some((stored_key, stored_payload)) = &existing
            && (stored_key != &key || stored_payload != &encoded || record.replay_key.is_none())
        {
            return Err(RecoveryError::Storage);
        }
        let phase = record.state.phase(record.replay_key.is_some());
        match phase.decide(Action::Authorize {
            known: existing.is_some(),
            // Only EVM families may replace a wire within one replay key.
            replaceable: kind != "solana",
        }) {
            Decision::Reuse => return Ok(false),
            Decision::Write(Phase::Bound) => {}
            _ => return Err(RecoveryError::Conflict),
        }
        // Bind only one NOOP identity. For a user transaction cap distinct
        // replacements inside the same SQLite transaction as the grant. The
        // fresh path has no prior history and avoids the additional query.
        if record.replay_key.is_some() {
            if kind == "eoa_noop" {
                return Err(RecoveryError::Conflict);
            }
            if kind == "eoa" {
                let (count, used): (i64, i64) = conn
                    .prepare_cached(
                        "SELECT COUNT(*), COALESCE(SUM(length(CAST(payload AS BLOB))),0) +
                     (SELECT length(CAST(payload AS BLOB)) FROM admissions WHERE id=?1)
                     FROM (SELECT payload FROM attempts WHERE id=?1 LIMIT ?2)",
                    )?
                    .query_row(params![id, MAX_REBUILD_ATTEMPTS as i64], |row| {
                        Ok((row.get(0)?, row.get(1)?))
                    })?;
                if count >= MAX_REBUILD_ATTEMPTS as i64
                    || used > (MAX_REBUILD_BYTES - encoded.len()) as i64
                {
                    return Err(RecoveryError::Conflict);
                }
            }
        }
        conn.prepare_cached("UPDATE admissions SET replay_key=? WHERE id=?")?
            .execute(params![key, id])?;
        conn.prepare_cached("INSERT INTO attempts(id,replay_key,digest,payload) VALUES(?,?,?,?)")?
            .execute(params![id, key, digest, encoded])?;
        Ok(true)
    }
}

impl RecoveryJournal {
    /// Pre-sign checks have no authority to emit a transaction. Every
    /// predicate is evaluated again at the durable broadcast boundary.
    pub async fn validate_replay_binding(
        self: &Arc<Self>,
        kind: &str,
        id: &str,
        replay_key: &str,
    ) -> Result<()> {
        self.preflight(kind, id, replay_key, None).await
    }

    pub async fn validate_eoa_preparation(
        self: &Arc<Self>,
        id: &str,
        replay_key: &str,
        payload: &Value,
    ) -> Result<()> {
        self.preflight(
            "eoa",
            id,
            replay_key,
            Some(ExactPayload::new("eoa", payload)?),
        )
        .await
    }

    async fn preflight(
        self: &Arc<Self>,
        kind: &str,
        id: &str,
        replay_key: &str,
        payload: Option<ExactPayload>,
    ) -> Result<()> {
        identity(kind, id)?;
        validate_replay_key(kind, replay_key)?;
        let (kind, id, key) = (kind.to_owned(), id.to_owned(), replay_key.to_owned());
        let bytes = payload.as_ref().map_or(0, |p| p.encoded.len());
        self.run_owned(move |journal| async move {
            journal
                .group
                .submit(
                    &journal,
                    Operation::Preflight(id.clone()),
                    bytes,
                    move |conn| {
                        check_binding(conn, &kind, &id, &key, payload.as_ref())?;
                        Ok(Change::Unchanged(()))
                    },
                )
                .await
        })
        .await
    }

    /// Commit an exact attempted wire before network I/O. A committed record
    /// is conservatively possibly broadcast even if the process dies before send.
    pub async fn before_broadcast(
        self: &Arc<Self>,
        kind: &str,
        id: &str,
        replay_key: &str,
        attempt: Value,
    ) -> Result<()> {
        self.before_broadcast_batch(vec![Broadcast::wire(kind, id, replay_key, attempt)?])
            .await
    }

    /// One all-or-nothing caller decision. A conflict in even the final member
    /// rolls back this caller's entire prefix, independently of other callers.
    pub async fn before_broadcast_batch(self: &Arc<Self>, requests: Vec<Broadcast>) -> Result<()> {
        let bytes = requests
            .iter()
            .fold(0usize, |n, r| n.saturating_add(r.bytes()));
        self.run_owned(move |journal| async move {
            journal
                .group
                .submit(
                    &journal,
                    Operation::Broadcast(requests.iter().map(|r| r.id.clone()).collect()),
                    bytes,
                    move |conn| {
                        let mut changed = false;
                        for request in requests {
                            changed |= request.bind(conn)?;
                        }
                        Ok(if changed {
                            Change::Changed(())
                        } else {
                            Change::Unchanged(())
                        })
                    },
                )
                .await
        })
        .await
    }
}
