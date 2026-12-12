//! One exact, durable Redis checkpoint transition. This is not a queue outbox:
//! repairing the marker never enqueues work or revives a crashed caller's permit.
use super::{Control, RecoveryError, Result, SCHEMA, commit_transaction, control};
use rusqlite::{Connection, OptionalExtension, params};

pub(super) const TABLE_SQL: &str = "
    CREATE TABLE projection_pending(
        singleton INTEGER PRIMARY KEY CHECK(singleton=1),
        previous_token TEXT NOT NULL,
        target_token TEXT NOT NULL,
        redis_key TEXT NOT NULL,
        run_id TEXT NOT NULL
    );
";

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub(super) struct PendingUpdate {
    pub previous_token: String,
    pub target_token: String,
    pub redis_key: String,
    pub run_id: String,
}

impl PendingUpdate {
    fn between(previous: &Control, target: &Control) -> Self {
        Self {
            previous_token: previous.token(),
            target_token: target.token(),
            redis_key: target.key(),
            run_id: target.run_id.clone(),
        }
    }

    fn validate(&self, current: &Control) -> Result<()> {
        if !(2..=SCHEMA).contains(&current.schema)
            || self.run_id != current.run_id
            || self.redis_key != current.key()
            || self.target_token != current.token()
        {
            return Err(RecoveryError::Storage);
        }
        let sequential = current.checkpoint > 0
            && self.previous_token == current.token_for(current.schema, current.checkpoint - 1);
        let migration = !sequential
            && (1..current.schema)
                .any(|schema| self.previous_token == current.token_for(schema, current.checkpoint));
        if !(sequential || migration) {
            return Err(RecoveryError::Storage);
        }
        Ok(())
    }
}

pub(super) fn load(conn: &Connection, current: &Control) -> Result<Option<PendingUpdate>> {
    if current.schema == 1 {
        return Ok(None);
    }
    let mut stmt = conn.prepare_cached(
        "SELECT previous_token,target_token,redis_key,run_id FROM projection_pending WHERE singleton=1",
    )?;
    let pending = stmt
        .query_row([], |r| {
            Ok(PendingUpdate {
                previous_token: r.get(0)?,
                target_token: r.get(1)?,
                redis_key: r.get(2)?,
                run_id: r.get(3)?,
            })
        })
        .optional()?;
    if let Some(pending) = &pending {
        pending.validate(current)?;
    }
    Ok(pending)
}

/// Caller must be inside the same SQLite transaction as the authority mutation.
pub(super) fn record(
    conn: &Connection,
    previous: &Control,
    target: &Control,
) -> Result<PendingUpdate> {
    let pending = PendingUpdate::between(previous, target);
    pending.validate(target)?;
    conn.prepare_cached("INSERT INTO projection_pending VALUES(1,?,?,?,?)")?
        .execute(params![
            pending.previous_token,
            pending.target_token,
            pending.redis_key,
            pending.run_id
        ])?;
    Ok(pending)
}

/// Called only after observing the exact legacy marker under exclusive ownership.
/// The schema bump excludes old binaries even when Redis already has the target.
pub(super) fn migrate(conn: &mut Connection) -> Result<()> {
    let old = control(conn)?;
    if old.schema == SCHEMA {
        return Ok(());
    }
    if !matches!(old.schema, 1 | 2) || old.halted || load(conn, &old)?.is_some() {
        return Err(RecoveryError::RecoveryRequired(
            "legacy journal is not healthy",
        ));
    }
    let tx = conn.transaction()?;
    if old.schema == 1 {
        tx.execute_batch(TABLE_SQL)?;
    }
    tx.execute_batch(super::solana_projection::TABLE_SQL)?;
    tx.execute(
        "UPDATE control SET schema_version=? WHERE singleton=1",
        [SCHEMA],
    )?;
    let new = control(&tx)?;
    let _ = record(&tx, &old, &new)?;
    commit_transaction(tx)
}

/// The final FULL commit is the permission boundary. A canceled caller never
/// reconstructs its permission; subsequent health checks may finish this write.
pub(super) fn acknowledge(conn: &mut Connection, expected: &PendingUpdate) -> Result<()> {
    let _timer = super::metrics::timer("checkpoint", "sql_ack");
    let tx = conn.transaction()?;
    let current = control(&tx)?;
    expected.validate(&current)?;
    if current.halted || load(&tx, &current)?.as_ref() != Some(expected) {
        return Err(RecoveryError::RecoveryRequired(
            "pending checkpoint changed before acknowledgement",
        ));
    }
    remove_exact(&tx, expected)?;
    commit_transaction(tx)
}

/// Caller revalidates the pending record and owns the surrounding transaction.
pub(super) fn remove_exact(conn: &Connection, expected: &PendingUpdate) -> Result<()> {
    let changed = conn
        .prepare_cached(
            "DELETE FROM projection_pending WHERE singleton=1 AND previous_token=? AND target_token=? AND redis_key=? AND run_id=?",
        )?
        .execute(params![
            expected.previous_token,
            expected.target_token,
            expected.redis_key,
            expected.run_id
        ])?;
    if changed != 1 {
        return Err(RecoveryError::Storage);
    }
    Ok(())
}
