//! Bounded group commit for operations already waiting for the journal.
//!
//! Each caller remains an owned, drainable journal operation. Whichever obtains
//! the existing lane and serial lock can serve its peers. No timer, background
//! writer, extra connection, cached health result, or post-crash reply queue.
use super::*;
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    ops::Bound::{Excluded, Unbounded},
};
use tokio::sync::oneshot;

#[cfg(test)]
use policy::MAX_BYTES;
use policy::MAX_CALL_ROWS;

pub(super) enum Change<T> {
    Unchanged(T),
    Changed(T),
    /// Append a contradictory terminal witness and durably stop *all* callers.
    Halt,
}

/// Distinct phases or scopes may share a disk flush only for disjoint IDs. In
/// particular a later terminal write cannot revoke an earlier wire grant
/// inside the same authority transaction. Same-phase duplicates still see
/// earlier savepoints, including attempts competing for the same replay key.
pub(super) enum Operation {
    Admission(String),
    Preflight(String),
    Broadcast(Vec<String>),
    Terminal(String),
    Failure(String),
    Checkpoint(String),
}

impl Operation {
    fn ids(&self) -> &[String] {
        match self {
            Self::Admission(id)
            | Self::Preflight(id)
            | Self::Terminal(id)
            | Self::Failure(id)
            | Self::Checkpoint(id) => std::slice::from_ref(id),
            Self::Broadcast(ids) => ids,
        }
    }

    fn label(&self) -> &'static str {
        match self {
            Self::Admission(_) => "admission",
            Self::Preflight(_) => "replay_validation",
            Self::Broadcast(_) => "broadcast",
            Self::Terminal(_) => "terminal",
            Self::Failure(_) => "preparation_failure",
            Self::Checkpoint(_) => "chain_checkpoint",
        }
    }
}

type Apply = Box<dyn FnOnce(&Connection) -> Result<Change<()>> + Send>;
struct Entry {
    operation: Operation,
    bytes: usize,
    apply: Apply,
    reply: oneshot::Sender<Result<()>>,
}

#[derive(Default)]
pub(super) struct Group {
    waiting: Mutex<BTreeMap<fairness::ChainScope, VecDeque<Entry>>>,
}

impl Group {
    // Freeze the group before the first health observation. Even the last
    // member must be covered by a fresh Redis run/role/marker check.
    fn take(&self, chain: fairness::ChainScope) -> Vec<Entry> {
        let mut queues = self.waiting.lock().expect("journal group lock poisoned");
        let Some(queue) = queues.get(&chain) else {
            return Vec::new();
        };
        let mut label = queue[0].operation.label();
        // Always give the permit holder its full turn first. Spend unused
        // capacity on one adjacent waiting scope, wrapping at the end. A
        // peer never has to join a group in order to get its own turn.
        let neighbor = match chain {
            fairness::ChainScope::Unknown => None,
            _ => queues
                .range((Excluded(chain), Unbounded))
                .chain(queues.range(..chain))
                .find(|(key, _)| **key != fairness::ChainScope::Unknown)
                .map(|(&key, q)| (key, q)),
        };
        let (mut rows, mut bytes) = (0usize, 0usize);
        let mut phases = HashMap::new();
        let mut prefixes = [None; 2];
        for ((scope, queue), slot) in std::iter::once((chain, queue))
            .chain(neighbor)
            .zip(&mut prefixes)
        {
            let mut count = 0;
            for next in queue {
                let ids = next.operation.ids();
                if !policy::fits(rows, bytes, ids.len(), next.bytes) {
                    break;
                }
                let phase = (scope, std::mem::discriminant(&next.operation));
                if ids
                    .iter()
                    .any(|id| phases.get(id).is_some_and(|prev| *prev != phase))
                {
                    break;
                }
                for id in ids {
                    phases.insert(id, phase);
                }
                if label != next.operation.label() {
                    label = "mixed";
                }
                rows += ids.len();
                bytes = bytes.saturating_add(next.bytes);
                count += 1;
            }
            *slot = Some((scope, count));
        }
        let mut entries = Vec::with_capacity(prefixes.iter().flatten().map(|(_, n)| n).sum());
        for (scope, count) in prefixes.into_iter().flatten() {
            let queue = queues.get_mut(&scope).expect("selected queue");
            entries.extend(queue.drain(..count));
            if queue.is_empty() {
                queues.remove(&scope);
            }
        }
        drop(queues);
        metrics::group(label, rows);
        entries
    }

    /// Called strictly inside run_owned. A disconnected caller retains its
    /// registration (and admission permit) until the reply is resolved.
    pub(super) async fn submit<T: Send + Sync + 'static>(
        &self,
        journal: &RecoveryJournal,
        operation: Operation,
        bytes: usize,
        apply: impl FnOnce(&Connection) -> Result<Change<T>> + Send + 'static,
    ) -> Result<T> {
        if !(1..=MAX_CALL_ROWS).contains(&operation.ids().len()) {
            return Err(RecoveryError::Invalid("invalid journal group size"));
        }
        let label = operation.label();
        // Keep each typed return value private until the common durability
        // barrier grants it. The blocking closure is its only writer.
        let value = Arc::new(OnceLock::new());
        let staged = value.clone();
        let apply = Box::new(move |conn: &Connection| {
            let (changed, answer) = match apply(conn)? {
                Change::Changed(answer) => (true, answer),
                Change::Unchanged(answer) => (false, answer),
                Change::Halt => return Ok(Change::Halt),
            };
            staged.set(answer).map_err(|_| RecoveryError::Storage)?;
            Ok(if changed {
                Change::Changed(())
            } else {
                Change::Unchanged(())
            })
        });
        let (reply, mut result) = oneshot::channel();
        let chain = fairness::current();
        self.waiting
            .lock()
            .expect("journal group lock poisoned")
            .entry(chain)
            .or_default()
            .push_back(Entry {
                operation,
                bytes,
                apply,
                reply,
            });
        loop {
            let _guard = tokio::select! {
                biased;
                answer = &mut result => {
                    answer.map_err(|_| RecoveryError::Storage)??;
                    return Arc::into_inner(value).and_then(OnceLock::into_inner).ok_or(RecoveryError::Storage);
                }
                guard = async {
                    let lane = journal.lane_permit(label).await;
                    journal.serial_guard_with_lane("group", lane).await
                } => guard,
            };
            // Lock acquisition and enqueue order can differ. Always serve a
            // bounded FIFO prefix and yield the lock before another turn.
            let mut entries = self.take(chain);
            if entries.is_empty() {
                continue;
            }
            // Only terminals can return Change::Halt. Validate them before
            // staging unrelated grants so a contradiction can commit both
            // witnesses without consuming another caller's nonce. take()
            // excludes any other phase of a terminal's ID. The stable order
            // preserves the first witness and the order within each phase.
            if entries
                .iter()
                .skip(1)
                .any(|e| matches!(e.operation, Operation::Terminal(_)))
            {
                entries.sort_by_key(|e| !matches!(e.operation, Operation::Terminal(_)));
            }
            let (operations, replies): (Vec<_>, Vec<_>) = entries
                .into_iter()
                .map(|entry| (entry.apply, entry.reply))
                .unzip();
            // Keep senders here, outside blocking SQLite work. No individual
            // success escapes before FULL commit, CAS, FULL ack and recheck.
            match Self::execute(journal, operations).await {
                Ok(results) => {
                    for (reply, value) in replies.into_iter().zip(results) {
                        let _ = reply.send(value);
                    }
                }
                Err(error) => {
                    for reply in replies {
                        let _ = reply.send(Err(error.clone()));
                    }
                }
            }
        }
    }

    async fn execute(journal: &RecoveryJournal, operations: Vec<Apply>) -> Result<Vec<Result<()>>> {
        journal.healthy_locked().await?;
        let result = journal.db(move |conn| {
            let mut tx = conn.transaction()?;
            let mut answers = Vec::with_capacity(operations.len());
            let mut changed = false;
            for operation in operations {
                // Intra-group reads see earlier successful writes. A rejected
                // range must roll back even a partially staged prefix. Any
                // SQLite error aborts the entire group and trips the storage gate.
                let item = tx.savepoint()?;
                let answer = match operation(&item) {
                    Ok(Change::Unchanged(value)) => {
                        item.finish()?;
                        Ok(value)
                    }
                    Ok(Change::Changed(value)) => {
                        item.commit()?;
                        changed = true;
                        Ok(value)
                    }
                    Ok(Change::Halt) => {
                        item.commit()?;
                        if changed {
                            // Retain the pending witness for any preceding new
                            // terminals. The durable halt bars acknowledgment.
                            advance(&tx)?;
                        }
                        tx.execute(
                            "UPDATE control SET halted=1,reason='terminal evidence conflict' WHERE singleton=1",
                            [],
                        )?;
                        // A halt is durable even if Redis is lost. As with a
                        // singleton conflict, no publication can clear this fence.
                        commit_transaction(tx)?;
                        return Ok(None);
                    }
                    Err(RecoveryError::Storage) => return Err(RecoveryError::Storage),
                    Err(error) => {
                        item.finish()?;
                        Err(error)
                    }
                };
                answers.push(answer);
            }
            let transition = if changed {
                let transition = advance(&tx)?;
                commit_transaction(tx)?;
                Some(transition)
            } else {
                tx.rollback()?;
                None
            };
            Ok(Some((answers, transition)))
        }).await;
        let Some((answers, transition)) = journal.storage_result(result).await? else {
            journal.failed.store(true, Ordering::SeqCst);
            return Err(RecoveryError::RecoveryRequired(
                "terminal evidence conflict",
            ));
        };
        if let Some(transition) = transition {
            journal.mirror(transition).await?;
        }
        Ok(answers)
    }
}

#[cfg(test)]
#[path = "group_tests.rs"]
pub(super) mod tests;
