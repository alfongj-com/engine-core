//! Bounded group commit for operations already waiting on the same chain.
//!
//! Each caller remains an owned, drainable journal operation. Whichever obtains
//! the existing lane and serial lock can serve its peers. No timer, background
//! writer, extra connection, cached health result, or post-crash reply queue.
use super::*;
use std::collections::{HashMap, VecDeque};
use tokio::sync::oneshot;

const MAX_ROWS: usize = 64;
const MAX_BYTES: usize = 4 * 1024 * 1024;

pub(super) enum Change<T> {
    Unchanged(T),
    Changed(T),
    /// Append a contradictory terminal witness and durably stop *all* callers.
    Halt,
}

type Apply<T> = Box<dyn FnOnce(&Connection) -> Result<Change<T>> + Send>;
struct Entry<T> {
    rows: usize,
    bytes: usize,
    apply: Apply<T>,
    reply: oneshot::Sender<Result<T>>,
}

/// Separate queues for admission, preflight, broadcast and terminal decisions.
/// In particular, a later terminal decision cannot revoke an earlier grant
/// *inside* the transaction that first issues that grant.
pub(super) struct Group<T> {
    operation: &'static str,
    waiting: Mutex<HashMap<fairness::ChainScope, VecDeque<Entry<T>>>>,
}

impl<T: Send + 'static> Group<T> {
    pub(super) fn new(operation: &'static str) -> Self {
        Self {
            operation,
            waiting: Mutex::new(HashMap::new()),
        }
    }

    // Freeze the group before the first health observation. Even the last
    // member must be covered by a fresh Redis run/role/marker check.
    fn take(&self, chain: fairness::ChainScope) -> Vec<Entry<T>> {
        let mut queues = self.waiting.lock().expect("journal group lock poisoned");
        let Some(queue) = queues.get_mut(&chain) else {
            return Vec::new();
        };
        let (mut rows, mut bytes) = (0usize, 0usize);
        let mut entries = Vec::new();
        while let Some(next) = queue.front() {
            // A single legal record can exceed the packing target. It then
            // runs alone, subject to the independent record size limit.
            if !entries.is_empty()
                && (rows + next.rows > MAX_ROWS || bytes.saturating_add(next.bytes) > MAX_BYTES)
            {
                break;
            }
            rows += next.rows;
            bytes = bytes.saturating_add(next.bytes);
            entries.push(queue.pop_front().expect("checked queue front"));
        }
        if queue.is_empty() {
            queues.remove(&chain);
        }
        metrics::group(self.operation, rows);
        entries
    }

    /// Called strictly inside run_owned. A disconnected caller retains its
    /// registration (and admission permit) until the reply is resolved.
    pub(super) async fn submit(
        &self,
        journal: &RecoveryJournal,
        rows: usize,
        bytes: usize,
        apply: impl FnOnce(&Connection) -> Result<Change<T>> + Send + 'static,
    ) -> Result<T> {
        if !(1..=MAX_ROWS).contains(&rows) {
            return Err(RecoveryError::Invalid("invalid journal group size"));
        }
        let (reply, mut result) = oneshot::channel();
        let chain = fairness::current();
        self.waiting
            .lock()
            .expect("journal group lock poisoned")
            .entry(chain)
            .or_default()
            .push_back(Entry {
                rows,
                bytes,
                apply: Box::new(apply),
                reply,
            });
        loop {
            let _guard = tokio::select! {
                biased;
                answer = &mut result => return answer.map_err(|_| RecoveryError::Storage)?,
                guard = journal.serial_guard(self.operation) => guard,
            };
            // Lock acquisition and enqueue order can differ. Always serve a
            // bounded FIFO prefix and yield the lock before another turn.
            let entries = self.take(chain);
            if entries.is_empty() {
                continue;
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

    async fn execute(
        journal: &RecoveryJournal,
        operations: Vec<Apply<T>>,
    ) -> Result<Vec<Result<T>>> {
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
