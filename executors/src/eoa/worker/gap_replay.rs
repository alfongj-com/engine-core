//! Bounded replay of retained EOA wires after a nonce rollback or long stall.
//! Redis holds scheduling hints; the independent journal supplies the only wire.
use engine_core::{chain::Chain, recovery};
use serde::{Deserialize, Serialize};
use twmq::redis::AsyncCommands;

use super::{EoaExecutorStore, EoaExecutorWorker, EoaExecutorWorkerError, NONCE_STALL_LIMIT_MS};
use crate::eoa::{EoaTransactionRequest, store::SubmittedTransactionDehydrated};

const GAP_REPLAY_INTERVAL_MS: u64 = 5_000;
const GAP_REPLAY_NONCES: u64 = 32;

#[derive(Debug, Serialize, Deserialize)]
struct GapReplayState {
    /// Fixed at activation. New admissions never extend a recovery window.
    through_nonce: u64,
    latest_observed: u64,
    next_at: u64,
}

fn invalid(message: impl std::fmt::Display) -> EoaExecutorWorkerError {
    crate::recovery::eoa_required(message)
}

impl<C: Chain> EoaExecutorWorker<C> {
    pub(super) fn gap_replay_key(&self) -> String {
        format!("{}:gap_replay", self.store.eoa_health_key_name())
    }

    #[cfg(test)]
    pub(super) async fn replay_submitted_gap(
        &self,
        latest: u64,
        cached_high_water: u64,
    ) -> Result<(), EoaExecutorWorkerError> {
        self.replay_submitted_gap_with_cache(latest, cached_high_water, None, &mut None)
            .await
    }

    pub(super) async fn replay_submitted_gap_with_cache(
        &self,
        latest: u64,
        cached_high_water: u64,
        prefetched_state: Option<Option<String>>,
        cached_health: &mut Option<crate::eoa::store::EoaHealth>,
    ) -> Result<(), EoaExecutorWorkerError> {
        let Some(journal) = recovery::global() else {
            return Ok(());
        };
        let key = self.gap_replay_key();
        let mut redis = self.store.redis.clone();
        let stored: Option<String> = match prefetched_state {
            Some(stored) => stored,
            None => redis.get(&key).await.map_err(invalid)?,
        };
        let now = EoaExecutorStore::now();
        let mut state = match stored {
            Some(encoded) => serde_json::from_str::<GapReplayState>(&encoded).map_err(invalid)?,
            None => {
                let health = match cached_health.as_ref() {
                    Some(h) => h,
                    None => {
                        let loaded = self.get_eoa_health().await?;
                        cached_health.insert(loaded)
                    }
                };
                let rollback = latest < cached_high_water;
                let stalled =
                    now.saturating_sub(health.last_nonce_movement_at) >= NONCE_STALL_LIMIT_MS;
                if !rollback && !stalled {
                    return Ok(());
                }
                let highest = self
                    .store
                    .get_highest_submitted_nonce_tranasactions()
                    .await?;
                let Some(highest) = highest.first() else {
                    return Ok(());
                };
                let through_nonce = highest
                    .nonce
                    .checked_add(1)
                    .ok_or_else(|| invalid("Gap recovery nonce overflow"))?;
                if latest >= through_nonce {
                    return Ok(());
                }
                GapReplayState {
                    through_nonce,
                    latest_observed: latest,
                    next_at: 0,
                }
            }
        };
        if latest >= state.through_nonce {
            let _: () = self
                .store
                .with_lock_check(|pipe| {
                    pipe.del(&key);
                })
                .await?;
            return Ok(());
        }
        // Actual observed nonce progress, never an ambiguous send response,
        // refreshes the gas-bump clock while the high-water floor is retained.
        let health_update = if latest > state.latest_observed {
            let health = match cached_health.as_mut() {
                Some(h) => h,
                None => {
                    let loaded = self.get_eoa_health().await?;
                    cached_health.insert(loaded)
                }
            };
            health.last_nonce_movement_at = now;
            state.latest_observed = latest;
            Some(serde_json::to_string(health).map_err(invalid)?)
        } else {
            None
        };
        let should_replay = now >= state.next_at;
        if should_replay {
            // Reserve the cooldown before any RPC. A crash/error consumes this
            // round; a reclaimed worker observes the same persisted deadline.
            state.next_at = now.saturating_add(GAP_REPLAY_INTERVAL_MS);
        }
        let encoded = if health_update.is_some() || should_replay {
            let encoded = serde_json::to_string(&state).map_err(invalid)?;
            let health_key = self.store.eoa_health_key_name();
            let _: () = self
                .store
                .with_lock_check(|pipe| {
                    if let Some(ref health_json) = health_update {
                        pipe.set(&health_key, health_json);
                    }
                    pipe.set(&key, &encoded);
                })
                .await?;
            encoded
        } else {
            return Ok(());
        };
        if !should_replay {
            return Ok(());
        }
        crate::finality::check_continuity(&self.chain)
            .await
            .map_err(crate::recovery::eoa_error)?;
        let end = latest
            .saturating_add(GAP_REPLAY_NONCES)
            .min(state.through_nonce);
        for nonce in latest..end {
            // One member is enough to identify this nonce's intent. The durable
            // replay key below detects Redis ID/nonce substitution. LIMIT keeps
            // replacement histories from expanding this read without bound.
            let rows: Vec<(String, u64)> = twmq::redis::cmd("ZRANGEBYSCORE")
                .arg(self.store.submitted_transactions_zset_name())
                .arg(nonce)
                .arg(nonce)
                .arg("WITHSCORES")
                .arg("LIMIT")
                .arg(0)
                .arg(1)
                .query_async(&mut redis)
                .await
                .map_err(invalid)?;
            let members = SubmittedTransactionDehydrated::from_redis_strings(&rows);
            let Some(member) = members.first() else {
                break;
            };
            if member.nonce != nonce {
                return Err(invalid("Gap recovery index changed"));
            }
            let noop = member.transaction_id == crate::eoa::store::NO_OP_TRANSACTION_ID;
            let expected_key = format!("evm:{}:{:#x}:{nonce}", self.chain_id, self.eoa);
            let noop_id;
            let (kind, id, attempt) = if noop {
                noop_id = format!("__engine_noop:{}:{:#x}:{nonce}", self.chain_id, self.eoa);
                (
                    "eoa_noop",
                    noop_id.as_str(),
                    journal.latest_noop_attempt(&noop_id, &expected_key).await,
                )
            } else {
                let id = member.transaction_id.as_str();
                (
                    "eoa",
                    id,
                    journal.latest_eoa_attempt(id, &expected_key).await,
                )
            };
            let Some(attempt) = attempt.map_err(crate::recovery::eoa_journal_error)? else {
                break;
            };
            let signed = crate::recovery::decode_retained_evm(&attempt, nonce)?;
            let saved_hash = *signed.hash();
            crate::finality::validate_eoa_confirmation(
                kind,
                id,
                self.chain_id,
                self.eoa,
                nonce,
                saved_hash,
            )
            .await
            .map_err(crate::recovery::eoa_error)?;
            // Owner validation and journal authorization are deliberately fresh
            // for each send. Losing a lease can leave at most an already
            // authorized in-flight call; it can only carry this recorded wire.
            let _: () = self
                .store
                .with_lock_check(|pipe| {
                    pipe.set(&key, &encoded);
                })
                .await?;
            if noop {
                if member.transaction_hash != saved_hash.to_string() {
                    return Err(invalid("NOOP projection disagrees with retained identity"));
                }
                self.authorize_while_owned(crate::recovery::before_noop(
                    id,
                    self.chain_id,
                    self.eoa,
                    &signed,
                ))
                .await?;
            } else {
                let admission = journal
                    .admission(kind, id)
                    .await
                    .map_err(crate::recovery::eoa_journal_error)?
                    .ok_or_else(|| invalid("Gap recovery admission disappeared"))?;
                let request: EoaTransactionRequest =
                    serde_json::from_value(admission.payload).map_err(invalid)?;
                if request.transaction_id != id {
                    return Err(invalid("Gap recovery identity is inconsistent"));
                }
                self.authorize_while_owned(crate::recovery::before_eoa(&request, &signed))
                    .await?;
                if member.transaction_hash != saved_hash.to_string() {
                    // A crash after authorizing a bump may leave only an
                    // older hash in Redis. Restore receipt visibility before
                    // dispatch. An existing member is an idempotent no-op.
                    self.store
                        .add_gas_bump_attempt(
                            &SubmittedTransactionDehydrated {
                                nonce,
                                transaction_id: id.to_owned(),
                                transaction_hash: saved_hash.to_string(),
                                queued_at: member.queued_at,
                                submitted_at: now,
                            },
                            signed.clone(),
                        )
                        .await?;
                }
            }
            match self.broadcast_signed(signed).await {
                Ok(()) => {}
                Err(error) => {
                    tracing::warn!(nonce, error = %engine_core::error::rpc_error_diagnostic(&error),
                        "Gap replay response unknown; preserving wire and cooldown");
                    break; // Includes already-known: retry later, never reinterpret as proof.
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "gap_replay_tests.rs"]
mod tests;
