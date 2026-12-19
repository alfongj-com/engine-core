//! Opt-in, pre-signature pricing. None of the caches confer dispatch authority.
use super::{
    landing_policy::{self as policy, Budget, Feedback, RecentBid, Stalls},
    worker::{SolanaExecutorJobData, instruction_transaction},
};
use engine_core::execution_options::solana::{SolanaChainId, SolanaPriorityFee};
use engine_solana_core::{SolanaInstructionData, transaction::SolanaTransactionInput};
use moka::future::Cache;
use solana_commitment_config::CommitmentConfig;
use solana_hash::Hash;
use solana_pubkey::Pubkey;
use solana_rpc_client::nonblocking::rpc_client::RpcClient;
use solana_rpc_client_api::{config::RpcSimulateTransactionConfig, response::RpcPrioritizationFee};
use solana_signature::Signature;
use solana_transaction::versioned::VersionedTransaction;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

fn validate(
    instructions: &[SolanaInstructionData],
    limit: Option<u32>,
    target_slots: u8,
) -> Result<(), &'static str> {
    if !(1..=32).contains(&target_slots) {
        return Err("priorityFee.targetSlots must be between 1 and 32");
    }
    if limit.is_some_and(|n| !policy::valid_limit(n)) {
        return Err("Adaptive computeUnitLimit must be between 1 and 1400000");
    }
    if instructions
        .iter()
        .any(|ix| solana_compute_budget_interface::check_id(&ix.program_id))
    {
        return Err("Adaptive pricing owns the compute budget. Remove ComputeBudget instructions");
    }
    Ok(())
}

// Memo execution costs grow with each byte. Keep the entire ID, use a
// disjoint namespace, and leave all pre-existing modes byte-compatible.
fn adaptive_transaction(
    instructions: &[SolanaInstructionData],
    id: &str,
    budget: Budget,
    price: u64,
) -> engine_solana_core::SolanaTransaction {
    super::worker::transaction_with_memo(
        instructions,
        format!("ec:{id}"),
        budget.data,
        Some(budget.units),
        Some(price),
    )
}

/// Admission reserves the exact space for all budget instructions and the ID
/// memo, even before the CU price and simulation result are known.
pub fn preflight_instructions(
    instructions: &[SolanaInstructionData],
    id: &str,
    payer: Pubkey,
    limit: Option<u32>,
    fee: Option<SolanaPriorityFee>,
) -> Result<VersionedTransaction, String> {
    let tx = match fee {
        Some(SolanaPriorityFee::Adaptive { target_slots, .. }) => {
            validate(instructions, limit, target_slots)?;
            adaptive_transaction(instructions, id, Budget::probe(limit), 0)
        }
        Some(SolanaPriorityFee::Percentile { percentile }) if percentile > 100 => {
            return Err("priorityFee.percentile must be at most 100".into());
        }
        _ => instruction_transaction(instructions, id, limit, fee.map(|_| 0)),
    };
    let compiled = tx
        .to_versioned_transaction(payer, Hash::default())
        .map_err(|e| e.to_string())?;
    if matches!(fee, Some(SolanaPriorityFee::Adaptive { .. })) && compiled.signatures.len() != 1 {
        return Err("Adaptive instructions require the payer as the only signer".into());
    }
    Ok(compiled)
}

/// Reject a correctly signed but out-of-policy wire even on journal restore.
/// Recompile with the actual quoted fields to bind every instruction, the payer,
/// memo, budget program, account list and absence of extra instructions.
pub(super) fn matches_request(job: &SolanaExecutorJobData, tx: &VersionedTransaction) -> bool {
    let options = &job.transaction.execution_options;
    let Some(SolanaPriorityFee::Adaptive {
        target_slots,
        max_lamports,
    }) = options.priority_fee
    else {
        return true;
    };
    let SolanaTransactionInput::Instructions(input) = &job.transaction.input else {
        return false;
    };
    let [limit_ix, price_ix, ..] = tx.message.instructions() else {
        return false;
    };
    // V0 SetComputeUnitLimit and SetComputeUnitPrice use fixed-width LE values.
    let (Some(units), Some(price)) = (
        limit_ix
            .data
            .strip_prefix(&[2])
            .and_then(|bytes| bytes.try_into().ok())
            .map(u32::from_le_bytes),
        price_ix
            .data
            .strip_prefix(&[3])
            .and_then(|bytes| bytes.try_into().ok())
            .map(u64::from_le_bytes),
    ) else {
        return false;
    };
    let data = if options.compute_unit_limit.is_none() {
        tx.message
            .instructions()
            .get(2)
            .and_then(|ix| ix.data.strip_prefix(&[4]))
            .and_then(|bytes| bytes.try_into().ok())
            .map(u32::from_le_bytes)
    } else {
        None
    };
    let budget = Budget { units, data };
    validate(
        &input.instructions,
        options.compute_unit_limit,
        target_slots,
    )
    .is_ok()
        && budget.valid_data(options.compute_unit_limit)
        && policy::permitted(units, price, max_lamports, options.compute_unit_limit)
        && adaptive_transaction(&input.instructions, &job.transaction_id, budget, price)
            .to_versioned_transaction(options.signer_address, *tx.message.recent_blockhash())
            .is_ok_and(|expected| expected.message == tx.message)
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct Market(SolanaChainId, Vec<Pubkey>);

impl Market {
    fn from_message(chain: SolanaChainId, tx: &VersionedTransaction) -> Self {
        // A compiled v0 message merges duplicate metas and includes the chosen
        // pool payer even when the program never mentions it as an account.
        let mut accounts: Vec<_> = tx
            .message
            .static_account_keys()
            .iter()
            .enumerate()
            .filter(|(i, _)| tx.message.is_maybe_writable(*i, None))
            .map(|(_, key)| *key)
            .collect();
        accounts.sort_unstable();
        Self(chain, accounts)
    }
}

// Reuse simulations only for canonical native transfers. State-dependent
// programs always get an individual simulation unless given a numeric limit.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct Transfer(SolanaChainId, Pubkey, Pubkey, [u8; 12], usize);

fn transfer_key(
    job: &SolanaExecutorJobData,
    instructions: &[SolanaInstructionData],
) -> Option<Transfer> {
    let [ix] = instructions else { return None };
    let [from, to] = ix.accounts.as_slice() else {
        return None;
    };
    let options = &job.transaction.execution_options;
    let data: [u8; 12] = ix.get_data_bytes().ok()?.try_into().ok()?;
    (ix.program_id == Pubkey::default()
        && data[..4] == 2u32.to_le_bytes()
        && from.pubkey == options.signer_address
        && from.pubkey != to.pubkey
        && from.is_signer
        && from.is_writable
        && !to.is_signer
        && to.is_writable
        && job.transaction_id.is_ascii())
    .then_some(Transfer(
        options.chain_id,
        from.pubkey,
        to.pubkey,
        data,
        job.transaction_id.len(),
    ))
}

#[derive(Clone, Copy, Default)]
struct Signals {
    feedback: Feedback,
    stalls: Stalls,
    recent_bid: Option<RecentBid>,
}

type Controller = Arc<Mutex<Signals>>;
type PoolWatch = Arc<Mutex<Stalls>>;

#[derive(Clone, Eq, Hash, PartialEq)]
struct FeeScope {
    pool: Option<String>,
    fee: SolanaPriorityFee,
    size_class: u32,
}

#[derive(Clone)]
pub(super) struct Observation {
    slot: u64,
    target: u8,
    controller: Controller,
    pool_watch: Option<PoolWatch>,
    units: u32,
    price: u64,
}

#[derive(Clone)]
pub(super) struct Landing {
    slots: Cache<SolanaChainId, u64>,
    prices: Cache<Market, Arc<Vec<RpcPrioritizationFee>>>,
    transfers: Cache<Transfer, Budget>,
    controllers: Cache<(Market, Pubkey, FeeScope), Controller>,
    pool_watches: Cache<(Market, FeeScope), PoolWatch>,
    pending: Cache<(SolanaChainId, Signature), Observation>,
    samples: super::landing_samples::Samples,
}

pub(super) enum QuoteError {
    Invalid(String),
    Unavailable(&'static str),
}

impl Landing {
    pub fn new() -> Self {
        Self {
            samples: super::landing_samples::Samples::new(),
            slots: Cache::builder()
                .max_capacity(3)
                .time_to_live(Duration::from_millis(80))
                .build(),
            prices: Cache::builder()
                .max_capacity(4096)
                .time_to_live(Duration::from_millis(350))
                .build(),
            transfers: Cache::builder()
                .max_capacity(4096)
                .time_to_live(Duration::from_secs(30))
                .build(),
            controllers: Cache::builder()
                .max_capacity(4096)
                .time_to_idle(Duration::from_secs(120))
                .build(),
            pool_watches: Cache::builder()
                .max_capacity(4096)
                .time_to_idle(Duration::from_secs(120))
                .build(),
            pending: Cache::builder()
                .max_capacity(65_536)
                .time_to_live(Duration::from_secs(120))
                .build(),
        }
    }

    async fn history(
        &self,
        rpc: &RpcClient,
        market: &Market,
    ) -> Result<Arc<Vec<RpcPrioritizationFee>>, QuoteError> {
        self.prices
            .try_get_with(market.clone(), async {
                let mut samples = rpc
                    .get_recent_prioritization_fees(&market.1)
                    .await
                    .map_err(|_| ())?;
                if samples.len() > 150 {
                    return Err(());
                }
                samples.sort_unstable_by_key(|s| s.slot);
                if samples.windows(2).any(|pair| pair[0].slot == pair[1].slot) {
                    return Err(());
                }
                Ok(Arc::new(samples))
            })
            .await
            .map_err(|_| QuoteError::Unavailable("Invalid or unavailable priority fee history"))
    }

    async fn limit(
        &self,
        rpc: &RpcClient,
        job: &SolanaExecutorJobData,
        instructions: &[SolanaInstructionData],
        probe: &VersionedTransaction,
    ) -> Result<Budget, QuoteError> {
        if let Some(units) = job.transaction.execution_options.compute_unit_limit {
            return Ok(Budget::probe(Some(units)));
        }
        let simulation = async {
            let response = rpc
                .simulate_transaction_with_config(
                    probe,
                    RpcSimulateTransactionConfig {
                        commitment: Some(CommitmentConfig::finalized()),
                        sig_verify: false,
                        ..Default::default()
                    },
                )
                .await
                .map_err(|_| ())?
                .value;
            if response.err.is_some() {
                return Err(());
            }
            response
                .units_consumed
                .and_then(|units| Budget::simulated(units, response.loaded_accounts_data_size))
                .ok_or(())
        };
        let result = match transfer_key(job, instructions) {
            Some(key) => self
                .transfers
                .try_get_with(key, simulation)
                .await
                .map_err(|_| ()),
            None => simulation.await,
        };
        result.map_err(|_| {
            QuoteError::Unavailable("Simulation failed or returned no usable CU estimate")
        })
    }

    pub async fn prepare(
        &self,
        rpc: &RpcClient,
        job: &SolanaExecutorJobData,
        instructions: &[SolanaInstructionData],
        hash: Hash,
    ) -> Result<(VersionedTransaction, Option<Observation>), QuoteError> {
        let options = &job.transaction.execution_options;
        let chain = options.chain_id;
        let Some(
            fee @ SolanaPriorityFee::Adaptive {
                target_slots,
                max_lamports,
            },
        ) = options.priority_fee
        else {
            return Err(QuoteError::Invalid("Missing adaptive fee policy".into()));
        };
        validate(instructions, options.compute_unit_limit, target_slots)
            .map_err(|msg| QuoteError::Invalid(msg.into()))?;
        let build = |budget, price| {
            adaptive_transaction(instructions, &job.transaction_id, budget, price)
                .to_versioned_transaction(options.signer_address, hash)
                .map_err(|e| QuoteError::Invalid(e.to_string()))
        };
        let probe = build(Budget::probe(options.compute_unit_limit), 0)?;
        if max_lamports == 0 {
            // Sizing alone must not introduce a fee-service availability dependency.
            let budget = self.limit(rpc, job, instructions, &probe).await?;
            return Ok((build(budget, 0)?, None));
        }
        let market = Market::from_message(chain, &probe);
        let (budget, history) = tokio::try_join!(
            self.limit(rpc, job, instructions, &probe),
            self.history(rpc, &market),
        )?;
        // Use a recent processed slot, not finalized blockhash context (which
        // lags the leader by many slots). This observation cannot settle work.
        let slot = self
            .slots
            .try_get_with(chain, async {
                rpc.get_slot_with_commitment(CommitmentConfig::processed())
                    .await
                    .map_err(|_| ())
            })
            .await
            .map_err(|_| QuoteError::Unavailable("Unable to sample processed slot"))?;
        let units = budget.units;
        // A heavy program and a transfer can share a writable account set,
        // while requiring very different bids to fit in a congested block.
        let scope = FeeScope {
            pool: match &job.signing_credential {
                engine_core::credentials::SigningCredential::SolanaPool { pool, .. } => {
                    Some(pool.clone())
                }
                _ => None,
            },
            fee,
            size_class: units.ilog2(),
        };
        let controller = self
            .controllers
            .get_with(
                (market.clone(), options.signer_address, scope.clone()),
                async { Controller::default() },
            )
            .await;
        let mut shared = market.clone();
        shared.1.retain(|key| *key != options.signer_address);
        // Remove just the assigned payer. Keep the chain, pool, fee
        // settings, compute class and every other writable account.
        let pool_watch = if scope.pool.is_some() && !shared.1.is_empty() {
            Some(
                self.pool_watches
                    .get_with((shared.clone(), scope), async { PoolWatch::default() })
                    .await,
            )
        } else {
            None
        };
        let signals = *controller.lock().unwrap_or_else(|e| e.into_inner());
        let mut floor = recent_floor(&history, slot, target_slots, signals.feedback);
        if !shared.1.is_empty()
            && signals
                .recent_bid
                .is_some_and(|bid| bid.may_include(slot, floor))
        {
            // Exclude this payer for a second opinion. Shards writing to the
            // same destination share the lookup. A missing or slow auxiliary
            // read cannot prevent the original quote from being used.
            if let Ok(Ok(other)) =
                tokio::time::timeout(Duration::from_millis(80), self.history(rpc, &shared)).await
            {
                floor = shared_floor(&other, slot, floor);
            }
        }
        let peer_hint = async {
            match shared.1.first() {
                Some(&key) => self.samples.bid(rpc, chain, key, slot).await,
                None => 0,
            }
        };
        let mut wanted = floor;
        if let Some(p) = signals.stalls.paid
            && p.active(slot, target_slots, floor)
        {
            wanted = p.suggest(floor, peer_hint.await);
        } else {
            let pool = pool_watch
                .as_ref()
                .map(|watch| *watch.lock().unwrap_or_else(|e| e.into_inner()))
                .unwrap_or_default();
            let latest_zero =
                if floor == 0 && (signals.stalls.zero.is_some() || pool.zero.is_some()) {
                    history
                        .iter()
                        .rev()
                        .find(|s| s.slot <= slot && s.prioritization_fee == 0)
                        .map(|s| s.slot)
                } else {
                    None
                };
            if pool.probe(slot, target_slots, floor, latest_zero)
                || policy::check_zero_floor(slot, signals.stalls.zero, latest_zero, floor)
            {
                wanted = policy::shared_bid(floor, peer_hint.await);
            }
        }
        let price = policy::quote(units, wanted, max_lamports)
            .ok_or_else(|| QuoteError::Invalid("Invalid priority budget".into()))?;
        tracing::debug!(
            chain = chain.as_str(),
            slot,
            wanted,
            floor,
            adjustment = signals.feedback.level,
            units,
            loaded_data_limit = budget.data,
            price,
            capped = price < wanted,
            "Selected adaptive Solana budget"
        );
        Ok((
            build(budget, price)?,
            Some(Observation {
                slot,
                target: target_slots,
                controller,
                pool_watch,
                units,
                price,
            }),
        ))
    }

    pub async fn track(
        &self,
        chain: SolanaChainId,
        signature: Signature,
        observation: Observation,
    ) {
        {
            let mut signals = observation
                .controller
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            signals.recent_bid = RecentBid::record(
                signals.recent_bid,
                observation.slot,
                observation.price,
                observation.units,
            );
        }
        self.pending.insert((chain, signature), observation).await;
    }

    pub async fn missing(&self, chain: SolanaChainId, signature: Signature, seen: u64) {
        if let Some(obs) = self.pending.get(&(chain, signature)).await {
            let record =
                |stalls: &mut Stalls| stalls.observe(obs.slot, seen, obs.target, obs.price);
            record(
                &mut obs
                    .controller
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .stalls,
            );
            if let Some(pool) = obs.pool_watch {
                record(&mut pool.lock().unwrap_or_else(|e| e.into_inner()));
            }
        }
    }

    pub async fn finalized(
        &self,
        chain: SolanaChainId,
        signature: Signature,
        slot: u64,
        success: bool,
        fee: u64,
    ) {
        // A duplicate terminal projection, restart or cache eviction loses at
        // most one sample. None of these can trigger another signature.
        let Some(obs) = self.pending.remove(&(chain, signature)).await else {
            return;
        };
        if let Some(delay) = slot.checked_sub(obs.slot) {
            crate::metrics::record_adaptive_landing(chain, delay, obs.target, success, fee);
        }
        if success {
            obs.controller
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .feedback
                .observe(obs.slot, slot, obs.target);
        }
        tracing::info!(
            chain = chain.as_str(),
            success,
            included_slot = slot,
            quote_slot = obs.slot,
            slots = slot.checked_sub(obs.slot),
            target = obs.target,
            requested_units = obs.units,
            micro_lamports_per_unit = obs.price,
            fee_lamports = fee,
            "Finalized adaptive Solana transaction"
        );
    }
}

/// Lower a possible self-bid only when the recent shared account prices
/// agree. Preserve the full quote on sparse, stale or inconsistent history.
fn shared_floor(history: &[RpcPrioritizationFee], now: u64, full: u64) -> u64 {
    let mut window = policy::SharedWindow::default();
    // history() sorts by slot and rejects repeats before caching.
    for sample in history.iter().rev() {
        window.add(now, sample.slot, sample.prioritization_fee);
    }
    window.select(full)
}

/// RPC samples are per-slot minimum prices. Zero is a meaningful observation.
/// Never turn a stale spike, future sample, or the absence of data into a bid.
fn recent_floor(
    history: &[RpcPrioritizationFee],
    slot: u64,
    target: u8,
    feedback: Feedback,
) -> u64 {
    let mut prices: Vec<_> = history
        .iter()
        .filter(|s| policy::fresh(slot, s.slot))
        .map(|s| s.prioritization_fee)
        .collect();
    prices.sort_unstable();
    policy::index(prices.len(), target, feedback).map_or(0, |i| prices[i])
}

#[cfg(test)]
#[path = "landing_tests.rs"]
mod tests;
