#![cfg(any(test, kani))]
#[cfg(kani)]
#[path = "../../../executors/src/clock.rs"]
mod clock;
#[path = "../../../twmq/src/deadline.rs"]
mod deadline;
#[path = "../../../executors/src/eoa/worker/dispatch.rs"]
mod dispatch;
#[path = "../../../core/src/finality/decision.rs"]
mod evm_finality;
#[path = "../../../executors/src/eoa/worker/fee_math.rs"]
mod fee_math;
#[cfg_attr(not(kani), allow(dead_code))]
#[path = "../../../executors/src/solana_executor/landing_policy.rs"]
mod landing;
#[cfg(kani)]
#[path = "../../../executors/src/solana_executor/leader_policy.rs"]
mod leader;
#[path = "../../../executors/src/eoa/nonce.rs"]
mod nonce;
#[path = "../../../core/src/recovery/policy.rs"]
mod policy;
#[path = "../../../core/src/pools/routing.rs"]
mod routing;
#[path = "../../../executors/src/solana_executor/claim.rs"]
mod solana_claim;
#[path = "../../../executors/src/solana_executor/counters.rs"]
mod solana_counters;
#[path = "../../../executors/src/solana_executor/finality.rs"]
mod solana_finality;
mod state_table;
#[path = "../../../executors/src/external_bundler/event.rs"]
mod userop_event;

/// Only the three enum tags substitute for the serde type in recovery.rs.
/// The phase decoder and consistency rule are production implementations.
#[derive(Clone, Copy)]
enum AdmissionState {
    Admitted,
    Terminal,
    Quarantined,
}

fn stored_row(state: AdmissionState, bound: bool) -> usize {
    use AdmissionState::*;
    match state {
        Admitted => 1 + usize::from(bound),
        Terminal => 3 + usize::from(bound),
        Quarantined => 5 + usize::from(bound),
    }
}

/// Inductive invariant for an arbitrary history of committed policy decisions.
/// Each bit says an event has happened at least once. It is never cleared.
/// Missing starts empty. Offline quarantine can also supply the fenced
/// starting state. No storage, payload, or network behavior is assumed here.
fn preserves_journal_history(before: policy::Phase, action: policy::Action) -> bool {
    use policy::{Action::*, Decision::*, Phase::*};
    const ADMITTED: u8 = 1;
    const ATTEMPTED: u8 = 2;
    const REJECTED: u8 = 4;
    const CANCELLED: u8 = 8;
    const SETTLED: u8 = 16;
    const FENCED: u8 = 32;
    const CLOSED: u8 = REJECTED | CANCELLED | SETTLED | FENCED;
    let events = |phase| match phase {
        Missing => 0,
        Ready => ADMITTED,
        Bound => ADMITTED | ATTEMPTED,
        Rejected => ADMITTED | REJECTED,
        Cancelled => ADMITTED | CANCELLED,
        Settled => ADMITTED | ATTEMPTED | SETTLED,
        Quarantined => ADMITTED | ATTEMPTED | FENCED,
    };
    let after = match before.decide(action) {
        Deny | Halt => return true, // no successful action on the intent
        Reuse => before,
        Write(next) => next,
    };
    let seen = events(before);
    let active = seen & ADMITTED != 0 && seen & CLOSED == 0;
    let (permitted, added) = match action {
        Reserve => (true, ADMITTED),
        Prepare => (active, 0),
        Authorize { .. } => (active, ATTEMPTED),
        RecoverySend => (active && seen & ATTEMPTED != 0, 0),
        Reject { .. } => (seen & ATTEMPTED == 0, REJECTED),
        Cancel { .. } => (seen & ATTEMPTED == 0, CANCELLED),
        Settle { .. } => (seen & ATTEMPTED != 0, SETTLED),
    };
    permitted && events(after) == (seen | added)
}

/// Independent 192-bit product/division reference: three base-2^64 limbs.
/// The production algorithm divides by 100 before multiplying; this reference
/// first forms the complete product and then performs long division by 100.
#[cfg(test)]
fn wide_reference(value: u128, multiplier: u32, cap: Option<u128>) -> u128 {
    let mask = u128::from(u64::MAX);
    let product_low = (value & mask) * u128::from(multiplier);
    let product_high = (value >> 64) * u128::from(multiplier) + (product_low >> 64);
    let high_limb = product_high >> 64;
    if high_limb >= 100 {
        return cap.unwrap_or(u128::MAX);
    }
    let upper = (high_limb << 64) | (product_high & mask);
    let quotient_high = upper / 100;
    let lower = ((upper % 100) << 64) | (product_low & mask);
    let quotient = (quotient_high << 64) | (lower / 100);
    quotient.min(cap.unwrap_or(u128::MAX))
}

/// A comparison against the exact stored version still needs a legal
/// transition. Use wider arithmetic here to cover overflow independently.
fn check_counters(
    old: solana_counters::Counters,
    new: solana_counters::Counters,
    restored: bool,
    resume: bool,
) {
    let spaced = old.at_ms == 0 || u128::from(new.at_ms) >= u128::from(old.at_ms) + 2_000;
    let consistent_clock = matches!((old.sends, old.at_ms), (0, 0) | (1.., 1..));
    let sendable = old.sends < 20 && consistent_clock && new.at_ms > 0 && spaced;
    assert!(
        old.can_send(new.at_ms) == sendable,
        "broadcast credit and spacing"
    );
    let same = old.sends == new.sends && old.at_ms == new.at_ms;
    let check = same
        && !resume
        && (old.checks == new.checks || u64::from(new.checks) == u64::from(old.checks) + 1);
    let reset = same && resume && new.checks == 0;
    let send = !resume
        && sendable
        && old.checks == new.checks
        && new.sends > old.sends
        && new.sends <= 20
        && (restored || u64::from(new.sends) == u64::from(old.sends) + 1);
    assert!(
        old.permits(new, restored, resume) == (check || reset || send),
        "exact Solana projection transition"
    );
}

/// Symbolic labels stand for the journal, the network-scoped signature and
/// the rest of an attempt. Check the exact payload of every returned action.
fn check_claim(journal: Option<u8>, terminal: bool, key: Option<u64>, attempt: Option<(u64, u8)>) {
    use solana_claim::{Action::*, Admission};
    let source = journal.map(|journal| Admission {
        journal,
        key,
        terminal,
    });
    let result = solana_claim::resolve(source, attempt, |(identity, _)| *identity);
    let durable = journal.is_some();
    let ready = attempt.is_none() && (!durable || !terminal && key.is_none());
    let conflict = durable && attempt.is_some() && attempt.map(|(k, _)| k) != key;
    assert!(
        (result == Some(Prepare(journal))) == ready,
        "prepare only unsigned live work"
    );
    assert!(result.is_none() == conflict, "park mismatched projection");
    match result {
        Some(Rejected(owner)) => assert!(
            journal == Some(owner) && terminal && key.is_none() && attempt.is_none(),
            "only a durable unsigned refusal"
        ),
        Some(Restore {
            journal: owner,
            key: binding,
            terminal: settled,
        }) => assert!(
            journal == Some(owner)
                && key == Some(binding)
                && attempt.is_none()
                && settled == terminal,
            "restore exact signature and finality"
        ),
        Some(Reconcile {
            attempt: wire,
            terminal: settled,
        }) => assert!(
            attempt == Some(wire)
                && (!durable || key == Some(wire.0))
                && settled == (durable && terminal),
            "preserve the claimed wire and finality"
        ),
        Some(Prepare(_)) => {
            assert!(ready);
        }
        None => {
            assert!(conflict);
        }
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    #[kani::proof]
    fn solana_direct_delivery_requires_authority_and_positive_preflight() {
        let (ack, probe, owner, fresh): (Option<bool>, bool, bool, bool) = kani::any();
        let send = leader::permitted(ack, probe, owner, fresh);
        assert!(!send || owner, "last owner fence");
        assert!(!send || fresh, "fresh leader only");
        assert!(!send || ack != Some(false), "known rejection wins");
        let evidence = ack == Some(true) || (ack.is_none() && probe);
        assert!(
            send == (evidence && fresh && owner),
            "exact signed preflight gate"
        );
    }

    #[kani::proof]
    fn solana_leader_age_requires_forward_progress() {
        let (previous, slot, now): (Option<(u64, u64)>, u64, u64) = kani::any();
        let sample = leader::observation(previous, slot, now);
        if let Some((old, when)) = previous {
            if old > slot {
                assert!(sample.is_none(), "reject a regressing tip");
                return;
            }
            if old == slot {
                assert!(
                    sample == Some((old, when)),
                    "do not rejuvenate a frozen slot"
                );
                return;
            }
        }
        assert!(sample == Some((slot, now)), "observe a new tip");
    }

    #[kani::proof]
    #[kani::unwind(12)]
    fn solana_targets_are_the_first_two_distinct_leaders_in_eight_slots() {
        // Only equality is observed. Nine arbitrary labels cover all equality
        // patterns in the window plus the first out-of-window position.
        let schedule: [u8; 9] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= schedule.len());
        let [current, next] = leader::leaders(&schedule[..len]);
        let mut expected = None;
        for i in (1..8).rev() {
            if i < len && schedule[i] != schedule[0] {
                expected = Some(schedule[i]);
            }
        }
        assert!(
            current == (len > 0).then_some(schedule[0]),
            "current leader first"
        );
        assert!(next == expected, "nearest distinct scheduled peer");
    }

    #[kani::proof]
    fn solana_tpu_contact_scope_is_exact() {
        let (local, addr, port): (bool, [u8; 4], u16) = kani::any();
        let ip = u32::from_be_bytes(addr);
        let reserved = matches!(ip,
            0..=0x00ff_ffff | 0x0a00_0000..=0x0aff_ffff | 0x6440_0000..=0x647f_ffff |
            0x7f00_0000..=0x7fff_ffff | 0xa83f_8110 | 0xa9fe_0000..=0xa9fe_ffff |
            0xac10_0000..=0xac1f_ffff | 0xc000_0000..=0xc000_00ff |
            0xc000_0200..=0xc000_02ff | 0xc058_6300..=0xc058_63ff |
            0xc0a8_0000..=0xc0a8_ffff | 0xc612_0000..=0xc613_ffff |
            0xc633_6400..=0xc633_64ff | 0xcb00_7100..=0xcb00_71ff |
            0xe000_0000..=u32::MAX);
        let allowed = leader::endpoint_allowed(local, addr, port);
        let scope = if local { ip == 0x7f00_0001 } else { !reserved };
        assert!(allowed == (scope && port > 1023), "network scope and port");
    }

    #[kani::proof]
    fn userop_event_requires_exact_abi() {
        let outcome = userop_event::Outcome {
            sender: kani::any(),
            paymaster: kani::any(),
            nonce: kani::any(),
            success: kani::any(),
            gas_cost: kani::any(),
            gas_used: kani::any(),
        };
        // Build independent canonical words, including left-padding of
        // addresses and the 256-bit ABI representation of a boolean.
        let encoded_address = |bytes: [u8; 20]| {
            let mut word = [0; 32];
            word[12..].copy_from_slice(&bytes);
            word
        };
        let mut body = [0; 128];
        body[0..32].copy_from_slice(&outcome.nonce);
        body[63] = if outcome.success { 1 } else { 0 };
        body[64..96].copy_from_slice(&outcome.gas_cost);
        body[96..128].copy_from_slice(&outcome.gas_used);

        let sender: [u8; 32] = kani::any();
        let paymaster: [u8; 32] = kani::any();
        let data: [u8; 128] = kani::any();
        let valid = sender == encoded_address(outcome.sender)
            && paymaster == encoded_address(outcome.paymaster)
            && data == body;
        assert!(
            outcome.matches(&sender, &paymaster, &data) == valid,
            "exact UserOperation event words"
        );
        let len: usize = kani::any();
        kani::assume(len < 128);
        assert!(
            !outcome.matches(&sender, &paymaster, &data[..len]),
            "short event"
        );
    }

    #[kani::proof]
    fn epoch_milliseconds_never_wrap() {
        let (seconds, nanos): (u64, u32) = kani::any();
        kani::assume(nanos < 1_000_000_000);
        let time = std::time::Duration::new(seconds, nanos);
        let expected = u128::from(seconds) * 1_000 + u128::from(nanos / 1_000_000);
        assert!(
            u128::from(crate::clock::millis(time)) == expected.min(u128::from(u64::MAX)),
            "saturate milliseconds"
        );
    }

    #[kani::proof]
    fn delay_uses_first_safe_millisecond() {
        use std::time::Duration;
        let (a, b): (u64, u64) = kani::any();
        let (start, extra): (u32, u32) = kani::any();
        kani::assume(start < 1_000_000_000 && extra < 1_000_000_000);
        let now = Duration::new(a, start);
        let delay = Duration::new(b, extra);
        let score = deadline::delay_millis(now, delay);
        let base = (u128::from(a) + u128::from(b)) * 1_000;
        assert!(score >= base, "no clock wrap");
        let requested = u128::from(start) + u128::from(extra);
        let encoded = (score - base) * 1_000_000;
        assert!(
            encoded >= requested && encoded - requested < 1_000_000,
            "first safe millisecond"
        );
    }

    #[kani::proof]
    fn delay_score_respects_the_precision_limit() {
        let millis: u128 = kani::any();
        // Largest accepted millisecond is strictly before 2^43 seconds.
        assert!(
            deadline::representable(millis) == (millis <= 8_796_093_022_207_999),
            "millisecond score bound"
        );
    }

    #[kani::proof]
    fn depth_qualifies_only_covered_heights() {
        use evm_finality::Coverage::*;
        let receipt: u64 = kani::any();
        let head: u64 = kani::any();
        let depth: u64 = kani::any();
        let total = u128::from(receipt) + u128::from(depth);
        let decision = evm_finality::coverage(receipt, head, depth);
        let valid = match decision {
            Overflow => total > u128::from(u64::MAX),
            Pending => total <= u128::from(u64::MAX) && total > u128::from(head),
            Qualified(height) => {
                height >= receipt && u128::from(height) + u128::from(depth) == u128::from(head)
            }
        };
        assert!(valid, "qualified boundary");
    }

    #[kani::proof]
    fn checkpoint_cas_is_monotone_and_fences_conflicts() {
        use evm_finality::{checkpoint, Checkpoint::*, Prior};
        let observed: bool = kani::any();
        let old: Option<u64> = kani::any();
        let height: u64 = kani::any();
        let same_hash: bool = kani::any();
        let same_policy: bool = kani::any();
        let previous = old.map(|height| Prior {
            height,
            same_hash,
            same_policy,
        });
        let plan = checkpoint(previous, height);
        let decision = plan.compare(observed);
        assert!(
            plan.exclusive() == (plan == Halt) && (plan.exclusive() || decision != Halt),
            "checkpoint halt isolation"
        );
        let valid = match decision {
            Advance => observed && old.is_none_or(|n| height > n && same_policy),
            Reuse => observed && old == Some(height) && same_hash && same_policy,
            Retry => !observed || (same_policy && old.is_some_and(|n| n > height)),
            Halt => {
                observed && old.is_some() && (!same_policy || (old == Some(height) && !same_hash))
            }
        };
        assert!(valid, "checkpoint decision");
    }

    #[kani::proof]
    fn solana_signed_budget_preserves_cap_and_limit() {
        let (units, price, cap, limit): (u32, u64, u64, Option<u32>) = kani::any();
        // ceil(n/d) <= k iff n <= k*d for natural n,k and positive d.
        let allowed = units != 0
            && units <= 1_400_000
            && limit.unwrap_or(units) == units
            && (units as u128) * (price as u128) <= (cap as u128) * 1_000_000;
        assert!(
            landing::permitted(units, price, cap, limit) == allowed,
            "signed Solana budget"
        );
    }

    // Check native division for *every* CU limit and the three TLA+ caps.
    // Rounding up can make an affordable quote fail the final guard.
    #[kani::proof]
    fn solana_unit_ceiling_floors_every_limit_at_model_caps() {
        let units: u32 = kani::any();
        kani::assume((1..=1_400_000).contains(&units));
        let cap: u8 = kani::any();
        kani::assume(cap <= 2);
        let scaled = u128::from(cap) * 1_000_000;
        let price = landing::unit_ceiling(scaled, units);
        let product = price * u128::from(units);
        assert!(
            product <= scaled && product + u128::from(units) > scaled,
            "floor the micro-lamport ceiling"
        );
    }

    // Record inputs and an arbitrary division result. Even an incorrect
    // quotient must never allow an excessive charge through the wire guard.
    thread_local! {
        static SOLANA_DIVISION: std::cell::Cell<Option<(u128, u32, u128)>> =
            const { std::cell::Cell::new(None) };
    }

    fn arbitrary_ceiling(budget: u128, units: u32) -> u128 {
        assert!(units > 0, "nonzero divisor");
        let quotient = kani::any();
        SOLANA_DIVISION.with(|slot| {
            assert!(slot.replace(Some((budget, units, quotient))).is_none());
        });
        quotient
    }

    #[kani::proof]
    #[kani::stub(landing::unit_ceiling, arbitrary_ceiling)]
    fn solana_quote_uses_lamports_and_requested_units() {
        let (units, wanted, cap): (u32, u64, u64) = kani::any();
        let actual = landing::quote(units, wanted, cap);
        let call = SOLANA_DIVISION.with(|slot| slot.take());
        if units == 0 || units > 1_400_000 {
            assert!(
                actual.is_none() && call.is_none(),
                "invalid limits never divide"
            );
            return;
        }
        let (numerator, divisor, quotient) = call.unwrap();
        assert!(
            numerator == 1_000_000 * u128::from(cap) && divisor == units,
            "priority cap conversion"
        );
        let expected = if quotient < u128::from(wanted) {
            quotient as u64
        } else {
            wanted
        };
        assert!(
            actual == landing::permitted(units, expected, cap, None).then_some(expected),
            "clip requested price to ceiling"
        );
    }

    #[kani::proof]
    #[kani::stub(landing::unit_ceiling, arbitrary_ceiling)]
    fn solana_quote_cannot_exceed_wanted_or_cap() {
        let (units, wanted, cap): (u32, u64, u64) = kani::any();
        if let Some(price) = landing::quote(units, wanted, cap) {
            assert!(
                units > 0 && units <= 1_400_000 && price <= wanted,
                "bounded suggestion"
            );
            assert!(
                (units as u128) * (price as u128) <= (cap as u128) * 1_000_000,
                "Solana quote cap"
            );
        }
    }

    #[kani::proof]
    fn solana_simulation_has_exact_headroom() {
        let consumed: u64 = kani::any();
        match landing::simulation_limit(consumed) {
            None => assert!(
                consumed == 0 || consumed > 1_400_000,
                "reject unusable simulations"
            ),
            Some(limit) => {
                let n = u64::from(limit);
                assert!(
                    consumed > 0 && consumed <= n && n <= 1_400_000,
                    "bounded simulation"
                );
                assert!(
                    (n == 1_400_000 || 10 * n >= 11 * consumed) && 10 * n < 11 * consumed + 10,
                    "ten percent headroom"
                );
            }
        }
    }

    #[kani::proof]
    fn solana_account_data_limit_preserves_headroom_and_explicit_budgets() {
        let (loaded, requested): (Option<u32>, Option<u32>) = kani::any();
        let probe = landing::Budget::probe(requested);
        assert!(
            probe.units == requested.unwrap_or(1_400_000),
            "probe compute limit"
        );
        assert!(
            probe.valid_data(requested) && probe.data == requested.is_none().then_some(67_108_864),
            "probe data limit"
        );
        let budget = landing::Budget {
            units: 1,
            data: loaded,
        };
        let valid = match requested {
            Some(_) => loaded.is_none(),
            None => loaded.is_some_and(|n| n >= 1_048_576 && n <= 67_108_864),
        };
        assert!(budget.valid_data(requested) == valid, "signed data limit");
        let result = landing::Budget::simulated(100, loaded);
        if loaded.is_some_and(|n| n > 67_108_864) {
            assert!(result.is_none(), "oversized data measurement");
            return;
        }
        let actual = result.unwrap();
        let bytes = u64::from(actual.data.unwrap());
        assert!(
            actual.units == 110 && actual.valid_data(None),
            "simulated wire limits"
        );
        match loaded {
            None | Some(0) => assert!(bytes == 67_108_864, "use network limit if unknown"),
            Some(n) => assert!(
                bytes == (2 * u64::from(n)).clamp(1_048_576, 67_108_864),
                "account data headroom"
            ),
        }
    }

    #[kani::proof]
    fn solana_history_filters_stale_and_future_prices() {
        let (slot, observed, count, target): (u64, u64, usize, u8) = kani::any();
        assert!(
            landing::fresh(slot, observed)
                == (observed <= slot && observed >= slot.saturating_sub(19)),
            "fresh slots only"
        );
        match landing::index(count, target, landing::Feedback::default()) {
            None => assert!(count == 0 || count > 20, "reject unbounded history"),
            Some(i) => {
                let pct = if target == 1 {
                    95
                } else if target == 2 {
                    90
                } else if (3..=4).contains(&target) {
                    75
                } else {
                    50
                };
                assert!(
                    i < count
                        && count <= 20
                        && 100 * i < count * pct
                        && count * pct <= 100 * (i + 1),
                    "nearest rank"
                );
            }
        }
    }

    #[kani::proof]
    fn solana_feedback_ignores_stale_or_duplicate_observations() {
        let (sent, included, other, target): (u64, u64, u64, u8) = kani::any();
        let before = landing::Feedback {
            slot: kani::any(),
            previous: kani::any(),
            level: kani::any(),
        };
        kani::assume((-8..=8).contains(&before.level) && (-8..=8).contains(&before.previous));
        let mut after = before;
        after.observe(sent, included, target);
        assert!(
            (-8..=8).contains(&after.level) && (-8..=8).contains(&after.previous),
            "bounded feedback"
        );
        if sent > included || before.slot.is_some_and(|last| sent < last) {
            assert!(after == before, "ignore stale observations");
        } else {
            assert!(
                after.slot == Some(sent)
                    && (before.slot == Some(sent) || after.previous == before.level),
                "newest feedback slot"
            );
            let delay = included - sent;
            if delay > u64::from(target) {
                assert!(
                    after.level >= (after.previous + 3).min(8),
                    "respond to missed target"
                );
            } else if delay < u64::from(target) && before.slot != Some(sent) {
                assert!(
                    after.level == (before.level - 1).max(-8),
                    "reduce early bids"
                );
            }
        }
        let mut twice = after;
        twice.observe(sent, included, target);
        assert!(twice == after, "duplicate feedback");
        let mut reversed = before;
        reversed.observe(sent, other, target);
        reversed.observe(sent, included, target);
        after.observe(sent, other, target);
        assert!(after == reversed, "worst observation in a burst");
    }

    #[kani::proof]
    fn solana_price_feedback_preserves_direction() {
        let level: i8 = kani::any();
        kani::assume((-8..=8).contains(&level));
        let state = landing::Feedback {
            level,
            ..Default::default()
        };
        let (count, target): (usize, u8) = kani::any();
        kani::assume((1..=20).contains(&count) && (1..=32).contains(&target));
        let nominal = landing::index(count, target, Default::default()).unwrap();
        let bid = landing::index(count, target, state).unwrap();
        assert!(
            (level > 0 || bid <= nominal) && (level < 0 || bid >= nominal),
            "feedback bid direction"
        );
        assert!(bid < count, "only observed prices");
        let base = if target == 1 {
            95
        } else if target == 2 {
            90
        } else if target <= 4 {
            75
        } else {
            50
        };
        let adjusted = (base + 3 * i32::from(level)).min(100) as usize;
        assert!(
            100 * bid < count * adjusted && count * adjusted <= 100 * (bid + 1),
            "adjusted nearest rank"
        );
        if target > 1 {
            let faster = landing::index(count, target - 1, state).unwrap();
            assert!(faster >= bid, "shorter target cannot select a lower rank");
        }
    }

    #[kani::proof]
    fn solana_pressure_is_temporary_and_does_not_treat_zero_as_a_bid() {
        use landing::Pressure;
        let (sent, seen, target, price, now, floor): (u64, u64, u8, u64, u64, u64) = kani::any();
        let data = Pressure { sent, seen, price };
        let prior: Option<(u64, u64, u64)> = kani::any();
        let previous = prior.map(|(sent, seen, price)| Pressure { sent, seen, price });
        let actual = Pressure::update(previous, sent, seen, target, price);
        let deadline = u128::from(sent) + u128::from(target);
        let qualifies = price > 0
            && deadline <= u128::from(seen)
            && u128::from(seen) <= deadline + 4
            && previous.is_none_or(|p| (sent, price) > (p.sent, p.price));
        assert!(
            actual == if qualifies { Some(data) } else { previous },
            "only recent stalled quotes"
        );
        assert!(
            Pressure::update(actual, sent, seen, target, price) == actual,
            "duplicate absence"
        );
        if qualifies {
            let twice = (u128::from(price) * 2).min(u128::from(u64::MAX)) as u64;
            let active = data.active(now, target, floor);
            assert!(
                active
                    == (now >= seen
                        && u128::from(now) <= deadline + 10
                        && floor > 0
                        && floor < twice),
                "ignore stale pressure or zero market"
            );
            if active {
                let peer: u64 = kani::any();
                let bid = data.suggest(floor, peer);
                if peer <= price {
                    assert!(bid == twice, "bounded pressure hint");
                } else {
                    let expected = u128::from(peer).min(4 * u128::from(price));
                    assert!(
                        u128::from(bid) == u128::from(floor).max(expected),
                        "bounded verified step"
                    );
                }
            }
        }
    }

    #[kani::proof]
    fn solana_zero_floor_requires_a_recent_miss_and_fresh_zero() {
        let (prev, sent, seen, target, price): (Option<u64>, u64, u64, u8, u64) = kani::any();
        let (now, zero, floor): (u64, Option<u64>, u64) = kani::any();
        let deadline = u128::from(sent) + u128::from(target);
        let update = price == 0 && (deadline..=deadline + 4).contains(&u128::from(seen));
        let expected = if update && prev.is_none_or(|prior| seen > prior) {
            Some(seen)
        } else {
            prev
        };
        let miss = landing::zero_miss(prev, sent, seen, target, price);
        assert!(
            miss == expected,
            "only absent zero bids can enable a lookup"
        );
        let fresh =
            |slot: u64, count: u128| slot <= now && u128::from(now) < u128::from(slot) + count;
        assert!(
            landing::check_zero_floor(now, miss, zero, floor)
                == (floor == 0
                    && expected.is_some_and(|s| fresh(s, 12))
                    && zero.is_some_and(|s| fresh(s, 8))),
            "recent stall and live zero floor"
        );
    }

    #[kani::proof]
    fn solana_confirmed_hint_needs_two_recent_positive_prices() {
        let (now, slot_a, price_a, slot_b, price_b): (u64, u64, u64, u64, u64) = kani::any();
        let hint = landing::confirmed_hint(now, (slot_a, price_a), (slot_b, price_b));
        let fresh = |slot: u64| slot <= now && u128::from(now) <= u128::from(slot) + 3;
        if fresh(slot_a) && fresh(slot_b) {
            assert!(
                hint <= price_a && hint <= price_b && (hint == price_a || hint == price_b),
                "smaller confirmed bid"
            );
        } else {
            assert!(hint == 0, "do not bid on stale peer receipts");
        }
    }

    #[kani::proof]
    fn solana_pool_alert_only_invites_bounded_verified_prices() {
        use landing::{Pressure, Stalls};
        let (sent, seen, target, paid): (u64, u64, u8, u64) = kani::any();
        let (now, zero, floor, peer): (u64, Option<u64>, u64, u64) = kani::any();
        let prior: Option<(u64, u64, u64)> = kani::any();
        let initial = Stalls {
            paid: prior.map(|(sent, seen, price)| Pressure { sent, seen, price }),
            zero: kani::any(),
        };
        let mut alerts = initial;
        alerts.observe(sent, seen, target, paid);
        let expected = if floor == 0 {
            let last = landing::zero_miss(initial.zero, sent, seen, target, paid);
            landing::check_zero_floor(now, last, zero, floor)
        } else {
            Pressure::update(initial.paid, sent, seen, target, paid)
                .is_some_and(|p| p.active(now, target, floor))
        };
        assert!(
            alerts.probe(now, target, floor, zero) == expected,
            "pool alert lifetime"
        );
        let offer = landing::shared_bid(floor, peer);
        if peer <= floor {
            assert!(offer == floor, "no speculative pool increase");
        } else {
            let step = if floor == 0 {
                u128::from(peer)
            } else {
                4 * u128::from(floor)
            };
            assert!(
                u128::from(offer) == step.min(u128::from(peer)),
                "bounded pool step"
            );
        }
    }

    #[kani::proof]
    fn solana_payer_bid_memory_cannot_cross_its_history_window() {
        use landing::RecentBid;
        let (old_slot, old_price, slot, price, units, now, sample): (
            u64,
            u64,
            u64,
            u64,
            u32,
            u64,
            u64,
        ) = kani::any();
        let previous = kani::any::<bool>().then_some(RecentBid {
            slot: old_slot,
            price: old_price,
        });
        let actual = RecentBid::record(previous, slot, price, units);
        if units == 0 || units > 1_400_000 || price == 0 || (previous.is_some() && slot < old_slot)
        {
            assert!(actual == previous, "ignore invalid or late payer bids");
            return;
        }
        let bid = actual.unwrap();
        assert!(
            bid.price >= price && bid.slot <= slot && slot - bid.slot < 20,
            "keep only recent payer bids"
        );
        assert!(
            bid.may_include(now, sample)
                == (sample > 0
                    && sample <= bid.price
                    && bid.slot <= now
                    && u128::from(bid.slot) + 20 > u128::from(now)),
            "payer bid freshness"
        );
    }

    #[kani::proof]
    fn solana_shared_accounts_require_four_fresh_slots_to_discount() {
        let (count, peak, now, slot, price, full): (u8, u64, u64, u64, u64, u64) = kani::any();
        kani::assume(count <= 4);
        let mut history = landing::SharedWindow { count, peak };
        history.add(now, slot, price);
        let fresh = count != 4 && slot <= now && u128::from(slot) + 8 > u128::from(now);
        let high = if fresh && price > peak { price } else { peak };
        assert!(
            history.peak == high && history.count == count + u8::from(fresh),
            "fresh shared prices only"
        );
        let offer = history.select(full);
        assert!(
            offer <= full
                && offer
                    == if history.count < 4 || high >= full {
                        full
                    } else {
                        high
                    },
            "conservative shared account estimate"
        );
    }

    #[kani::proof]
    fn solana_projection_preserves_credits_and_spacing() {
        let any = || solana_counters::Counters {
            checks: kani::any(),
            sends: kani::any(),
            at_ms: kani::any(),
        };
        check_counters(any(), any(), kani::any(), kani::any());
    }

    #[kani::proof]
    fn solana_claim_preserves_durable_identity_and_outcome() {
        check_claim(kani::any(), kani::any(), kani::any(), kani::any());
    }

    #[kani::proof]
    fn history_windows_are_bounded_and_exact() {
        use solana_finality::StatusBatchWindow;
        let ms: u64 = kani::any();
        match StatusBatchWindow::from_millis(ms) {
            None => assert!(ms == 0 || ms > 25, "all permitted windows"),
            Some(window) => {
                assert!(ms > 0 && ms < 26, "bounded history window");
                assert!(
                    window.duration().as_nanos() == u128::from(ms) * 1_000_000,
                    "history milliseconds"
                );
            }
        }
        assert!(StatusBatchWindow::default().duration().as_nanos() == 5_000_000);
    }

    #[kani::proof]
    fn confirmed_polls_respect_bounds_and_configuration() {
        use std::time::Duration;
        let seconds: u64 = kani::any();
        let nanos: u32 = kani::any();
        let count: Option<usize> = kani::any();
        kani::assume(nanos < 1_000_000_000);
        let base = Duration::new(seconds, nanos);
        let actual = solana_finality::confirmed_delay(base, count);
        // Express the reference as whole and half seconds independently
        // of the production millisecond multiplication and saturation.
        let halves = match count {
            Some(0..=2) => 32,
            Some(n @ 3..=33) => 34 - n as u64,
            _ => 0,
        };
        let fraction = if halves % 2 == 1 { 500_000_000 } else { 0 };
        let hint = Duration::new(halves / 2, fraction);
        let expected = if base > hint { base } else { hint };
        assert!(actual == expected, "confirmed poll schedule");
        assert!(actual >= base, "ordinary polling floor");
        assert!(
            actual == base || actual <= Duration::from_secs(16),
            "confirmed poll cap"
        );
    }

    #[kani::proof]
    fn solana_settlement_requires_consistent_finalized_evidence() {
        use solana_finality::{receipt_matches, status, Status::*};
        // Optional error codes abstract the equality classes of the SDK errors.
        let slot: u64 = kani::any();
        let context: u64 = kani::any();
        let receipt_slot: u64 = kani::any();
        let rooted: bool = kani::any();
        let finalized: bool = kani::any();
        let signed: bool = kani::any();
        let present: bool = kani::any();
        let e: Option<u8> = kani::any();
        let legacy: Option<u8> = kani::any();
        let receipt_error: Option<u8> = kani::any();
        let receipt_legacy: Option<u8> = kani::any();
        let result = legacy.map_or(Ok(()), Err);
        let receipt_result = receipt_legacy.map_or(Ok(()), Err);
        let stage = status(slot, context, rooted, finalized, &e, &result);
        assert!(
            (stage == Inconsistent) == (context < slot || e != legacy),
            "status consistency"
        );
        assert!(
            (stage == Pending) == (context >= slot && e == legacy && (!rooted || !finalized)),
            "provisional status"
        );
        let meta = present.then_some((&receipt_error, &receipt_result));
        let commit = stage == ReadReceipt && receipt_matches(slot, receipt_slot, signed, &e, meta);
        let eligible = context >= slot
            && finalized
            && rooted
            && signed
            && receipt_slot == slot
            && present
            && legacy == e
            && receipt_error == e
            && receipt_legacy == e;
        assert!(commit == eligible, "Solana terminal evidence");
    }

    // Check narrow production arithmetic against an independent, wider
    // specification. Keep the decimal Redis/Lua limit explicit here.
    const EXACT: u128 = 9_007_199_254_740_991;

    #[kani::proof]
    fn nonce_ranges_and_the_next_cursor_stay_exact() {
        let first: u64 = kani::any();
        let count: u64 = kani::any();
        let math = u128::from(first) + u128::from(count);
        let expected = if count != 0 && math <= EXACT {
            Some(math)
        } else {
            None
        };
        assert!(
            nonce::end(first, count).map(u128::from) == expected,
            "exact nonce range"
        );
    }

    #[kani::proof]
    fn prepared_nonce_span_has_no_gaps() {
        let (first, last, count): (u64, u64, u64) = kani::any();
        let high = u128::from(last) + 1;
        let valid = first <= last && high <= EXACT && high - u128::from(first) == u128::from(count);
        assert!(
            nonce::reservation_end(first, last, count).map(u128::from) == valid.then_some(high),
            "prepared nonce span"
        );
    }

    #[kani::proof]
    fn fresh_nonce_budget_respects_every_bound() {
        let cursor: u64 = kani::any();
        let consumed: u64 = kani::any();
        let window: u64 = kani::any();
        let submitted: u64 = kani::any();
        let borrowed: u64 = kani::any();
        let limit: u64 = kani::any();
        let actual = nonce::budget(cursor, consumed, window, submitted, borrowed, limit);
        let expected = if consumed <= cursor && u128::from(cursor) <= EXACT {
            let active = u128::from(cursor) - u128::from(consumed);
            let retained = u128::from(submitted) + u128::from(borrowed);
            let available = u128::from(window).saturating_sub(active);
            let headroom = u128::from(limit).saturating_sub(retained);
            Some((EXACT - u128::from(cursor)).min(available).min(headroom))
        } else {
            None
        };
        assert!(actual.map(u128::from) == expected, "fresh nonce budget");
    }

    #[kani::proof]
    fn cleanup_preserves_the_consumed_prefix_and_outstanding_floor() {
        let consumed: u64 = kani::any();
        let highest: Option<u64> = kani::any();
        let hole: u64 = kani::any();
        let floor = u128::from(consumed).max(highest.map_or(0, |n| u128::from(n) + 1));
        let next = nonce::cleanup(consumed, highest);
        assert!(
            next.map(u128::from) == (floor <= EXACT).then_some(floor),
            "nonce cleanup floor"
        );
        if let Some(cursor) = next {
            let allowed = hole >= consumed && highest.is_some_and(|top| hole < top);
            assert!(
                nonce::recyclable(consumed, cursor, hole) == allowed,
                "recycled nonce bounds"
            );
        }
    }

    #[kani::proof]
    fn type4_barrier_requires_release_evidence() {
        let barrier = nonce::Type4Barrier {
            nonce: kani::any(),
            reserved: kani::any(),
            cursor: kani::any(),
            recycled: kani::any(),
        };
        let latest: Option<u64> = kani::any();
        let rolled_back = barrier.recycled || barrier.nonce >= barrier.cursor;
        let advanced = matches!(latest, Some(n) if n > barrier.nonce);
        let blocked = barrier.blocks(latest);
        assert!(!barrier.reserved || blocked, "occupied type-4 nonce");
        if !barrier.reserved {
            assert!(barrier.needs_latest() != rolled_back, "type-4 latest read");
            assert!(
                blocked != (rolled_back || advanced),
                "type-4 release evidence"
            );
        }
    }

    #[kani::proof]
    fn effective_window_obeys_every_upper_bound() {
        let configured: u64 = kani::any();
        let chain: u64 = kani::any();
        let delegated: Option<bool> = kani::any();
        let window = dispatch::window(configured, chain, delegated);
        assert!(window <= configured, "operator window");
        let known_plain = delegated == Some(false);
        assert!(known_plain || window <= 1, "delegation limit");
        assert!(chain != 1628 || window <= 20, "chain limit");
        assert!(
            window == configured
                || (!known_plain && window == 1)
                || (chain == 1628 && window == 20),
            "largest permitted window"
        );
    }

    #[kani::proof]
    fn receipt_wait_only_yields_to_new_work() {
        use std::time::Duration;
        let cycle = dispatch::Cycle {
            unsigned: kani::any(),
            submitted: kani::any(),
            recovering: kani::any(),
            progressed: kani::any(),
        };
        let (seconds, nanos): (u64, u32) = kani::any();
        kani::assume(nanos < 1_000_000_000);
        let requested = Duration::new(seconds, nanos);
        let eligible =
            !cycle.unsigned && cycle.submitted && !cycle.recovering && seconds == 1 && nanos == 0;
        assert!(
            cycle.interruptible(requested) == eligible,
            "only ordinary receipt waits"
        );
    }

    #[kani::proof]
    fn queue_cadence_distinguishes_full_windows_from_recovery() {
        use std::time::Duration;
        let cycle = dispatch::Cycle {
            unsigned: kani::any(),
            submitted: kani::any(),
            recovering: kani::any(),
            progressed: kani::any(),
        };
        let delegated: Option<bool> = kani::any();
        let full: bool = kani::any();
        assert!(
            !cycle.remaining() == (!cycle.unsigned && !cycle.submitted && !cycle.recovering),
            "only retire empty wallets"
        );
        let delay = cycle.delay(delegated, full);
        let known = delegated == Some(false);
        let blocked = cycle.submitted && !cycle.recovering && full;
        let quick = known && cycle.unsigned && blocked;
        let again = known && cycle.unsigned && !blocked && cycle.progressed;
        assert!(
            delay.is_none() == again,
            "progress required for immediate continuation"
        );
        assert!(
            (delay == Some(Duration::from_millis(300))) == quick,
            "only poll a blocked window early"
        );
        if !again && !quick {
            let seconds = if delegated == Some(true) { 2 } else { 1 };
            assert!(
                delay == Some(Duration::from_secs(seconds)),
                "ordinary polling"
            );
        }
    }

    #[kani::proof]
    #[kani::unwind(34)]
    fn eoa_acknowledgement_requires_the_exact_wire_hash() {
        let local: [u8; 32] = kani::any();
        let reply: Result<[u8; 32], u8> = kani::any();
        let actual = dispatch::check_ack(local, reply, || 0);
        match reply {
            Err(e) => assert!(actual == Err(e), "preserve uncertain RPC errors"),
            Ok(remote) => {
                // Compare individual bytes independently of Rust array equality.
                let mut identical = true;
                for i in 0..32 {
                    identical &= local[i] == remote[i];
                }
                assert!(
                    actual == if identical { Ok(()) } else { Err(0) },
                    "acknowledge only the expected wire"
                );
            }
        }
    }

    #[kani::proof]
    fn receipt_deadline_is_exact_even_at_clock_limits() {
        let now: u64 = kani::any();
        let last: u64 = kani::any();
        let fast: bool = kani::any();
        let interval = if fast { 1_000 } else { 5_000 };
        let due = last.checked_add(interval).is_some_and(|when| now >= when);
        assert!(
            dispatch::poll_due(now, last, fast) == due,
            "receipt deadline"
        );
    }

    #[kani::proof]
    fn only_complete_busy_pages_earn_an_early_check() {
        let page = dispatch::ReceiptPage {
            requested: kani::any(),
            settled: kani::any(),
            succeeded: kani::any(),
            reverted: kani::any(),
            requeued: kani::any(),
            cross_nonce: kani::any(),
            conflicting_hashes: kani::any(),
            unresolved: kani::any(),
        };
        let outcomes = page.succeeded as u128 + page.reverted as u128;
        let reject = page.requeued > 0
            || page.cross_nonce
            || page.conflicting_hashes
            || page.unresolved
            || page.requested < 512
            || page.requested > 1024
            || outcomes != page.requested as u128
            || outcomes != page.settled as u128;
        assert!(page.fast_poll() != reject, "complete busy page");
        let limit = if page.requested < 512 || page.requested > 1024 {
            32
        } else {
            96
        };
        assert!(
            dispatch::terminal_window(page.requested) == limit,
            "terminal decision limit"
        );
    }

    #[kani::proof]
    fn preparations_obey_their_own_limit() {
        let p: usize = kani::any();
        let b: usize = kani::any();
        let actual = dispatch::preparation_limit(p, b);
        if p == 0 || b == 0 || p > 128 || b > 128 {
            assert!(actual.is_none(), "invalid preparation setting");
        } else {
            assert_eq!(actual, Some(p), "independent preparation limit");
        }
    }

    #[kani::proof]
    fn replacement_cooldown_is_bounded_and_monotone() {
        let attempts: usize = kani::any();
        let delay = dispatch::replacement_delay_ms(attempts);
        let expected = match attempts {
            0 | 1 => 60_000,
            2 => 120_000,
            3 => 240_000,
            4 => 480_000,
            _ => 960_000,
        };
        assert_eq!(delay, expected, "replacement cooldown");
        assert!(dispatch::replacement_delay_ms(attempts.saturating_add(1)) >= delay);
    }

    #[kani::proof]
    fn dispatch_groups_respect_both_limits() {
        let limit: usize = kani::any();
        let fresh: bool = kani::any();
        match dispatch::layout(limit, fresh) {
            None => {
                assert!(limit == 0 || limit > 128);
            }
            Some((groups, width)) => {
                assert!((1..=128).contains(&limit));
                let cap = if fresh { policy::MAX_CALL_ROWS } else { 32 };
                assert!((1..=4).contains(&groups));
                assert!(groups == 1 + (limit - 1) / cap, "minimum grant slots");
                assert!((1..=cap).contains(&width), "journal or recovery cap");
                assert!(groups * width <= limit, "dispatch concurrency");
                assert!(groups * width + groups > limit);
            }
        }
    }

    #[kani::proof]
    fn stored_phase_and_decisions_match_reference_rows() {
        use state_table::*;
        let state = if kani::any() {
            AdmissionState::Admitted
        } else if kani::any() {
            AdmissionState::Terminal
        } else {
            AdmissionState::Quarantined
        };
        let bound: bool = kani::any();
        let action: usize = kani::any();
        kani::assume(action < INPUTS.len());
        let row = stored_row(state, bound);
        let phase = state.phase(bound);
        assert!(phase == STATES[row], "stored phase");
        assert!(
            state.requires_pool_member() == matches!(row, 1 | 2),
            "only live work needs a pool member"
        );
        assert!(
            phase.decide(INPUTS[action]) == EXPECTED[row][action],
            "stored action"
        );
    }

    #[kani::proof]
    fn startup_accepts_only_consistent_live_history() {
        let history = policy::ActiveHistory {
            solana: kani::any(),
            bound: kani::any(),
            attempts: kani::any(),
            other_key: kani::any(),
            terminal: kani::any(),
        };
        let valid = history.bound == (history.attempts != 0)
            && (!history.solana || history.attempts <= 1)
            && !history.terminal
            && !history.other_key;
        assert!(history.consistent() == valid, "live history consistency");
    }

    #[kani::proof]
    fn journal_decisions_match_exhaustive_table() {
        use state_table::*;
        let i: usize = kani::any();
        let j: usize = kani::any();
        kani::assume(i < STATES.len() && j < INPUTS.len());
        let decision = STATES[i].decide(INPUTS[j]);
        assert!(decision == EXPECTED[i][j], "journal state table");
    }

    #[kani::proof]
    fn journal_events_accumulate_and_closed_intents_stay_closed() {
        use state_table::*;
        let i: usize = kani::any();
        let j: usize = kani::any();
        kani::assume(i < STATES.len() && j < INPUTS.len());
        assert!(
            preserves_journal_history(STATES[i], INPUTS[j]),
            "journal history is monotone"
        );
    }

    #[kani::proof]
    fn prior_unsigned_decisions_always_exclude_send() {
        use policy::{Action::*, Decision::*, Phase::*};
        let refuse = if kani::any() {
            Reject { attempted: false }
        } else {
            Cancel { attempted: false }
        };
        let Write(closed) = Ready.decide(refuse) else {
            panic!("unsigned decision lost")
        };
        let send = Authorize {
            known: kani::any(),
            replaceable: kani::any(),
        };
        assert!(
            closed.decide(send) == Deny,
            "unsigned refusal excludes later send"
        );
        assert!(closed.decide(Prepare) == Deny);
        assert!(closed.decide(RecoverySend) == Deny);
        // And in the opposite order, even if the separate attempt lookup
        // is stale, a durable binding precludes either unsigned decision.
        let Write(bound) = Ready.decide(Authorize {
            known: false,
            replaceable: kani::any(),
        }) else {
            panic!("initial reservation lost");
        };
        assert!(bound.decide(refuse) == Deny);
    }

    #[kani::proof]
    fn page_cost_is_exact_or_splits() {
        let left: u32 = kani::any();
        let [request, attempt, witness]: [u32; 3] = kani::any();
        let cost = request as u128 + attempt as u128 + witness as u128;
        let actual = policy::charge_status(left, [request, attempt, witness]);
        assert!(
            actual.map(|v| v as u128) == (left as u128).checked_sub(cost),
            "bounded status page"
        );
    }

    #[kani::proof]
    fn journal_groups_never_overflow_their_limits() {
        let rows: usize = kani::any();
        let bytes: usize = kani::any();
        let more_rows: usize = kani::any();
        let more_bytes: usize = kani::any();
        let expected = (1..=64).contains(&more_rows)
            && (rows as u128 + more_rows as u128) <= 128
            && if rows == 0 {
                bytes == 0
            } else {
                (bytes as u128 + more_bytes as u128) <= 4_194_304
            };
        assert!(
            policy::fits(rows, bytes, more_rows, more_bytes) == expected,
            "bounded group"
        );
        if expected {
            assert!(rows + more_rows <= 128);
            assert!(rows == 0 || bytes + more_bytes <= 4_194_304);
        }
    }

    #[kani::proof]
    fn recovery_broadcast_never_replenishes_or_accelerates() {
        use policy::SolanaRecoveryBroadcast::*;
        let count: u32 = kani::any();
        let previous: u64 = kani::any();
        let now: u64 = kani::any();
        let grant = policy::recovery_credit(count, previous, now);
        let valid = count <= 20
            && ((count == 0) == (previous == 0))
            && previous <= i64::MAX as u64
            && now > 0
            && now <= i64::MAX as u64;
        assert!(grant.is_some() == valid, "reject invalid recovery record");
        let may_send =
            valid && count < 20 && (count == 0 || (now as u128) >= (previous as u128) + 2000);
        assert!(
            matches!(grant, Some(Granted { .. })) == may_send,
            "recovery interval and budget"
        );
        match grant {
            Some(Granted { broadcasts, at_ms }) => {
                assert!(broadcasts == count + 1 && broadcasts <= 20 && at_ms == now);
            }
            Some(Wait { retry_after_ms }) => {
                assert!(count > 0 && count < 20);
                assert!(retry_after_ms > 0 && retry_after_ms <= 2000);
                assert!(retry_after_ms + now.saturating_sub(previous) == 2000);
            }
            Some(Exhausted) => {
                assert!(count == 20);
            }
            None => {
                assert!(!valid);
            }
        }
    }

    #[kani::proof]
    fn fresh_pool_assignment_is_in_the_unique_hash_bucket() {
        let members: usize = kani::any();
        let eligible: usize = kani::any();
        let hash: u64 = kani::any();
        let result = routing::select(members, eligible, routing::Assignment::Fresh(hash));
        if eligible == 0 || eligible > members || members > 256 {
            assert!(result.is_none(), "reject empty or inconsistent eligibility");
        } else {
            let index = result.unwrap();
            assert!(index < eligible, "pool boundary");
            let scaled = u128::from(hash) * eligible as u128;
            let width = 1u128 << 64;
            assert!(index as u128 * width <= scaled);
            assert!(scaled < (index as u128 + 1) * width);
        }
    }

    #[kani::proof]
    fn pool_retries_preserve_identity_or_fail_closed() {
        let members: usize = kani::any();
        let eligible: usize = kani::any();
        let pin: Option<usize> = kani::any();
        let result = routing::select(members, eligible, routing::Assignment::Pinned(pin));
        let valid =
            eligible <= members && members <= 256 && pin.is_some_and(|index| index < members);
        if valid {
            assert!(result == pin, "preserve pin");
        } else {
            assert!(result.is_none(), "never reassign a missing pin");
        }
    }

    #[kani::proof]
    fn last_eligible_bucket_and_last_installed_pin_remain_distinct() {
        use routing::Assignment::{Fresh, Pinned};
        let total: usize = kani::any();
        let eligible: usize = kani::any();
        kani::assume(0 < eligible && eligible < total && total <= 256);
        let fresh = routing::select(total, eligible, Fresh(u64::MAX));
        let retained = routing::select(total, eligible, Pinned(Some(total - 1)));
        assert!(fresh == Some(eligible - 1), "last eligible bucket");
        assert!(retained == Some(total - 1), "last installed pin");
        assert!(fresh != retained, "separate key spaces");
    }

    #[kani::proof]
    fn only_draining_signers_can_leave_the_roster() {
        use routing::{MemberChange::*, MemberState::*};
        let state = match kani::any::<u8>() {
            0 => Eligible,
            1 => Draining,
            _ => Retired,
        };
        let change = match kani::any::<u8>() {
            0 => Drain,
            1 => Resume,
            _ => Retire,
        };
        let after = routing::transition(state, change);
        assert!(
            (after == Some(Draining)) == (state == Eligible && change == Drain),
            "pause only eligible member"
        );
        assert!(
            (after == Some(Eligible)) == (state == Draining && change == Resume),
            "resume only draining member"
        );
        assert!(
            (after == Some(Retired)) == (state == Draining && change == Retire),
            "retire only draining member"
        );
    }

    #[kani::proof]
    fn signed_eoa_fees_and_gas_match_every_admitted_ceiling() {
        use fee_math::Limits;
        let gas: u64 = kani::any();
        let requested: Option<u64> = kani::any();
        let (price, total, priority): (u128, Option<u128>, Option<u128>) = kani::any();
        let (fee, tip): (u128, Option<u128>) = kani::any();
        let exact = requested.unwrap_or(gas) == gas;
        let ordered = tip.unwrap_or(0) <= fee;
        assert!(
            Limits::Auto.allows(requested, gas, fee, tip) == (exact && ordered),
            "automatic prices preserve gas limit and order"
        );
        assert!(
            Limits::Legacy(price).allows(requested, gas, fee, tip)
                == (exact && tip.is_none() && fee <= price),
            "signed legacy price ceiling and type"
        );
        let valid = exact
            && ordered
            && tip.is_some()
            && fee <= total.unwrap_or(u128::MAX)
            && tip.unwrap_or(0) <= priority.unwrap_or(u128::MAX);
        let dynamic = Limits::Dynamic { total, priority };
        assert!(
            dynamic.allows(requested, gas, fee, tip) == valid,
            "signed dynamic price ceilings and type"
        );
        assert!(
            dynamic.caps() == (total, priority)
                && Limits::Legacy(price).caps() == (Some(price), None)
                && Limits::Auto.caps() == (None, None),
            "bump and signed ceilings agree"
        );
    }

    // The arithmetic proofs check the real helpers. These two adapter
    // proofs record the arguments and supply arbitrary helper results.
    // Kani scopes each substitution to just its annotated harness.
    mod fees {
        use super::fee_math;
        use std::cell::Cell;

        type Price = (u128, u32, Option<u128>);
        type Parts = (u128, u128);
        // Only one sequential call under test per proof. No threads or shared state.
        thread_local! {
            static DIVISION: Cell<Option<(u128, Parts)>> = const { Cell::new(None) };
            static BUMP: Cell<Option<(Parts, u32, Option<u128>, u128)>> = const { Cell::new(None) };
            static PRICES: Cell<[Option<(Price, u128)>; 2]> = const { Cell::new([None; 2]) };
        }

        pub(super) fn divide(value: u128) -> (u128, u128) {
            let result = kani::any();
            DIVISION.with(|slot| {
                assert!(slot.replace(Some((value, result))).is_none());
            });
            result
        }

        pub(super) fn bump(q: u128, r: u128, multiplier: u32, cap: Option<u128>) -> u128 {
            let result = kani::any();
            BUMP.with(|slot| {
                assert!(slot
                    .replace(Some(((q, r), multiplier, cap, result)))
                    .is_none());
            });
            result
        }

        pub(super) fn scalar(fee: u128, multiplier: u32, cap: Option<u128>) -> u128 {
            let result = kani::any();
            PRICES.with(|slot| {
                let mut calls = slot.get();
                let index = usize::from(calls[0].is_some());
                assert!(calls[index]
                    .replace(((fee, multiplier, cap), result))
                    .is_none());
                slot.set(calls);
            });
            result
        }

        pub(super) fn scalar_adapter() {
            let (input, multiplier, cap): Price = kani::any();
            let actual = fee_math::capped_increase(input, multiplier, cap);
            DIVISION.with(|division| {
                BUMP.with(|bump| {
                    let (value, parts) = division.take().unwrap();
                    let (passed, factor, limit, output) = bump.take().unwrap();
                    assert!(
                        value == input
                            && parts == passed
                            && factor == multiplier
                            && cap == limit
                            && actual == output,
                        "scalar fee uses both parts"
                    );
                })
            });
        }

        pub(super) fn dynamic_adapter() {
            let (fee, multiplier, cap): Price = kani::any();
            let (priority, tip_cap): (u128, Option<u128>) = kani::any();
            let actual = fee_math::capped_dynamic_fees(fee, priority, multiplier, cap, tip_cap);
            PRICES.with(|prices| {
                let [first, second] = prices.get();
                let (base, total) = first.unwrap();
                let (tip, bumped) = second.unwrap();
                assert!(
                    base == (fee, multiplier, cap)
                        && tip == (priority, multiplier, tip_cap)
                        && actual == (total, bumped.min(total)),
                    "dynamic fees use independent ceilings and amounts"
                );
            });
        }
    }

    #[kani::proof]
    #[kani::stub(fee_math::division_parts, fees::divide)]
    #[kani::stub(fee_math::capped_increase_parts, fees::bump)]
    fn scalar_adapter_uses_quotient_and_remainder() {
        fees::scalar_adapter();
    }

    #[kani::proof]
    #[kani::stub(fee_math::capped_increase, fees::scalar)]
    fn dynamic_fees_use_both_scalar_computations() {
        fees::dynamic_adapter();
    }

    #[kani::proof]
    fn quotes_fill_only_missing_eip1559_fields() {
        let total: Option<u128> = kani::any();
        let priority: Option<u128> = kani::any();
        let quoted_total: u128 = kani::any();
        let quoted_tip: u128 = kani::any();
        let result = fee_math::complete_quote(total, priority, quoted_total, quoted_tip);
        let fee = total.unwrap_or(quoted_total);
        let tip = priority.unwrap_or(quoted_tip);
        let expected = if tip <= fee {
            Some((fee, tip))
        } else if total.is_some() && priority.is_none() {
            Some((fee, fee))
        } else if total.is_none() && priority.is_some() {
            Some((tip, tip))
        } else {
            None
        };
        assert_eq!(result, expected, "only normalize the estimated component");
    }

    #[kani::proof]
    fn all_multipliers_respect_caps_and_priority() {
        let fee: u128 = kani::any();
        let priority: u128 = kani::any();
        let multiplier: u32 = kani::any();
        let fee_cap: Option<u128> = kani::any();
        let priority_cap: Option<u128> = kani::any();
        let (new_fee, new_priority) =
            fee_math::capped_dynamic_fees(fee, priority, multiplier, fee_cap, priority_cap);
        assert!(new_fee <= fee_cap.unwrap_or(u128::MAX));
        assert!(new_priority <= priority_cap.unwrap_or(u128::MAX));
        assert!(new_priority <= new_fee);
    }

    #[kani::proof]
    fn all_increases_are_nondecreasing_when_cap_permits() {
        let value: u128 = kani::any();
        let multiplier: u32 = kani::any();
        let cap: u128 = kani::any();
        kani::assume(multiplier > 100);
        kani::assume(cap >= value);
        assert!(fee_math::capped_increase(value, multiplier, Some(cap)) >= value);
    }

    #[kani::proof]
    fn actual_parts_match_mathematical_saturation_threshold() {
        let quotient: u128 = kani::any();
        let remainder: u128 = kani::any();
        let cap: Option<u128> = kani::any();
        kani::assume(remainder < 100);
        let multiplier: u32 = kani::any();
        // Specify overflow independently from saturation. The fractional
        // product is bounded by 99 * u32::MAX and fits in 39 bits.
        let factor = u128::from(multiplier);
        let fractional = remainder * factor / 100;
        let result = fee_math::capped_increase_parts(quotient, remainder, multiplier, cap);
        let (whole, high) = quotient.overflowing_mul(factor);
        let (sum, carry) = whole.overflowing_add(fractional);
        let expected = if high || carry { u128::MAX } else { sum };
        assert_eq!(
            result,
            expected.min(cap.unwrap_or(u128::MAX)),
            "exact capped product"
        );
    }

    #[kani::proof]
    fn division_parts_reconstruct_all_inputs() {
        let value: u128 = kani::any();
        let (quotient, remainder) = fee_math::division_parts(value);
        assert!(remainder < 100);
        assert!(quotient <= u128::MAX / 100);
        assert!(quotient < u128::MAX / 100 || remainder <= u128::MAX % 100);
        assert_eq!(
            quotient * 100 + remainder,
            value,
            "exact quotient reconstruction"
        );
    }

    #[kani::proof]
    fn actual_dynamic_bump_preserves_valid_order_and_values() {
        let fee: u128 = kani::any();
        let priority: u128 = kani::any();
        let fee_cap: u128 = kani::any();
        let priority_cap: u128 = kani::any();
        kani::assume(priority <= fee);
        kani::assume(fee_cap >= fee);
        kani::assume(priority_cap >= priority);
        let multiplier: u32 = kani::any();
        kani::assume(multiplier > 100);
        let (new_fee, new_priority) = fee_math::capped_dynamic_fees(
            fee,
            priority,
            multiplier,
            Some(fee_cap),
            Some(priority_cap),
        );
        assert!(new_fee >= fee, "preserve total fee");
        assert!(new_priority >= priority, "preserve priority fee");
        assert!(new_priority <= new_fee);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Run the real u128 division, min and wire guard at every legal CU
    // limit. The largest u64 bid must either fit or round to the greatest
    // price whose whole-lamport charge fits, including at the cap extremes.
    #[test]
    fn every_solana_limit_at_model_benchmark_and_integer_boundaries() {
        for cap in [0, 1, 2, 713, 5_000, 50_000, u64::MAX / 1_000_000, u64::MAX] {
            for units in 1..=1_400_000 {
                let price = landing::quote(units, u64::MAX, cap).unwrap();
                let charge = |bid: u64| (u128::from(bid) * u128::from(units)).div_ceil(1_000_000);
                assert!(charge(price) <= u128::from(cap));
                assert!(price == u64::MAX || charge(price + 1) > u128::from(cap));
            }
        }
    }

    #[test]
    fn userop_event_rejects_each_changed_byte() {
        for success in [false, true] {
            let expected = userop_event::Outcome {
                sender: [11; 20],
                paymaster: [12; 20],
                nonce: [13; 32],
                success,
                gas_cost: [14; 32],
                gas_used: [15; 32],
            };
            let mut bytes = [0; 193];
            bytes[12..32].fill(11);
            bytes[44..64].fill(12);
            bytes[64..96].fill(13);
            bytes[127] = u8::from(success);
            bytes[128..160].fill(14);
            bytes[160..192].fill(15);
            let check = |input: &[u8]| {
                expected.matches(
                    input[..32].try_into().unwrap(),
                    input[32..64].try_into().unwrap(),
                    &input[64..],
                )
            };
            for end in 64..=193 {
                assert_eq!(check(&bytes[..end]), end == 192);
            }
            for i in 0..192 {
                bytes[i] ^= 1;
                assert!(!check(&bytes[..192]), "changed byte {i}");
                bytes[i] ^= 1;
            }
        }
    }

    #[test]
    fn solana_credits_cover_limits_recovery_and_timestamps() {
        use solana_counters::Counters;
        let cases = [
            Counters {
                checks: 0,
                sends: 0,
                at_ms: 0,
            },
            Counters {
                checks: 1,
                sends: 0,
                at_ms: 0,
            },
            Counters {
                checks: 1,
                sends: 1,
                at_ms: 1,
            },
            Counters {
                checks: 1,
                sends: 2,
                at_ms: 2_000,
            },
            Counters {
                checks: 1,
                sends: 2,
                at_ms: 2_001,
            },
            Counters {
                checks: 499,
                sends: 19,
                at_ms: u64::MAX - 2_000,
            },
            Counters {
                checks: 500,
                sends: 19,
                at_ms: u64::MAX - 2_000,
            },
            Counters {
                checks: 500,
                sends: 20,
                at_ms: u64::MAX,
            },
            Counters {
                checks: u32::MAX,
                sends: u32::MAX,
                at_ms: u64::MAX,
            },
        ];
        for old in cases {
            for new in cases {
                for restored in [false, true] {
                    for resume in [false, true] {
                        check_counters(old, new, restored, resume);
                    }
                }
            }
        }
    }

    #[test]
    fn solana_claim_checks_legacy_and_durable_paths() {
        for journal in [None, Some(1)] {
            for terminal in [true, false] {
                for key in [None, Some(0), Some(u64::MAX)] {
                    for attempt in [None, Some((0, 12)), Some((u64::MAX, 0))] {
                        check_claim(journal, terminal, key, attempt);
                    }
                }
            }
        }
    }

    #[test]
    fn acknowledgements_cover_every_digest_byte_and_lost_replies() {
        let expected = [0xa5; 32];
        assert_eq!(dispatch::check_ack(expected, Ok(expected), || 1), Ok(()));
        assert_eq!(dispatch::check_ack(expected, Err(2), || 1), Err(2));
        for byte in 0..32 {
            for bit in 0..8 {
                let mut other = expected;
                other[byte] ^= 1 << bit;
                assert_eq!(dispatch::check_ack(expected, Ok(other), || 1), Err(1));
            }
        }
    }

    #[test]
    fn wire_limits_fail_closed_at_each_field_boundary() {
        use fee_math::Limits;
        for gas in [0, 1, u64::MAX] {
            for price in [0, 1, u128::MAX] {
                let dynamic = Limits::Dynamic {
                    total: Some(price),
                    priority: Some(0),
                };
                assert!(dynamic.allows(Some(gas), gas, price, Some(0)));
                assert!(!dynamic.allows(Some(gas), gas, price, None));
                assert!(!dynamic.allows(None, gas, price, Some(1)));
                assert!(!dynamic.allows(Some(gas), !gas, price, Some(0)));
                assert!(Limits::Legacy(price).allows(None, gas, price, None));
                assert!(!Limits::Legacy(price).allows(None, gas, price, Some(0)));
                assert!(Limits::Auto.allows(None, gas, price, Some(price)));
                assert!(!Limits::Auto.allows(Some(gas), !gas, price, None));
                assert_eq!(Limits::Legacy(price).caps(), (Some(price), None));
                assert_eq!(dynamic.caps(), (Some(price), Some(0)));
                if let Some(more) = price.checked_add(1) {
                    assert!(!Limits::Legacy(price).allows(None, gas, more, None));
                    assert!(!dynamic.allows(None, gas, more, Some(0)));
                    assert!(!Limits::Auto.allows(None, gas, price, Some(more)));
                }
            }
        }
    }

    #[test]
    fn type4_release_needs_rollback_or_strict_advance_after_cleanup() {
        let mut barrier = nonce::Type4Barrier {
            nonce: 14,
            cursor: 15,
            reserved: true,
            recycled: false,
        };
        assert!(!barrier.needs_latest());
        assert!(barrier.blocks(Some(15)));
        barrier.reserved = false;
        assert!(barrier.needs_latest());
        assert!(barrier.blocks(None));
        assert!(barrier.blocks(Some(14)));
        assert!(!barrier.blocks(Some(15)));
        barrier.recycled = true;
        assert!(!barrier.blocks(None));
        barrier.recycled = false;
        barrier.cursor = 14;
        assert!(!barrier.blocks(None));
    }

    #[test]
    fn chain_and_delegation_caps_never_widen_the_window() {
        for limit in [0, 1, 2, 19, 20, 21, 50, 4096, u64::MAX] {
            assert_eq!(dispatch::window(limit, 1, Some(false)), limit);
            assert_eq!(dispatch::window(limit, 1628, Some(false)), limit.min(20));
            for chain in [1, 1628] {
                for delegation in [None, Some(true)] {
                    assert_eq!(dispatch::window(limit, chain, delegation), limit.min(1));
                }
            }
        }
    }

    #[test]
    fn a_full_window_only_accelerates_polling_with_unsigned_work() {
        use std::time::Duration;
        let mut cycle = dispatch::Cycle {
            unsigned: true,
            submitted: true,
            recovering: false,
            progressed: true,
        };
        assert_eq!(
            cycle.delay(Some(false), true),
            Some(Duration::from_millis(300))
        );
        assert_eq!(cycle.delay(Some(false), false), None);
        cycle.unsigned = false;
        assert!(cycle.remaining());
        assert_eq!(cycle.delay(Some(false), true), Some(Duration::from_secs(1)));
        assert!(cycle.interruptible(Duration::from_secs(1)));
        assert!(!cycle.interruptible(Duration::from_millis(999)));
        cycle.submitted = false;
        assert!(!cycle.remaining());
        cycle.recovering = true;
        assert!(cycle.remaining());
        assert_eq!(cycle.delay(None, true), Some(Duration::from_secs(1)));
        assert!(!cycle.interruptible(Duration::from_secs(1)));
    }

    #[test]
    fn decimal_scores_straddle_each_delay_exactly() {
        use std::time::Duration;
        let epoch = 1_800_000_000;
        for nanos in [0, 1, 1_234_567, 999_999_999] {
            let now = Duration::new(epoch, nanos);
            for delay in [1, 999_999, 1_000_000, 400_000_000, 999_999_999] {
                let delay = Duration::new(0, delay);
                let due = deadline::delay_millis(now, delay);
                let target = (now + delay).as_nanos();
                let parse = |ms| deadline::score(ms).parse::<f64>().unwrap();
                assert_eq!(due, target.div_ceil(1_000_000));
                assert!(parse(due - 1) < parse(due) && parse(due) < parse(due + 1));
            }
            for seconds in [0, 1, 2, 10, u64::MAX] {
                let delay = Duration::new(seconds, 789_123_456);
                let due = deadline::delay_millis(now, delay);
                assert_eq!(due, (now.as_nanos() + delay.as_nanos()).div_ceil(1_000_000));
                assert_eq!(deadline::representable(due), seconds != u64::MAX);
            }
        }
        let limit = (1u128 << 43) * 1_000;
        let parse = |ms| deadline::score(ms).parse::<f64>().unwrap();
        for ms in limit - 1024..limit {
            assert!(deadline::representable(ms));
            assert!(parse(ms - 1) < parse(ms) && parse(ms) < parse(ms + 1));
        }
        assert!(!deadline::representable(limit));
    }

    #[test]
    fn stored_roles_and_extreme_attempt_counts() {
        use AdmissionState::*;
        for bound in [false, true] {
            for tag in [Admitted, Terminal, Quarantined] {
                assert_eq!(
                    tag.phase(bound),
                    state_table::STATES[stored_row(tag, bound)]
                );
            }
            for solana in [false, true] {
                for attempts in [0, 1, 2, u64::MAX] {
                    let history = policy::ActiveHistory {
                        solana,
                        bound,
                        attempts,
                        other_key: false,
                        terminal: false,
                    };
                    assert_eq!(
                        history.consistent(),
                        bound == (attempts > 0) && (!solana || attempts <= 1)
                    );
                }
            }
        }
    }

    #[test]
    fn history_step_for_all_phases_and_actions() {
        for phase in state_table::STATES {
            for action in state_table::INPUTS {
                assert!(
                    preserves_journal_history(phase, action),
                    "{phase:?} {action:?}"
                );
            }
        }
    }

    #[test]
    fn early_confirmation_is_only_a_bounded_delay() {
        use solana_finality::confirmed_delay;
        use std::time::Duration;
        for (count, expected) in [
            (None, 1_000),
            (Some(0), 16_000),
            (Some(2), 16_000),
            (Some(3), 15_500),
            (Some(17), 8_500),
            (Some(27), 3_500),
            (Some(31), 1_500),
            (Some(32), 1_000),
            (Some(33), 1_000),
            (Some(34), 1_000),
            (Some(usize::MAX), 1_000),
        ] {
            let delay = confirmed_delay(Duration::from_secs(1), count);
            assert_eq!(delay, Duration::from_millis(expected));
            assert_eq!(confirmed_delay(Duration::MAX, count), Duration::MAX);
        }
    }

    #[test]
    fn checkpoint_and_signature_evidence_boundaries() {
        use evm_finality::{checkpoint, coverage, Checkpoint::*, Coverage::*, Prior};
        use solana_finality::{receipt_matches, status, Status};
        assert_eq!(coverage(u64::MAX, u64::MAX, 1), Overflow);
        assert_eq!(coverage(50, 52, 3), Pending);
        assert_eq!(coverage(50, 54, 3), Qualified(51));
        let observed = || {
            Some(Prior {
                height: 51,
                same_hash: false,
                same_policy: true,
            })
        };
        assert!(checkpoint(observed(), 51).exclusive());
        assert!(!checkpoint(observed(), 52).exclusive());
        assert_eq!(checkpoint(observed(), 51).compare(false), Retry);
        assert_eq!(checkpoint(observed(), 51).compare(true), Halt);
        assert_eq!(checkpoint(observed(), 52).compare(true), Advance);
        assert_eq!(
            checkpoint(
                Some(Prior {
                    height: 51,
                    same_hash: true,
                    same_policy: true
                }),
                51
            ),
            Reuse
        );
        assert_eq!(
            status(15, 20, true, true, &Some(1), &Err(1)),
            Status::ReadReceipt
        );
        assert_eq!(
            status(15, 20, false, true, &Some(1), &Err(1)),
            Status::Pending
        );
        assert_eq!(
            status(15, 14, true, true, &Some(1), &Err(1)),
            Status::Inconsistent
        );
        assert!(receipt_matches(
            15,
            15,
            true,
            &Some(1),
            Some((&Some(1), &Err(1)))
        ));
        assert!(!receipt_matches(
            15,
            15,
            true,
            &Some(1),
            Some((&Some(1), &Err(2)))
        ));
    }

    #[test]
    fn last_representable_nonce_and_consumed_prefix() {
        let max = nonce::MAX_CURSOR;
        assert_eq!(max, 9_007_199_254_740_991);
        assert_eq!(nonce::end(max - 1, 1), Some(max));
        assert_eq!(nonce::end(max - 1, 2), None);
        assert_eq!(nonce::reservation_end(4, 6, 2), None);
        assert_eq!(nonce::reservation_end(4, 6, 3), Some(7));
        assert_eq!(nonce::reservation_end(max - 2, max - 1, 2), Some(max));
        assert_eq!(nonce::reservation_end(max - 1, max, 2), None);
        assert_eq!(nonce::end(u64::MAX, 1), None);
        assert_eq!(nonce::end(0, 0), None);
        assert_eq!(nonce::budget(max - 1, max - 2, 50, 2, 1, 100), Some(1));
        assert_eq!(nonce::budget(1, 2, 50, 0, 0, 100), None);
        assert_eq!(nonce::budget(1, 0, 50, u64::MAX, 1, u64::MAX), Some(0));
        assert_eq!(nonce::cleanup(313, Some(250)), Some(313));
        assert_eq!(nonce::cleanup(0, None), Some(0));
        assert_eq!(nonce::cleanup(0, Some(max)), None);
        assert!(nonce::recyclable(10, 13, 11));
        assert!(!nonce::recyclable(10, 13, 9));
        assert!(!nonce::recyclable(10, 13, 12));
    }

    #[test]
    fn receipt_deadlines_and_busy_page_boundaries() {
        let mut page = dispatch::ReceiptPage {
            requested: 512,
            settled: 512,
            succeeded: 0,
            reverted: 512,
            requeued: 0,
            cross_nonce: false,
            conflicting_hashes: false,
            unresolved: false,
        };
        for count in 0..=1_025 {
            page.requested = count;
            page.settled = count;
            page.reverted = count;
            assert_eq!(page.fast_poll(), (512..=1_024).contains(&count));
            let limit = if (512..=1_024).contains(&count) {
                96
            } else {
                32
            };
            assert_eq!(dispatch::terminal_window(count), limit);
            page.succeeded = usize::MAX;
            page.reverted = count + 1;
            assert!(!page.fast_poll());
            page.succeeded = 0;
        }
        for (fast, delay) in [(false, 5_000), (true, 1_000)] {
            let start = u64::MAX - delay;
            assert!(dispatch::poll_due(u64::MAX, start, fast));
            assert!(!dispatch::poll_due(u64::MAX - 1, start, fast));
            assert!(!dispatch::poll_due(u64::MAX, start + 1, fast));
            assert!(!dispatch::poll_due(0, start, fast));
        }
    }

    #[test]
    fn every_pair_of_preparation_and_broadcast_limits() {
        for p in (0..=129).chain([usize::MAX]) {
            for b in (0..=129).chain([usize::MAX]) {
                let valid = (1..=128).contains(&p) && (1..=128).contains(&b);
                assert_eq!(dispatch::preparation_limit(p, b), valid.then_some(p));
            }
        }
    }

    #[test]
    fn every_supported_dispatch_limit_and_both_boundaries() {
        for fresh in [false, true] {
            let cap = if fresh { 64 } else { 32 };
            for limit in 1..=128 {
                let (groups, width) = dispatch::layout(limit, fresh).unwrap();
                assert_eq!(groups, 1 + (limit - 1) / cap);
                assert!((1..=cap).contains(&width));
                assert!(groups * width <= limit && groups * width + groups > limit);
            }
            for invalid in [0, 129, usize::MAX] {
                assert_eq!(dispatch::layout(invalid, fresh), None);
            }
        }
    }

    #[test]
    fn split_only_when_the_complete_record_exceeds_the_remaining_bytes() {
        let limit = 1_048_576;
        for split in [
            [limit, 0, 0],
            [0, limit, 0],
            [0, 0, limit],
            [limit - 2, 1, 1],
        ] {
            assert_eq!(policy::charge_status(limit, split), Some(0));
            assert_eq!(policy::charge_status(limit - 1, split), None);
            assert_eq!(policy::charge_status(limit + 1, split), Some(1));
        }
        assert_eq!(policy::charge_status(u32::MAX, [u32::MAX, 1, 0]), None);
        assert_eq!(policy::charge_status(u32::MAX, [0, 1, u32::MAX]), None);
    }

    #[test]
    fn exact_domain_edges() {
        use policy::SolanaRecoveryBroadcast::*;
        assert_eq!(
            fee_math::capped_dynamic_fees(100, 60, 120, Some(50), None),
            (50, 50)
        );
        assert_eq!(
            policy::recovery_credit(0, 0, 1),
            Some(Granted {
                broadcasts: 1,
                at_ms: 1
            })
        );
        assert_eq!(
            policy::recovery_credit(19, 123, 2122),
            Some(Wait { retry_after_ms: 1 })
        );
        assert_eq!(policy::recovery_credit(20, 123, 2123), Some(Exhausted));
        assert!(policy::fits(0, 0, 1, usize::MAX));
        assert!(!policy::fits(1, usize::MAX, 1, 1));
        for n in 1..=256 {
            use routing::Assignment::*;
            assert_eq!(routing::select(n, n, Fresh(0)), Some(0));
            assert_eq!(routing::select(n, n, Fresh(u64::MAX)), Some(n - 1));
            assert_eq!(routing::select(n, n, Pinned(None)), None);
            assert_eq!(routing::select(n, n, Pinned(Some(n))), None);
        }
    }

    #[test]
    fn every_eligible_signer_gets_an_equal_share_to_within_one_hash() {
        use routing::{select, Assignment::Fresh, MAX_MEMBERS};
        // The symbolic proof places any chosen hash inside one interval.
        // Invert that inequality independently for all possible intervals.
        let space = 1u128 << 64;
        for total in 1..=MAX_MEMBERS {
            for active in 1..=total {
                let n = active as u128;
                let mut start = 0;
                let mut larger = 0;
                for index in 0..active {
                    let end = ((index as u128 + 1) * space).div_ceil(n);
                    let size = end - start;
                    assert!(size == space / n || size == space / n + 1);
                    larger += u128::from(size > space / n);
                    for edge in [start, end - 1] {
                        let hash = u64::try_from(edge).unwrap();
                        assert_eq!(select(total, active, Fresh(hash)), Some(index));
                    }
                    start = end;
                }
                assert_eq!(start, space);
                assert_eq!(larger, space % n);
            }
        }
    }

    #[test]
    fn eligibility_and_rotation_reference_table() {
        use routing::{Assignment::*, MemberChange::*, MemberState::*};
        for total in 0..=257 {
            for eligible in 0..=total + 1 {
                let well_formed = total <= 256 && eligible <= total;
                let first = well_formed && eligible != 0;
                assert_eq!(
                    routing::select(total, eligible, Fresh(0)),
                    first.then_some(0)
                );
                assert_eq!(
                    routing::select(total, eligible, Fresh(u64::MAX)),
                    first.then(|| eligible - 1)
                );
                assert_eq!(
                    routing::select(total, eligible, Pinned(Some(0))),
                    (well_formed && total > 0).then_some(0)
                );
            }
        }
        let table = [
            [Some(Draining), None, None],
            [None, Some(Eligible), Some(Retired)],
            [None, None, None],
        ];
        for (i, state) in [Eligible, Draining, Retired].into_iter().enumerate() {
            for (j, action) in [Drain, Resume, Retire].into_iter().enumerate() {
                assert_eq!(routing::transition(state, action), table[i][j]);
            }
        }
    }

    #[test]
    fn only_live_intents_need_a_member_and_batch_windows_stay_bounded() {
        assert!(AdmissionState::Admitted.requires_pool_member());
        assert!(!AdmissionState::Terminal.requires_pool_member());
        assert!(!AdmissionState::Quarantined.requires_pool_member());
        use solana_finality::StatusBatchWindow;
        assert_eq!(StatusBatchWindow::default().duration().as_millis(), 5);
        for ms in [0, 1, 25, 26, u64::MAX] {
            assert_eq!(
                StatusBatchWindow::from_millis(ms).map(|w| w.duration().as_millis()),
                (1..=25).contains(&ms).then_some(u128::from(ms))
            );
        }
    }

    #[test]
    fn partial_quotes_and_replacement_windows() {
        assert_eq!(fee_math::complete_quote(Some(4), None, 8, 6), Some((4, 4)));
        assert_eq!(fee_math::complete_quote(None, Some(7), 6, 5), Some((7, 7)));
        assert_eq!(fee_math::complete_quote(None, None, 0, 1), None);
        assert_eq!(dispatch::replacement_delay_ms(1), 60_000);
        assert_eq!(dispatch::replacement_delay_ms(usize::MAX), 960_000);
    }

    #[test]
    fn wide_reference_boundary_examples() {
        for value in [
            0,
            1,
            99,
            100,
            101,
            u128::MAX / 120,
            u128::MAX / 120 + 1,
            u128::MAX / 6 * 5,
            u128::MAX,
        ] {
            for multiplier in [0, 1, 100, 120, u32::MAX] {
                for cap in [None, Some(0), Some(7), Some(u128::MAX)] {
                    assert_eq!(
                        fee_math::capped_increase(value, multiplier, cap),
                        wide_reference(value, multiplier, cap)
                    );
                }
            }
        }
        assert_eq!(wide_reference(u128::MAX, 0, None), 0);
        assert_eq!(wide_reference(u128::MAX, 100, None), u128::MAX);
        assert_eq!(wide_reference(u128::MAX, 120, None), u128::MAX);
        assert_eq!(wide_reference(u128::MAX, u32::MAX, Some(7)), 7);
        assert_eq!(wide_reference(101, 120, None), 121);
        assert_eq!(wide_reference(99, 120, None), 118);
    }
}
