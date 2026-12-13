#![cfg(any(test, kani))]
#[path = "../../../executors/src/eoa/worker/dispatch.rs"]
mod dispatch;
#[path = "../../../executors/src/eoa/worker/fee_math.rs"]
mod fee_math;
#[path = "../../../core/src/recovery/policy.rs"]
mod policy;
#[path = "../../../core/src/pools/routing.rs"]
mod routing;
mod state_table;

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

#[cfg(kani)]
mod proofs {
    use super::*;

    #[kani::proof]
    fn dispatch_groups_respect_both_limits() {
        let limit: usize = kani::any();
        match dispatch::layout(limit) {
            None => assert!(limit == 0 || limit > 128),
            Some((groups, width)) => {
                assert!((1..=128).contains(&limit));
                assert!((1..=4).contains(&groups));
                assert!((1..=32).contains(&width));
                assert!(groups * width <= limit, "dispatch concurrency");
                assert!(groups * width + groups > limit);
            }
        }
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
        assert!(closed.decide(send) == Deny);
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
            Some(Exhausted) => assert!(count == 20),
            None => assert!(!valid),
        }
    }

    #[kani::proof]
    fn fresh_pool_assignment_is_in_the_unique_hash_bucket() {
        let members: usize = kani::any();
        let hash: u64 = kani::any();
        let result = routing::select(members, routing::Assignment::Fresh(hash));
        if members == 0 || members > 256 {
            assert!(result.is_none());
        } else {
            let index = result.unwrap();
            assert!(index < members, "pool boundary");
            let scaled = u128::from(hash) * members as u128;
            let width = 1u128 << 64;
            assert!(index as u128 * width <= scaled);
            assert!(scaled < (index as u128 + 1) * width);
        }
    }

    #[kani::proof]
    fn pool_retries_preserve_identity_or_fail_closed() {
        let members: usize = kani::any();
        let pin: Option<usize> = kani::any();
        let result = routing::select(members, routing::Assignment::Pinned(pin));
        let valid = members > 0 && members <= 256 && pin.is_some_and(|index| index < members);
        if valid {
            assert!(result == pin, "preserve pin");
        } else {
            assert!(result.is_none(), "never reassign a missing pin");
        }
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
        // q*120 + floor(r*120/100) is floor(value*120/100) by
        // Euclidean division. Specify saturation by a pre-multiply boundary,
        // using no saturating operation in the reference.
        let fractional = remainder * 120 / 100;
        let result = fee_math::capped_increase_parts(quotient, remainder, 120, cap);
        if quotient > u128::MAX / 120
            || (quotient == u128::MAX / 120 && fractional > u128::MAX % 120)
        {
            assert_eq!(result, cap.unwrap_or(u128::MAX));
        } else {
            assert_eq!(
                result,
                (quotient * 120 + fractional).min(cap.unwrap_or(u128::MAX))
            );
        }
    }

    #[kani::proof]
    fn division_parts_reconstruct_all_inputs() {
        let value: u128 = kani::any();
        let (quotient, remainder) = fee_math::division_parts(value);
        assert!(remainder < 100);
        assert!(quotient <= u128::MAX / 100);
        assert!(quotient < u128::MAX / 100 || remainder <= u128::MAX % 100);
        assert_eq!(quotient * 100 + remainder, value);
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
        let (new_fee, new_priority) =
            fee_math::capped_dynamic_fees(fee, priority, 120, Some(fee_cap), Some(priority_cap));
        assert!(new_fee >= fee);
        assert!(new_priority >= priority);
        assert!(new_priority <= new_fee);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_supported_dispatch_limit_and_both_boundaries() {
        for limit in 1..=128 {
            let (groups, width) = dispatch::layout(limit).unwrap();
            assert!((1..=32).contains(&width));
            assert!(groups * width <= limit && groups * width + groups > limit);
        }
        for invalid in [0, 129, usize::MAX] {
            assert_eq!(dispatch::layout(invalid), None);
        }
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
            assert_eq!(routing::select(n, Fresh(0)), Some(0));
            assert_eq!(routing::select(n, Fresh(u64::MAX)), Some(n - 1));
            assert_eq!(routing::select(n, Pinned(None)), None);
            assert_eq!(routing::select(n, Pinned(Some(n))), None);
        }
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
