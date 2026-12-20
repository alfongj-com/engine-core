#!/usr/bin/env python3
"""Verify production Rust policy and arithmetic and require specific mutation counterexamples."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[2]
VERSION = "0.68.0"
NONCE = Path("executors/src/eoa/nonce.rs")
CLOCK = Path("executors/src/clock.rs")
DEADLINE = Path("twmq/src/deadline.rs")
DISPATCH = Path("executors/src/eoa/worker/dispatch.rs")
FEES = Path("executors/src/eoa/worker/fee_math.rs")
PROOFS = Path("formal/rust/src/lib.rs")
POLICY = Path("core/src/recovery/policy.rs")
ROUTING = Path("core/src/pools/routing.rs")
EVM_FINALITY = Path("core/src/finality/decision.rs")
LANDING = Path("executors/src/solana_executor/landing_policy.rs")
LEADER = Path("executors/src/solana_executor/leader_policy.rs")
SOLANA_FINALITY = Path("executors/src/solana_executor/finality.rs")
SOLANA_CLAIM = Path("executors/src/solana_executor/claim.rs")
SOLANA_COUNTERS = Path("executors/src/solana_executor/counters.rs")
USEROP_EVENT = Path("executors/src/external_bundler/event.rs")
INPUTS = [LANDING, LEADER, USEROP_EVENT, EVM_FINALITY, SOLANA_FINALITY, SOLANA_CLAIM, SOLANA_COUNTERS, NONCE, DISPATCH, CLOCK, DEADLINE, FEES, POLICY, ROUTING,
          PROOFS, Path("formal/rust/src/state_table.rs"),
          Path("formal/rust/Cargo.toml"), Path("formal/rust/Cargo.lock")]
HARNESS_NAMES = {
    "solana_direct_delivery_requires_authority_and_positive_preflight",
    "solana_leader_age_requires_forward_progress",
    "solana_targets_are_the_first_two_distinct_leaders_in_eight_slots",
    "solana_tpu_contact_scope_is_exact",
    "solana_signed_budget_preserves_cap_and_limit",
    "solana_quote_cannot_exceed_wanted_or_cap",
    "solana_unit_ceiling_floors_every_limit_at_model_caps",
    "solana_quote_uses_lamports_and_requested_units",
    "solana_simulation_has_exact_headroom",
    "solana_account_data_limit_preserves_headroom_and_explicit_budgets",
    "solana_history_filters_stale_and_future_prices",
    "solana_feedback_ignores_stale_or_duplicate_observations",
    "solana_price_feedback_preserves_direction",
    "solana_pressure_is_temporary_and_does_not_treat_zero_as_a_bid",
    "solana_payer_bid_memory_cannot_cross_its_history_window",
    "solana_shared_accounts_require_four_fresh_slots_to_discount",
    "solana_zero_floor_requires_a_recent_miss_and_fresh_zero",
    "solana_confirmed_hint_needs_two_recent_positive_prices",
    "solana_pool_alert_only_invites_bounded_verified_prices",
    "quotes_fill_only_missing_eip1559_fields",
    "scalar_adapter_uses_quotient_and_remainder",
    "dynamic_fees_use_both_scalar_computations",
    "last_eligible_bucket_and_last_installed_pin_remain_distinct",
    "only_draining_signers_can_leave_the_roster",
    "history_windows_are_bounded_and_exact",
    "confirmed_polls_respect_bounds_and_configuration",
    "userop_event_requires_exact_abi",
    "depth_qualifies_only_covered_heights",
    "checkpoint_cas_is_monotone_and_fences_conflicts",
    "solana_settlement_requires_consistent_finalized_evidence",
    "solana_claim_preserves_durable_identity_and_outcome",
    "solana_projection_preserves_credits_and_spacing",
    "nonce_ranges_and_the_next_cursor_stay_exact",
    "prepared_nonce_span_has_no_gaps",
    "fresh_nonce_budget_respects_every_bound",
    "cleanup_preserves_the_consumed_prefix_and_outstanding_floor",
    "type4_barrier_requires_release_evidence",
    "eoa_acknowledgement_requires_the_exact_wire_hash",
    "receipt_deadline_is_exact_even_at_clock_limits",
    "only_complete_busy_pages_earn_an_early_check",
    "preparations_obey_their_own_limit",
    "replacement_cooldown_is_bounded_and_monotone",
    "dispatch_groups_respect_both_limits",
    "effective_window_obeys_every_upper_bound",
    "receipt_wait_only_yields_to_new_work",
    "queue_cadence_distinguishes_full_windows_from_recovery",
    "epoch_milliseconds_never_wrap",
    "delay_uses_first_safe_millisecond",
    "delay_score_respects_the_precision_limit",
    "stored_phase_and_decisions_match_reference_rows",
    "startup_accepts_only_consistent_live_history",
    "journal_decisions_match_exhaustive_table",
    "journal_events_accumulate_and_closed_intents_stay_closed",
    "prior_unsigned_decisions_always_exclude_send",
    "journal_groups_never_overflow_their_limits",
    "page_cost_is_exact_or_splits",
    "recovery_broadcast_never_replenishes_or_accelerates",
    "fresh_pool_assignment_is_in_the_unique_hash_bucket",
    "pool_retries_preserve_identity_or_fail_closed",
    "signed_eoa_fees_and_gas_match_every_admitted_ceiling",
    "all_multipliers_respect_caps_and_priority",
    "all_increases_are_nondecreasing_when_cap_permits",
    "actual_parts_match_mathematical_saturation_threshold",
    "division_parts_reconstruct_all_inputs",
    "actual_dynamic_bump_preserves_valid_order_and_values",
}


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def fingerprints():
    return {str(path): hashlib.sha256((ROOT / path).read_bytes()).hexdigest()
            for path in [*INPUTS, Path("formal/rust/check.py")]}


def verify(manifest, output, label, timeout, jobs, harness=None, expected_failure=None):
    report = output / (label + ".json")
    log = output / (label + ".log")
    # An old success must never mask a compiler error before JSON emission.
    report.unlink(missing_ok=True)
    command = ["cargo", "kani", "--manifest-path", str(manifest),
               "--output-format", "terse", "-Z", "unstable-options", "-Z", "stubbing",
               "--harness-timeout", f"{timeout}s", "--export-json", str(report)]
    if harness:
        command += ["--harness", "proofs::" + harness, "--exact"]
    else:
        command += ["-j", str(jobs)]
    print(f"Checking {label}...", flush=True)
    started = time.monotonic()
    with log.open("w") as stream:
        # The proof crate has no dependencies. Never reuse another mutation's
        # compiled crate or solver input, even with a global CARGO_TARGET_DIR.
        env = dict(os.environ, CARGO_TARGET_DIR=str(manifest.parent / "target"))
        process = subprocess.Popen(command, cwd=ROOT, stdout=stream, stderr=subprocess.STDOUT,
                                   start_new_session=True, env=env)
        try:
            code = process.wait(timeout=timeout * (len(HARNESS_NAMES) if not harness else 1) + 120)
        finally:
            # Include solver descendants if a verifier timeout leaves one alive.
            try:
                os.killpg(process.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait()
    require(report.exists(), f"{label}: verifier did not produce JSON; see {log}")
    data = json.loads(report.read_text())
    require(data["tools"]["kani"] == VERSION, "Unexpected verifier version")
    results = data["verification_results"]["results"]
    expected = {"proofs::" + name for name in ([harness] if harness else HARNESS_NAMES)}
    require(len(results) == len(expected) and {result["harness_id"] for result in results} == expected,
            f"{label}: missing or unexpected harnesses")
    failed_checks = [check for result in results for check in result["checks"]
                     if check["status"] == "Failure"]
    if expected_failure:
        require(code != 0 and all(result["status"] == "Failure" for result in results),
                f"{label}: expected a verification failure")
        require(any(check["category"] == "assertion" and expected_failure in check["description"]
                    for check in failed_checks), f"{label}: required assertion did not fail")
        require(all(error["error_type"] == "assertion_failure" for error in data["error_details"]),
                f"{label}: unrelated verifier failure")
    else:
        require(code == 0 and all(result["status"] == "Success" for result in results),
                f"{label}: proof did not succeed; see {log}")
        require(not failed_checks, f"{label}: failed checks")
    return {"label": label, "status": "expected_counterexample" if expected_failure else "proved",
            "seconds": round(time.monotonic() - started, 3), "command": command,
            "harnesses": [{"name": result["harness_id"], "status": result["status"],
                           "checks": len(result["checks"]), "duration_ms": result["duration_ms"]}
                          for result in results],
            "expected_assertion": expected_failure,
            "failed_checks": [{key: check[key] for key in ["category", "description"]}
                              for check in failed_checks]}


def verify_mutations(mutations, output, timeout, jobs):
    # Each command proves exactly one harness. The executor sets the total
    # solver budget. Production and mutation checks never overlap.
    def run(mutation):
        label, source, old, new, harness, assertion = mutation
        with tempfile.TemporaryDirectory(prefix="engine-rust-mutation-") as directory:
            mirror = Path(directory)
            for path in INPUTS:
                target = mirror / path
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(ROOT / path, target)
            target = mirror / source
            text = target.read_text()
            require(text.count(old) == 1, f"{label}: production mutation anchor changed")
            target.write_text(text.replace(old, new))
            return verify(mirror / "formal/rust/Cargo.toml", output, label,
                          timeout, jobs, harness, assertion)

    with ThreadPoolExecutor(max_workers=jobs) as pool:
        yield from pool.map(run, mutations)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=ROOT / "formal/rust/results")
    parser.add_argument("--timeout", type=int, default=300)
    parser.add_argument("--jobs", type=int, default=2, help="concurrent proofs or independent mutation builds")
    args = parser.parse_args()
    require(30 <= args.timeout <= 3600 and 1 <= args.jobs <= 8, "Invalid resource bounds")
    version = subprocess.check_output(["cargo", "kani", "--version"], text=True)
    require(re.search(r"Kani Rust Verifier ([\d.]+)", version).group(1) == VERSION,
            f"Install kani-verifier {VERSION}")
    output = args.output_dir.resolve()
    output.mkdir(parents=True, exist_ok=True)
    hashes = fingerprints()
    outcome = {"status": "incomplete", "kani_version": VERSION, "source_sha256": hashes,
               "jobs": args.jobs, "runs": []}
    started = time.monotonic()
    try:
        mutations = [
            ("send_after_lease_loss", LEADER, "still_owner && fresh_route", "fresh_route",
             "solana_direct_delivery_requires_authority_and_positive_preflight", "last owner fence"),
            ("ignore_known_rejection", LEADER, "rpc_ack.unwrap_or(signed_simulation)",
             "(rpc_ack.unwrap_or(false) || signed_simulation)",
             "solana_direct_delivery_requires_authority_and_positive_preflight", "known rejection wins"),
            ("rejuvenate_stale_tip", LEADER, "slot == last => previous", "slot == last => Some((slot, now))",
             "solana_leader_age_requires_forward_progress", "do not rejuvenate a frozen slot"),
            ("route_beyond_window", LEADER, ".take(LOOKAHEAD)", ".take(LOOKAHEAD + 1)",
             "solana_targets_are_the_first_two_distinct_leaders_in_eight_slots", "nearest distinct scheduled peer"),
            ("dial_private_network", LEADER, "0 | 10 | 127", "0 | 127",
             "solana_tpu_contact_scope_is_exact", "network scope and port"),
            ("share_absence_as_price", LANDING, "floor.max(peer.min(", "floor.saturating_mul(2).max(peer.min(",
             "solana_pool_alert_only_invites_bounded_verified_prices", "no speculative pool increase"),
            ("ignore_pool_step", LANDING, "floor.saturating_mul(4)", "u64::MAX",
             "solana_pool_alert_only_invites_bounded_verified_prices", "bounded pool step"),
            ("stale_pool_probe", LANDING, "|p| p.active(now, target, floor)", "|_| true",
             "solana_pool_alert_only_invites_bounded_verified_prices", "pool alert lifetime"),
            ("count_paid_as_zero", LANDING, "if price == 0\n        && seen", "if price != 0\n        && seen",
             "solana_zero_floor_requires_a_recent_miss_and_fresh_zero", "only absent zero bids can enable a lookup"),
            ("unbounded_zero_lookup", LANDING, "age < 12", "age <= 12",
             "solana_zero_floor_requires_a_recent_miss_and_fresh_zero", "recent stall and live zero floor"),
            ("largest_peer_bid", LANDING, "a.1.min(b.1)", "a.1.max(b.1)",
             "solana_confirmed_hint_needs_two_recent_positive_prices", "smaller confirmed bid"),
            ("stale_second_peer", LANDING, "now.checked_sub(b.0).is_some_and(|age| age < 4)", "true",
             "solana_confirmed_hint_needs_two_recent_positive_prices", "do not bid on stale peer receipts"),
            ("round_up_ceiling", LANDING, "budget / u128::from(units)", "budget.div_ceil(u128::from(units))",
             "solana_unit_ceiling_floors_every_limit_at_model_caps", "floor the micro-lamport ceiling"),
            ("quote_wrong_unit", LANDING, "unit_ceiling(u128::from(cap) * MICRO, units)", "unit_ceiling(u128::from(cap), units)",
             "solana_quote_uses_lamports_and_requested_units", "priority cap conversion"),
            ("quote_ignores_ceiling", LANDING, "u128::from(wanted).min(ceiling) as u64", "wanted",
             "solana_quote_uses_lamports_and_requested_units", "clip requested price to ceiling"),
            ("unchecked_quote", LANDING, "permitted(units, price, cap, None).then_some(price)", "Some(price)",
             "solana_quote_cannot_exceed_wanted_or_cap", "Solana quote cap"),
            ("stale_payer", LANDING, "fresh(now, self.slot)", "true",
             "solana_payer_bid_memory_cannot_cross_its_history_window", "payer bid freshness"),
            ("keep_old_spike", LANDING, "self.count < 4 && now", "self.count <= 4 && now",
             "solana_shared_accounts_require_four_fresh_slots_to_discount", "fresh shared prices only"),
            ("discount_on_one_slot", LANDING, "self.count >= 4", "self.count >= 1",
             "solana_shared_accounts_require_four_fresh_slots_to_discount", "conservative shared account estimate"),
            ("unbounded_peer", LANDING, "peer.min(self.price.saturating_mul(4))", "peer",
             "solana_pressure_is_temporary_and_does_not_treat_zero_as_a_bid", "bounded verified step"),
            ("stall_without_samples", LANDING, "self.price.saturating_mul(2)\n        };", "self.price\n        };",
             "solana_pressure_is_temporary_and_does_not_treat_zero_as_a_bid", "bounded pressure hint"),
            ("permanent_pressure", LANDING, "u64::from(target) + 10", "u64::MAX",
             "solana_pressure_is_temporary_and_does_not_treat_zero_as_a_bid", "ignore stale pressure or zero market"),
            ("pressure_on_old_miss", LANDING, "deadline + 4).contains(&age)", "deadline + 5).contains(&age)",
             "solana_pressure_is_temporary_and_does_not_treat_zero_as_a_bid", "only recent stalled quotes"),
            ("reverse_price_feedback", LANDING, "base + 3 * i16::from(feedback.level)", "base - 3 * i16::from(feedback.level)",
             "solana_price_feedback_preserves_direction", "feedback bid direction"),
            ("ignore_priority_cap", LANDING, "<= u128::from(cap) * MICRO", "<= u128::MAX",
             "solana_signed_budget_preserves_cap_and_limit", "signed Solana budget"),
            ("replace_explicit_limit", LANDING, "|limit| limit == units", "|_| true",
             "solana_signed_budget_preserves_cap_and_limit", "signed Solana budget"),
            ("omit_simulation_margin", LANDING, "units.div_ceil(10)", "0",
             "solana_simulation_has_exact_headroom", "ten percent headroom"),
            ("omit_data_margin", LANDING, "(n * 2).clamp(MIN_DATA, MAX_DATA)", "n.clamp(MIN_DATA, MAX_DATA)",
             "solana_account_data_limit_preserves_headroom_and_explicit_budgets", "account data headroom"),
            ("accept_missing_data_limit", LANDING, "(Some(_), None) => true", "(_, None) => true",
             "solana_account_data_limit_preserves_headroom_and_explicit_budgets", "signed data limit"),
            ("stale_fee", LANDING, "age < 20", "age <= 20",
             "solana_history_filters_stale_and_future_prices", "fresh slots only"),
            ("late_feedback", LANDING, "sent < slot", "sent == slot",
             "solana_feedback_ignores_stale_or_duplicate_observations", "ignore stale observations"),
            ("noncanonical_sender", USEROP_EVENT, "sender[..12] == [0; 12]", "true",
             "userop_event_requires_exact_abi", "exact UserOperation event words"),
            ("unknown_paymaster", USEROP_EVENT, "paymaster[12..] == self.paymaster", "true",
             "userop_event_requires_exact_abi", "exact UserOperation event words"),
            ("truncated_success", USEROP_EVENT, "data[32..63] == [0; 31]", "true",
             "userop_event_requires_exact_abi", "exact UserOperation event words"),
            ("swapped_gas", USEROP_EVENT, "data[64..96] == self.gas_cost", "data[64..96] == self.gas_used",
             "userop_event_requires_exact_abi", "exact UserOperation event words"),
            ("unqualified_tip", EVM_FINALITY, "Qualified(head - depth)", "Qualified(head)",
             "depth_qualifies_only_covered_heights", "qualified boundary"),
            ("stale_checkpoint", EVM_FINALITY, "if !observation_current {", "if false {",
             "checkpoint_cas_is_monotone_and_fences_conflicts", "checkpoint decision"),
            ("shared_chain_halt", EVM_FINALITY, "matches!(self, Self::Halt)", "false",
             "checkpoint_cas_is_monotone_and_fences_conflicts", "checkpoint halt isolation"),
            ("ignore_fork", EVM_FINALITY, "&& !prior.same_hash", "&& false",
             "checkpoint_cas_is_monotone_and_fences_conflicts", "checkpoint decision"),
            ("unbounded_history_wait", SOLANA_FINALITY, "(1..=25)", "(1..=26)",
             "history_windows_are_bounded_and_exact", "bounded history window"),
            ("lost_history_boundary", SOLANA_FINALITY, "(1..=25)", "(2..=25)",
             "history_windows_are_bounded_and_exact", "all permitted windows"),
            ("history_seconds", SOLANA_FINALITY, "Duration::from_millis(ms)", "Duration::from_secs(ms)",
             "history_windows_are_bounded_and_exact", "history milliseconds"),
            ("unbounded_hint", SOLANA_FINALITY, ".min(16_000)", ".min(17_000)",
             "confirmed_polls_respect_bounds_and_configuration", "confirmed poll schedule"),
            ("ignore_interval", SOLANA_FINALITY, "base.max(", "base.min(",
             "confirmed_polls_respect_bounds_and_configuration", "confirmed poll schedule"),
            ("overestimate_progress", SOLANA_FINALITY, "34usize.saturating_sub(count)", "33usize.saturating_sub(count)",
             "confirmed_polls_respect_bounds_and_configuration", "confirmed poll schedule"),
            ("provisional_receipt", SOLANA_FINALITY, "rooted && finalized", "rooted || finalized",
             "solana_settlement_requires_consistent_finalized_evidence", "provisional status"),
            ("inconsistent_receipt", SOLANA_FINALITY, "&& error.as_ref() == result.as_ref().err()", "",
             "solana_settlement_requires_consistent_finalized_evidence", "Solana terminal evidence"),
            ("untracked_send_clock", SOLANA_COUNTERS, "(self.sends == 0) == (self.at_ms == 0)", "true",
             "solana_projection_preserves_credits_and_spacing", "broadcast credit and spacing"),
            ("ignore_send_spacing", SOLANA_COUNTERS, "now.saturating_sub(self.at_ms) >= MIN_SEND_INTERVAL_MS", "true",
             "solana_projection_preserves_credits_and_spacing", "broadcast credit and spacing"),
            ("move_send_time", SOLANA_COUNTERS, "self.at_ms == next.at_ms", "true",
             "solana_projection_preserves_credits_and_spacing", "exact Solana projection transition"),
            ("bypass_resume", SOLANA_COUNTERS, "self.checks == next.checks || next.checks == self.checks.saturating_add(1)", "true",
             "solana_projection_preserves_credits_and_spacing", "exact Solana projection transition"),
            ("refund_send_credit", SOLANA_COUNTERS, "next.sends > self.sends", "true",
             "solana_projection_preserves_credits_and_spacing", "exact Solana projection transition"),
            ("restore_too_many", SOLANA_COUNTERS, "next.sends <= MAX_BROADCASTS_PER_ATTEMPT", "true",
             "solana_projection_preserves_credits_and_spacing", "exact Solana projection transition"),
            ("skip_original_grant", SOLANA_COUNTERS, "restored || next.sends == self.sends + 1", "true",
             "solana_projection_preserves_credits_and_spacing", "exact Solana projection transition"),
            ("sign_after_refusal", SOLANA_CLAIM, "if terminal => Some(Rejected(journal))",
             "if terminal => Some(Prepare(Some(journal)))",
             "solana_claim_preserves_durable_identity_and_outcome", "prepare only unsigned live work"),
            ("ignore_signature", SOLANA_CLAIM, "if key == key_of(&attempt)", "if true",
             "solana_claim_preserves_durable_identity_and_outcome", "park mismatched projection"),
            ("lose_terminal_restore", SOLANA_CLAIM, "key,\n            terminal,",
             "key,\n            terminal: false,",
             "solana_claim_preserves_durable_identity_and_outcome", "restore exact signature and finality"),
            ("inexact_nonce_cursor", NONCE, "next <= MAX_CURSOR", "next <= MAX_CURSOR + 1",
             "nonce_ranges_and_the_next_cursor_stay_exact", "exact nonce range"),
            ("accept_nonce_gap", NONCE, "next - 1 == last", "next - 1 <= last",
             "prepared_nonce_span_has_no_gaps", "prepared nonce span"),
            ("ignore_retained_budget", NONCE, "slots.min(headroom)", "slots",
             "fresh_nonce_budget_respects_every_bound", "fresh nonce budget"),
            ("reuse_consumed_nonce", NONCE, "consumed <= nonce && nonce <", "nonce <",
             "cleanup_preserves_the_consumed_prefix_and_outstanding_floor", "recycled nonce bounds"),
            ("ignore_type4_reservation", NONCE, "self.reserved || (self.needs_latest()", "(self.needs_latest()",
             "type4_barrier_requires_release_evidence", "occupied type-4 nonce"),
            ("release_type4_at_equality", NONCE, "count <= self.nonce", "count < self.nonce",
             "type4_barrier_requires_release_evidence", "type-4 release evidence"),
            ("forget_type4_recycling", NONCE, "self.cursor > self.nonce && !self.recycled", "self.cursor > self.nonce",
             "type4_barrier_requires_release_evidence", "type-4 latest read"),
            ("wrapping_timestamp", CLOCK, "elapsed.as_millis().try_into().unwrap_or(u64::MAX)",
             "elapsed.as_millis() as u64", "epoch_milliseconds_never_wrap", "saturate milliseconds"),
            ("drop_subseconds", CLOCK, "elapsed.as_millis().try_into().unwrap_or(u64::MAX)",
             "elapsed.as_secs().saturating_mul(1_000)", "epoch_milliseconds_never_wrap", "saturate milliseconds"),
            ("early_short_nack", DEADLINE, "fraction.div_ceil(1_000_000)", "fraction / 1_000_000",
             "delay_uses_first_safe_millisecond", "first safe millisecond"),
            ("delay_changes_units", DEADLINE, "+ u128::from(delay.as_secs())) * 1_000",
             "+ u128::from(delay.as_secs())) * 1",
             "delay_uses_first_safe_millisecond", "no clock wrap"),
            ("merge_deadline_quanta", DEADLINE, "millis < (1u128 << 43)", "millis <= (1u128 << 43)",
             "delay_score_respects_the_precision_limit", "millisecond score bound"),
            ("interrupt_recovery", DISPATCH, "&& !self.unsigned && !self.recovering;", "&& !self.unsigned;",
             "receipt_wait_only_yields_to_new_work", "only ordinary receipt waits"),
            ("interrupt_backoff", DISPATCH, "delay == Duration::from_secs(1)", "delay >= Duration::from_secs(1)",
             "receipt_wait_only_yields_to_new_work", "only ordinary receipt waits"),
            ("acknowledge_prefix", DISPATCH, "reply? != expected", "reply?[0] != expected[0]",
             "eoa_acknowledgement_requires_the_exact_wire_hash", "acknowledge only the expected wire"),
            ("acknowledge_lost_response", DISPATCH, "reply? != expected", "reply.unwrap_or(expected) != expected",
             "eoa_acknowledgement_requires_the_exact_wire_hash", "preserve uncertain RPC errors"),
            ("allow_small_receipt_page", DISPATCH, "(512..=MAX_RECEIPTS_PER_POLL)", "(511..=MAX_RECEIPTS_PER_POLL)",
             "only_complete_busy_pages_earn_an_early_check", "complete busy page"),
            ("ignore_receipt_absence", DISPATCH, "&& !self.unresolved", "",
             "only_complete_busy_pages_earn_an_early_check", "complete busy page"),
            ("ignore_receipt_dispute", DISPATCH, "&& !self.conflicting_hashes", "",
             "only_complete_busy_pages_earn_an_early_check", "complete busy page"),
            ("ignore_receipt_requeue", DISPATCH, "self.requeued == 0", "self.requeued <= 1",
             "only_complete_busy_pages_earn_an_early_check", "complete busy page"),
            ("skip_revert_tally", DISPATCH, "self.succeeded.checked_add(self.reverted)", "Some(self.succeeded)",
             "only_complete_busy_pages_earn_an_early_check", "complete busy page"),
            ("wrap_receipt_total", DISPATCH, "self.succeeded.checked_add(self.reverted)", "Some(self.succeeded.wrapping_add(self.reverted))",
             "only_complete_busy_pages_earn_an_early_check", "complete busy page"),
            ("ignore_receipt_count", DISPATCH, "self.requested == self.settled", "self.requested >= self.settled",
             "only_complete_busy_pages_earn_an_early_check", "complete busy page"),
            ("always_use_short_delay", DISPATCH, "if fast {", "if true {",
             "receipt_deadline_is_exact_even_at_clock_limits", "receipt deadline"),
            ("rewind_receipt_clock", DISPATCH, "now.saturating_sub(last)", "now.wrapping_sub(last)",
             "receipt_deadline_is_exact_even_at_clock_limits", "receipt deadline"),
            ("early_receipt_poll", DISPATCH, "now.saturating_sub(last) >=", "now.saturating_sub(last).saturating_add(1) >=",
             "receipt_deadline_is_exact_even_at_clock_limits", "receipt deadline"),
            ("oversized_terminal_window", DISPATCH, "if busy_page(requested) {", "if true {",
             "only_complete_busy_pages_earn_an_early_check", "terminal decision limit"),
            ("undersized_terminal_window", DISPATCH, "if busy_page(requested) {", "if false {",
             "only_complete_busy_pages_earn_an_early_check", "terminal decision limit"),
            ("oversized_recovery_grant", DISPATCH, "MAX_RECOVERY_GROUP: usize = 32", "MAX_RECOVERY_GROUP: usize = 64",
             "dispatch_groups_respect_both_limits", "minimum grant slots"),
            ("undersized_fresh_grant", DISPATCH, "MAX_FRESH_GROUP: usize = 64", "MAX_FRESH_GROUP: usize = 32",
             "dispatch_groups_respect_both_limits", "minimum grant slots"),
            ("rapid_replacement", DISPATCH, "60_000 << attempts", "1_000 << attempts",
             "replacement_cooldown_is_bounded_and_monotone", "replacement cooldown"),
            ("uncapped_delay", DISPATCH, "saturating_sub(1).min(4)", "saturating_sub(1).min(5)",
             "replacement_cooldown_is_bounded_and_monotone", "replacement cooldown"),
            ("bad_broadcast_window", DISPATCH, "!(1..=128).contains(&broadcast)", "!(0..=128).contains(&broadcast)",
             "preparations_obey_their_own_limit", "invalid preparation setting"),
            ("crossed_prep_limit", DISPATCH, "Some(preparation)", "Some(broadcast)",
             "preparations_obey_their_own_limit", "independent preparation limit"),
            ("zero_prepare", DISPATCH, "!(1..=128).contains(&preparation)", "!(0..=128).contains(&preparation)",
             "preparations_obey_their_own_limit", "invalid preparation setting"),
            ("oversubscribe_dispatch", DISPATCH, "concurrency / groups", "concurrency.div_ceil(groups)",
             "dispatch_groups_respect_both_limits", "dispatch concurrency"),
            ("chain_override_widens_window", DISPATCH, "configured.min(20)", "20",
             "effective_window_obeys_every_upper_bound", "operator window"),
            ("assume_plain_on_error", DISPATCH, "Some(true) | None =>", "None => configured, Some(true) =>",
             "effective_window_obeys_every_upper_bound", "delegation limit"),
            ("retire_with_signed_work", DISPATCH, "self.unsigned || self.submitted || self.recovering",
             "self.unsigned || self.recovering",
             "queue_cadence_distinguishes_full_windows_from_recovery", "only retire empty wallets"),
            ("accelerate_recovery", DISPATCH, "self.submitted && !self.recovering", "self.submitted",
             "queue_cadence_distinguishes_full_windows_from_recovery", "only poll a blocked window early"),
            ("spin_without_progress", DISPATCH, "self.unsigned && self.progressed", "self.unsigned",
             "queue_cadence_distinguishes_full_windows_from_recovery", "progress required for immediate"),
            ("change_admitted_gas", FEES, "expected != gas", "expected < gas",
             "signed_eoa_fees_and_gas_match_every_admitted_ceiling", "automatic prices preserve gas limit and order"),
            ("signed_tip_above_total", FEES, "tip.is_some_and(|p| p > fee)", "false",
             "signed_eoa_fees_and_gas_match_every_admitted_ceiling", "automatic prices preserve gas limit and order"),
            ("exceed_signed_gas_price", FEES, "fee <= price", "true",
             "signed_eoa_fees_and_gas_match_every_admitted_ceiling", "signed legacy price ceiling and type"),
            ("exceed_signed_max_fee", FEES, "total.is_none_or(|cap| fee <= cap)", "true",
             "signed_eoa_fees_and_gas_match_every_admitted_ceiling", "signed dynamic price ceilings and type"),
            ("exceed_signed_tip", FEES, "priority.is_none_or(|cap| p <= cap)", "true",
             "signed_eoa_fees_and_gas_match_every_admitted_ceiling", "signed dynamic price ceilings and type"),
            ("legacy_ignores_dynamic_caps", FEES, "(Self::Legacy(price), None) =>", "(Self::Dynamic { .. }, None) => true, (Self::Legacy(price), None) =>",
             "signed_eoa_fees_and_gas_match_every_admitted_ceiling", "signed dynamic price ceilings and type"),
            ("authorize_rejected", POLICY, "(Ready, Authorize { known: false, .. })",
             "(Ready | Rejected, Authorize { known: false, .. })",
             "prior_unsigned_decisions_always_exclude_send", "unsigned refusal excludes later send"),
            ("missing_division_remainder", FEES, "(value / 100, value % 100)", "(value / 100, 0)",
             "division_parts_reconstruct_all_inputs", "exact quotient reconstruction"),
            ("truncate_fractional_fee", FEES, "remainder * multiplier / 100", "remainder * multiplier / 101",
             "actual_parts_match_mathematical_saturation_threshold", "exact capped product"),
            ("shrink_dynamic_priority", FEES, "let priority = capped_increase(priority, multiplier, priority_cap)",
             "let priority = capped_increase(priority, multiplier, priority_cap).min(priority / 2)",
             "actual_dynamic_bump_preserves_valid_order_and_values", "preserve priority fee"),
            ("unclamped_quote", FEES, "quoted_tip.min(fee)", "quoted_tip",
             "quotes_fill_only_missing_eip1559_fields", "only normalize the estimated component"),
            ("underpriced_quote", FEES, "quoted_total.max(tip)", "quoted_total",
             "quotes_fill_only_missing_eip1559_fields", "only normalize the estimated component"),
            ("discard_fee_remainder", FEES, "capped_increase_parts(quotient, remainder, multiplier, cap)",
             "capped_increase_parts(quotient, 0, multiplier, cap)",
             "scalar_adapter_uses_quotient_and_remainder", "scalar fee uses both parts"),
            ("fee_cap_used_for_tip", FEES, "capped_increase(priority, multiplier, priority_cap)",
             "capped_increase(priority, multiplier, fee_cap)",
             "dynamic_fees_use_both_scalar_computations", "dynamic fees use independent ceilings and amounts"),
            ("total_used_for_tip", FEES, "capped_increase(priority, multiplier, priority_cap)",
             "capped_increase(fee, multiplier, priority_cap)",
             "dynamic_fees_use_both_scalar_computations", "dynamic fees use independent ceilings and amounts"),
            ("always_free_priority", FEES, "priority_cap).min(fee)",
             "priority_cap).min(0)",
             "dynamic_fees_use_both_scalar_computations", "dynamic fees use independent ceilings and amounts"),
            ("wrong_fee_input", FEES, "division_parts(value);",
             "division_parts(value / 2);",
             "scalar_adapter_uses_quotient_and_remainder", "scalar fee uses both parts"),
            ("wrong_fee_factor", FEES, "capped_increase_parts(quotient, remainder, multiplier, cap)",
             "capped_increase_parts(quotient, remainder, 100, cap)",
             "scalar_adapter_uses_quotient_and_remainder", "scalar fee uses both parts"),
            ("wrong_fee_result", FEES, "capped_increase_parts(quotient, remainder, multiplier, cap)",
             "capped_increase_parts(quotient, remainder, multiplier, cap).min(value)",
             "scalar_adapter_uses_quotient_and_remainder", "scalar fee uses both parts"),
            ("tip_can_exceed_total", FEES, "priority_cap).min(fee)",
             "priority_cap)",
             "dynamic_fees_use_both_scalar_computations", "dynamic fees use independent ceilings and amounts"),
            ("removed_cap", FEES, "bumped.min(cap.unwrap_or(u128::MAX))", "bumped",
             "all_multipliers_respect_caps_and_priority", "new_fee <= fee_cap.unwrap_or(u128::MAX)"),
            ("wrapping_multiply", FEES, ".saturating_mul(multiplier)", ".wrapping_mul(multiplier)",
             "all_increases_are_nondecreasing_when_cap_permits",
             "fee_math::capped_increase(value, multiplier, Some(cap)) >= value"),
            ("retired_quarantine", POLICY, "Self::Terminal | Self::Quarantined => false",
             "Self::Terminal => false, Self::Quarantined => true",
             "stored_phase_and_decisions_match_reference_rows", "only live work needs a pool member"),
            ("lost_live_pin", POLICY, "Self::Admitted => true,", "Self::Admitted => false,",
             "stored_phase_and_decisions_match_reference_rows", "only live work needs a pool member"),
            ("reopen_terminal", POLICY, "(Self::Terminal, true) => Phase::Settled",
             "(Self::Terminal, true) => Phase::Bound",
             "stored_phase_and_decisions_match_reference_rows", "stored phase"),
            ("orphaned_attempt", POLICY, "if self.other_key || self.terminal", "if self.terminal",
             "startup_accepts_only_consistent_live_history", "live history consistency"),
            ("two_solana_wires", POLICY, "!self.solana && self.attempts > 1", "self.attempts > 1",
             "startup_accepts_only_consistent_live_history", "live history consistency"),
            ("replace_immutable_wire", POLICY, "replaceable: true, ..", "..",
             "journal_decisions_match_exhaustive_table", "journal state table"),
            ("reject_after_attempt", POLICY, "(Ready, Reject { attempted: false })",
             "(Ready | Bound, Reject { attempted: false })",
             "journal_decisions_match_exhaustive_table", "journal state table"),
            ("forget_signed_history", POLICY, "(Bound, Settle { .. }) => Write(Settled)",
             "(Bound, Settle { .. }) => Write(Ready)",
             "journal_events_accumulate_and_closed_intents_stay_closed", "journal history is monotone"),
            ("prepare_after_settlement", POLICY, "(Ready | Bound, Prepare) => Reuse",
             "(Ready | Bound | Settled, Prepare) => Reuse",
             "journal_events_accumulate_and_closed_intents_stay_closed", "journal history is monotone"),
            ("omit_attempt_cost", POLICY, ".checked_sub(attempt)?", "",
             "page_cost_is_exact_or_splits", "bounded status page"),
            ("wrap_witness_cost", POLICY, ".checked_sub(witness)", ".wrapping_sub(witness).into()",
             "page_cost_is_exact_or_splits", "bounded status page"),
            ("ignore_group_bytes", POLICY, "bytes.saturating_add(next_bytes) <= MAX_BYTES", "true",
             "journal_groups_never_overflow_their_limits", "bounded group"),
            ("short_recovery_interval", POLICY, "elapsed < RECOVERY_BROADCAST_INTERVAL_MS",
             "elapsed < RECOVERY_BROADCAST_INTERVAL_MS - 1",
             "recovery_broadcast_never_replenishes_or_accelerates", "recovery interval and budget"),
            ("include_draining", ROUTING, "* eligible as u128", "* members as u128",
             "last_eligible_bucket_and_last_installed_pin_remain_distinct", "last eligible bucket"),
            ("allow_empty", ROUTING, "Assignment::Fresh(_) if eligible == 0 => None",
             "Assignment::Fresh(_) if eligible == 0 => Some(0)",
             "fresh_pool_assignment_is_in_the_unique_hash_bucket", "reject empty or inconsistent eligibility"),
            ("forget_draining_pin", ROUTING, "index < members", "index < eligible",
             "pool_retries_preserve_identity_or_fail_closed", "preserve pin"),
            ("retire_before_draining", ROUTING, "(Draining, Retire)", "(Eligible, Retire)",
             "only_draining_signers_can_leave_the_roster", "retire only draining member"),
            ("resume_retired", ROUTING, "(Draining, Resume)", "(Retired, Resume)",
             "only_draining_signers_can_leave_the_roster", "resume only draining member"),
            ("drain_again", ROUTING, "(Eligible, Drain)", "(Draining, Drain)",
             "only_draining_signers_can_leave_the_roster", "pause only eligible member"),
            ("reassign_missing_signer", ROUTING, "Assignment::Pinned(_) => None",
             "Assignment::Pinned(_) => Some(0)", "pool_retries_preserve_identity_or_fail_closed",
             "never reassign a missing pin"),
            ("out_of_range_bucket", ROUTING, ">> 64", ">> 63",
             "fresh_pool_assignment_is_in_the_unique_hash_bucket", "pool boundary"),
        ]
        # Reject stale mutations before running the more expensive symbolic proofs.
        labels = {"production"}
        for label, source, old, new, harness, assertion in mutations:
            require(label not in labels and harness in HARNESS_NAMES and assertion,
                    f"{label}: duplicate label, unknown harness or missing assertion")
            require(source in INPUTS and old != new and (ROOT / source).read_text().count(old) == 1,
                    f"{label}: production mutation anchor changed")
            labels.add(label)
        missing = HARNESS_NAMES - {m[4] for m in mutations}
        require(not missing, f"Missing mutation controls for {sorted(missing)}")
        outcome["runs"].append(verify(ROOT / "formal/rust/Cargo.toml", output, "production",
                                      args.timeout, args.jobs))
        outcome["runs"].extend(verify_mutations(mutations, output, args.timeout, args.jobs))
        require(fingerprints() == hashes, "Source changed during verification")
        outcome["status"] = "pass"
    finally:
        outcome["wall_seconds"] = round(time.monotonic() - started, 3)
        (output / "summary.json").write_text(json.dumps(outcome, indent=2) + "\n")
    print(json.dumps(outcome, indent=2))


if __name__ == "__main__":
    main()
