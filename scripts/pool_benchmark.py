#!/usr/bin/env python3
"""Offer pooled transfers to disposable local chains and audit every settlement.

A fixed --rate reveals saturation. --rate-per-member compares scaled workloads.
With --chain both, each family receives the stated rate on the same server.
A completed drain alone never qualifies a rate as sustainable.
"""
import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import threading
import time

from capacity_campaign import BoundedPool, distribution, open_loop, rate_assessment
from pool_fixture import (EVM_RECIPIENT, SOL_AMOUNT, SOL_FUNDS, build_binaries,
                          local_fixture, preflight, require, verify_transfers)


def journal_counts(fixture):
    """One snapshot. Restrict the mixed trial to each scheduled ID prefix.

    The admission and evidence indexes cover these queries. Count identities,
    not rows. Replacements and corroborating observations can repeat an ID.
    The independent final audit also checks the aggregate against all records.
    """
    if len(fixture.families) == 1:
        return {fixture.families[0]: fixture.progress()}
    with fixture.read() as db:
        return {family: db.execute("""
            SELECT (SELECT COUNT(*) FROM admissions WHERE id GLOB ?1),
                   (SELECT COUNT(*) FROM (SELECT DISTINCT id FROM attempts WHERE id GLOB ?1)),
                   (SELECT COUNT(*) FROM (SELECT DISTINCT id FROM terminal_evidence WHERE id GLOB ?1))
        """, (family + "-*",)).fetchone() for family in fixture.families}


def sample(fixture, start, phase):
    before = time.monotonic()
    progress = journal_counts(fixture)
    journal_read = time.monotonic()
    chains = {}
    for family, (admitted, attempted, terminal) in progress.items():
        if family == "evm":
            included = int(fixture.evm.rpc("eth_getBalance", [EVM_RECIPIENT, "latest"]), 16)
        else:
            included = (fixture.sol_balance(fixture.sol_recipient) - SOL_FUNDS) // SOL_AMOUNT
        chains[family] = {"admitted": admitted, "attempted": attempted,
                          "included": included, "terminal": terminal}
    now = time.monotonic()
    return {"seconds": round(now - start, 4), "read_ms": round((now - before) * 1000, 2),
            "journal_ms": round((journal_read - before) * 1000, 2),
            "chain_ms": round((now - journal_read) * 1000, 2),
            "phase": phase, "chains": chains}


def qualification_failures(report):
    """Keep admission, measurement quality, in-load progress and custody distinct."""
    problems = []
    if not report["verified"]:
        problems.append("settlement audit failed")
    if (report["accepted"] != report["scheduled"] or report["load_errors"]
            or report["client_drops"] or report["client_failures"]):
        problems.append("incomplete admission")
    if (report["dispatch_lag_ms"].get("max") or 0) > 50:
        problems.append("client started a request more than 50ms late")
    load = [r["seconds"] for r in report["samples"] if r["phase"] == "load"]
    duration = report["load_seconds"]
    if (report["sampling_errors"] or len(load) < 2 or load[0] > .25
            or abs(load[-1] - duration) > .25
            or any(r.get("read_ms", 0) > 250 for r in report["samples"] if r["phase"] == "load")
            or any(b - a > 2 for a, b in zip(load, load[1:]))):
        problems.append("incomplete load observations")
    if not report["assessment"]["sustainable"]:
        problems.append(report["assessment"].get("reason", "late rate or backlog threshold failed"))
    return problems


def trial(fixture, args, rate):
    rates = dict.fromkeys(fixture.families, rate)
    assignments = {}
    latency = {f: [] for f in rates}
    lateness = {f: [] for f in rates}
    dropped = {f: Counter() for f in rates}
    errors = {f: Counter() for f in rates}
    samples, sampling_errors, finished = [], [], threading.Event()
    lock = threading.Lock()

    def submit(offer):
        family = offer.chain
        identifier = f"{family}-{offer.index}"
        begin = time.monotonic()
        try:
            signer = fixture.submit(family, identifier)
        except (AssertionError, OSError, ValueError) as exc:
            with lock:
                errors[family][str(exc) if isinstance(exc, AssertionError) else type(exc).__name__] += 1
            return
        end = time.monotonic()
        with lock:
            assignments[identifier] = signer
            latency[family].append((end - offer.scheduled) * 1000)
            lateness[family].append((begin - offer.scheduled) * 1000)

    def observe():
        for second in range(1, args.seconds):
            if finished.wait(max(0, start + second - time.monotonic())):
                return
            try:
                samples.append(sample(fixture, start, "load"))
            except Exception as exc:
                sampling_errors.append(type(exc).__name__)
                return

    def drop(offer, reason):
        dropped[offer.chain][reason] += 1

    pool = BoundedPool(64)
    start = time.monotonic()
    samples.append(sample(fixture, start, "load"))
    thread = threading.Thread(target=observe)
    thread.start()
    try:
        open_loop(rates, args.seconds, start, .05, lambda offer: pool.submit(submit, offer), drop)
        during = sample(fixture, start, "load")
    finally:
        finished.set()
        thread.join()
        pool.close()
    admissions_done = time.monotonic() - start
    samples.append(during)
    samples.sort(key=lambda row: row["seconds"])
    deadline = start + args.seconds + args.drain_seconds
    next_sample = time.monotonic()
    drained = False
    while time.monotonic() < deadline:
        if fixture.settled(len(assignments)):
            drained = time.monotonic() <= deadline
            break
        if time.monotonic() >= next_sample:
            last = sample(fixture, start, "drain")
            samples.append(last)
            next_sample = time.monotonic() + 1
        time.sleep(.2)
    final = sample(fixture, start, "drain")
    samples.append(final)
    # A mixed trial has one deadline, one client bound and one settlement
    # audit. Neither family may mask missing or unexpected work in the other.
    verified = None
    failure = None
    exact = all(set(final["chains"][f].values()) == {len(latency[f])} for f in rates)
    if drained and exact and not any(errors.values()) and not pool.failures and assignments:
        try:
            verified = verify_transfers(fixture, assignments)
        except AssertionError as error:
            failure = str(error)
    reports = []
    for family, offered in rates.items():
        accepted = len(latency[family])
        report = {
            "chain": family, "members": fixture.members, "version": fixture.version,
            "offered_tps": offered, "load_seconds": args.seconds, "scheduled": args.seconds * offered,
            "client_peak": pool.peak, "client_drops": dict(dropped[family]), "load_errors": dict(errors[family]),
            "client_failures": Counter(pool.failures), "sampling_errors": sampling_errors,
            "admission_ms": distribution(latency[family]), "dispatch_lag_ms": distribution(lateness[family]),
            "admissions_complete_seconds": round(admissions_done, 3), "accepted": accepted,
            "at_load_end": during["chains"][family],
            "assessment": rate_assessment(samples, family, args.seconds, offered), "samples": samples,
            "final": final["chains"][family], "end_to_end_seconds": final["seconds"],
            "end_to_end_tps": round(accepted / final["seconds"], 3),
            "drained_before_deadline": drained, "verified": verified is not None,
        }
        if verified is not None:
            report["per_signer"] = verified[family]
        if failure:
            report["verification_error"] = failure
        report["qualification_failures"] = qualification_failures(report)
        report["sustainable"] = not report["qualification_failures"]
        reports.append(report)
    return reports


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--chain", choices=["evm", "solana", "both"], required=True)
    parser.add_argument("--members", type=int, nargs="+", default=[1, 2, 4])
    rates = parser.add_mutually_exclusive_group(required=True)
    rates.add_argument("--rate", type=int, help="constant transfers/s per chain")
    rates.add_argument("--rate-per-member", type=int, help="transfers/s per chain multiplied by the member count")
    parser.add_argument("--seconds", type=int, default=90)
    parser.add_argument("--drain-seconds", type=int, default=300)
    parser.add_argument("--window", type=int, default=50, help="EVM in-flight window per signer")
    parser.add_argument("--block-seconds", type=int, default=1)
    parser.add_argument("--depth", type=int, default=2)
    parser.add_argument("--workers", type=int, default=100)
    parser.add_argument("--poll-seconds", type=int, default=1, help="Solana ordinary status interval")
    parser.add_argument("--bin-dir", type=Path)
    parser.add_argument("--solana-bin-dir", type=Path)
    parser.add_argument("--require-sustainable", action="store_true",
                        help="also fail if a trial misses the late-window rate or client checks")
    parser.add_argument("--report", type=Path, required=True, help="new JSON output path")
    args = parser.parse_args()
    limit = 1000 if args.chain == "both" else 2000
    if not (1 <= args.seconds <= 3600 and 1 <= args.drain_seconds <= 3600
            and 1 <= args.window <= 4096 and 1 <= args.workers <= 1000
            and 1 <= args.block_seconds <= 30 and 1 <= args.depth <= 256 and 1 <= args.poll_seconds <= 5
            and all(1 <= n <= 64 and 1 <= (args.rate if args.rate is not None else n * args.rate_per_member)
                    <= limit for n in args.members)):
        parser.error("Out of bounds. Use 1–64 members, a total of 1–2000 TPS and 1–3600 seconds")
    return args


def main():
    args = arguments()
    families = ("evm", "solana") if args.chain == "both" else (args.chain,)
    preflight(families, args.solana_bin_dir)
    binaries = build_binaries(args.bin_dir)
    version = hashlib.sha256((binaries / "thirdweb-engine").read_bytes()).hexdigest()
    report = {"scope": "Disposable loopback validator and real signed transfers. No public capacity claim.",
              "created": datetime.now(timezone.utc).isoformat(), "engine_sha256": version,
              "durability": "SQLite FULL, fullfsync on, Redis AOF always", "workers": args.workers,
              "drain_seconds": args.drain_seconds,
              "chains": families, "chain_settings": {}, "trials": []}
    if "evm" in families:
        report["chain_settings"].update(block_seconds=args.block_seconds, depth=args.depth, window=args.window)
    if "solana" in families:
        report["chain_settings"].update(poll_seconds=args.poll_seconds)
    args.report.parent.mkdir(parents=True, exist_ok=True)
    with args.report.open("x") as output:
        for n in args.members:
            rate = args.rate if args.rate is not None else n * args.rate_per_member
            print(f"Running {args.chain} with {n} signer(s) at {rate}/s per chain for {args.seconds}s", flush=True)
            with local_fixture(binaries, families, n, solana_bin_dir=args.solana_bin_dir,
                               window=args.window, workers=args.workers, block_seconds=args.block_seconds,
                               depth=args.depth, poll_seconds=args.poll_seconds) as fixture:
                results = trial(fixture, args, rate)
            report["trials"].extend(results)
            output.seek(0)
            json.dump(report, output, indent=2)
            output.write("\n")
            output.truncate()
            output.flush()
            os.fsync(output.fileno())
            for result in results:
                verdict = ", ".join(result["qualification_failures"]) or "sustained"
                print(f"  {result['chain']}: {result['accepted']}/{result['scheduled']} accepted, "
                      f"{result['final']['terminal']} terminal in {result['end_to_end_seconds']}s, "
                      f"p99 admission {result['admission_ms'].get('p99')}ms, "
                      f"audited={result['verified']}, {verdict}", flush=True)
    require(all(t["verified"] and t["accepted"] == t["scheduled"] for t in report["trials"]),
            "At least one trial was incomplete. Inspect the report before using results.")
    if args.require_sustainable:
        require(all(t["sustainable"] for t in report["trials"]),
                "At least one trial missed the sustainability checks. Inspect qualification_failures.")


if __name__ == "__main__":
    main()
