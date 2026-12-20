#!/usr/bin/env python3
"""Offer pooled transfers to disposable local chains and audit every settlement.

A fixed --rate reveals saturation. --rate-per-member compares scaled workloads.
Use --batch to compare a fixed transfer count at bounded concurrency.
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

from capacity_campaign import (SOLANA_LEDGER_SHRED_LIMIT, BoundedPool, Offer, distribution, open_loop,
                               rate_assessment)
from pool_fixture import (EVM_RECIPIENT, AdmissionOverloaded, build_binaries,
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


class JournalProgress:
    """Append-only fixture, one byte per offered ID. Never scan old payloads at each tick.

    Each table has a monotone integer rowid for the life of this disposable
    journal. Check each newly visible row for every ID, even when it does
    not advance a distinct count. Row order across tables inside a single
    snapshot is unknown. We read admissions, attempts, then evidence.
    """

    # Prior masks allowed for each column. Bits 1, 2 and 4 mark the first
    # admission, signed attempt and terminal evidence. Unsigned rejection
    # can end an admission. Only EVM can persist a replacement attempt.
    # formal/replay.py checks this table against every projected transition.
    allowed = {
        "evm": ((0,), (1, 3), (1, 3)),
        "solana": ((0,), (1,), (1, 3)),
    }

    def __init__(self, families, offers):
        self.cursors = [0, 0, 0]
        self.seen = {f: bytearray(offers) for f in families}
        self.counts = {f: [0, 0, 0] for f in families}
        self.rows = dict.fromkeys(families, 0)
        self.invalid = dict.fromkeys(families, 0)
        self.lock = threading.Lock()

    def record(self, family, index, column):
        state = self.seen[family]
        before = state[index]
        self.rows[family] += 1
        if before not in self.allowed[family][column]:
            # Keep sampling so the failure and final counts both reach the report.
            self.invalid[family] += 1
        bit = 1 << column
        if not before & bit:
            self.counts[family][column] += 1
            state[index] = before | bit

    def read(self, fixture):
        # The final load observation may overlap the sampling thread.
        with self.lock, fixture.read() as db:
            for column, table in enumerate(("admissions", "attempts", "terminal_evidence")):
                for rowid, identifier in db.execute(
                        f"SELECT rowid,id FROM {table} WHERE rowid > ? ORDER BY rowid",
                        (self.cursors[column],)):
                    family, _, number = identifier.partition("-")
                    require(family in self.seen and number.isdecimal(), "Unexpected journal ID")
                    index = int(number)
                    require(index < len(self.seen[family]) and str(index) == number, "Unscheduled journal ID")
                    self.record(family, index, column)
                    self.cursors[column] = rowid
            return {f: tuple(values) for f, values in self.counts.items()}


def sample(fixture, start, phase, observer):
    before = time.monotonic()
    progress = observer.read(fixture)
    journal_read = time.monotonic()
    chains = {}
    for family, (admitted, attempted, terminal) in progress.items():
        if family == "evm":
            included = int(fixture.evm.rpc("eth_getBalance", [EVM_RECIPIENT, "latest"]), 16)
        else:
            included = sum(fixture.sol_credits())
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
    if report.get("drained_before_deadline") is False:
        problems.append("drain deadline exceeded")
    if not report["verified"]:
        problems.append("settlement audit failed")
    if (report["accepted"] != report["scheduled"] or report["load_errors"]
            or report["client_drops"] or report["client_failures"]):
        problems.append("incomplete admission")
    if report.get("mode") == "batch":
        return problems + ["fixed work has no offered rate"]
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


def fixed_batch(pool, submit, chains, count, deadline, dropped, clock=time.monotonic, pause=time.sleep):
    """A full client applies backpressure. Only an undispatched ID can wait.

    Keep one offer per chain in sequence. Never resend an issued request,
    including on a timeout. Count every unsent ID if the issue deadline hits.
    """
    for index in range(count):
        for position, chain in enumerate(chains):
            while True:
                now = clock()
                if now >= deadline:
                    for i, name in enumerate(chains):
                        remaining = count - index - int(i < position)
                        if remaining:
                            dropped[name]["batch_timeout"] += remaining
                    return
                if pool.submit(submit, Offer(chain, index, now)):
                    break
                pause(.001)


def trial(fixture, args, rate):
    batch = rate is None
    scheduled = args.batch if batch else args.seconds * rate
    rates = dict.fromkeys(fixture.families, rate)
    observer = JournalProgress(rates, scheduled)
    assignments = {}
    latency = {f: [] for f in rates}
    lateness = {f: [] for f in rates}
    dropped = {f: Counter() for f in rates}
    errors = {f: Counter() for f in rates}
    uncertain = False
    samples, sampling_errors, finished = [], [], threading.Event()
    lock = threading.Lock()

    def submit(offer):
        nonlocal uncertain
        family = offer.chain
        identifier = f"{family}-{offer.index}"
        begin = time.monotonic()
        try:
            signer = fixture.submit(family, identifier)
        except (AssertionError, OSError, ValueError) as exc:
            with lock:
                uncertain |= not isinstance(exc, AdmissionOverloaded)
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
                samples.append(sample(fixture, start, "load", observer))
            except Exception as exc:
                sampling_errors.append(type(exc).__name__)
                return

    def drop(offer, reason):
        dropped[offer.chain][reason] += 1

    pool = BoundedPool(args.clients)
    start = time.monotonic()
    samples.append(sample(fixture, start, "load", observer))
    thread = threading.Thread(target=observe)
    thread.start()
    try:
        try:
            if batch:
                fixed_batch(pool, submit, fixture.families, scheduled, start + args.seconds, dropped)
            else:
                open_loop(rates, args.seconds, start, .05, lambda offer: pool.submit(submit, offer), drop)
        finally:
            # A periodic read captures the journal before waiting for the RPC.
            # Let that read finish so its older snapshot cannot appear after
            # the load boundary. Keep outstanding client requests independent.
            finished.set()
            thread.join()
        during = sample(fixture, start, "load", observer)
    finally:
        pool.close()
    admissions_done = time.monotonic() - start
    samples.append(during)
    duration = during["seconds"] if batch else args.seconds
    deadline = start + duration + args.drain_seconds
    next_sample = time.monotonic()
    drained = False
    while time.monotonic() < deadline:
        if fixture.settled(len(assignments)):
            drained = time.monotonic() <= deadline
            break
        if time.monotonic() >= next_sample:
            last = sample(fixture, start, "drain", observer)
            samples.append(last)
            next_sample = time.monotonic() + 1
        time.sleep(.2)
    final = sample(fixture, start, "drain", observer)
    samples.append(final)
    # A mixed trial has one deadline, one client bound and one settlement
    # audit. Neither family may mask missing or unexpected work in the other.
    verified = None
    failure = None
    exact = all(set(final["chains"][f].values()) == {len(latency[f])} for f in rates)
    # A definite 429 still fails the run, but we can audit the accepted IDs
    # if every count matches. Never infer a rejection from a missing reply.
    if drained and exact and not uncertain and not pool.failures and assignments:
        try:
            require(journal_counts(fixture) == {f: (len(latency[f]),) * 3 for f in rates},
                    "Full journal counts differ from completed progress")
            result = verify_transfers(fixture, assignments)
            require(not any(observer.invalid.values()), "Observed an invalid pooled journal transition")
            verified = result
        except AssertionError as error:
            failure = str(error)
    reports = []
    for family, offered in rates.items():
        accepted = len(latency[family])
        report = {
            "chain": family, "members": fixture.members, "version": fixture.version,
            "mode": "batch" if batch else "open_loop",
            "offered_tps": offered, "load_seconds": duration, "scheduled": scheduled,
            "client_peak": pool.peak, "client_drops": dict(dropped[family]), "load_errors": dict(errors[family]),
            "client_failures": Counter(pool.failures), "sampling_errors": sampling_errors,
            "admission_ms": distribution(latency[family]), "dispatch_lag_ms": distribution(lateness[family]),
            "admissions_complete_seconds": round(admissions_done, 3), "accepted": accepted,
            "at_load_end": during["chains"][family],
            "assessment": ({"sustainable": False, "reason": "fixed work has no offered rate"} if batch
                           else rate_assessment(samples, family, args.seconds, offered)), "samples": samples,
            "final": final["chains"][family], "end_to_end_seconds": final["seconds"],
            # The audit must tie every accepted ID to a settled transfer.
            # An incomplete run retains its counters and elapsed time only.
            "end_to_end_tps": round(accepted / final["seconds"], 3) if verified is not None else None,
            "journal_rows": observer.rows[family], "invalid_journal_rows": observer.invalid[family],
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
    # Match core/src/pools/routing.rs. A signer is independent of the
    # number of simultaneous HTTP clients or shared Solana destinations.
    max_members = 256
    parser.add_argument("--members", type=int, nargs="+", default=[1, 2, 4],
                        help=f"one or more pool sizes per chain (1–{max_members})")
    rates = parser.add_mutually_exclusive_group(required=True)
    rates.add_argument("--rate", type=int, help="constant transfers/s per chain")
    rates.add_argument("--rate-per-member", type=int, help="transfers/s per chain multiplied by the member count")
    rates.add_argument("--batch", type=int, help="fixed transfers per chain, no TPS target")
    parser.add_argument("--seconds", type=int, default=90, help="load duration, or issue deadline for --batch")
    parser.add_argument("--drain-seconds", type=int, default=300)
    parser.add_argument("--window", type=int, default=50, help="EVM in-flight window per signer")
    parser.add_argument("--block-seconds", type=int, default=1)
    parser.add_argument("--depth", type=int, default=2)
    parser.add_argument("--preparation-concurrency", type=int, default=32,
                        help="EVM builds and signatures per worker (1–128, default 32)")
    parser.add_argument("--broadcast-concurrency", type=int, default=32,
                        help="EVM broadcasts per worker (1–128, default 32)")
    parser.add_argument("--queue-poll-ms", type=int, default=100,
                        help="idle queue polling interval (1–1000 ms, default 100)")
    parser.add_argument("--clients", type=int, default=64,
                        help="maximum in-flight HTTP requests shared by both chains (1–256, default 64)")
    parser.add_argument("--workers", type=int, default=100)
    parser.add_argument("--status-batch-ms", type=int, default=5,
                        help="Solana status collection window in ms, 1–25")
    parser.add_argument("--poll-seconds", type=int, default=1, help="Solana ordinary status interval")
    parser.add_argument("--leader-routing", action="store_true", help="Enable direct Solana delivery alongside RPC")
    parser.add_argument("--adaptive", action="store_true", help="Use a two-slot target and 713-lamport priority cap")
    parser.add_argument("--solana-recipients", type=int, default=1,
                        help="pre-funded Solana destinations, round robin independent of payer (1–64)")
    parser.add_argument("--bin-dir", type=Path)
    parser.add_argument("--solana-bin-dir", type=Path, default=os.environ.get("SOLANA_BIN_DIR") or None,
                        help="directory with solana-test-validator (default SOLANA_BIN_DIR or PATH)")
    parser.add_argument("--require-sustainable", action="store_true",
                        help="also fail if a trial misses the late-window rate or client checks")
    parser.add_argument("--report", type=Path, required=True, help="new JSON output path")
    args = parser.parse_args()
    if args.chain == "evm" and (args.leader_routing or args.adaptive):
        parser.error("--leader-routing and --adaptive require Solana")
    if not 1 <= args.solana_recipients <= 64 or (args.chain == "evm" and args.solana_recipients != 1):
        parser.error("Use 1–64 Solana recipients with --chain solana or both")
    if not 1 <= args.clients <= 256:
        parser.error("Use 1–256 concurrent client requests")
    if not 1 <= args.queue_poll_ms <= 1000:
        parser.error("Use a queue poll interval of 1–1000 ms")
    if not 1 <= args.status_batch_ms <= 25 or (args.chain == "evm" and args.status_batch_ms != 5):
        parser.error("Use a 1–25 ms status window with --chain solana or both")
    if not 1 <= args.preparation_concurrency <= 128 or (args.chain == "solana" and args.preparation_concurrency != 32):
        parser.error("Use 1–128 EVM preparations with --chain evm or both")
    if not 1 <= args.broadcast_concurrency <= 128 or (args.chain == "solana" and args.broadcast_concurrency != 32):
        parser.error("Use 1–128 EVM broadcasts with --chain evm or both")
    if args.batch is not None and (args.require_sustainable or not 1 <= args.batch <= 1_000_000):
        parser.error("Use 1–1,000,000 transfers for --batch without --require-sustainable")
    limit = 1000 if args.chain == "both" else 2000
    if not (1 <= args.seconds <= 3600 and 1 <= args.drain_seconds <= 3600
            and 1 <= args.window <= 4096 and 1 <= args.workers <= 1000
            and 1 <= args.block_seconds <= 30 and 1 <= args.depth <= 256 and 1 <= args.poll_seconds <= 5
            and all(1 <= n <= max_members for n in args.members)
            and (args.batch is not None or all(
                1 <= (args.rate if args.rate is not None else n * args.rate_per_member) <= limit for n in args.members))):
        parser.error(f"Out of bounds. Use 1–{max_members} members, 1–{limit} TPS per chain and 1–3600 seconds")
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
              "clients": args.clients, "queue_poll_ms": args.queue_poll_ms, "drain_seconds": args.drain_seconds,
              "issue_deadline_seconds": args.seconds,
              "chains": families, "chain_settings": {}, "trials": []}
    if "evm" in families:
        report["chain_settings"].update(block_seconds=args.block_seconds, depth=args.depth, window=args.window,
                                        preparation_concurrency=args.preparation_concurrency,
                                        broadcast_concurrency=args.broadcast_concurrency)
    if "solana" in families:
        # The test validator prunes by shred count, including blocks produced
        # while draining. An hour of traffic can exceed the short-run budget
        # before the first signature is audited. This is a cap, not a reserve.
        long_trial = args.seconds + args.drain_seconds > 15 * 60
        if args.leader_routing:
            report["chain_settings"]["leader_routing"] = True
        if args.adaptive:
            report["chain_settings"]["adaptive_priority_cap"] = 713
        report["chain_settings"].update(poll_seconds=args.poll_seconds, status_batch_ms=args.status_batch_ms,
                                        solana_recipients=args.solana_recipients,
                                        ledger_shred_limit=10_000_000 if long_trial else SOLANA_LEDGER_SHRED_LIMIT)
    args.report.parent.mkdir(parents=True, exist_ok=True)
    with args.report.open("x") as output:
        for n in args.members:
            rate = n * args.rate_per_member if args.rate_per_member is not None else args.rate
            workload = (f"{args.batch} transfers per chain" if rate is None
                        else f"{rate}/s per chain for {args.seconds}s")
            print(f"Running {args.chain} with {n} signer(s), {workload}", flush=True)
            with local_fixture(binaries, families, n, solana_bin_dir=args.solana_bin_dir,
                               window=args.window, workers=args.workers, block_seconds=args.block_seconds,
                               depth=args.depth, poll_seconds=args.poll_seconds, status_batch_ms=args.status_batch_ms,
                               preparation_concurrency=args.preparation_concurrency,
                               queue_poll_ms=args.queue_poll_ms, broadcast_concurrency=args.broadcast_concurrency,
                               ledger_shred_limit=report["chain_settings"].get("ledger_shred_limit"),
                               solana_recipients=args.solana_recipients, leader_routing=args.leader_routing,
                               adaptive_all=args.adaptive) as fixture:
                results = trial(fixture, args, rate)
                if args.leader_routing:
                    from solana_landing import observations
                    route = observations(fixture)[2]
                    require(route.get("stream_finished", 0) > 0, "No direct Solana streams in this trial")
                    next(t for t in results if t["chain"] == "solana")["leader_routing"] = route
            require(tuple(t["chain"] for t in results) == families,
                    "Expected one trial per requested chain")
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
