#!/usr/bin/env python3
"""Measure Solana pool landing and cost on disposable loopback Agave ledgers.

Each arm gets fresh signers and its own equally loaded writable account. Record
the processed slot just before HTTP submission and the *inclusion* slot from a
matching finalized receipt. Neither an RPC ACK nor a status poll counts as landing.
"""
import argparse
import base64
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import contextlib
import hashlib
import http.client
import json
import math
import os
from pathlib import Path
import struct
import subprocess
import time

from pool_fixture import (PREFIX, ROOT, SOL_AMOUNT, SOL_FUNDS, build_binaries, check_sol_wire,
                          local_fixture, preflight, require, settlement_rows)

ARMS = ("default", "fixed", "auto", "sized", "adaptive")
BASELINE = ("default", "fixed", "matched", "tuned")
BASE_FEE = 5_000  # One signature on the local validator. Checked on every receipt.
FIXED_LIMIT = 20_000


def competitor_price(step, slots, price, surge):
    """Optional price shock lasting the middle third of each trial."""
    if surge is not None and slots // 3 <= step < 2 * slots // 3:
        return surge
    return price


def fixed_limit(work_bytes):
    return FIXED_LIMIT + 400 * work_bytes


def options(arm, cap, target, work_bytes=0, market_price=250_000, tuned_cu=None):
    if arm == "default":
        return {}
    if arm in ("fixed", "matched", "tuned"):
        limit = tuned_cu if arm == "tuned" else fixed_limit(work_bytes)
        require(type(limit) is int and 1 <= limit <= 1_400_000, "Provide a valid --tuned-cu for the tuned control")
        price = cap * 1_000_000 // limit
        if arm != "fixed":
            price = min(price, market_price)
        return {"computeUnitLimit": limit, "microLamportsPerUnit": price}
    if arm == "auto":
        return {"priorityFee": {"type": "auto"}}
    require(arm in ("sized", "adaptive"), "Unknown fee policy")
    return {"priorityFee": {"type": "adaptive", "targetSlots": target,
                            "maxLamports": cap if arm == "adaptive" else 0}}


def check_budget(arm, budget, charged, cap, work_bytes=0, market_price=250_000, tuned_cu=None):
    priority = charged - BASE_FEE
    require(priority >= 0, "Fee is below the expected signature fee")
    if arm == "default":
        require(budget == {} and priority == 0, "Default policy changed")
    elif arm == "auto":
        require(set(budget) == {"price"}, "Expected the legacy price only")
    else:
        fields = {"units", "price"}
        if arm in ("adaptive", "sized", "tuned"):
            fields.add("data_limit")
            require(1 << 20 <= budget.get("data_limit", 0) <= 64 << 20, "Invalid account data budget")
        require(set(budget) == fields and 0 < budget["units"] <= 1_400_000,
                "Missing or invalid signed budget")
        require(priority == (budget["units"] * budget["price"] + 999_999) // 1_000_000,
                "Validator charge differs from the signed budget")
        require(priority <= (0 if arm == "sized" else cap), "Priority fee cap exceeded")
        if arm in ("fixed", "matched", "tuned"):
            limit = tuned_cu if arm == "tuned" else fixed_limit(work_bytes)
            require(type(limit) is int and 1 <= limit <= 1_400_000, "Invalid manual CU limit")
            price = cap * 1_000_000 // limit
            expected = {"units": limit, "price": price if arm == "fixed" else min(price, market_price)}
            if arm == "tuned":
                expected["data_limit"] = 1 << 20
            require(budget == expected, "Manual policy changed")
    return priority


def summary(rows):
    landed = sorted(r["slots"] for r in rows if r["success"])
    total = sum(r["fee"] for r in rows)  # includes on-chain failures
    priority = sum(r["priority"] for r in rows)
    return {
        "submitted": len(rows), "succeeded": len(landed), "reverted": len(rows) - len(landed),
        "within": {str(n): sum(value <= n for value in landed) for n in (1, 2, 4, 8)},
        "p95_slots": landed[math.ceil(.95 * len(landed)) - 1] if landed else None,
        "total_lamports": total, "priority_lamports": priority,
        "lamports_per_success": total / len(landed) if landed else None,
        "max_priority_lamports": max((r["priority"] for r in rows), default=0),
    }


def observations(f):
    from capacity_metrics import parse_metrics
    with contextlib.closing(http.client.HTTPConnection("127.0.0.1", f.http.number, timeout=10)) as conn:
        conn.request("GET", "/metrics")
        response = conn.getresponse()
        require(response.status == 200, "Missing Engine metrics")
        metrics = parse_metrics(response.read(1_048_577))
    counts, landing, routing = Counter(), Counter(), Counter()
    for key, value in metrics.items():
        if key.startswith("tw_engine_executor_solana_leader_routing_total{"):
            labels = json.loads(key[key.index("{"):])
            require(labels["chain_id"] == "solana:local", "Cross-chain routing sample")
            routing[labels["outcome"]] += int(value)
        if key.startswith("tw_engine_executor_solana_adaptive_landing_slots_count{"):
            labels = json.loads(key[key.index("{"):])
            require(labels["chain_id"] == "solana:local", "Cross-chain timing sample")
            landing[labels["outcome"]] += int(value)
        if key.startswith("tw_engine_executor_solana_adaptive_fee_lamports_total{"):
            landing["fees"] += int(value)
        if key.startswith("tw_engine_executor_operation_duration_seconds_count{"):
            fields = json.loads(key[key.index("{"):])
            if fields["phase"].startswith("rpc_"):
                counts[fields["phase"]] += int(value)
    return dict(counts), dict(landing), dict(routing)


def observe(f, ids, arm, cap, work_bytes, market_price, tuned_cu):
    with f.read() as db:
        signed = {key: json.loads(value)["attempt"]["sent_at"]
                  for key, value in db.execute("SELECT id,payload FROM attempts")}
    def read(row):
        _, payer, signature, _, proof, identifier, wire = row
        budget = check_sol_wire(wire, identifier, signature, payer, f.sol_recipient,
                                decode_budget=True, adaptive=arm in ("sized", "adaptive"), work_bytes=work_bytes)
        result = f.sol.rpc("getTransaction", [signature, {
            "encoding": "base64", "commitment": "finalized", "maxSupportedTransactionVersion": 0}])
        require(result and result["transaction"] == [wire, "base64"] and result["slot"] == proof["slot"],
                "Finalized receipt differs from retained signature or evidence")
        meta = result["meta"]
        success = meta["err"] is None
        require(success == (proof["outcome"] == "success"), "Contradictory receipt")
        transfer = SOL_AMOUNT if success else 0
        require(meta["postBalances"][1] - meta["preBalances"][1] == transfer
                and meta["preBalances"][0] - meta["postBalances"][0] == transfer + meta["fee"],
                "Incorrect transfer effect or debit")
        start = ids[identifier][1]
        require(result["slot"] >= start, "Receipt predates submission")
        return dict(index=int(identifier.split("-")[1]), shard=f.public["solana"].index(payer),
                    wire_digest=hashlib.sha256(base64.b64decode(wire, validate=True)).hexdigest(),
                    start=start, slots=result["slot"] - start, success=success, fee=meta["fee"],
                    priority=check_budget(arm, budget, meta["fee"], cap, work_bytes, market_price, tuned_cu),
                    prepare_ms=signed[identifier] - ids[identifier][2],
                    consumed=meta["computeUnitsConsumed"], **budget)

    payers = {identifier: wallet for identifier, (wallet, _, _) in ids.items()}
    with ThreadPoolExecutor(8) as pool:
        rows = list(pool.map(read, settlement_rows(f, payers, False, allow_solana_reverts=True)))
    debits = Counter()
    for row in rows:
        debits[row["shard"]] += row["fee"] + SOL_AMOUNT * row["success"]
    for i, payer in enumerate(f.public["solana"]):
        require(SOL_FUNDS - f.sol_balance(payer) == debits[i], "Unaccounted payer debit")
    require(f.sol_balance(f.sol_recipient) == SOL_FUNDS + sum(r["success"] for r in rows) * SOL_AMOUNT,
            "Unexpected recipient credit")
    return rows


def processed(f):
    return f.sol.rpc("getSlot", [{"commitment": "processed"}])


@contextlib.contextmanager
def pressure_source(f, executable, address):
    # The helper owns one disposable key. It has no network or file inputs.
    with subprocess.Popen([executable], cwd=f.dir, env=f.clean, stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, text=True) as child:
        payer = child.stdout.readline().strip()
        try:
            f.sol.rpc("requestAirdrop", [payer, SOL_FUNDS])
            f.wait(lambda: f.sol.rpc("getBalance", [payer, {"commitment": "confirmed"}])["value"]
                   == SOL_FUNDS, "local pressure funding")

            def batch(count, price):
                blockhash = f.sol.rpc("getLatestBlockhash", [{"commitment": "confirmed"}])["value"]["blockhash"]
                print(blockhash, address, count, price, 300_000, 800, file=child.stdin, flush=True)
                wires = [child.stdout.readline().strip() for _ in range(count)]
                require(all(wires), "Pressure signer exited early")
                return wires

            sample = f.sol.rpc("simulateTransaction", [batch(1, 0)[0], {
                "encoding": "base64", "commitment": "confirmed", "sigVerify": True}])["value"]
            require(sample["err"] is None and 0 < sample["unitsConsumed"] <= 300_000,
                    "Invalid background workload")
            yield batch, sample["unitsConsumed"]
        finally:
            child.stdin.close()
            if child.poll() is None:
                child.terminate()


def check_pressure(f, signatures, start, end):
    # Only count successful, finalized competitors during the measured slots.
    per_slot = Counter()
    prices = Counter()
    for offset in range(0, len(signatures), 256):
        batch, bids = zip(*signatures[offset:offset + 256])
        statuses = f.sol.rpc("getSignatureStatuses", [batch, {"searchTransactionHistory": True}])["value"]
        require(len(statuses) == len(batch), "Missing competition statuses")
        for status, bid in zip(statuses, bids):
            if status and start < status["slot"] <= end:
                require(status["err"] is None and status["confirmationStatus"] == "finalized",
                        "Invalid competition receipt")
                per_slot[status["slot"]] += 1
                prices[status["slot"], bid] += 1
    slots = range(start + 1, end + 1)
    breakdown = {price: [prices[s, price] for s in slots] for price in sorted({p for _, p in prices})}
    return [per_slot[slot] for slot in slots], breakdown


def operation_for(arm, recipient, work_bytes):
    if not work_bytes and arm != "tuned":
        return {"transfer": {"to": recipient, "lamports": SOL_AMOUNT}}
    from capacity_faults import MEMO_PROGRAM, SYSTEM_PROGRAM
    instructions = []
    if arm == "tuned":
        # The original instruction route also lets an informed operator grant
        # the same 1 MiB account limit as this workload gets from simulation.
        instructions.append({"programId": "ComputeBudget111111111111111111111111111111", "accounts": [],
                             "encoding": "hex", "data": struct.pack("<BI", 4, 1 << 20).hex()})
    instructions.append({"programId": SYSTEM_PROGRAM, "accounts": [
        {"pubkey": "$payer", "isSigner": True, "isWritable": True},
        {"pubkey": recipient, "isSigner": False, "isWritable": True}],
        "encoding": "hex", "data": struct.pack("<IQ", 2, SOL_AMOUNT).hex()})
    if work_bytes:
        instructions.append({"programId": MEMO_PROGRAM, "accounts": [],
                             "encoding": "hex", "data": (b"x" * work_bytes).hex()})
    return {"instructions": instructions}


def run(f, args, arm, executable):
    policy = options(arm, args.cap, args.target, args.work_bytes, args.price, args.tuned_cu)
    operation = operation_for(arm, f.sol_recipient, args.work_bytes)
    offers, signatures = [], []
    floors = {"recipient": {}, "with_first_payer": {}}
    owner = f.sol_recipients[-1] if args.disjoint else f.sol_recipient

    def submit(index):
        identifier = f"solana-{index:07d}"
        body = {"chainId": "solana:local", "idempotencyKey": identifier, **operation, **policy}
        slot = processed(f)
        millis = time.time_ns() // 1_000_000
        code, result = f.http.request(PREFIX + "/solana", body, f.auth)
        require(code == 202 and result["result"]["transactionId"] == identifier,
                f"Admission failed with HTTP {code}")
        return identifier, (result["result"]["signerAddress"], slot, millis)

    def compete(wire):
        return f.sol.rpc("sendTransaction", [wire, {
            "encoding": "base64", "skipPreflight": True, "maxRetries": 0}])

    source = pressure_source(f, executable, owner) if args.pressure else contextlib.nullcontext((None, 0))
    with source as (generate, units), ThreadPoolExecutor(16) as background, ThreadPoolExecutor(16) as users:
        previous = processed(f)
        deadline = time.monotonic() + (args.slots + args.warmup + 10) * 2
        for step in range(-args.warmup, args.slots + 4):
            while (slot := processed(f)) <= previous:
                require(time.monotonic() < deadline, "Local slot production stalled")
                time.sleep(.01)
            previous = slot
            if step == 0:
                start = slot
            if step == args.slots:
                end = slot
            if generate:
                price = competitor_price(step, args.slots, args.price, args.surge)
                sends = [background.submit(compete, wire) for wire in generate(args.pressure, price)]
            if 0 <= step < args.slots:
                # Vary arrival phase rather than always submitting at the boundary.
                time.sleep(.025 * (step * 7 % 9))
                offers.extend(users.submit(submit, step * args.batch + i) for i in range(args.batch))
            if generate:
                signatures.extend((future.result(), price) for future in sends)
            # Independent benchmark probes, outside the engine's RPC counts.
            if step % 32 == 0 or step == args.slots + 3:
                for label, extra in [("recipient", []), ("with_first_payer", f.public["solana"][:1])]:
                    readings = f.sol.rpc("getRecentPrioritizationFees", [[f.sol_recipient, *extra]])
                    floors[label].update((x["slot"], x["prioritizationFee"]) for x in readings)
        ids = dict(future.result() for future in offers)
    require(len(ids) == len(offers) == args.slots * args.batch and len({s for s, _ in signatures}) == len(signatures),
            "Lost admission or duplicate pressure signature")
    f.wait(lambda: f.settled(len(ids)), "all finalized outcomes", timeout=150)
    f.wait(lambda: f.sol.rpc("getSlot", [{"commitment": "finalized"}]) >= end, "final pressure slot")
    rows = observe(f, ids, arm, args.cap, args.work_bytes, args.price, args.tuned_cu)
    pressure, prices = check_pressure(f, signatures, start, end)
    require(not args.pressure or sum(n > 0 for n in pressure) >= .90 * len(pressure),
            "Competing transactions did not cover at least 90% of the measured slots")
    require(len(rows) == len(ids) and all(start <= r["start"] < end for r in rows),
            "Foreground requests missed the measured window")
    rpc_counts, observed, routing = observations(f)
    if f.leader_routing and args.relay == "blocked":
        require(routing.get("discovery_failed", 0) > 0 and not routing.get("stream_finished"),
                "Expected discovery failure and RPC fallback")
    elif f.leader_routing:
        require(routing.get("stream_finished", 0) > 0, f"No direct Solana streams in trial: {routing}")
    else:
        require(not routing, "Routing was active without opt-in")
    relay = f.proxy.audit_delivery(rows, f.leader_routing) if f.proxy else {}
    if f.leader_routing and args.relay == "drop" and args.fault_every == 1:
        require(relay["direct_only"] > 0, "No finalized transfer proved direct delivery")
    if f.leader_routing and args.relay == "delay" and args.fault_every == 1 and args.delay_ms >= 1200:
        require(relay["before_forward"] > 0, "No finalized transfer observed before delayed RPC forwarding")
    stats = summary(rows)
    # Telemetry is best-effort across real restarts. This short run uses one
    # owner with a fresh, bounded pending cache and no restarts.
    if arm == "adaptive" and args.cap and len(rows) <= 10_000:
        require(sum(observed.get(k, 0) for k in ("on_target", "late", "reverted")) == len(rows)
                and observed.get("fees") == stats["total_lamports"],
                "Adaptive receipt telemetry differs from the independent audit")
    return {"arm": arm, "members": f.members, "version": f.version, "options": policy,
            "binary_sha256": hashlib.sha256((f.bins / "thirdweb-engine").read_bytes()).hexdigest(),
            "rpc_counts": rpc_counts, "quote_to_inclusion": observed, "start": start, "end": end,
            "leader_routing": routing, "relay": relay,
            "competitors_per_slot": pressure, "competitor_simulated_cu": units, "competitors_by_price": prices,
            "observed_floors": {name: [values.get(s) for s in range(start + 1, end + 1)]
                                for name, values in floors.items()},
            "shard_counts": dict(Counter(r["shard"] for r in rows)), "summary": stats, "rows": rows}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--members", type=int, nargs="+", default=[1, 5, 10])
    parser.add_argument("--arms", choices=(*ARMS, "matched", "tuned"), nargs="+", default=list(ARMS))
    parser.add_argument("--tuned-cu", type=int, help="CU limit for tuned only, with 1 MiB data and the starting bid")
    parser.add_argument("--slots", type=int, default=48)
    parser.add_argument("--warmup", type=int, default=12)
    parser.add_argument("--batch", type=int, default=16, help="Foreground transfers per observed slot")
    parser.add_argument("--pressure", type=int, default=200, help="Competing transfers per observed slot")
    parser.add_argument("--price", type=int, default=250_000, help="Competitor micro-lamports per CU")
    parser.add_argument("--surge", type=int, help="Change competitor price during the middle third of the run")
    parser.add_argument("--work-bytes", type=int, default=0, help="Extra foreground SPL memo bytes")
    parser.add_argument("--disjoint", action="store_true", help="Compete on a different recipient")
    parser.add_argument("--leader-routing", action="store_true", help="Add direct QUIC delivery to RPC")
    parser.add_argument("--relay", choices=("clean", "drop", "delay", "blocked"),
                        help="Loopback relay with optional first-send loss, delay, or blocked contact discovery")
    parser.add_argument("--fault-every", type=int, default=4, help="Affect every Nth ID starting at index 0")
    parser.add_argument("--delay-ms", type=int, default=1200, help="First-send delay for --relay delay")
    parser.add_argument("--target", type=int, default=2)
    parser.add_argument("--cap", type=int, default=5_000)
    parser.add_argument("--binaries", type=Path)
    parser.add_argument("--baseline-binaries", type=Path, help="Main build for default, fixed, matched and tuned")
    parser.add_argument("--solana-bin-dir", type=Path, default=os.environ.get("SOLANA_BIN_DIR"))
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    require(1 <= args.fault_every <= 1024 and 1 <= args.delay_ms <= 2000, "Invalid relay bounds")
    require(not (args.leader_routing and args.baseline_binaries), "Enable routing on the current build only")
    require(1 <= args.slots <= 512 and 0 <= args.warmup <= 100 and 1 <= args.batch <= 100
            and 0 <= args.pressure <= 512 and 0 <= args.price <= 10_000_000
            and (args.surge is None or 0 <= args.surge <= 10_000_000)
            and 1 <= args.target <= 32 and 0 <= args.cap <= 10_000_000 and 0 <= args.work_bytes <= 500
            and all(1 <= n <= 256 for n in args.members), "Invalid local workload bounds")
    require((args.tuned_cu is not None) == ("tuned" in args.arms)
            and (args.tuned_cu is None or 1 <= args.tuned_cu <= 1_400_000),
            "Supply --tuned-cu between 1 and 1400000 only when using the tuned control")
    preflight(["solana"], args.solana_bin_dir)
    current = build_binaries(args.binaries)
    base = build_binaries(args.baseline_binaries) if args.baseline_binaries else current
    target = os.environ.get("CARGO_TARGET_DIR") or os.environ.get("CARGO_BUILD_TARGET_DIR") or "target"
    executable = (ROOT / target / "release/examples/solana_pressure").resolve()
    if args.pressure:
        subprocess.run(["cargo", "build", "--locked", "--release", "-p", "engine-solana-core",
                        "--example", "solana_pressure"], cwd=ROOT, check=True)
    report = {"config": {k: v for k, v in vars(args).items()
                         if k not in ("binaries", "baseline_binaries", "solana_bin_dir", "report")}, "trials": []}
    args.report.parent.mkdir(parents=True, exist_ok=True)
    with args.report.open("x") as output:
        for width in args.members:
            for arm in args.arms:
                binaries = base if arm in BASELINE else current
                print(f"Running {arm} with {width} payer(s)", flush=True)
                proxy = None
                if args.relay:
                    from functools import partial
                    from solana_relay import SolanaRelay
                    proxy = partial(SolanaRelay, mode=args.relay, every=args.fault_every, delay_ms=args.delay_ms,
                                    adaptive=arm in ("adaptive", "sized"), work_bytes=args.work_bytes)
                with local_fixture(binaries, ["solana"], width, solana_bin_dir=args.solana_bin_dir,
                                   leader_routing=args.leader_routing, solana_proxy=proxy,
                                   solana_recipients=2 if args.disjoint else 1, workers=128) as fixture:
                    trial = run(fixture, args, arm, executable)
                stats = trial["summary"]
                hits = sum(row["success"] and row["slots"] <= args.target for row in trial["rows"])
                cost = stats["lamports_per_success"]
                unit_cost = f"{cost:,.1f}" if cost is not None else "unavailable"
                print(f"  {hits}/{stats['submitted']} ({hits/stats['submitted']:.1%}) in ≤{args.target} slots, "
                      f"p95 {stats['p95_slots']} slots, {unit_cost} lamports/success, "
                      f"{stats['reverted']} reverted, {stats['max_priority_lamports']:,} max priority",
                      flush=True)
                report["trials"].append(trial)
                if args.leader_routing:
                    print(f"  Routing events {trial['leader_routing']}, relay {trial['relay']}", flush=True)
                output.seek(0)
                json.dump(report, output, separators=(",", ":"))
                output.truncate()
                output.flush()


if __name__ == "__main__":
    main()
