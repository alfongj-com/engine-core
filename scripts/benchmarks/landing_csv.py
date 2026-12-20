#!/usr/bin/env python3
"""Check completed loopback reports and write one spreadsheet row per independent trial."""
import argparse
from collections import Counter
import csv
import itertools
import json
import math
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from solana_landing import check_budget, options, require, summary


def percentile(values, fraction):
    series = sorted(values)
    return series[math.ceil(fraction * len(series)) - 1] if series else None


def delivery(cfg, trial, hits):
    """Separate wires that never used RPC from signatures already observed
    on the validator before the first delayed RPC forward."""
    active = cfg.get("leader_routing", False)
    mode = cfg.get("relay")
    metrics = trial.get("leader_routing", {})
    relay = trial.get("relay", {})
    rows = trial["rows"]
    affected = direct = timely = before = 0
    if mode:
        for row in rows:
            selected = mode in ("drop", "delay") and row["index"] % cfg["fault_every"] == 0
            require(row["affected"] is selected and type(row["direct_only"]) is bool,
                    "Affected IDs differ from the trial plan")
            require(not row["direct_only"] or (active and selected and mode == "drop"),
                    "Direct receipt without a suppressed forward")
            require(("before_forward_slot" in row) == (mode == "delay" and selected),
                    "Missing or unexpected pre-forward observation")
            if (slot := row.get("before_forward_slot")) is not None:
                require(active and type(slot) is int and slot == row["start"] + row["slots"],
                        "Pre-forward evidence does not match receipt")
                before += 1
            affected += selected
            direct += row["direct_only"]
            timely += selected and row["success"] and row["slots"] <= cfg["target"]
        expected = dict(affected=affected, direct_only=direct)
        if mode == "delay":
            expected["before_forward"] = before
        require(relay == expected, "Relay totals disagree")
    else:
        require(not relay, "Unexpected relay")
    events = metrics.get("acknowledged", 0) + metrics.get("overtook_rpc", 0)
    streams = metrics.get("stream_finished", 0)
    calls = trial["rpc_counts"]
    if active:
        require(all(type(n) is int and n >= 0 for n in metrics.values()), "Invalid routing counts")
        require(events <= calls.get("rpc_send_transaction", 0)
                and before <= metrics.get("overtook_rpc", 0) <= metrics.get("probe", 0)
                and direct + before <= streams and streams + metrics.get("stream_busy", 0) <= 2 * events,
                "Missing or excessive direct copies")
        if mode == "blocked":
            require(metrics.get("discovery_failed", 0) and not streams, "Expected RPC fallback")
        else:
            require(streams > 0, "No evidence of direct writes")
    else:
        require(not metrics, "Unexpected direct routing")
    require(timely <= hits, "More timely affected transfers than total hits")
    if not active and not mode:
        return {}  # Preserve the original fee-only spreadsheet schema.
    return dict(leader_routing=active, relay=mode, affected=affected, affected_on_target=timely,
                delay_ms=cfg["delay_ms"] if mode == "delay" else None,
                fault_every=cfg["fault_every"] if mode in ("delay", "drop") else None,
                direct_only=direct, before_forward=before, streams=streams,
                overtook_rpc=metrics.get("overtook_rpc", 0),
                signed_probes=metrics.get("probe", 0), get_cluster_nodes=calls.get("rpc_get_cluster_nodes", 0),
                get_slot_leaders=calls.get("rpc_get_slot_leaders", 0))


def records(report):
    cfg = report["config"]
    expected = list(itertools.product(cfg["members"], cfg["arms"]))
    require(expected == [(trial["members"], trial["arm"]) for trial in report["trials"]],
            "Incomplete or reordered trials")
    for t in report["trials"]:
        arm, rows = t["arm"], t["rows"]
        require(t["options"] == options(arm, cfg["cap"], cfg["target"], cfg["work_bytes"], cfg["price"],
                                        cfg.get("tuned_cu")),
                "Wrong policy for trial")
        n = cfg["slots"] * cfg["batch"]
        require(sorted(r["index"] for r in rows) == list(range(n)), "Lost or repeated submission")
        for r in rows:
            require(0 <= r["shard"] < t["members"] and t["start"] <= r["start"] < t["end"]
                    and r["slots"] >= 0 and type(r["success"]) is bool, "Invalid landing observation")
            budget = {k: r[k] for k in ("price", "units", "data_limit") if k in r}
            require(check_budget(arm, budget, r["fee"], cfg["cap"], cfg["work_bytes"], cfg["price"],
                                 cfg.get("tuned_cu"))
                    == r["priority"], "Mismatched priority charge")
        counts = Counter(r["shard"] for r in rows)
        require({int(k): v for k, v in t["shard_counts"].items()} == counts, "Shard totals disagree")
        stats = summary(rows)
        require(stats == t["summary"], "Reported results disagree with receipts")
        pressure, by_price = t["competitors_per_slot"], t["competitors_by_price"]
        require(len(pressure) == t["end"] - t["start"] and all(
            total == sum(x[i] for x in by_price.values()) for i, total in enumerate(pressure)),
            "Inconsistent background receipt counts")
        hits = sum(row["success"] and row["slots"] <= cfg["target"] for row in rows)
        fees = stats["total_lamports"]
        rpc = t["rpc_counts"]
        yield {
            **{k: cfg[k] for k in ("slots", "batch", "warmup", "work_bytes", "pressure", "price",
                                    "surge", "disjoint", "target", "cap")},
            "members": t["members"], "policy": arm, "submitted": n,
            "succeeded": stats["succeeded"], "reverted": stats["reverted"],
            **{f"by_{slot}": count for slot, count in stats["within"].items()},
            "on_target": hits, "on_target_pct": round(100 * hits / n, 3),
            "p95_slots": stats["p95_slots"], "p99_slots": percentile(
                (r["slots"] for r in rows if r["success"]), .99),
            "total_lamports": fees, "priority_lamports": stats["priority_lamports"],
            "max_priority": stats["max_priority_lamports"],
            "per_success": round(fees / stats["succeeded"], 2) if stats["succeeded"] else None,
            "per_on_target": round(fees / hits, 2) if hits else None,
            "p50_consumed_cu": percentile((r["consumed"] for r in rows), .5),
            "p50_requested_cu": percentile((r["units"] for r in rows if "units" in r), .5),
            "p95_prepare_ms": percentile((r["prepare_ms"] for r in rows), .95),
            "slots_observed": len(pressure), "slots_with_load": sum(c > 0 for c in pressure),
            "competitors": sum(pressure), "competitor_simulated_cu": t["competitor_simulated_cu"],
            "surge_competitors": sum(by_price.get(str(cfg["surge"]), [])) if cfg["surge"] is not None else None,
            "per_payer": " ".join(str(counts[i]) for i in range(t["members"])),
            **{k: rpc.get("rpc_" + k, 0) for k in ("simulate_transaction", "get_slot",
                                                   "get_recent_prioritization_fees", "get_signatures_for_address",
                                                   "get_transaction", "send_transaction")},
            "engine_sha256": t["binary_sha256"],
            **delivery(cfg, t, hits),
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reports", type=Path, nargs="+")
    args = parser.parse_args()
    rows = [row for path in args.reports for row in records(json.loads(path.read_text()))]
    fields = dict.fromkeys(field for row in rows for field in row)
    writer = csv.DictWriter(sys.stdout, fieldnames=fields, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)


if __name__ == "__main__":
    main()
