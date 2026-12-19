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
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reports", type=Path, nargs="+")
    args = parser.parse_args()
    rows = [row for path in args.reports for row in records(json.loads(path.read_text()))]
    writer = csv.DictWriter(sys.stdout, fieldnames=rows[0], lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)


if __name__ == "__main__":
    main()
