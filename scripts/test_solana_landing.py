"""Offline checks for the Solana congestion and spending oracle."""
import base64
import struct
import unittest

from benchmarks.landing_csv import records
from capacity_faults import FaultError, decode_solana_wire
from solana_landing import check_budget, check_pressure, competitor_price, operation_for, options, summary
from test_capacity_faults import b58decode, shortvec, solana_wire


def with_budget(*instructions, work_bytes=0, legacy=False):
    # Extend the existing four-key signed-message fixture with a fifth program.
    encoded, _, _ = solana_wire()
    wire = base64.b64decode(encoded)
    keys = 65 + 5
    blockhash = keys + 4 * 32
    count = blockhash + 32
    program = b58decode("ComputeBudget111111111111111111111111111111")
    prefix = wire[:keys - 2] + bytes([3, 5]) + wire[keys:blockhash] + program + wire[blockhash:count]
    extra = b"".join(bytes([4, 0, len(ix)]) + ix for ix in instructions)
    body = wire[count + 1:]
    if work_bytes:
        old = b"thirdweb-engine:sol-1"
        new = old if legacy else b"ec:sol-1"
        body = body.replace(shortvec(len(old)) + old, shortvec(work_bytes) + b"x" * work_bytes
                            + bytes([3, 0]) + shortvec(len(new)) + new)
    total = wire[count] + len(instructions) + bool(work_bytes)
    return base64.b64encode(prefix + bytes([total]) + extra + body)


class LandingOracleTests(unittest.TestCase):
    def test_original_oracle_stays_strict_and_signed_budget_is_independent(self):
        limit = struct.pack("<BI", 2, 20_001)
        price = struct.pack("<BQ", 3, 50)
        data = struct.pack("<BI", 4, 1 << 20)
        wire = with_budget(limit, price, data)
        with self.assertRaises(FaultError):
            decode_solana_wire(wire)
        decoded = decode_solana_wire(wire, decode_budget=True)
        actual = decoded["intent_fields"]["budget"]
        self.assertEqual(actual, {"units": 20_001, "price": 50, "data_limit": 1 << 20})
        self.assertEqual(check_budget("adaptive", actual, 5_002, 2), 2)
        for charge, cap in [(5_001, 2), (5_002, 1), (5_003, 10)]:
            with self.assertRaises(AssertionError):
                check_budget("adaptive", actual, charge, cap)
        for case in [(price, limit), (price, price), (limit, limit), (b"\x02",), (b"\x04",),
                     (limit, data, price), (limit, price, data, data)]:
            with self.assertRaises(FaultError):
                decode_solana_wire(with_budget(*case), decode_budget=True)

    def test_extra_program_and_short_memo_are_checked_independently(self):
        wire = with_budget(struct.pack("<BI", 2, 103251), struct.pack("<BQ", 3, 250000),
                           struct.pack("<BI", 4, 1 << 20), work_bytes=240)
        def decode(payload=wire, identifier="sol-1", length=240, adaptive=True):
            return decode_solana_wire(payload, identifier, decode_budget=True,
                                      adaptive=adaptive, work_bytes=length)
        self.assertEqual(decode()["id"], "sol-1")
        with self.assertRaises(FaultError):
            decode(identifier="sol-2")
        with self.assertRaises(FaultError):
            decode(length=239)
        with self.assertRaises(FaultError):
            decode(adaptive=False)
        with self.assertRaises(FaultError):
            decode(base64.b64encode(base64.b64decode(wire).replace(b"xxx", b"xyx", 1)))

    def test_deadline_denominator_and_total_cost_include_paid_failures(self):
        rows = [
            dict(slots=2, success=True, fee=7_000, priority=2_000),
            dict(slots=1, success=False, fee=6_000, priority=1_000),
            dict(slots=5, success=True, fee=5_000, priority=0),
        ]
        stats = summary(rows)
        self.assertEqual(stats["within"], {"1": 0, "2": 1, "4": 1, "8": 2})
        self.assertEqual(stats["submitted"], 3)
        self.assertEqual(stats["lamports_per_success"], 9_000)
        self.assertEqual(stats["p95_slots"], 5)
        self.assertIsNone(summary(rows[1:2])["lamports_per_success"])

    def test_price_shock_and_competitor_audit_use_actual_inclusion_slots(self):
        self.assertEqual([competitor_price(i, 6, 25, 40) for i in range(-1, 7)],
                         [25, 25, 25, 40, 40, 25, 25, 25])
        from types import SimpleNamespace
        def rpc(method, params):
            self.assertEqual(method, "getSignatureStatuses")
            self.assertEqual(params, [("a", "b", "c", "d", "e"), {"searchTransactionHistory": True}])
            return {"value": [None if slot is None else {"err": None, "slot": slot,
                              "confirmationStatus": "finalized"} for slot in [10, 11, None, 11, 13]]}
        bids = [("a", 25), ("b", 25), ("c", 40), ("d", 40), ("e", 40)]
        result = check_pressure(SimpleNamespace(sol=SimpleNamespace(rpc=rpc)), bids, 10, 12)
        self.assertEqual(result, ([2, 0], {25: [1, 0], 40: [1, 0]}))

    def test_csv_rechecks_identity_cost_and_completeness(self):
        rows = [{"index": i, "start": 10, "slots": i + 2, "success": True, "shard": 0,
                 "fee": 5000, "priority": 0, "consumed": 1234, "prepare_ms": 10} for i in range(2)]
        trial = dict(arm="default", members=1, options={}, start=10, end=11, rows=rows,
                     rpc_counts={}, binary_sha256="engine", summary=summary(rows),
                     shard_counts={"0": 2}, competitors_per_slot=[0], competitors_by_price={},
                     competitor_simulated_cu=0)
        cfg = dict(slots=1, batch=2, warmup=1, work_bytes=0, pressure=0, price=42, surge=None,
                   disjoint=False, target=2, cap=1000, members=[1], arms=["default"])
        report = dict(config=cfg, trials=[trial])
        (row,) = records(report)
        self.assertEqual(row["per_on_target"], 10000)
        self.assertEqual(row["per_success"], 5000)
        for invalid in (dict(trial, rows=rows[:1] * 2), dict(trial, summary={}),
                        dict(trial, competitors_per_slot=[1])):
            with self.assertRaises(AssertionError):
                list(records(dict(report, trials=[invalid])))
        with self.assertRaises(AssertionError):
            list(records(dict(report, trials=[])))

    def test_tuned_control_keeps_the_original_memo_and_manual_limits(self):
        from capacity_faults import MEMO_PROGRAM, SYSTEM_PROGRAM
        for n, limit, total in [(0, 14_118, 8_530), (240, 108_553, 32_139)]:
            policy = options("tuned", 50_000, 2, n, 250_000, limit)
            self.assertEqual(policy, {"computeUnitLimit": limit, "microLamportsPerUnit": 250_000})
            plain = operation_for("matched", "destination", n)
            instructions = operation_for("tuned", "destination", n)["instructions"]
            self.assertEqual(instructions[0], {"programId": "ComputeBudget111111111111111111111111111111",
                                               "accounts": [], "encoding": "hex", "data": "0400001000"})
            self.assertEqual(instructions[1]["programId"], SYSTEM_PROGRAM)
            if n:
                self.assertEqual(instructions[-1]["programId"], MEMO_PROGRAM)
                self.assertEqual(instructions[1:], plain["instructions"])
            else:
                self.assertEqual(plain, {"transfer": {"to": "destination", "lamports": 1_000}})
                self.assertEqual(len(instructions), 2)
            budget = {"units": limit, "price": 250_000, "data_limit": 1 << 20}
            wire = with_budget(struct.pack("<BI", 2, limit), struct.pack("<BQ", 3, 250_000),
                               bytes.fromhex(instructions[0]["data"]), work_bytes=n, legacy=True)
            decoded = decode_solana_wire(wire, "sol-1", decode_budget=True, work_bytes=n)
            self.assertEqual(decoded["intent_fields"]["budget"], budget)
            with self.assertRaises(FaultError):
                decode_solana_wire(wire, "sol-1", decode_budget=True, work_bytes=n, adaptive=True)
            self.assertEqual(check_budget("tuned", budget, total, 50_000, n, 250_000, limit), total - 5_000)
            for changes in [dict(data_limit=2 << 20), dict(units=limit + 1), dict(price=250_001)]:
                with self.assertRaises(AssertionError):
                    check_budget("tuned", dict(budget, **changes), total, 50_000, n, 250_000, limit)
        for invalid in [None, 0, -1, 1_400_001]:
            with self.assertRaises(AssertionError):
                options("tuned", 50_000, 2, tuned_cu=invalid)
        self.assertEqual(options("tuned", 0, 2, tuned_cu=14_118)["microLamportsPerUnit"], 0)

    def test_controls_keep_the_admitted_cost_policy(self):
        self.assertEqual(options("default", 5000, 2), {})
        self.assertEqual(options("fixed", 5000, 2), {"computeUnitLimit": 20000, "microLamportsPerUnit": 250000})
        self.assertEqual(options("matched", 50000, 2, 240, 250000),
                         {"computeUnitLimit": 116000, "microLamportsPerUnit": 250000})
        self.assertEqual(check_budget("matched", {"units":116000,"price":250000}, 34000, 50000, 240), 29000)
        self.assertEqual(options("sized", 5000, 2)["priorityFee"]["maxLamports"], 0)
        self.assertEqual(options("adaptive", 5000, 2)["priorityFee"]["maxLamports"], 5000)
        for arm in ["default", "auto", "fixed", "sized"]:
            with self.assertRaises(AssertionError):
                check_budget(arm, {"units": 100, "price": 250000}, 5025, 5000)
