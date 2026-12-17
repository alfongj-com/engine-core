"""Read-only balance checks with deterministic network responses."""
import contextlib
import http.client
import io
import json
import os
import sys
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pool_balances as pb


A, B = "0x" + "01" * 20, "0x" + "AB" * 20
GENESIS = "1" * 32
POOL = {"name": "pay", "evm": [A, B], "solana": [GENESIS]}
BLOCK = {"number": "0x10", "hash": "0x" + "cd" * 32}
LOCAL = "http://127.0.0.1:9010/rpc?secret=PRIVATE"


class Balances(unittest.TestCase):
    def test_only_public_rosters(self):
        for roster in ({"version": 1, "pools": [POOL]}, [], [POOL] * 2, [dict(POOL, tokens=[])],
                       [dict(POOL, evm=[A, "0x" + "01" * 32])], [dict(POOL, evm=[B, B.lower()])],
                       [dict(POOL, solana=[list(range(64))])], [dict(POOL, solana=["1" * 33])],
                       [dict(POOL, solana=[GENESIS, GENESIS])], [dict(POOL, solana=["z" * 44])],
                       [dict(POOL, evm=[f"0x{i:040x}" for i in range(257)])]):
            with self.subTest(size=len(str(roster))), self.assertRaises(pb.Invalid):
                pb.members(json.dumps(roster), "pay", "evm")
        with self.assertRaises(pb.Invalid):
            pb.members('[{"name":"pay","name":"pay","evm":[],"solana":[]}]', "pay", "solana")
        with self.assertRaises(pb.Invalid):
            pb.members(json.dumps([POOL]), "other", "solana")

    def test_draining_members_still_need_funds(self):
        roster = [dict(POOL, draining=[B, GENESIS])]
        self.assertEqual(pb.members(json.dumps(roster), "pay", "evm"), [A, B])
        self.assertEqual(pb.members(json.dumps(roster), "pay", "solana"), [GENESIS])
        for invalid in (None, True, [None], ["secret"], [A, A], [A, []], [GENESIS, B, B]):
            with self.assertRaises(pb.Invalid):
                pb.members(json.dumps([dict(POOL, draining=invalid)]), "pay", "evm")

    def test_network_and_amount_validation_precede_rpc(self):
        for url in ("", "http://example.org", "http://localhost:9010/?key=PRIVATE",
                    "https://user:pass@example.org/", "https://:pass@example.org/",
                    "file:///tmp/secret", "https://example.org/#fragment"):
            with self.assertRaises(pb.Invalid):
                pb.Rpc(url, "evm:1")
        with self.assertRaises(pb.Invalid):
            pb.Rpc("https://example.org", "solana:local")
        with self.assertRaises(pb.Invalid):
            pb.Rpc("https://localhost", "solana:local")
        pb.Rpc("http://[::1]:8899", "solana:local").close()
        for chain, minimum in (("evm:00", "2"), ("evm:1", "0"), ("evm:1", "-1"),
                               ("evm:1", str(2**256)), ("solana:devnet", str(2**64)),
                               ("evm:1", "1.1"), ("solana", "11"), (f"evm:{2**64}", "10")):
            with self.assertRaises(pb.Invalid):
                pb.check(SimpleNamespace(chain=chain, minimum=minimum, pool="pay"),
                         json.dumps([POOL]), LOCAL)

    def test_evm_pins_height_and_checks_both_ends(self):
        rpc = MagicMock(side_effect=["0x1", BLOCK, BLOCK, "0x1"])
        rpc.balances.return_value = ["0x0", hex(2**256 - 1)]
        amounts, context = pb.evm_balances(rpc, "evm:1", [A, B])
        self.assertEqual([0, 2**256 - 1], amounts)
        self.assertEqual("16", context["blockNumber"])
        self.assertEqual([("eth_chainId", []), ("eth_getBlockByNumber", ["latest", False]),
                          ("eth_getBlockByNumber", ["0x10", False]), ("eth_chainId", [])],
                         [call.args for call in rpc.call_args_list])
        rpc.balances.assert_called_once_with([A, B], "0x10")
        for replies in (["0x2"], ["0x1", BLOCK, "0x1", BLOCK, "0x2"],
                        ["0x1", BLOCK, "0x1", dict(BLOCK, hash="0x"+"01"*32)],
                        ["0x1", BLOCK, "0x1", dict(BLOCK, number="0x11")],
                        ["0x1", BLOCK, "0x01"], ["0x1", BLOCK, hex(2**256)]):
            rpc = MagicMock(side_effect=replies[:2] + replies[3:])
            rpc.balances.return_value = replies[2:3]
            with self.assertRaises(pb.Invalid):
                pb.evm_balances(rpc, "evm:1", [A])

    def test_max_roster_reorders_batches_and_rechecks_block_after_disconnect(self):
        with patch("http.client.HTTPConnection") as transport:
            rpc = pb.Rpc(LOCAL, "evm:1")
            conn = transport.return_value
            response = conn.getresponse.return_value.__enter__.return_value
            response.status = 200
            addresses = [f"0x{i:040x}" for i in range(256)]
            def read(limit):
                self.assertEqual(limit, pb.MAX_RESPONSE + 1)
                request = json.loads(conn.request.call_args.args[2])
                if isinstance(request, list):
                    self.assertEqual(64, len(request))
                    for item in request:
                        self.assertEqual("eth_getBalance", item["method"])
                        self.assertEqual([addresses[item["id"] - 3], "0x10"], item["params"])
                    return json.dumps([{"jsonrpc": "2.0", "id": i["id"], "result": hex(i["id"] - 3)}
                                       for i in reversed(request)]).encode()
                result = "0x1" if request["method"] == "eth_chainId" else BLOCK
                return json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result}).encode()
            response.read.side_effect = read
            self.assertEqual(list(range(256)), pb.evm_balances(rpc, "evm:1", addresses)[0])
            self.assertEqual(8, conn.request.call_count)
            conn.request.reset_mock()
            rpc.serial = 0
            conn.request.side_effect = [None, None, http.client.RemoteDisconnected(), *([None] * 6)]
            self.assertEqual(list(range(256)), pb.evm_balances(rpc, "evm:1", addresses)[0])
            self.assertEqual(conn.request.call_args_list[2], conn.request.call_args_list[3])
            conn.close.assert_called_once()
            with self.assertRaises(pb.Invalid):
                rpc("eth_sendRawTransaction", [])
            for size in (-1, 0, 65):
                with self.assertRaises(pb.Invalid):
                    pb.evm_balances(rpc, "evm:1", addresses, size)

    def test_calibration_probe_does_not_retry_and_bias_timings(self):
        with patch("http.client.HTTPConnection") as transport:
            rpc = pb.Rpc(LOCAL, "evm:1", reconnect=False)
            transport.return_value.getresponse.side_effect = http.client.RemoteDisconnected()
            with self.assertRaises(http.client.RemoteDisconnected):
                rpc("eth_blockNumber", [])
            transport.return_value.request.assert_called_once()

    def test_incomplete_duplicate_and_untrusted_batch_fails_closed(self):
        first = {"jsonrpc": "2.0", "id": 1, "result": "0x1"}
        second = dict(first, id=2)
        for invalid in (first, [first], [first, first], [first, second, first],
                        [first, None], [second, dict(first, id=True)], [first, dict(second, id=3)],
                        [first, dict(second, error="PRIVATE")], [first, dict(second, jsonrpc="1.0")]):
            rpc = pb.Rpc(LOCAL, "evm:1")
            with patch.object(rpc, "_post", return_value=invalid), self.assertRaises(pb.Invalid):
                rpc.balances([A, B], "0x10")

    def test_solana_chunks_at_finalized_slots_and_reports_unfunded_keys(self):
        funded = {"owner": GENESIS, "lamports": 2**64 - 1, "executable": False}
        data = [{"context": {"slot": s}, "value": [None] + [funded] * (n-1)}
                for s, n in [(4, 100), (5, 100), (5, 56)]]
        genesis = pb.GENESIS["solana:devnet"]
        rpc = MagicMock(side_effect=[genesis, *data, genesis])
        amounts, context = pb.solana_balances(rpc, "solana:devnet", list(range(256)))
        self.assertEqual(["4", "5", "5"], context["finalizedSlots"])
        self.assertEqual(3, amounts.count(0))
        self.assertEqual(253, amounts.count(2**64 - 1))
        for n, call in enumerate(rpc.call_args_list[1:-1]):
            method, (keys, config) = call.args
            self.assertEqual("getMultipleAccounts", method)
            self.assertEqual(list(range(256))[100*n:100*(n+1)], keys)
            self.assertEqual("finalized", config["commitment"])
            self.assertEqual([None, 4, 5][n], config.get("minContextSlot"))

    def test_solana_rejects_untrusted_or_incomplete_results(self):
        valid = {"owner": GENESIS, "lamports": 42, "executable": False}
        for account in (dict(valid, lamports=True), dict(valid, lamports=2**64),
                        dict(valid, lamports=-1), dict(valid, owner="program"), dict(valid, executable=True)):
            with self.assertRaises(pb.Invalid):
                pb.solana_balances(MagicMock(side_effect=[
                    GENESIS, {"context": {"slot": 1}, "value": [account]}
                ]), "solana:local", ["address"])
        low = {"context": {"slot": 1}, "value": [None]}
        high = {"context": {"slot": 2}, "value": [None] * 100}
        for chain, replies, count in (("solana:local", [pb.GENESIS["solana:devnet"]], 1),
                                      ("solana:mainnet", [GENESIS], 1),
                                      ("solana:local", [GENESIS, low, "other"], 1),
                                      ("solana:local", [GENESIS, low], 2),
                                      ("solana:local", [GENESIS, high, low], 101)):
            with self.assertRaises(pb.Invalid):
                pb.solana_balances(MagicMock(side_effect=replies), chain, [None] * count)

    def run_check(self, replies, *options):
        command = ["pool_balances.py", "--pool", "pay", "--chain", "evm:1", "--minimum", "3", *options]
        output, errors = io.StringIO(), io.StringIO()
        with patch.object(sys, "argv", command), patch.dict(os.environ, ENGINE_POOL_RPC_URL=LOCAL), \
                patch.object(sys, "stdin", SimpleNamespace(buffer=io.BytesIO(json.dumps([POOL]).encode()))), \
                patch("http.client.HTTPConnection") as transport, contextlib.redirect_stdout(output), \
                contextlib.redirect_stderr(errors):
            response = transport.return_value.getresponse.return_value.__enter__.return_value
            response.status = 200
            response.read.side_effect = replies
            rc = pb.main()
        self.assertNotIn("PRIVATE", output.getvalue() + errors.getvalue())
        return rc, output.getvalue()

    def test_cli_exit_codes_shortfalls_and_redaction(self):
        for amount, expected in [(2, 1), (3, 0), (4, 0)]:
            results = ["0x1", BLOCK, hex(amount), "0x7", BLOCK, "0x1"]
            rows = [{"jsonrpc": "2.0", "id": i, "result": v} for i, v in enumerate(results, 1)]
            replies = [json.dumps(row).encode() for row in [*rows[:2], rows[2:4], *rows[4:]]]
            rc, out = self.run_check(replies)
            self.assertEqual((rc, out), self.run_check(
                [json.dumps(row).encode() for row in rows], "--evm-batch-size", "1"))
            self.assertEqual(expected, rc)
            self.assertEqual(expected, json.loads(out)["belowMinimum"])
            self.assertEqual(str(expected), json.loads(out)["members"][0]["shortfall"])
        self.assertEqual((2, ""), self.run_check([http.client.RemoteDisconnected("PRIVATE")] * 2))
        for failure in (b'{"jsonrpc":"2.0","id":9,"result":"0x1"}',
                        b'{"jsonrpc":"2.0","id":2,"result":{},"error":"PRIVATE"}',
                        b'{"jsonrpc":"2.0","id":2,"id":2,"result":"PRIVATE"}',
                        b'PRIVATE', OSError("PRIVATE")):
            self.assertEqual((2, ""), self.run_check([replies[0], failure]))


if __name__ == "__main__":
    unittest.main()
