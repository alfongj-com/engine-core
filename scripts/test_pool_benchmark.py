"""Offline guards for the disposable pool demo and its capacity claims."""
import copy
import io
import json
import os
import socket
from pathlib import Path
import sqlite3
import tempfile
import threading
import time
import unittest
from unittest import mock

from local_redis_tests import child_ready, run as run_with_redis
from capacity_campaign import Offer, rate_assessment
from pool_benchmark import (JournalProgress, arguments, fixed_batch, journal_counts, main,
                            qualification_failures, trial)
from pool_fixture import (SOL_AMOUNT, SOL_FUNDS, AdmissionOverloaded, Fixture, check_sol_wire, expected_member,
                          preflight, settlement_rows, tool)


def report():
    samples = [{"phase": "load", "seconds": s, "chains": {"evm": {
        "admitted": s * 10, "attempted": s * 10, "included": s * 10,
        "terminal": max(0, (s - 5) * 10),
    }}} for s in range(91)]
    return dict(accepted=900, scheduled=900, verified=True, load_errors={}, client_drops={},
                client_failures={}, sampling_errors=[], load_seconds=90, samples=samples,
                dispatch_lag_ms={"max": 10}, assessment=rate_assessment(samples, "evm", 90, 10))


class PoolBenchmark(unittest.TestCase):
    def test_validator_avoids_reserved_ports_and_busy_tcp_or_udp_ranges(self):
        import local_solana_recovery as local
        # Exercise both protocols with a real, occupied port. Use an already
        # probed block so unrelated listeners do not make this test flaky.
        start = int(local.validator_ports().split("-")[0])
        for kind in (socket.SOCK_STREAM, socket.SOCK_DGRAM):
            with socket.socket(socket.AF_INET, kind) as busy:
                busy.bind(("127.0.0.1", start + 137))
                def first(choices):
                    choices.remove(start)
                    choices.insert(0, start)
                with mock.patch.object(local.random.SystemRandom, "shuffle", side_effect=first):
                    alt = int(local.validator_ports().split("-")[0])
                    self.assertNotEqual(alt, start)
        with mock.patch.object(local, "RESERVED_PORTS", {start + 200}), \
                mock.patch.object(local.random.SystemRandom, "shuffle", side_effect=first):
            self.assertNotEqual(int(local.validator_ports().split("-")[0]), start)
        with mock.patch.object(local, "RESERVED_PORTS", set(range(12000, 32000))):
            with self.assertRaisesRegex(RuntimeError, "TCP/UDP range"):
                local.validator_ports()

    def test_validator_directory_is_optional_and_explicit_paths_win(self):
        import local_pool

        for flag, expected in [([], Path("env bin")), (["--solana-bin-dir", "given"], Path("given"))]:
            argv = ["run", "--chain", "solana", *flag]
            with self.subTest(flag=flag), mock.patch.dict(os.environ, SOLANA_BIN_DIR="env bin"):
                with mock.patch("sys.argv", argv + ["--batch", "5", "--report", "report.json"]):
                    self.assertEqual(arguments().solana_bin_dir, expected)
                with mock.patch("sys.argv", argv), mock.patch.object(
                    local_pool, "preflight", side_effect=OSError("preflight")
                ) as check, self.assertRaisesRegex(OSError, "preflight"):
                    local_pool.main()
                check.assert_called_once_with(("solana",), expected)
        with mock.patch.dict(os.environ, SOLANA_BIN_DIR=""), mock.patch(
            "sys.argv", ["run", "--chain", "solana", "--batch", "5", "--report", "report.json"]
        ):
            self.assertIsNone(arguments().solana_bin_dir)

    def test_fixed_work_waits_on_full_clients_without_retrying_an_issued_id(self):
        client = mock.Mock()
        client.submit.side_effect = [False, True, True, False, True, True]
        dropped = {"evm": {}, "solana": {}}
        send = object()
        pause = mock.Mock()
        fixed_batch(client, send, tuple(dropped), 2, 10, dropped, clock=iter(range(6)).__next__, pause=pause)
        offers = [call.args[1] for call in client.submit.call_args_list]
        self.assertEqual([(o.chain, o.index, o.scheduled) for o in offers],
                         [("evm", 0, 0), ("evm", 0, 1), ("solana", 0, 2),
                          ("evm", 1, 3), ("evm", 1, 4), ("solana", 1, 5)])
        self.assertEqual(dropped, {"evm": {}, "solana": {}})
        self.assertEqual(pause.call_count, 2)

    def test_fixed_work_counts_only_unsent_requests_at_timeout(self):
        from collections import Counter
        for cutoff in range(7):
            client = mock.Mock()
            client.submit.return_value = True
            dropped = {"evm": Counter(), "solana": Counter()}
            fixed_batch(client, None, tuple(dropped), 3, cutoff, dropped, clock=iter(range(6)).__next__)
            self.assertEqual(client.submit.call_count, cutoff)
            self.assertEqual(dropped["evm"]["batch_timeout"], 3 - (cutoff + 1) // 2)
            self.assertEqual(dropped["solana"]["batch_timeout"], 3 - cutoff // 2)

    def test_batch_uses_the_same_settlement_audit_and_mixed_deadline(self):
        fixture = mock.Mock(families=("evm", "solana"), members=2, version={})
        fixture.settled.return_value = True
        fixture.submit.side_effect = lambda family, identifier: family + "-key"
        progress = {"phase": "load", "seconds": 0.02, "chains": {
            name: dict.fromkeys(["admitted", "attempted", "included", "terminal"], 3)
            for name in fixture.families
        }}
        with mock.patch("pool_benchmark.sample", return_value=progress), \
                mock.patch("pool_benchmark.journal_counts", return_value={
                    name: (3, 3, 3) for name in fixture.families}), \
                mock.patch("pool_benchmark.verify_transfers", return_value={
                    name: [1, 2] for name in fixture.families}) as verify:
            rows = trial(fixture, mock.Mock(seconds=5, batch=3, drain_seconds=5, clients=1), None)
        expected = {f"{name}-{i}": name + "-key" for name in fixture.families for i in range(3)}
        verify.assert_called_once_with(fixture, expected)
        self.assertEqual(fixture.submit.call_count, len(expected))
        self.assertEqual([r["chain"] for r in rows], list(fixture.families))
        for row in rows:
            self.assertEqual((row["scheduled"], row["accepted"], row["offered_tps"]), (3, 3, None))
            self.assertTrue(row["verified"])
            self.assertEqual(row["end_to_end_tps"], 150)
            self.assertFalse(row["sustainable"])
            self.assertEqual(row["client_drops"], {})
            self.assertEqual(row["client_peak"], 1)

    def test_full_admission_without_a_drain_has_no_settlement_rate(self):
        fixture = mock.Mock(families=("evm",), members=1, version={})
        fixture.submit.return_value = "sender"
        progress = dict(admitted=3, attempted=2, included=2, terminal=1)

        def snapshot(_, start, phase, reader):
            return dict(phase=phase, seconds=481 if phase == "drain" else .02, chains={"evm": progress})

        with mock.patch("pool_benchmark.time", wraps=time) as clock, \
                mock.patch("pool_benchmark.sample", side_effect=snapshot), \
                mock.patch("pool_benchmark.verify_transfers") as audit:
            def stalled(count):
                self.assertEqual(count, 3)
                clock.monotonic.return_value = time.monotonic() + 481
                return False

            fixture.settled.side_effect = stalled
            row, = trial(fixture, mock.Mock(seconds=5, batch=3, drain_seconds=480, clients=1), None)

        audit.assert_not_called()
        self.assertEqual(row["accepted"], 3)
        self.assertEqual(row["final"], progress)
        self.assertFalse(row["drained_before_deadline"])
        self.assertFalse(row["verified"])
        self.assertIsNone(row["end_to_end_tps"])
        self.assertIn("drain deadline exceeded", row["qualification_failures"])

    def test_batch_cannot_be_a_sustained_rate(self):
        result = report()
        result["mode"] = "batch"
        self.assertEqual(qualification_failures(result), ["fixed work has no offered rate"])
        argv = ["benchmark", "--chain", "both", "--report", "unused.json", "--batch"]
        with mock.patch("sys.argv", argv + ["12800"]):
            self.assertEqual(arguments().batch, 12800)
        for options in [["0"], ["1000001"], ["2", "--rate", "1"], ["2", "--require-sustainable"]]:
            with mock.patch("sys.argv", argv + options), mock.patch("sys.stderr", io.StringIO()), \
                    self.assertRaises(SystemExit):
                arguments()

    def test_solana_delivery_flags_require_a_solana_workload(self):
        argv = ["benchmark", "--report", "unused.json", "--batch", "12800", "--chain"]
        for chain in ("solana", "both"):
            with mock.patch("sys.argv", argv + [chain, "--adaptive", "--leader-routing"]):
                opts = arguments()
                self.assertTrue(opts.adaptive and opts.leader_routing)
            with mock.patch("sys.argv", argv + [chain]):
                opts = arguments()
                self.assertFalse(opts.adaptive or opts.leader_routing)
        for flag in ("--adaptive", "--leader-routing"):
            with mock.patch("sys.argv", argv + ["evm", flag]), mock.patch("sys.stderr", io.StringIO()), \
                    self.assertRaises(SystemExit):
                arguments()

    def test_full_rosters_keep_separate_client_destination_and_offer_limits(self):
        argv = ["benchmark", "--report", "unused.json", "--members", "1", "5", "10", "256"]
        for chain in ("evm", "solana", "both"):
            with self.subTest(chain=chain), mock.patch("sys.argv", argv + ["--chain", chain, "--batch", "12800"]):
                options = arguments()
                self.assertEqual(options.members, [1, 5, 10, 256])
                self.assertEqual(options.clients, 64)
                self.assertEqual(options.solana_recipients, 1)
        for flags in [["--members", "0", "256", "--batch", "1"],
                      ["--members", "1", "257", "--batch", "1"],
                      ["--solana-recipients", "65", "--batch", "1"],
                      ["--rate-per-member", "4"]]:
            with self.subTest(flags=flags), mock.patch("sys.argv", argv + ["--chain", "both", *flags]), \
                    mock.patch("sys.stderr", io.StringIO()), self.assertRaises(SystemExit):
                arguments()
        with mock.patch("sys.argv", argv + ["--chain", "both", "--rate-per-member", "3"]):
            self.assertEqual(arguments().rate_per_member, 3)

    def test_benchmark_polls_and_broadcasts_use_server_defaults_and_reject_invalid_values(self):
        argv = ["benchmark", "--chain", "evm", "--rate", "20", "--report", "unused.json"]
        with mock.patch("sys.argv", argv):
            options = arguments()
            self.assertEqual(options.clients, 64)
            self.assertEqual(options.status_batch_ms, 5)
            self.assertEqual(options.preparation_concurrency, 32)
            self.assertEqual((options.queue_poll_ms, options.broadcast_concurrency), (100, 32))
        for option, value in [("--clients", "0"), ("--clients", "257"),
                              ("--queue-poll-ms", "0"), ("--queue-poll-ms", "1001"),
                              ("--preparation-concurrency", "0"), ("--preparation-concurrency", "129"),
                              ("--broadcast-concurrency", "0"), ("--broadcast-concurrency", "129")]:
            with self.subTest(option=option, value=value), mock.patch("sys.argv", argv + [option, value]), \
                    mock.patch("sys.stderr", io.StringIO()), self.assertRaises(SystemExit):
                arguments()
        with mock.patch("sys.argv", argv + ["--chain", "both", "--preparation-concurrency", "96"]):
            options = arguments()
            self.assertEqual((options.preparation_concurrency, options.broadcast_concurrency), (96, 32))
        with mock.patch("sys.argv", argv + ["--chain", "solana", "--preparation-concurrency", "1"]), \
                mock.patch("sys.stderr", io.StringIO()), self.assertRaises(SystemExit):
            arguments()
        with mock.patch("sys.argv", argv + ["--chain", "solana", "--broadcast-concurrency", "1"]), \
                mock.patch("sys.stderr", io.StringIO()), self.assertRaises(SystemExit):
            arguments()

    def test_history_windows_apply_only_to_solana_and_keep_the_transport_bound(self):
        argv = ["benchmark", "--rate", "20", "--report", "unused.json"]
        for chain, ms in [("evm", "25"), ("solana", "0"), ("both", "26")]:
            with self.subTest(chain=chain, ms=ms), mock.patch("sys.argv", argv + [
                "--chain", chain, "--status-batch-ms", ms
            ]), mock.patch("sys.stderr", io.StringIO()), self.assertRaises(SystemExit):
                arguments()
        with mock.patch("sys.argv", argv + ["--chain", "solana", "--status-batch-ms", "1"]):
            self.assertEqual(arguments().status_batch_ms, 1)

    def test_trial_controls_match_the_fixture_and_result_file(self):
        with tempfile.TemporaryDirectory() as directory:
            bins = Path(directory)
            (bins / "thirdweb-engine").write_bytes(b"test")
            report_file = bins / "report.json"
            argv = ["benchmark", "--chain", "both", "--rate", "20", "--report", str(report_file),
                    "--members", "1", "--clients", "256", "--queue-poll-ms", "20", "--broadcast-concurrency", "48",
                    "--status-batch-ms", "25"]
            trials = [dict(chain=chain, scheduled=20, accepted=20, verified=True, qualification_failures=[],
                           final={"terminal": 20}, end_to_end_seconds=1, admission_ms={"p99": 1})
                      for chain in ("evm", "solana")]
            with mock.patch("sys.argv", argv), mock.patch("sys.stdout", io.StringIO()), \
                    mock.patch("pool_benchmark.preflight"), mock.patch("pool_benchmark.build_binaries", return_value=bins), \
                    mock.patch("pool_benchmark.local_fixture") as fixture, \
                    mock.patch("pool_benchmark.trial", return_value=trials):
                main()
                short_limit = fixture.call_args.kwargs["ledger_shred_limit"]
                short_result = json.loads(report_file.read_text())
                report_file.unlink()
                argv.extend(["--seconds", "3600"])
                main()
            result = json.loads(report_file.read_text())
            self.assertEqual(short_limit, 1_000_000)
            self.assertEqual(short_result["chain_settings"]["ledger_shred_limit"], short_limit)
            self.assertEqual(fixture.call_args.kwargs["ledger_shred_limit"], 10_000_000)
            self.assertEqual(result["chain_settings"]["ledger_shred_limit"], 10_000_000)
            self.assertEqual(fixture.call_args.kwargs["queue_poll_ms"], 20)
            self.assertEqual(fixture.call_args.kwargs["broadcast_concurrency"], 48)
            self.assertEqual(result["clients"], 256)
            self.assertEqual(result["queue_poll_ms"], 20)
            self.assertEqual(result["chain_settings"]["broadcast_concurrency"], 48)
            self.assertEqual(fixture.call_args.kwargs["status_batch_ms"], 25)
            self.assertEqual(result["chain_settings"]["status_batch_ms"], 25)

    def test_signed_memo_and_exact_transfer_are_bound_to_the_scheduled_id(self):
        from capacity_faults import b58encode
        from test_capacity_faults import solana_wire

        raw, payer, recipient = solana_wire()
        signature = b58encode(b"s" * 64)
        check_sol_wire(raw, "sol-1", signature, payer, recipient)
        for wire, identifier, signed, source, destination in [
                (solana_wire("sol-2")[0], "sol-1", signature, payer, recipient),
                (raw, "sol-1", b58encode(b"t" * 64), payer, recipient),
                (raw, "sol-1", signature, recipient, payer),
                (solana_wire(multi=True)[0], "sol-1", signature, payer, recipient),
                (solana_wire(invalid=True)[0], "sol-1", signature, payer, recipient),
                (raw[:-5], "sol-1", signature, payer, recipient)]:
            with self.assertRaises(AssertionError):
                check_sol_wire(wire, identifier, signed, source, destination)

    def test_recipient_choice_uses_scheduled_position_and_one_finalized_bank(self):
        with tempfile.TemporaryDirectory() as directory:
            f = Fixture(directory, Path(directory), ["solana"], 4, solana_recipients=3)
            self.addCleanup(f.close)
            f.sol_recipients = ["a", "b", "c"]
            self.assertEqual([f.body("solana", f"solana-{i}")["transfer"]["to"]
                              for i in (0, 2, 3, 100)], ["a", "c", "a", "b"])
            with self.assertRaises(AssertionError):
                f.sol_destination("evm-1")
            accounts = [{"lamports": SOL_FUNDS + k * SOL_AMOUNT} for k in (2, 1, 1)]
            with mock.patch.object(f.sol, "rpc", return_value={"value": accounts}) as rpc:
                self.assertEqual(f.sol_credits(), [2, 1, 1])
                rpc.assert_called_once_with("getMultipleAccounts", [
                    f.sol_recipients, {"commitment": "finalized", "encoding": "base64"}])
                for value in [accounts[:-1], [accounts[0], None, accounts[2]],
                              [*accounts[:2], {"lamports": SOL_FUNDS + 1}],
                              [*accounts[:2], {"lamports": SOL_FUNDS - SOL_AMOUNT}]]:
                    rpc.return_value = {"value": value}
                    with self.assertRaises(AssertionError):
                        f.sol_credits()

    def test_incremental_sampling_matches_distinct_snapshot_and_skips_rollbacks(self):
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(directory, Path(directory), ["evm", "solana"], 2)
            self.addCleanup(fixture.close)
            observer = JournalProgress(fixture.families, 2)
            db = sqlite3.connect(fixture.journal)
            try:
                db.executescript("""
                    PRAGMA journal_mode=WAL;
                    CREATE TABLE admissions (id TEXT PRIMARY KEY);
                    CREATE TABLE attempts (sequence INTEGER PRIMARY KEY AUTOINCREMENT,id TEXT);
                    CREATE TABLE terminal_evidence (sequence INTEGER PRIMARY KEY AUTOINCREMENT,id TEXT);
                    INSERT INTO admissions VALUES ('evm-1'), ('solana-0');
                    INSERT INTO attempts(id) VALUES ('evm-1');
                """)
                first = journal_counts(fixture)
                self.assertEqual(observer.read(fixture), first)
                db.execute("INSERT INTO attempts(id) VALUES ('solana-0')")
                self.assertEqual(observer.read(fixture), first)
                db.rollback()
                db.executescript("""
                    INSERT INTO attempts(id) VALUES ('evm-1'), ('evm-1'), ('solana-0');
                    INSERT INTO terminal_evidence(id) VALUES ('solana-0'), ('solana-0');
                    INSERT INTO admissions VALUES ('evm-0');
                """)
                for _ in range(2):
                    self.assertEqual(observer.read(fixture), journal_counts(fixture))
                db.executescript("INSERT INTO admissions VALUES ('evm-2');")
                with self.assertRaises(AssertionError):
                    observer.read(fixture)
            finally:
                db.close()

    def test_sampler_keeps_evidence_of_illegal_transitions_after_counts_converge(self):
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(directory, Path(directory), ["evm", "solana"], 1)
            self.addCleanup(fixture.close)
            observer = JournalProgress(fixture.families, 2)
            db = sqlite3.connect(fixture.journal)
            self.addCleanup(db.close)
            db.executescript("""
                CREATE TABLE admissions (id TEXT PRIMARY KEY);
                CREATE TABLE attempts (sequence INTEGER PRIMARY KEY AUTOINCREMENT,id TEXT);
                CREATE TABLE terminal_evidence (sequence INTEGER PRIMARY KEY AUTOINCREMENT,id TEXT);
                INSERT INTO admissions VALUES ('evm-0'), ('evm-1'), ('solana-0');
                INSERT INTO attempts(id) VALUES ('evm-0'), ('evm-0'), ('solana-0');
                INSERT INTO terminal_evidence(id) VALUES ('evm-0'), ('evm-1');
            """)
            self.assertEqual(observer.read(fixture), {"evm": (2, 1, 2), "solana": (1, 1, 0)})
            self.assertEqual(observer.invalid, {"evm": 0, "solana": 0})
            # Two closed EVM intents (one unsigned) acquire later attempts.
            # Solana gains a second wire. Final distinct counts hide all three.
            db.executescript("""
                INSERT INTO attempts(id) VALUES ('evm-0'), ('evm-1'), ('solana-0');
                INSERT INTO terminal_evidence(id) VALUES ('solana-0');
            """)
            for _ in range(2):
                self.assertEqual(observer.read(fixture), {"evm": (2, 2, 2), "solana": (1, 1, 1)})
                self.assertEqual(observer.invalid, {"evm": 2, "solana": 1})
                self.assertEqual(observer.rows, {"evm": 8, "solana": 4})
            db.executescript("""
                INSERT INTO attempts(id) VALUES ('solana-1');
                INSERT INTO terminal_evidence(id) VALUES ('evm-0');
            """)
            observer.read(fixture)
            self.assertEqual(observer.invalid, {"evm": 3, "solana": 2})

    def test_end_of_load_waits_for_a_slow_periodic_balance_read(self):
        # The periodic read already took its journal snapshot. Hold the
        # simulated RPC response until dispatch signals the end of load.
        started, release = threading.Event(), threading.Event()
        caller = threading.current_thread()
        fixture = mock.Mock(families=("evm",), members=1, version={})
        fixture.settled.return_value = True
        args = mock.Mock(seconds=2, batch=2, drain_seconds=5, clients=1)
        completed = []

        def sample(_, start, phase, reader):
            if threading.current_thread() is not caller:
                started.set()
                self.assertTrue(release.wait(5))
                count = 1
            else:
                count = 2 if started.is_set() else 0
            completed.append(count)
            return dict(phase=phase, seconds=len(completed) / 100,
                        chains={'evm': dict.fromkeys(('admitted', 'attempted', 'included', 'terminal'), count)})

        with mock.patch('pool_benchmark.threading', wraps=threading) as scheduler, \
                mock.patch('pool_benchmark.sample', side_effect=sample), \
                mock.patch('pool_benchmark.fixed_batch', side_effect=lambda *args: self.assertTrue(started.wait(5))):
            timer = mock.Mock()
            timer.wait.return_value = False
            timer.set.side_effect = release.set
            scheduler.Event.return_value = timer
            row, = trial(fixture, args, None)
        self.assertFalse(row['sampling_errors'])
        self.assertEqual(completed, [0, 1, 2, 2])
        self.assertEqual([r['chains']['evm']['admitted'] for r in row['samples']], completed)
        self.assertEqual(row['at_load_end']['admitted'], 2)

    def test_progress_violation_disqualifies_a_drained_batch(self):
        fixture = mock.Mock(families=("evm",), members=1, version={})
        fixture.submit.return_value = "key"
        fixture.settled.return_value = True
        args = mock.Mock(seconds=5, batch=1, drain_seconds=5, clients=1)

        def sample(_, start, phase, reader):
            if not reader.rows["evm"]:
                for column in (0, 2, 1):
                    reader.record("evm", 0, column)
            return {"phase": phase, "seconds": .02, "chains": {
                "evm": dict.fromkeys(["admitted", "attempted", "included", "terminal"], 1)}}

        with mock.patch("pool_benchmark.sample", side_effect=sample), \
                mock.patch("pool_benchmark.journal_counts", return_value={"evm": (1, 1, 1)}), \
                mock.patch("pool_benchmark.verify_transfers", return_value={"evm": [1]}):
            row, = trial(fixture, args, None)
        self.assertTrue(row["drained_before_deadline"])
        self.assertFalse(row["verified"])
        self.assertIsNone(row["end_to_end_tps"])
        self.assertEqual((row["journal_rows"], row["invalid_journal_rows"]), (3, 1))
        self.assertIn("invalid pooled journal transition", row["verification_error"])
        self.assertIn("settlement audit failed", row["qualification_failures"])

    def test_unavailable_chain_history_fails_the_audit_and_preserves_the_report(self):
        for family, replies, message in [
                ("evm", [None, {}], "Missing EVM transaction or receipt for evm-0"),
                ("evm", [{}, None], "Missing EVM transaction or receipt for evm-0"),
                ("solana", [None], "Missing finalized Solana history for solana-0 at slot 12"),
                ("solana", [{"meta": None}], "Missing finalized Solana history for solana-0 at slot 12")]:
            fixture = mock.Mock(families=(family,), members=1, version={})
            fixture.submit.return_value = "key"
            fixture.settled.return_value = True
            client = fixture.evm if family == "evm" else fixture.sol
            client.rpc.side_effect = replies
            args = mock.Mock(seconds=5, batch=1, drain_seconds=5, clients=1)
            row = family, "key", "identity", "replay", {"slot": 12}, f"{family}-0", "wire"
            sample = dict(phase="drain", seconds=.02, chains={
                family: dict.fromkeys(["admitted", "attempted", "included", "terminal"], 1)})
            with self.subTest(family=family, replies=replies), \
                    mock.patch("pool_benchmark.sample", return_value=sample), \
                    mock.patch("pool_benchmark.journal_counts", return_value={family: (1, 1, 1)}), \
                    mock.patch("pool_fixture.settlement_rows", return_value=(r for r in [row])), \
                    mock.patch("pool_fixture.check_sol_wire"):
                result, = trial(fixture, args, None)
                self.assertTrue(result["drained_before_deadline"])
                self.assertFalse(result["verified"])
                self.assertIsNone(result["end_to_end_tps"])
                self.assertIn(message, result["verification_error"])
                self.assertIn("settlement audit failed", result["qualification_failures"])

    def test_streamed_audit_matches_winning_replacement_and_fences_extra_rows(self):
        with tempfile.TemporaryDirectory() as directory:
            f = Fixture(directory, Path(directory), ["evm"], 1)
            self.addCleanup(f.close)
            f.funded = {"name": "payments", "evm": ["sender"]}
            f.status = lambda i: dict(transactionId=i, signerAddress="sender", state="terminal",
                                      outcome="success", transactionHash="first")
            db = sqlite3.connect(f.journal)
            pristine = sqlite3.connect(":memory:")
            try:
                pristine.executescript("""
                    CREATE TABLE admissions (id TEXT PRIMARY KEY, kind TEXT, state TEXT, replay_key TEXT);
                    CREATE TABLE attempts (id TEXT REFERENCES admissions(id), replay_key TEXT, payload TEXT);
                    CREATE TABLE terminal_evidence (id TEXT REFERENCES admissions(id), evidence TEXT);
                    CREATE TABLE projection_pending (checkpoint INTEGER);
                    CREATE TABLE control (halted INTEGER);
                    INSERT INTO control VALUES (0);
                    INSERT INTO admissions VALUES ('evm-0','eoa','terminal','replay');
                    INSERT INTO attempts VALUES ('evm-0','replay','{"transactionHash":"first","signedTransaction":"wire1"}'),
                                                ('evm-0','replay','{"transactionHash":"second","signedTransaction":"wire2"}');
                    INSERT INTO terminal_evidence VALUES ('evm-0','{"outcome":"success","transactionHash":"first"}');
                """)

                def snapshot():
                    return list(settlement_rows(f, {"evm-0": "sender"}, True))

                pristine.backup(db)
                self.assertEqual(snapshot()[0][-1], "wire1")
                for sql in [
                    "UPDATE control SET halted=1",
                    "INSERT INTO projection_pending VALUES (1)",
                    "UPDATE attempts SET replay_key='wrong' WHERE rowid=2",
                    "DELETE FROM attempts WHERE rowid=1",
                    "INSERT INTO attempts SELECT * FROM attempts WHERE rowid=2",
                    "INSERT INTO terminal_evidence SELECT * FROM terminal_evidence",
                    "DELETE FROM terminal_evidence",
                    "INSERT INTO attempts VALUES ('orphan','key','{}')",
                ]:
                    db.execute(sql)
                    db.commit()
                    with self.assertRaises(AssertionError, msg=sql):
                        snapshot()
                    pristine.backup(db)
            finally:
                pristine.close()
                db.close()

    def test_all_load_and_custody_gates_are_required(self):
        trial = report()
        self.assertEqual(qualification_failures(trial), [])
        for key, value in dict(verified=False, accepted=899, client_drops={"client_busy": 1},
                               client_failures={"TimeoutError": 1}, load_errors={"503": 1},
                               sampling_errors=["OSError"], dispatch_lag_ms={"max": 50.1},
                               samples=trial["samples"][:-1]).items():
            with self.subTest(field=key):
                self.assertTrue(qualification_failures({**trial, key: value}))
        trial["samples"][25]["read_ms"] = 250.01
        self.assertIn("incomplete load observations", qualification_failures(trial))
        del trial["samples"][25]["read_ms"]
        del trial["samples"][40:44]
        self.assertTrue(qualification_failures(trial))

    def test_fast_drain_cannot_hide_growing_unsigned_work(self):
        trial = report()
        for sample in trial["samples"]:
            sample["chains"]["evm"]["attempted"] -= sample["seconds"] // 5
        drained = copy.deepcopy(trial["samples"][-1])
        drained.update(seconds=95, phase="drain")
        drained["chains"]["evm"] = dict.fromkeys(drained["chains"]["evm"], 900)
        trial["samples"].append(drained)
        trial["assessment"] = rate_assessment(trial["samples"], "evm", 90, 10)
        self.assertTrue(trial["assessment"]["unsigned_growth_detected"])
        self.assertTrue(qualification_failures(trial))

    def test_routing_vectors_include_pool_family_and_full_identifier(self):
        ids = ["invoice-1042", "invoice-1043", "job:9", "a" * 128]
        for pool, family, ordinals in [
                ("payments", "evm", [0, 4, 1, 3]), ("payments", "solana", [7, 4, 2, 3]),
                ("rewards", "evm", [2, 6, 1, 3]), ("rewards", "solana", [3, 3, 3, 4])]:
            roster = {"name": pool, family: list(range(8))}
            self.assertEqual([expected_member(roster, family, i) for i in ids], ordinals)

    def test_fresh_assignments_skip_draining_members(self):
        roster = {"name": "payments", "evm": [1, 2, 3, 4], "draining": [1, 3]}
        ids = ["invoice-1042", "invoice-1043", "job:9", "a" * 128]
        self.assertEqual([expected_member(roster, "evm", i) for i in ids], [2, 4, 2, 2])
        roster["draining"] = roster["evm"]
        with self.assertRaisesRegex(AssertionError, "No eligible"):
            expected_member(roster, "evm", ids[0])

    def test_pending_or_halted_terminal_rows_are_not_done(self):
        with tempfile.TemporaryDirectory() as directory, mock.patch.dict(os.environ, {
                "APP__REDIS__URL": "do-not-forward-this-test-value", "ENGINE_PRIVATE_KEY": "do-not-forward-this-test-value", "HTTPS_PROXY": "do-not-forward-this-test-value"}):
            fixture = Fixture(directory, Path(directory), ["evm"], 2)
            self.assertNotIn("do-not-forward-this-test-value", json.dumps(fixture.clean))
            db = sqlite3.connect(fixture.journal)
            self.addCleanup(fixture.close)
            try:
                db.executescript("""
                    CREATE TABLE admissions (state TEXT);
                    CREATE TABLE projection_pending (checkpoint INTEGER);
                    CREATE TABLE control (halted INTEGER);
                    INSERT INTO control VALUES (0);
                    INSERT INTO admissions VALUES ('terminal');
                    INSERT INTO projection_pending VALUES (7);
                """)
                self.assertFalse(fixture.settled(1))
                db.executescript("DELETE FROM projection_pending;")
                self.assertTrue(fixture.settled(1))
                self.assertFalse(fixture.settled(2))
                for state in ("admitted", "quarantined"):
                    db.execute("INSERT INTO admissions VALUES (?)", (state,))
                    db.commit()
                    self.assertFalse(fixture.settled(1))
                    self.assertFalse(fixture.settled(2))
                    db.executescript("DELETE FROM admissions WHERE state != 'terminal';")
                db.executescript("UPDATE control SET halted=1;")
                self.assertFalse(fixture.settled(1))
            finally:
                db.close()

    def test_progress_matches_states_and_counts_duplicate_evidence_once(self):
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(directory, Path(directory), ["evm"], 2)
            self.addCleanup(fixture.close)
            db = sqlite3.connect(fixture.journal)
            try:
                db.executescript("""
                    CREATE TABLE admissions (id TEXT PRIMARY KEY, replay_key TEXT UNIQUE, state TEXT);
                    CREATE TABLE terminal_evidence (id TEXT, sequence INTEGER);
                    CREATE INDEX terminal_evidence_id_sequence ON terminal_evidence(id,sequence);
                    INSERT INTO admissions VALUES ('a',NULL,'admitted'), ('b','b:0','admitted'),
                                                  ('c','c:0','terminal'), ('d','d:0','quarantined'),
                                                  ('e',NULL,'terminal');
                    INSERT INTO terminal_evidence VALUES ('c',1),('c',2),('e',3);
                """)
                self.assertEqual(fixture.progress(), (5, 3, 2))
                self.assertEqual(fixture.progress(), fixture.counts())
            finally:
                db.close()

    def test_mixed_progress_separates_prefixes_and_counts_distinct_replay_ids(self):
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(directory, Path(directory), ["evm", "solana"], 2)
            self.addCleanup(fixture.close)
            with sqlite3.connect(fixture.journal) as db:
                db.executescript("""
                    CREATE TABLE admissions (id TEXT PRIMARY KEY);
                    CREATE TABLE attempts (id TEXT);
                    CREATE TABLE terminal_evidence (id TEXT);
                    INSERT INTO admissions VALUES ('evm-1'), ('evm-2'), ('solana-1'), ('evm0'), ('other');
                    INSERT INTO attempts VALUES ('evm-1'), ('evm-1'), ('solana-1'), ('evm0');
                    INSERT INTO terminal_evidence VALUES ('evm-1'), ('evm-1'), ('other');
                """)
            db.close()
            self.assertEqual(journal_counts(fixture), {"evm": (2, 1, 1), "solana": (1, 1, 0)})

    def test_only_explicit_overload_allows_a_partial_audit_and_still_fails_the_run(self):
        fixture = mock.Mock(families=("evm",), members=1, version={})
        fixture.settled.return_value = True
        fixture.http.request.return_value = (429, {})
        with self.assertRaises(AdmissionOverloaded) as rejected:
            Fixture.submit(fixture, "evm", "evm-1")
        args = mock.Mock(seconds=5, batch=2, drain_seconds=5, clients=1)
        for error, count, audited in [(rejected.exception, 1, True), (rejected.exception, 2, False),
                                      (AssertionError("evm admission returned 429"), 1, False),
                                      (TimeoutError(), 1, False)]:
            fixture.submit.side_effect = ["key", error]
            progress = {"phase": "load", "seconds": .02, "chains": {"evm": dict.fromkeys(
                ["admitted", "attempted", "included", "terminal"], count)}}
            with mock.patch("pool_benchmark.sample", return_value=progress), \
                    mock.patch("pool_benchmark.journal_counts", return_value={"evm": (1, 1, 1)}), \
                    mock.patch("pool_benchmark.verify_transfers", return_value={"evm": [1]}) as audit:
                row, = trial(fixture, args, None)
            self.assertEqual(row["verified"], audited)
            self.assertFalse(row["sustainable"])
            self.assertIn("incomplete admission", row["qualification_failures"])
            self.assertEqual(sum(row["load_errors"].values()), 1)
            if audited:
                audit.assert_called_once_with(fixture, {"evm-0": "key"})
            else:
                audit.assert_not_called()

    def test_mixed_audit_requires_both_chains_even_when_total_matches(self):
        fixture = mock.Mock(families=("evm", "solana"), members=1, version={})
        fixture.submit.side_effect = lambda family, _: family + "-key"
        fixture.settled.return_value = True
        args = mock.Mock(seconds=1, drain_seconds=5, clients=64)

        def offer(rates, duration, start, lag, dispatch, dropped):
            self.assertEqual(rates, {"evm": 1, "solana": 1})
            for chain in rates:
                self.assertTrue(dispatch(Offer(chain, 0, start)))

        def progress(evm, solana):
            return {"phase": "load", "seconds": 0.01, "chains": {
                name: dict.fromkeys(["admitted", "attempted", "included", "terminal"], count)
                for name, count in (("evm", evm), ("solana", solana))
            }}

        for counts, good in [((1, 1), True), ((2, 0), False)]:
            with mock.patch("pool_benchmark.open_loop", offer), \
                    mock.patch("pool_benchmark.sample", return_value=progress(*counts)), \
                    mock.patch("pool_benchmark.journal_counts", return_value={
                        "evm": (1, 1, 1), "solana": (1, 1, 1)}), \
                    mock.patch("pool_benchmark.verify_transfers",
                               return_value={"evm": [1], "solana": [1]}) as audit:
                reports = trial(fixture, args, 1)
                self.assertEqual([(r["chain"], r["accepted"], r["verified"]) for r in reports],
                                 [("evm", 1, good), ("solana", 1, good)])
                if good:
                    audit.assert_called_once_with(fixture, {"evm-0": "evm-key", "solana-0": "solana-key"})
                else:
                    audit.assert_not_called()

    def test_redis_launchers_preserve_the_server_symlink(self):
        # Ubuntu packages the server and RDB checker as a single multi-call binary.
        with tempfile.TemporaryDirectory() as directory:
            checker = Path(directory, "redis-check-rdb")
            checker.touch(mode=0o700)
            server = checker.with_name("redis-server")
            server.symlink_to(checker.name)
            self.assertEqual(tool("redis-server", server), str(server.absolute()))
            with mock.patch("local_redis_tests.subprocess.Popen") as spawn, \
                    mock.patch("local_redis_tests.child_ready", return_value=True):
                spawn.return_value.poll.return_value = None
                run_with_redis(server, [])
            self.assertEqual(spawn.call_args.args[0][0], str(server.absolute()))

    def test_redis_probe_rejects_foreign_process_or_incomplete_response(self):
        body = b"# Server\r\nprocess_id:12345\r\n"
        reply = b"$%d\r\n%s\r\n" % (len(body), body)
        for pid, content, expected in [
                (12345, reply, True), (123, reply, False), (12345, reply[:-3], False),
                (12345, b"+PONG\r\n", False), (12345, b"$70000\r\n", False)]:
            with mock.patch("local_redis_tests.socket.create_connection") as connect:
                connect.return_value.__enter__.return_value.makefile.return_value = io.BytesIO(content)
                self.assertEqual(child_ready(1234, pid), expected)

    def test_missing_local_services_fail_before_build(self):
        with mock.patch("pool_fixture.shutil.which", return_value=None):
            with self.assertRaisesRegex(SystemExit, "redis-server"):
                preflight(["evm"], None)


if __name__ == "__main__":
    unittest.main()
