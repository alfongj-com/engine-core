"""Guard against a broken checker being mistaken for a successful proof."""
from pathlib import Path
import re
from subprocess import CompletedProcess
import tempfile
from threading import Barrier
import unittest
from unittest.mock import patch

import check

from check import classify_output, state_counts


class ResultClassification(unittest.TestCase):
    def test_count_the_final_summary_even_if_tlc_prints_progress(self):
        progress = ("Progress(9) at 17:34:26: 85,464 states generated (85,464 s/min), "
                    "14,586 distinct states found (14,586 ds/min), 6,167 states left on queue.\n")
        done = "Model checking completed. No error has been found.\n"
        summary = "696236 states generated, 87312 distinct states found, 0 states left on queue.\n"
        self.assertEqual(state_counts(progress + done + summary), (696236, 87312, 0))
        self.assertTrue(classify_output(progress + done + summary, 0, "pass"))
        self.assertFalse(classify_output(progress.replace("6,167", "0") + done, 0, "pass"))
        self.assertFalse(classify_output(done + summary + summary, 0, "pass"))

    def test_positive_requires_exhaustion_and_clean_exit(self):
        success = "Model checking completed. No error has been found.\n42 states generated, 20 distinct states found, 0 states left on queue."
        self.assertTrue(classify_output(success, 0, "pass"))
        self.assertFalse(classify_output(success, -9, "pass"))
        self.assertFalse(classify_output(success.replace("0 states left", "1 states left"), 0, "pass"))
        self.assertFalse(classify_output(success + "\nError: invariant broken", 0, "pass"))

    def test_negative_requires_named_counterexample(self):
        trace = "Error: Invariant Fence is violated.\nError: The behavior up to this point is:\nState 1:"
        self.assertTrue(classify_output(trace, 12, "invariant:Fence"))
        self.assertFalse(classify_output(trace, 12, "invariant:Other"))
        self.assertFalse(classify_output(trace, 1, "invariant:Fence"))
        self.assertFalse(classify_output("Parse error", 12, "invariant:Fence"))
        self.assertFalse(classify_output("Error: Invariant Fence is violated.", 12, "invariant:Fence"))

    def test_liveness_requires_temporal_counterexample(self):
        prefix = ("Error: Temporal properties were violated.\n"
                  "Error: The following behavior constitutes a counter-example:\n"
                  "State 1: <Initial predicate>\nState 2: <Submit>\n")
        summary = "8 states generated, 3 distinct states found, 0 states left on queue.\n"
        for loop in ("State 3: Stuttering\n", "Back to state 1: <Restart>\n"):
            trace = prefix + loop
            with self.subTest(loop=loop):
                self.assertTrue(classify_output(trace + summary, 13, "liveness"))
                self.assertFalse(classify_output(trace + summary, 12, "liveness"))
                self.assertFalse(classify_output(trace, 13, "liveness"))
                self.assertFalse(classify_output(trace + summary.replace("0 states left", "1 states left"),
                                                 13, "liveness"))
        self.assertFalse(classify_output(prefix + summary, 13, "liveness"))
        self.assertFalse(classify_output("Out of memory", 13, "liveness"))


class ParallelChecks(unittest.TestCase):
    def test_isolated_tlc_directories_and_ordered_records(self):
        gate = Barrier(2, timeout=10)
        cases = [dict(module="Gate", config=f"Gate_{n}.cfg", kind="fault",
                      expected="invariant:Fence", invariants=["Fence"], fault=f"case_{n}")
                 for n in range(2)]
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            (base / "tla").mkdir()
            (base / "tla" / "Gate.tla").write_text("source")
            folders = {}

            def fake_tlc(command, cwd, **kwargs):
                name = command[command.index("-config") + 1]
                folders[name] = cwd
                self.assertEqual((cwd / "Gate.tla").read_text(), "source")
                self.assertEqual(Path(command[command.index("-metadir") + 1]).parent, cwd)
                java_tmp = Path(next(option.partition("=")[2] for option in command
                                     if option.startswith("-Djava.io.tmpdir=")))
                self.assertEqual(java_tmp.parent, cwd)
                (java_tmp / "TLC.tla").write_text(name)
                (cwd / "same-trace").write_text(name)
                gate.wait()
                self.assertEqual((cwd / "same-trace").read_text(), name)
                self.assertEqual((java_tmp / "TLC.tla").read_text(), name)
                trace = "Error: Invariant Fence is violated.\nError: The behavior up to this point is:\nState 1:"
                return CompletedProcess(command, 12, trace)

            with patch.object(check, "HERE", base), patch.object(check.subprocess, "run", side_effect=fake_tlc):
                records = check.run_cases(cases, "java", "test.jar", base, 30, 2)
            self.assertEqual(len(set(folders.values())), 2)
            self.assertEqual([r["config"] for r in records], [c["config"] for c in cases])
            for r in records:
                self.assertTrue(r["passed"])
                self.assertEqual(check.sha256(base / "configs" / r["config"]), r["config_sha256"])
                self.assertTrue((base / r["log"]).exists())
            self.assertFalse(any(path.exists() for path in folders.values()))

    def test_ci_skips_only_the_exact_replayed_projections(self):
        workflow = (check.ROOT / ".github/workflows/ci-hardening.yaml").read_text()
        replay = (check.HERE / "replay.py").read_text()
        skipped = re.findall(r"--skip\s+(\S*projected_\S*)", workflow)
        replayed = re.findall(r'"([\w:]+::projected_\w+)",\s*"--",\s*"--exact"', replay)
        self.assertTrue(replayed)
        self.assertCountEqual(skipped, replayed)


if __name__ == "__main__":
    unittest.main()
