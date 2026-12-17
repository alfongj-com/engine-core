"""The Kani runner must never confuse evidence from different source trees."""
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
import unittest
from unittest.mock import patch

from rust import check as runner


class MutationTests(unittest.TestCase):
    def test_parallel_controls_use_disjoint_sources_and_ordered_reports(self):
        gate = Barrier(2, timeout=10)
        source = runner.FEES
        before = (runner.ROOT / source).read_text()
        anchor = "value % 100)"
        plans = [(f"mutate_{n}", source, anchor, f"value % {n})", "proof", "contract") for n in (99, 101)]
        mirrors = {}

        def verify(manifest, output, label, timeout, jobs, harness, assertion):
            path = manifest.parents[2]
            mirrors[label] = path
            gate.wait()
            expected = before.replace(anchor, "value % " + label.split("_")[1] + ")")
            self.assertEqual((path / source).read_text(), expected)
            self.assertEqual((harness, assertion), ("proof", "contract"))
            return label

        with patch.object(runner, "verify", side_effect=verify):
            reports = list(runner.verify_mutations(plans, Path("."), 30, 2))
        self.assertEqual(reports, [m[0] for m in plans])
        self.assertEqual(len(set(mirrors.values())), 2)
        self.assertTrue(all(not path.exists() for path in mirrors.values()))
        self.assertEqual(before, (runner.ROOT / source).read_text())

    def test_global_target_and_previous_report_cannot_hide_build_failure(self):
        with TemporaryDirectory() as tmp, patch.dict(os.environ, CARGO_TARGET_DIR="shared"), \
                patch.object(runner.subprocess, "Popen") as start, patch.object(runner.os, "killpg"):
            base = Path(tmp)
            report = base / "case.json"
            report.write_text(json.dumps({"status": "pass"}))
            start.return_value.wait.return_value = 1
            with self.assertRaisesRegex(RuntimeError, "did not produce JSON"):
                runner.verify(base / "Cargo.toml", base, "case", 30, 2, "proof", "contract")
            self.assertFalse(report.exists())
            self.assertEqual(start.call_args.kwargs["env"]["CARGO_TARGET_DIR"], str(base / "target"))
            command = start.call_args.args[0]
            self.assertIn("--exact", command)
            self.assertNotIn("-j", command)
