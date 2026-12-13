"""Checks for the path reduction in the journal conformance runner."""
import json
import unittest

import replay


def vertex(phase):
    return json.dumps(["evm", 1, 0, [[phase, 0, 0, 0, 0], ["ready", 0, 0, 0, 0]]])


class PathTests(unittest.TestCase):
    def test_status_requires_visibility_and_original_receipt_winner(self):
        rows = json.loads((replay.HERE / "pool-status-observations.json").read_text())
        self.assertEqual(64, replay.check_pool_status(rows + rows))
        exposed = next(r for r in rows if r[:4] == ["evm", "original", "reverted", 1])
        self.assertEqual(["terminal", "reverted", 1], exposed[4:])
        hidden = next(r for r in rows if r[:4] == ["solana", "first", "success", 0])
        self.assertEqual(["missing", "unknown", 0], hidden[4:])
        with self.assertRaises(RuntimeError):
            replay.check_pool_status(rows[1:])
        exposed[-1] = 2
        with self.assertRaises(RuntimeError):
            replay.check_pool_status(rows)
        exposed[-1] = 1
        hidden[-1] = 1
        with self.assertRaises(RuntimeError):
            replay.check_pool_status(rows)

    def test_rounds_require_all_observations_and_exact_budget_transitions(self):
        rows = json.loads((replay.HERE / "solana-observations.json").read_text())
        self.assertEqual(32, replay.check_rounds(rows + rows))
        final = next(r for r in rows if r[0] == 1 and r[2:5] == ["Absent", "Success", "Proof"])
        self.assertEqual(2, final[5])
        with self.assertRaises(RuntimeError):
            replay.check_rounds([r for r in rows if r != final])
        final[5] += 1
        with self.assertRaises(RuntimeError):
            replay.check_rounds(rows)

    def test_poll_capture_rejects_omission_and_changed_outcome_despite_same_size(self):
        rows = json.loads((replay.HERE / "finality-observations.json").read_text())
        self.assertEqual(13, replay.check_polls(rows + rows))
        with self.assertRaises(RuntimeError):
            replay.check_polls(rows[1:])
        winner = next(row for row in rows if row[-1] == "success")
        winner[-1] = "revert"
        with self.assertRaises(RuntimeError):
            replay.check_polls(rows)

    def test_depth_rejects_missing_reads_and_persisting_the_tip(self):
        rows = json.loads((replay.HERE / "depth-observations.json").read_text())
        self.assertEqual(73, replay.check_depth(rows + rows))
        with self.assertRaises(RuntimeError):
            replay.check_depth([r for r in rows if r[6] != "wrongHeight"])
        reverted = next(r for r in rows if r[-2] == "revert" and r[2] == "beyond")
        self.assertEqual(11, reverted[-1])
        reverted[-1] = 13
        with self.assertRaises(RuntimeError):
            replay.check_depth(rows)

    def test_branches_merge_and_cyclic_edges_survive_prefix_removal(self):
        a, b, c, d = map(vertex, ["ready", "b", "c", "d"])
        edges = {(a, b), (a, c), (c, d), (b, d), (d, b)}
        paths = replay.paths(edges)
        self.assertEqual(2, len(paths))
        self.assertTrue(all(json.dumps(path[0]) == a for path in paths))
        self.assertEqual({(json.dumps(u), json.dumps(v)) for path in paths
                          for u, v in zip(path, path[1:])}, edges)

    def test_empty_export_fails(self):
        with self.assertRaises(RuntimeError):
            replay.paths(set())

    def test_unreachable_component_fails(self):
        a, b, c, d = map(vertex, ["ready", "b", "c", "d"])
        with self.assertRaises(RuntimeError):
            replay.paths({(a, b), (c, d), (d, c)})
