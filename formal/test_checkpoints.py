"""Controls for associating checkpoint replies with one serial history."""
import unittest

import checkpoints as cp


class CheckpointTests(unittest.TestCase):
    def test_competing_checkpoints_retry_the_actual_loser(self):
        zero, a, b = (0, 0, 0, 0), ("compare", 1, 1), ("compare", 2, 2)
        one, both = (0, 0, 1, 0), (0, 0, 1, 1)
        left, right = (1, 0, 7, 1), (2, 0, 1, 8)
        early, late = (1, 0, 7, 0), (2, 0, 0, 8)
        table = {zero: {("read", 1, 0): one}, one: {("read", 2, 0): both},
                 both: {a: left, b: right}, left: {b: early}, right: {a: late},
                 early: {}, late: {}}
        paths, races = cp.cases(table)
        self.assertEqual(6, len(paths))
        self.assertEqual(1, len(races))
        history, pair, orders = races[0]
        self.assertEqual((a, b), pair)
        self.assertEqual(both, history[-1][1])
        self.assertEqual([("ok", "retry", early), ("retry", "ok", late)], orders)
        table[left] = {}
        with self.assertRaises(RuntimeError):
            cp.cases(table)

    def test_halt_fences_only_a_waiting_terminal(self):
        zero, ready = (0, 0, 0, 0), (2, 0, 0, 8)
        waiting, settled = (2, 1, 0, 8), (2, 0, 0, 13)
        done = (2, 1, 0, 13)
        stop, record = ("detect", 0, 0), ("settle", 2, 0)
        table = {zero: {("compare", 2, 2): ready}, ready: {stop: waiting, record: settled},
                 waiting: {}, settled: {stop: done}, done: {}}
        _, races = cp.cases(table)
        self.assertEqual([("ok", "blocked", waiting), ("ok", "ok", done)], races[0][2])
        self.assertEqual(("ok", waiting), cp.outcome(table, waiting, stop))

    def test_incomplete_or_disconnected_capture_fails(self):
        with self.assertRaises(RuntimeError):
            cp.graph([])
        with self.assertRaises(RuntimeError):
            cp.prefixes({(0, 0, 0, 0): {}, (1, 0, 0, 0): {}})
