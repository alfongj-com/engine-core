"""Checks for the path reduction in the journal conformance runner."""
import json
from itertools import permutations, product
import unittest

import replay


def vertex(phase):
    return json.dumps(["evm", 1, 0, [[phase, 0, 0, 0, 0], ["ready", 0, 0, 0, 0]]])


class PathTests(unittest.TestCase):
    def test_deadlines_cover_carries_cancellations_and_both_reader_generations(self):
        def deadlines():
            for start in range(8):
                for delay, old in [*((n, 0) for n in range(18)), (8, 1), (16, 1)]:
                    due = delay if old else start + delay
                    for now in range(start, 25):
                        for legacy, step in enumerate([2, 8]):
                            ready = now - now % step >= due
                            for cancel in range(2):
                                yield [start, delay, old, now, legacy, cancel, due + due % 2,
                                       "cancelled" if cancel else "ready" if ready else "delayed"]

        rows = list(deadlines())
        self.assertEqual(13_760, len(replay.check_deadlines(rows + rows)))
        with self.assertRaises(RuntimeError):
            replay.check_deadlines(rows[:-1])
        rows[1][-1] = "ready"
        with self.assertRaises(RuntimeError):
            replay.check_deadlines(rows)

    def test_lane_schedule_pins_each_limit_and_following_order(self):
        lanes = [1, 2, 3]
        rows = []
        for order, ready, limit in product(permutations(lanes), product(range(3), repeat=3), range(7)):
            jobs = [10 * lane + depth for depth in (1, 2) for lane in order if ready[lane - 1] >= depth]
            turns = list(order)
            for job in jobs[:limit]:
                lane = job // 10
                turns.remove(lane)
                turns.append(lane)
            rows.append([order, ready, limit, jobs[:limit], turns])
        self.assertEqual(1_134, len(replay.check_lane_order(reversed(rows))))
        with self.assertRaises(RuntimeError):
            replay.check_lane_order(rows[:-1] + [rows[0]])
        rows[0][-1].reverse()
        with self.assertRaises(RuntimeError):
            replay.check_lane_order(rows)


    def test_only_expired_or_known_earlier_lease_generations_allow_a_new_pop(self):
        rows = json.loads((replay.HERE / "generation-observations.json").read_text())
        self.assertEqual(60, replay.check_generation(rows + rows))
        labels = {k for _, k, _ in rows}
        self.assertEqual(15, len(labels))
        self.assertEqual([[actor, label, int(label == "expired" or (actor > 0 and label == "old"))]
                          for actor, label in product(range(4), sorted(labels))], rows)
        with self.assertRaises(RuntimeError):
            replay.check_generation(rows[:-1])
        rows[rows.index([1, "same", 0])][-1] = 1
        with self.assertRaises(RuntimeError):
            replay.check_generation(rows)

    def test_dispatch_pairs_exhaust_all_five_independent_receipt_and_send_results(self):
        rows = json.loads((replay.HERE / "dispatch-observations.json").read_text())
        self.assertEqual(243, replay.check_dispatch(rows + rows))
        expected = []
        for statuses in product(("included", "ack", "uncertain"), repeat=5):
            hits = sum(1 << i for i, value in enumerate(statuses) if value == "included")
            ack = sum(1 << i for i, value in enumerate(statuses) if value == "ack")
            sent = sum(1 << i for i, value in enumerate(statuses) if value != "included")
            expected.append([hits, ack, sent, ack])
        self.assertEqual(sorted(expected), rows)
        with self.assertRaises(RuntimeError):
            replay.check_dispatch(rows[:-1])
        rows[rows.index([1, 2, 30, 2])][-1] = 3
        with self.assertRaises(RuntimeError):
            replay.check_dispatch(rows)

    def test_receipt_poll_orders_are_independent_of_stale_owners_and_peers(self):
        rows = json.loads((replay.HERE / "receipt-observations.json").read_text())
        self.assertEqual(48, replay.check_receipts(rows + rows))
        expected = [
            [age, fast, peer, stale, int(age == 5 or (fast and age > 0))]
            for age, fast, peer, stale in product(range(6), range(2), range(2), range(2))
        ]
        self.assertEqual(expected, rows)
        with self.assertRaises(RuntimeError):
            replay.check_receipts(rows[1:])
        rows[rows.index([1, 0, 1, 1, 0])][-1] = 1
        with self.assertRaises(RuntimeError):
            replay.check_receipts(rows)

    def test_all_wallet_admissions_including_no_op_retries(self):
        rows = json.loads((replay.HERE / "wake-observations.json").read_text())
        self.assertEqual(258, replay.check_wake(rows + rows))
        expected = []
        for seen, pending in product(range(8), repeat=2):
            if pending & ~seen:
                continue
            owners = []
            if not pending:
                owners.append("idle")
                if seen:
                    owners.append("armed")
            if seen:
                owners.extend(["active", "ready"])
                if pending != seen:
                    owners.append("backoff")
            for before, id_ in product(owners, range(1, 4)):
                bit = 1 << (id_ - 1)
                fresh = bit & ~seen
                after = "ready" if before == "idle" or (before == "armed" and fresh) else before
                expected.append([seen, pending, before, id_, seen | bit, pending | fresh, after])
        self.assertEqual(sorted(expected), rows)
        with self.assertRaises(RuntimeError):
            replay.check_wake(rows[1:])
        rows[rows.index([1, 0, "armed", 1, 1, 0, "armed"])][-1] = "ready"
        with self.assertRaises(RuntimeError):
            replay.check_wake(rows)

    def test_hydration_validates_both_slots_and_all_request_fields(self):
        rows = json.loads((replay.HERE / "hydration-observations.json").read_text())
        self.assertEqual(136, replay.check_hydration(rows + rows))
        expected = []
        for kind in ("borrowed", "pending", "submitted"):
            modes = {"ok", "chain", "id", "malformed", "missing", "wallet"}
            if kind == "borrowed":
                modes.update(("field", "hash"))
            for a, b in product(sorted(modes), repeat=2):
                valid = a == b == "ok"
                expected.append([kind, a, b, "ready" if valid else "blocked", 2 if valid else 0])
        self.assertEqual(expected, rows)
        with self.assertRaises(RuntimeError):
            replay.check_hydration(rows[:-1])
        rows[rows.index(["borrowed", "id", "ok", "blocked", 0])][-1] = 1
        with self.assertRaises(RuntimeError):
            replay.check_hydration(rows)

    def test_rotation_covers_all_stopped_histories_and_rosters(self):
        rows = json.loads((replay.HERE / "rotation-observations.json").read_text())
        self.assertEqual(225, replay.check_rotation(rows + rows))
        expected = []
        for a, b, x, y in product(range(5), range(5), range(3), range(3)):
            live = {a, b} & {1, 2}
            installed = {i for i, mode in enumerate((x, y), 1) if mode}
            expected.append([a, b, x, y, int(live <= installed)])
        self.assertEqual(expected, rows)
        with self.assertRaises(RuntimeError):
            replay.check_rotation(rows[1:])
        # Only one of two requests sharing the retired key is archived.
        rows[rows.index([3, 1, 0, 2, 0])][-1] = 1
        with self.assertRaises(RuntimeError):
            replay.check_rotation(rows)

    def test_race_binds_replies_to_the_winning_row(self):
        source = vertex("ready")
        rejected = vertex("rejected")
        target = json.loads(source)
        target[3][0] = ["bound", 1, 1, 0, 0]
        bound = json.dumps(target)
        edges = {(source, rejected), (source, bound)}
        pairs = replay.races(edges, replay.paths(edges))
        self.assertEqual(3, len(pairs))
        for _, ([a, b], orders) in pairs:
            if a == b:
                self.assertEqual([[True, True, a]] * 2, orders)
            else:
                self.assertEqual([[True, False, a], [False, True, b]], orders)

    def test_race_uses_the_residual_authorization_for_both_orders(self):
        source = vertex("ready")

        def grant(first, second):
            state = json.loads(source)
            state[3][0] = ["bound", 1, first, second, 0]
            return json.dumps(state)

        a, b, both = grant(1, 0), grant(0, 1), grant(1, 1)
        edges = {(source, a), (source, b), (a, both), (b, both)}
        pairs = replay.races(edges, replay.paths(edges))
        self.assertEqual(5, len(pairs))
        distinct = [orders for _, ([x, y], orders) in pairs if x != y]
        self.assertEqual([[[True, True, json.loads(both)]] * 2], distinct)
        with self.assertRaises(RuntimeError):
            replay.action(source, vertex("unrecognized"))

    def test_fanout_requires_cancelled_neighbors_and_duplicate_positions(self):
        rows = json.loads((replay.HERE / "fanout-observations.json").read_text())
        self.assertEqual(216, replay.check_fanout(rows + rows))
        with self.assertRaises(RuntimeError):
            replay.check_fanout(rows[1:])
        for fault, value in [([3, 4, 3, 1, 5], 4),  # shift after cancellation
                             ([2, 1, 2, 3, 2], 3),  # erase malformed duplicate
                             ([1, 4, 0, 2, 2], 4)]:  # invent absence
            row = rows[rows.index(fault)]
            row[-1] = value
            with self.assertRaises(RuntimeError):
                replay.check_fanout(rows)
            row[-1] = fault[-1]

    def test_execution_projection_covers_all_status_pairs_within_a_family(self):
        both = ["first", "held", "ready", "rejected", "sent"]
        evm = both + ["heldAgain", "original", "replaced", "replacement"]
        rows = list(product(["evm"], evm, evm)) + list(product(["solana"], both, both))
        self.assertEqual(106, replay.check_status_views(rows + rows))
        for changed in (rows[1:], rows + [("solana", "sent", "replacement")],
                        [("evm", "sent", "held")] + rows[1:]):
            with self.assertRaises(RuntimeError):
                replay.check_status_views(changed)

    def test_retries_include_closed_drained_and_saturated_requests(self):
        rows = json.loads((replay.HERE / "retry-observations.json").read_text())
        self.assertEqual(244, replay.check_retries(rows + rows))
        with self.assertRaises(RuntimeError):
            replay.check_retries(rows[:-1])
        for selected in (["evm", "first", "absent", "same", 1, "archived"],
                         ["solana", "held", "absent", "same", 0, "held"],
                         ["evm", "sent", "draining", "same", 1, "pending"],
                         ["solana", "ready", "draining", "otherPool", 0, "conflict"]):
            index = rows.index(selected)
            with self.assertRaises(RuntimeError):
                replay.check_retries(rows[:index] + [selected[:-1] + ["resume"]] + rows[index + 1:])

    def test_custody_tracks_both_live_assignments_even_when_they_share_a_key(self):
        rows = json.loads((replay.HERE / "custody-observations.json").read_text())
        self.assertEqual(100, replay.check_custody(rows + rows))
        with self.assertRaises(RuntimeError):
            replay.check_custody(rows[:-1])
        for row in ([0, 1, 4, 1, 1, 0], [1, 2, 4, 1, 0, 1], [0, 2, 0, 3, 1, 0]):
            index = rows.index(row)
            with self.assertRaises(RuntimeError):
                replay.check_custody(rows[:index] + [row[:4] + row[:3:-1]] + rows[index + 1:])

    def test_pages_require_order_repetitions_split_and_hidden_rows(self):
        rows = json.loads((replay.HERE / "page-observations.json").read_text())
        self.assertEqual(256, replay.check_page_status(rows + rows))
        with self.assertRaises(RuntimeError):
            replay.check_page_status(rows[1:])
        for match, wrong in [
                ([1, 2, 1, 2], [0, 7, 2]),  # reversed
                ([2, 0, 1, 1], [0, 3, 0]),  # dropped repeat
                ([1, 0, 2, 2], [0, 5, 5]),  # over budget
                ([3, 1, 1, 2], [0, 2, 6]),  # quarantine dropped
                ([2, 2, 3, 4], [0, 9, 0])]:  # foreign pool
            row = next(r for r in rows if r[:4] == match)
            expected = row[4:]
            row[4:] = wrong
            with self.assertRaises(RuntimeError):
                replay.check_page_status(rows)
            row[4:] = expected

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

    def test_progress_checks_replacements_rejection_and_distinct_counts(self):
        from unittest.mock import patch
        from pool_benchmark import JournalProgress

        ready = ["ready", 0, 0, 0, 0]
        bound = ["bound", 1, 1, 0, 0]
        replaced = ["bound", 1, 1, 1, 0]
        rejected = ["rejected", 0, 0, 0, 0]

        def path(chain, last):
            pairs = [[ready, ready], [bound, ready], [bound, rejected]]
            if last != bound:
                pairs.append([last, rejected])
            pairs.append([["settled", 1, *last[2:4], 1], rejected])
            return [[chain, 1, 0, pair] for pair in pairs]

        paths = [path("evm", replaced), path("solana", bound)]
        self.assertEqual(replay.check_progress(paths),
                         dict(states=9, rows=11, probes=48, allowed=9))
        with self.assertRaises(RuntimeError):
            replay.check_progress([path("evm", bound), paths[1]])
        for family, columns in [("solana", ((0,), (1, 3), (1, 3))),
                                ("evm", ((0,), (1, 3, 7), (1, 3))),
                                ("evm", ((0,), (1, 3), (1,)))]:
            with self.subTest(family=family, columns=columns), \
                    patch.dict(JournalProgress.allowed, {family: columns}), \
                    self.assertRaises(RuntimeError):
                replay.check_progress(paths)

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
