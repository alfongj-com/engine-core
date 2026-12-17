"""Exhaust the actual recommendation policy over two configurations and three offers."""
from dataclasses import asdict
from itertools import product
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
try:
    from benchmarks.tuning import Invalid, Setting, search, settings
    from tune import arguments, chain_profile, recommendation
finally:
    sys.path.pop(0)


class EndTrial(Exception):
    pass


class TuningPolicy(unittest.TestCase):
    def test_all_bounded_outcomes(self):
        # A pair can miss at its screen, repeat or hold, or pass all three.
        # No assumption of monotonic performance across offers or settings.
        offers = (10, 20, 30)
        configs = (Setting(1, window=32), Setting(2, window=16))
        profile = dict(block_seconds=1, gas_limit=1_000_000)
        self.exercise(offers, configs, profile, list(product(offers, configs)))

    def test_same_roster_at_two_concurrency_limits(self):
        # A screen, repeat or hold can miss independently for either limit.
        args = arguments('--chain evm --chain-id 31337 --signers 256 --windows 50 --target-tps 200'.split())
        configs = settings(args)
        self.assertEqual([s.concurrency for s in configs], [2, 1])
        self.exercise(args.rates, configs, chain_profile(args), list(product(args.rates, configs)))

    def test_both_ends_of_the_offer_range_can_be_ineligible(self):
        offers = (10, 20, 30)
        a, b = Setting(1, window=20), Setting(2, window=16)
        profile = dict(block_seconds=1, gas_limit=1_000_000, idle_offers={'2': [10]})
        self.exercise(offers, (a, b), profile, [(10, a), (20, a), (20, b), (30, b)])
        # No first offer covers either roster and no last offer fits the gas limit.
        profile.update(gas_limit=21_000 * 25, idle_offers={'1': [10], '2': [10]})
        self.exercise(offers, (a, b), profile, [(20, a), (20, b)])

    def exercise(self, offers, configs, profile, keys):
        phases = ('screen', 'repeat', 'hold')
        prefixes = set()
        selected = set()

        for outcomes in product(range(4), repeat=len(keys)):
            successes = dict(zip(keys, outcomes))
            history, order, missed = [], {}, set()

            def issue(setting, rate, phase):
                key = rate, setting
                self.assertIn(key, keys)
                index = order.get(key, 0)
                self.assertLess(index, 3)
                self.assertEqual(phase, phases[index])
                self.assertFalse(any(s == setting and r <= rate for r, s in missed))
                order[key] = index + 1
                passed = index < successes[key]
                if not passed:
                    missed.add(key)
                history.append((key, phase, passed))
                prefixes.add(tuple(history[:-1]))
                return dict(raw=str(len(history)), passed=passed, offered_tps=rate, phase=phase,
                            setting=asdict(setting), late_tps=rate, p99_ms=20)

            selection = search(offers, configs, profile, issue)
            # Every higher offer and earlier configuration at the chosen
            # offer must be excluded by an actual miss at that or a lower
            # offer. With no result, every configuration must be excluded.
            eligible = [(r, s) for r in reversed(offers) for s in configs
                        if (r, s) in keys and not any(f == s and k <= r for k, f in missed)]
            if selection is None:
                self.assertEqual(eligible, [])
                selected.add(None)
                continue
            setting, rate, runs = selection
            selected.add((rate, setting))
            self.assertEqual(eligible[0], (rate, setting))
            self.assertEqual(successes[rate, setting], 3)
            expected = [str(i) for i, (key, _, ok) in enumerate(history, 1) if key == (rate, setting) and ok]
            self.assertEqual(recommendation(selection)['trials'], expected)
            self.assertEqual(len(expected), 3)

        self.assertEqual(selected, set(keys) | {None})
        # Stop at each reachable pre-measurement state. An exhausted budget,
        # interrupted test or failed audit cannot trigger fallback or issuance.
        for prefix in prefixes:
            steps = iter(prefix)

            def stop(setting, rate, phase):
                step = next(steps, None)
                if step is None:
                    raise EndTrial
                self.assertEqual(step[:2], ((rate, setting), phase))
                return {'passed': step[2]}

            with self.assertRaises(EndTrial):
                search(offers, configs, profile, stop)

    def test_reject_mixed_or_reused_confirmation(self):
        a, b = Setting(1, window=50), Setting(2, window=50)
        runs = [dict(phase=phase, raw=phase, setting=asdict(a), offered_tps=10,
                     late_tps=10, p99_ms=1, passed=True) for phase in ('screen', 'repeat', 'hold')]
        for change in [dict(phase='repeat'), dict(raw='screen'), dict(passed=False),
                       dict(setting=asdict(b)), dict(offered_tps=20)]:
            with self.assertRaises(Invalid):
                recommendation((a, 10, [*runs[:2], dict(runs[2], **change)]))
