"""Check the tuner with loopback read probes and deterministic signed-trial stand-ins."""
from contextlib import redirect_stderr, redirect_stdout
import csv
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from benchmarks.tuning import GENESIS, Invalid, Setting, network, probe, settings, skip_reason
from pool_fixture import EVM_FUNDS, EVM_RECIPIENT, Fixture, expected_member, verify_transfers
from test_capacity_faults import Upstream
import tune


def evm(*flags):
    return tune.arguments(['--chain', 'evm', '--chain-id', '10', *flags])


def sol(*flags):
    return tune.arguments(['--chain', 'solana', '--chain-id', 'mainnet', *flags])


class Profiles(unittest.TestCase):
    def test_id_and_chain_settings(self):
        for value in ('', '0', '-1', '+1', '01', '0xa', '2 ', 'evm:0', str(2**64), 'solana:local'):
            with self.subTest(value=value), self.assertRaises(Invalid):
                network('evm', value)
        self.assertEqual(network('evm', 'evm:8453'), 'evm:8453')
        self.assertEqual(network('solana', 'devnet'), 'solana:devnet')
        with self.assertRaises(Invalid):
            network('solana', 'testnet')
        self.assertEqual(tune.chain_profile(sol())['execution_chain'], 'solana:local')
        for parser, flags in [(sol, '--windows 1'), (sol, '--concurrency 8'), (evm, '--workers 0'),
                              (evm, '--workers 1001'), (evm, '--solana-recipients 2'),
                              (evm, '--probe-rpc --rpc-delay-ms 0'), (evm, '--block-seconds nan'),
                              (evm, '--target-tps 0'), (sol, '--rates 10 5'), (evm, '--signers 1 1'),
                              (sol, '--signers 257'), (sol, '--smoke --target-tps 10'),
                              (evm, '--rates 100 --target-tps 5'), (sol, '--max-trials 2'),
                              (evm, '--seconds 1'), (evm, '--hold-seconds 90'), (evm, '--max-window 0'),
                              (evm, '--target-tps 2000'), (evm, '--concurrency 129')]:
            with self.subTest(flags=flags), self.assertRaises(SystemExit), redirect_stderr(io.StringIO()):
                parser(*flags.split())
        with self.assertRaisesRegex(Invalid, 'seconds'):
            tune.chain_profile(evm('--depth', '80'))

    def test_actual_chain_controls_the_request_and_routing(self):
        with tempfile.TemporaryDirectory() as directory:
            fixture = Fixture(directory, '.', ('evm',), 4, evm_chain_id=8453)
            self.assertEqual(fixture.body('evm', 'evm-0')['chainId'], 8453)
            pool = dict(name='payments', evm=list('ABCD'))
            self.assertEqual(expected_member(pool, 'evm', 'evm-0'), 'B')  # digest 6d7ed527…
            self.assertEqual(expected_member(pool, 'evm', 'evm-0', 8453), 'C')  # a7f35b8b…
            for key, bad in [('evm_chain_id', True), ('evm_chain_id', 0), ('gas_limit', 20999)]:
                with self.assertRaises(AssertionError):
                    Fixture(directory, '.', ('evm',), 4, **{key: bad})

    def test_receipt_and_replay_key_must_match_the_selected_evm_chain(self):
        wallet = '0x' + 'a' * 40
        pool = {'evm': [wallet]}
        fixture = mock.Mock(evm_chain_id=8453, families=('evm',), public=pool, funded=pool)
        receipt = dict(status='0x1', transactionHash='tx', blockHash='block',
                       blockNumber='0x4', gasUsed='0x5208', effectiveGasPrice='0x1')
        finality = dict(finality=dict(blockHash='block', blockNumber=4))
        for chain, replay in [(8453, 8453), (31337, 8453), (8453, 31337)]:
            tx = {'from': wallet, 'to': EVM_RECIPIENT, 'value': '0x1', 'nonce': '0x0',
                  'chainId': hex(chain), 'input': '0x', 'hash': 'tx'}
            fixture.evm.rpc.side_effect = [tx, receipt, 'wire', '0x1', hex(EVM_FUNDS - 21001), '0x1']
            rows = [('evm', wallet, 'tx', f'evm:{replay}:{wallet}:0', finality, 'evm-0', 'wire')]
            with self.subTest(chain=chain, replay=replay), mock.patch(
                    'pool_fixture.settlement_rows', return_value=(row for row in rows)):
                if chain == replay == 8453:
                    self.assertEqual(verify_transfers(fixture, {}), {'evm': [1]})
                else:
                    with self.assertRaisesRegex(AssertionError, 'Invalid EVM receipt'):
                        verify_transfers(fixture, {})

    def test_pruning_and_limits(self):
        args = evm('--signers', '1', '2', '--max-window', '64', '--concurrency', '8', '32')
        profile = tune.chain_profile(args)
        self.assertEqual(profile['block_seconds'], 2)
        grid = settings(args)
        self.assertEqual([(s.members, s.window, s.concurrency) for s in grid],
                         [(n, w, c) for n in (1, 2) for w in (50, 64) for c in (8, 32)])
        self.assertEqual(grid[0].environment()['APP__QUEUE__EOA_BROADCAST_CONCURRENCY'], '8')
        self.assertIsNone(skip_reason(grid[-1], 64, profile))
        self.assertIn('nonce', skip_reason(grid[-1], 65, profile))
        self.assertIn('gas', skip_reason(grid[-1], 64, dict(profile, gas_limit=127 * 21000)))
        limited = tune.arguments('--chain evm --chain-id 1628 --windows 5 25 80'.split())
        self.assertEqual({s.window for s in settings(limited)}, {5, 20})
        self.assertEqual(len(settings(sol())), 16)

    def test_evm_grid_defaults_cover_signers_and_explicit_workers_are_searchable(self):
        args = evm('--plan', '--signers', '1', '128', '256', '--windows', '50')
        self.assertEqual([(s.workers, s.concurrency) for s in settings(args)],
                         [(100, 32), (128, 4), (128, 1), (256, 2), (256, 1)])
        with redirect_stdout(io.StringIO()) as output:
            self.assertEqual(tune.run(args), 0)
        self.assertIn('256 signers, window 50, concurrency 2, 256 workers', output.getvalue())
        self.assertIn('256 signers, window 50, concurrency 1, 256 workers', output.getvalue())
        self.assertNotIn('High aggregate concurrency', output.getvalue())
        grid = settings(evm('--signers', '1', '256', '--windows', '50', '128', '--workers', '64', '256'))
        self.assertEqual([(s.members, s.window, s.concurrency, s.workers) for s in grid],
                         [(n, w, c, k) for n in (1, 256) for w in (50, 128)
                          for c in ((32,) if n == 1 else (2, 1)) for k in (64, 256)])
        self.assertEqual(grid[-1].environment()['APP__QUEUE__EOA_EXECUTOR_WORKERS'], '256')

    def test_default_evm_width_accounts_for_the_whole_roster_and_preserves_overrides(self):
        args = evm('--windows', '50')
        for n in range(1, 257):
            args.signers = [n]
            limits = [s.concurrency for s in settings(args)]
            self.assertEqual(limits, [32] if n <= 16 else [512 // n, 1])
            self.assertTrue(all(1 <= c <= 32 and c * n <= 512 for c in limits))
        grid = settings(evm('--windows', '50', '--signers', '1', '256', '--workers', '100', '256',
                            '--concurrency', '1', '32', '128'))
        self.assertEqual([(s.members, s.concurrency, s.workers) for s in grid],
                         [(n, c, k) for n in (1, 256) for c in (1, 32, 128) for k in (100, 256)])
        with redirect_stdout(io.StringIO()) as plan:
            self.assertEqual(tune.run(evm('--plan', '--signers', '256', '--concurrency', '32')), 0)
        self.assertIn('High aggregate concurrency', plan.getvalue())
        self.assertIn('256 signers, window 50, concurrency 32, 256 workers', plan.getvalue())

    def test_a_short_id_prefix_does_not_exclude_higher_rates_for_large_pools(self):
        for parser in (evm, sol):
            args = parser('--signers', '256', '--rates', '5', '10', '25')
            profile = tune.chain_profile(args)
            self.assertEqual(profile['idle_offers'], {'256': [5, 10]})
            self.assertIsNone(tune.capacity_hint(settings(args), args.rates, profile))
            measure = mock.Mock(return_value={'passed': True})
            chosen = tune.search(args.rates, settings(args), profile, measure)
            self.assertEqual(chosen[1], 25)
            self.assertEqual([c.args[1] for c in measure.call_args_list], [25, 25, 25])
            hint = tune.capacity_hint(settings(args), [5, 10], profile)
            self.assertIn('longer', hint)
            longer = parser('--signers', '256', '--target-tps', '5', '--seconds', '480')
            self.assertNotIn('idle_offers', tune.chain_profile(longer))

    def test_plan_is_offline_and_never_builds_or_creates_output(self):
        with tempfile.TemporaryDirectory() as tmp, redirect_stdout(io.StringIO()) as out, \
                mock.patch('tune.probe') as read, mock.patch('tune.preflight') as check:
            self.assertEqual(tune.run(evm('--plan', '--probe-rpc', '--out', tmp + '/data')), 0)
            self.assertIn('Preview only', out.getvalue())
            self.assertEqual(list(Path(tmp).iterdir()), [])
            read.assert_not_called()
            check.assert_not_called()


def evm_read(call):
    if call['method'] == 'eth_chainId':
        return '0xa'
    if call['method'] == 'eth_blockNumber':
        return '0x100'
    number, _ = call['params']
    return {'result': dict(number=number, hash='0x' + 'a' * 64,
                           timestamp=hex(2 * int(number, 16)), gasLimit=hex(30_000_000))}


class ReadOnlyProbe(unittest.TestCase):
    def test_evm_cadence_and_solana_genesis(self):
        remote = Upstream(evm_read)
        self.addCleanup(remote.close)
        sample = probe('evm:10', remote.url + '?key=not-for-output')
        self.assertEqual((sample['sampled_blocks'], sample['block_seconds'], sample['gas_limit']),
                         (128, 2, 30_000_000))
        self.assertNotIn('not-for-output', json.dumps(sample))
        self.assertEqual([c['method'] for c in remote.calls], ['eth_chainId'] + ['eth_blockNumber'] * 5
                         + ['eth_getBlockByNumber'] * 3 + ['eth_chainId'])
        self.assertEqual(tune.chain_profile(evm('--block-seconds', '1'), sample)['block_seconds'], 1)
        remote.result = lambda c: GENESIS['solana:mainnet'] if c['method'] == 'getGenesisHash' else 900
        self.assertEqual(probe('solana:mainnet', remote.url)['head'], 900)
        self.assertEqual([c['method'] for c in remote.calls[10:]], ['getGenesisHash'] + ['getSlot'] * 5
                         + ['getGenesisHash'])
        for target in ('solana:devnet', 'solana:local'):
            with self.assertRaisesRegex(Invalid, 'genesis'):
                probe(target, remote.url)

    def test_network_change_reorg_backward_head_and_bad_quantities(self):
        for i, bad, message in [(0, '0x1', 'mismatch'), (9, '0x1', 'changed'),
                                (2, '0x1', 'backwards'), (1, hex(2**64), 'head'),
                                (6, None, 'block'), (8, dict(number='0x100', hash='0x' + 'b' * 64,
                                                           timestamp='0x200', gasLimit='0x123456'), 'changed')]:
            replies = ['0xa'] + ['0x100'] * 5 + [evm_read({'method': 'block', 'params': [n, False]})['result']
                                                  for n in ['0x100', '0x80', '0x100']] + ['0xa']
            replies[i] = bad
            with self.subTest(i=i), mock.patch('benchmarks.tuning.Rpc') as client:
                client.return_value.side_effect = replies
                with self.assertRaisesRegex(Invalid, message):
                    probe('evm:10', 'test')
                client.return_value.close.assert_called_once()

    def test_url_and_transport_errors_never_echo_keys(self):
        for url in ['', 'http://example.invalid/secret', 'https://user:secret@example.invalid']:
            with self.assertRaisesRegex(Invalid, 'ENGINE_TUNE_RPC_URL') as failure:
                probe('evm:10', url)
            self.assertNotIn('secret', str(failure.exception))
        with mock.patch('benchmarks.tuning.Rpc', side_effect=ValueError('secret')):
            with self.assertRaises(Invalid) as failure:
                probe('evm:10', 'secret')
            self.assertNotIn('secret', str(failure.exception))


def outcome(chain='evm', n=1, rate=10, seconds=120, drops=0):
    batch = rate is None
    total = 32 if batch else seconds * rate
    done = total - drops
    stages = ('admitted', 'attempted', 'included', 'terminal')
    samples = [] if batch else [dict(phase='load', seconds=i, read_ms=3, chains={chain: {
        'admitted': min(done, i * rate), 'attempted': min(done, i * rate),
        'included': max(0, i - 2) * rate, 'terminal': max(0, i - 5) * rate,
    }}) for i in range(seconds + 1)]
    result = dict(mode='batch' if batch else 'open_loop', chain=chain, members=n, offered_tps=rate,
                  verified=True, drained_before_deadline=True, accepted=done, scheduled=total,
                  samples=samples, version={'validator': 'test'}, journal_rows=3 * done, invalid_journal_rows=0,
                  per_signer=[done // n + int(i < done % n) for i in range(n)], final=dict.fromkeys(stages, done),
                  load_seconds=1 if batch else seconds, admission_ms=dict(p99=50, count=done),
                  dispatch_lag_ms=dict(max=10, count=done), sampling_errors=[], client_failures={}, load_errors={},
                  client_drops={'client_capacity': drops} if drops else {})
    return classify(result)


def classify(result):
    result['assessment'] = {} if result['mode'] == 'batch' else tune.rate_assessment(
        result['samples'], result['chain'], result['load_seconds'], result['offered_tps'])
    result['qualification_failures'] = tune.qualification_failures(result)
    result['sustainable'] = not result['qualification_failures']
    return result


class Verdicts(unittest.TestCase):
    def check(self, result, *flags, meter=None, delay=None):
        return tune.assess(evm(*flags), Setting(1, window=50), 10, 120, result, meter, delay)

    def test_fail_closed_on_ambiguous_work_and_missing_evidence(self):
        for patch in [dict(verified=1), dict(verified=False), dict(drained_before_deadline=False),
                      dict(invalid_journal_rows=1), dict(journal_rows=3599), dict(members=3),
                      dict(per_signer=[1199]), dict(final={}), dict(client_failures={'timeout': 1}),
                      dict(assessment={'sustainable': True}), dict(admission_ms={'count': 1200, 'p99': None}),
                      dict(offered_tps=20), dict(chain='solana'), dict(dispatch_lag_ms={'max': 1, 'count': 0})]:
            with self.subTest(fields=list(patch)), self.assertRaises(Invalid):
                self.check(dict(outcome(), **patch))
        limited = outcome(drops=1)
        self.assertIn('incomplete admission', self.check(limited))
        limited.update(client_drops={}, load_errors={'evm admission returned 429': 1})
        self.assertIn('incomplete admission', self.check(limited))
        limited.update(load_errors={'timeout': 1})
        with self.assertRaises(Invalid):
            self.check(limited)

    def test_a_perfect_drain_cannot_hide_late_work_or_missing_observations(self):
        result = outcome()
        for sample in result['samples']:
            sample['chains']['evm']['terminal'] //= 2
        self.assertTrue(any('terminal' in r for r in self.check(classify(result))))
        result = outcome()
        for sample in result['samples']:
            sample['chains']['evm']['attempted'] -= sample['seconds'] // 5
        self.assertIn('unsigned backlog growing', self.check(classify(result)))
        result = outcome()
        del result['samples'][20]
        self.assertIn('incomplete load observations', self.check(classify(result)))

    def test_budget_boundaries_and_meter_attestation(self):
        result = outcome()
        self.assertTrue(self.check(result, '--max-p99-ms', '49'))
        self.assertFalse(self.check(result, '--max-p99-ms', '50'))
        meter = dict(peak_calls_per_second=25, methods={'submit': dict(count=1200, errors=0)},
                     calls={'submit': 1200}, http_delay_ms=0, http_transport={'failures': 0},
                     active=0, accepted_unique_wires=1200, dropped_responses=0, proxy_overloads=0, proxy_failures=[])
        self.assertFalse(self.check(result, '--max-rpc-rps', '25', meter=meter, delay=0))
        self.assertTrue(self.check(result, '--max-rpc-rps', '24', meter=meter, delay=0))
        for bad in [None, dict(meter, active=1), dict(meter, http_delay_ms=5), dict(meter, calls={}),
                    dict(meter, dropped_responses=1), dict(meter, accepted_unique_wires=1199),
                    dict(meter, methods={'submit': dict(count=1200, errors=1)})]:
            with self.assertRaises(Invalid):
                self.check(result, '--max-rpc-rps', '25', meter=bad, delay=0)


class Campaign(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name)
        self.out = self.base / 'run'
        (self.base / 'thirdweb-engine').write_bytes(b'engine')
        self.script = []

    def trial(self, args, bins, profile, setting, rate, seconds):
        self.assertNotIn('ENGINE_TUNE_RPC_URL', os.environ)
        if self.script:
            step = self.script.pop(0)
            if isinstance(step, BaseException):
                raise step
            if step:
                return step, None
        return outcome(args.chain, setting.members, rate, seconds), None

    def execute(self, args):
        args.out = self.out
        with mock.patch.dict(os.environ, ENGINE_TUNE_RPC_URL='secret'), mock.patch('tune.preflight'), \
                mock.patch('tune.build_binaries', return_value=self.base), \
                mock.patch('tune.local_trial', self.trial), redirect_stdout(io.StringIO()):
            return tune.run(args)

    def summary(self):
        return json.loads((self.out / 'summary.json').read_text())

    def test_confirmed_recommendation_links_three_audits_and_has_visible_charts(self):
        actual_trial = self.trial

        def observe_before_trial(*args):
            running = self.summary()
            self.assertEqual(running['status'], 'running')
            self.assertFalse((self.out / 'recommendation.env').exists())
            if running['trials']:
                progress = (self.out / 'report.html').read_text()
                self.assertIn('Search in progress', progress)
                self.assertIn('<svg class="track"', progress)
                self.assertNotIn('APP__QUEUE__', progress)
            return actual_trial(*args)

        self.trial = observe_before_trial
        self.assertEqual(self.execute(evm('--rates', '10', '20', '--signers', '1', '2')), 0)
        data = self.summary()
        self.assertEqual(data['status'], 'confirmed')
        self.assertEqual(data['recommendation']['offered_tps'], 20)
        self.assertEqual(data['recommendation']['trials'], ['trial-002.json', 'trial-003.json', 'trial-004.json'])
        self.assertEqual([r['seconds'] for r in data['trials']], [120, 120, 120, 300])
        self.assertEqual((self.out / 'recommendation.env').read_text(), tune.env_text(data))
        self.assertIn('APP__QUEUE__EOA_MAX_INFLIGHT=50', tune.env_text(data))
        html = (self.out / 'report.html').read_text()
        self.assertEqual(html.count('<svg class="track"'), 7)
        self.assertIn('1 EVM sender at 20 TPS', html)
        self.assertNotIn('<script', html)
        self.assertNotIn('https://', html)
        self.assertTrue(all('secret' not in f.read_text() for f in self.out.iterdir()))
        with self.assertRaisesRegex(Invalid, 'new directory'):
            self.execute(evm('--target-tps', '5'))

    def test_recommendation_records_the_evm_worker_count_that_passed(self):
        args = evm('--signers', '256', '--target-tps', '100', '--workers', '100', '256')
        self.script = [outcome('evm', 256, 100, 120, drops=1)]
        self.assertEqual(self.execute(args), 0)
        data = self.summary()
        self.assertEqual([t['setting']['workers'] for t in data['trials']], [100, 256, 256, 256])
        self.assertIn('APP__QUEUE__EOA_EXECUTOR_WORKERS=256', tune.env_text(data))
        self.assertIn('APP__QUEUE__EOA_PREPARATION_CONCURRENCY=2\n', tune.env_text(data))
        self.assertIn('APP__QUEUE__EOA_BROADCAST_CONCURRENCY=2\n', tune.env_text(data))
        html = (self.out / 'report.html').read_text()
        self.assertIn('256 workers', html)
        self.assertIn("form-action 'none'", html)

    def test_large_roster_can_reduce_pressure_before_lowering_the_offer(self):
        args = evm('--signers', '256', '--target-tps', '200', '--windows', '50')
        # A clean screen at two per worker followed by a repeat that falls behind.
        miss = outcome('evm', 256, 200)
        for sample in miss['samples']:
            sample['chains']['evm']['attempted'] -= sample['seconds']
        self.script = [None, classify(miss)]
        self.assertEqual(self.execute(args), 0)
        data = self.summary()
        self.assertEqual([r['setting']['concurrency'] for r in data['trials']], [2, 2, 1, 1, 1])
        self.assertEqual(data['recommendation']['trials'], ['trial-003.json', 'trial-004.json', 'trial-005.json'])
        self.assertEqual(data['recommendation']['offered_tps'], 200)
        self.assertIn('APP__QUEUE__EOA_PREPARATION_CONCURRENCY=1\n', tune.env_text(data))
        self.assertIn('APP__QUEUE__EOA_BROADCAST_CONCURRENCY=1\n', tune.env_text(data))

    def test_explicit_large_roster_limit_never_silently_adds_a_fallback(self):
        args = evm('--signers', '256', '--target-tps', '200', '--windows', '50', '--concurrency', '2')
        self.script = [outcome('evm', 256, 200, drops=1)]
        self.assertEqual(self.execute(args), 2)
        self.assertEqual(len(self.summary()['trials']), 1)
        self.assertFalse((self.out / 'recommendation.env').exists())

    def test_fallback_repeats_a_fresh_solana_profile_at_the_requested_rate(self):
        self.script = [None, outcome('solana', drops=1)]
        self.assertEqual(self.execute(sol('--target-tps', '10', '--workers', '200')), 0)
        data = self.summary()
        self.assertEqual(data['recommendation']['trials'], ['trial-003.json', 'trial-004.json', 'trial-005.json'])
        self.assertEqual(data['recommendation']['setting']['status_batch_ms'], 25)
        self.assertIn('APP__QUEUE__SOLANA_EXECUTOR_WORKERS=200', tune.env_text(data))
        self.assertNotIn('EOA', tune.env_text(data))
        self.assertEqual(data['offers'], [10])

    def test_failed_hold_can_only_fall_back_in_automatic_mode(self):
        self.script = [None, None, None, outcome(rate=20, seconds=300, drops=1)]
        self.assertEqual(self.execute(evm('--rates', '10', '20', '--windows', '50', '--signers', '1')), 0)
        pick = self.summary()['recommendation']
        self.assertEqual(pick['offered_tps'], 10)
        self.assertEqual(pick['trials'], ['trial-001.json', 'trial-005.json', 'trial-006.json'])

    def test_no_match_or_smoke_never_issue_settings(self):
        self.script = [None, None, outcome(seconds=300, drops=1)]
        for i, (args, verdict) in enumerate([
                (evm('--target-tps', '10', '--windows', '50', '--signers', '1'), 'no_match'),
                (evm('--target-tps', '10', '--gas-limit', '21000'), 'no_match'),
                (evm('--target-tps', '10', '--max-window', '1'), 'no_match'), (sol('--smoke'), 'smoke')]):
            self.out = self.base / str(i)
            self.assertEqual(self.execute(args), 0 if verdict == 'smoke' else 2)
            self.assertEqual(self.summary()['status'], verdict)
            self.assertIsNone(self.summary()['recommendation'])
            self.assertFalse((self.out / 'recommendation.env').exists())
            if i in (1, 2):
                self.assertEqual(self.summary()['trials'], [])
                self.assertIn('No transfers were submitted', (self.out / 'report.html').read_text())

    def test_aborts_leave_no_deployable_output(self):
        for i, fault in enumerate([KeyboardInterrupt(), dict(outcome(), verified=False),
                                   dict(outcome(), version={'validator': 'changed'}), outcome(drops=1)]):
            self.out = self.base / str(i)
            self.script = [None, fault]
            with self.assertRaises((KeyboardInterrupt, Invalid)):
                self.execute(evm('--target-tps', '10', '--max-trials', '3'))
            self.assertEqual(self.summary()['status'], 'aborted')
            self.assertIsNone(self.summary()['recommendation'])
            self.assertFalse((self.out / 'recommendation.env').exists())
            html = (self.out / 'report.html').read_text()
            self.assertIn('Search stopped', html)
            self.assertIn('trial-001.json', html)
            self.assertNotIn('APP__QUEUE__', html)

    def test_interrupted_publication_revokes_both_recommendations(self):
        publish = tune.publish

        def interrupt(path, text):
            publish(path, text)
            if path.name == 'recommendation.env':
                raise KeyboardInterrupt

        with mock.patch('tune.publish', side_effect=interrupt), self.assertRaises(KeyboardInterrupt):
            self.execute(evm('--target-tps', '10'))
        self.assertEqual(self.summary()['status'], 'aborted')
        self.assertFalse((self.out / 'recommendation.env').exists())
        self.assertNotIn('APP__QUEUE__', (self.out / 'report.html').read_text())


class RecordedTuning(unittest.TestCase):
    def test_replay_the_documented_searches(self):
        path = Path(__file__).resolve().parents[1] / 'docs/benchmarks/tuning.csv'
        with path.open() as f:
            evidence = list(csv.DictReader(f))
        campaigns = {
            'evm-10': '--chain evm --chain-id 10 --rates 20 40 80 120 --signers 1 2 5 --max-window 128',
            'solana-local': '--chain solana --chain-id local --target-tps 200 --signers 1 2',
            'evm-256': '--chain evm --chain-id 31337 --rates 100 150 200 --signers 256 --windows 50 --concurrency 2',
            'evm-auto': '--chain evm --chain-id 31337 --target-tps 200 --signers 256 --windows 50',
            'solana-300': '--chain solana --chain-id local --target-tps 300 --signers 1 --workers 320 384 512',
            'evm-width': '--chain evm --chain-id 31337 --target-tps 200 --signers 256 --windows 50 --concurrency 1 2 4',
        }
        self.assertEqual({r['search'] for r in evidence}, set(campaigns))
        for name, flags in campaigns.items():
            with self.subTest(search=name):
                rows = [r for r in evidence if r['search'] == name]
                self.replay_search(tune.arguments(flags.split()), rows)

    def replay_search(self, args, rows):
        self.assertEqual([int(r['trial']) for r in rows], list(range(1, len(rows) + 1)))
        self.assertEqual({r['chain'] for r in rows}, {args.target})
        order = iter(rows)

        def replay(setting, rate, phase):
            row = next(order)
            self.assertEqual((int(row['offer_tps']), row['phase']), (rate, phase))
            self.assertEqual(int(row['load_s']), args.hold_seconds if phase == 'hold' else args.seconds)
            self.assertEqual(int(row['scheduled']), rate * int(row['load_s']))
            counts = list(map(int, row['per_signer'].split()))
            self.assertEqual(len(counts), setting.members)
            self.assertEqual(sum(counts), int(row['settled']))
            self.assertEqual(int(row['settled']), int(row['accepted']))
            self.assertIn(row['selected'], ('True', 'False'))
            self.assertEqual(row['passed'], str(not row['reason']))
            if row['passed'] == 'True':
                self.assertEqual(row['scheduled'], row['settled'])
                self.assertGreater(min(counts), 0)
            self.assertEqual(setting, Setting(int(row['signers']), window=int(row['window'] or 0),
                                             workers=int(row['workers']), concurrency=int(row['concurrency'] or 32),
                                             poll_seconds=int(row['poll_s'] or 1),
                                             status_batch_ms=int(row['status_batch_ms'] or 5)))
            return dict(passed=row['passed'] == 'True', trial=row['trial'])

        choice = tune.search(args.rates, settings(args), tune.chain_profile(args), replay)
        self.assertIsNone(next(order, None))
        picked = choice[2] if choice else []
        self.assertEqual([p['trial'] for p in picked], [r['trial'] for r in rows if r['selected'] == 'True'])
