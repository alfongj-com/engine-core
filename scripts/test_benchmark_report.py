"""The offline report must contain the measured results before a browser runs anything."""
from copy import deepcopy
from contextlib import redirect_stderr, redirect_stdout
from html.parser import HTMLParser
from io import StringIO
import json
from pathlib import Path
import tempfile
import unittest
from xml.etree import ElementTree

from benchmarks import report


class Markup(HTMLParser):
    def __init__(self, document):
        super().__init__()
        self.ids = []
        self.inputs = []
        self.labels = []
        self.scripts = []
        self.bars = 0
        self.feed(document)
        self.close()

    def handle_starttag(self, tag, attrs):
        attributes = dict(attrs)
        if 'id' in attributes:
            self.ids.append(attributes['id'])
        if tag == 'input':
            self.inputs.append(attributes)
        if tag == 'label':
            self.labels.append(attributes['for'])
        if tag == 'script':
            self.scripts.append(attributes)
        if tag == 'svg' and attributes.get('class') == 'track':
            self.bars += 1


class BenchmarkReader(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.data = {k: report.load(k) for k in ('single', 'steady', 'pools')}

    def test_chart_text_bars_and_radio_panels_are_in_the_file(self):
        source = dict(self.data, signers=report.load('signers'), repeat=report.load('repeat'),
                      confirm=report.load('confirm'), sized=report.load('sized'), width=report.load('width'),
                      mixed=report.load('mixed'))
        document = report.report(source)
        parsed = Markup(document)
        self.assertEqual(parsed.scripts, [{'type': 'application/json', 'id': 'data'}])
        self.assertNotIn('http://', document)
        self.assertNotIn('https://', document)
        self.assertIn("default-src 'none'", document)
        self.assertEqual(len(set(parsed.ids)), len(parsed.ids))
        for section in ('batches', 'workers', 'traffic', 'five-minutes', 'mixed', 'baseline', 'method'):
            self.assertIn(f'href="#{section}"', document)
            self.assertIn(section, parsed.ids)
        self.assertEqual(parsed.labels, [control['id'] for control in parsed.inputs])
        for control in parsed.inputs:
            self.assertEqual(control['type'], 'radio')
            self.assertIn(control['aria-controls'], parsed.ids)
        for name in {r['name'] for r in parsed.inputs}:
            self.assertEqual([True for r in parsed.inputs if r['name'] == name and 'checked' in r], [True])
        html, payload = document.split('<script type="application/json" id="data">')
        self.assertEqual(json.loads(payload.split('</script>')[0]), source)
        for table, key in [('single', 'settled_s'), ('steady', 'last_s')]:
            for family in ('evm', 'solana'):
                main, new = [report.med([r for r in source[table] if r['family'] == family
                                         and r['build'] == build], key) for build in ('main', 'new')]
                self.assertIn(f'{main / new:.2f}× faster', html)
        self.assertGreater(parsed.bars, 35)
        self.assertEqual(html.split('</section>')[0].count('class="track"'), 16)

    def test_published_tables_match_audited_medians(self):
        rows = report.load('repeat')
        batches = report.batches(rows)
        self.assertEqual(len([r for r in rows if r['mode'] == 'batch']), 48)
        for doc in ('README.md', 'docs/performance.md'):
            text = (report.DATA.parents[1] / doc).read_text(encoding='utf-8')
            for k in report.OVERVIEW:
                self.assertEqual(tuple(batches[k]), report.SIZES)
                values = [f"{12_800 / report.med(trials, 'settled_s'):.1f}" for trials in batches[k].values()]
                self.assertIn('| ' + ' | '.join(values) + ' |', text, (doc, k))

    def test_comparison_validates_both_batch_sets_and_each_fixed_offer(self):
        source = dict(self.data, signers=report.load('signers'), repeat=report.load('repeat'))
        html = report.report(source)
        text = (report.DATA.parent / 'performance.md').read_text(encoding='utf-8')
        old, current = (report.batches(source[key]) for key in ('signers', 'repeat'))
        for k in report.OVERVIEW:
            for n in report.SIZES:
                prev, now = (report.BATCH / report.med(t[k][n], 'settled_s') for t in (old, current))
                self.assertIn(f'<td>{n}</td><td>{prev:.1f}</td><td>{now:.1f}</td>'
                              f'<td>{100 * (now / prev - 1):+.1f}%</td>', html)
            for duration, repetitions in ((120, 3), (300, 1)):
                cells = []
                for n in report.SIZES:
                    trials = [r for r in source['repeat'] if r['mode'] == 'open_loop' and
                              (r['load_s'], r['workload'], r['members']) == (duration, k, n)]
                    passing = [v for v in report.groups(trials, 'offered_tps').values()
                               if len(v) == repetitions and all(r['qualified'] for r in v)]
                    best = max(passing, key=lambda v: v[0]['offered_tps'], default=None)
                    cells.append(f"{report.med(best, 'terminal_tps'):.1f} / {best[0]['offered_tps']}" if best else '—')
                self.assertIn('| ' + ' | '.join(cells) + ' |', text, (k, duration))
        source['signers'][0]['audited'] = False
        with self.assertRaises(ValueError):
            report.report(source)

    def test_rerun_requires_the_same_schedule_and_keeps_misses(self):
        earlier = report.load('signers')
        current = deepcopy(earlier)
        for r in current:
            if r['workload'] == 'fixed' and r['members'] == 1 and r['mode'] == 'open_loop':
                r.update(qualified=False, reason='late client')
        html = report.report(dict(self.data, signers=earlier, repeat=current))
        self.assertIn('15 of 16 setups passed again', html)
        self.assertNotIn('href="#workers"', html)
        self.assertNotIn('href="#mixed"', html)
        self.assertIn('<td>1</td><td>—</td><td>—</td><td>0 / 6</td>', html)
        self.assertIn('Repeated trials · all runs', html)
        self.assertEqual(html.count('id="five-minutes"'), 1)
        with self.assertRaises(ValueError):
            report.repeat_comparison(earlier, current[:-1])
        for key in ('order', 'members', 'offered_tps', 'load_s', 'workers', 'status_batch_ms'):
            corrupted = current[:-1] + [dict(current[-1], **{key: 999})]
            with self.subTest(key=key), self.assertRaises(ValueError):
                report.repeat_comparison(earlier, corrupted)
        with self.assertRaises(ValueError):
            report.repeat_comparison(earlier, current[:-1] + [dict(current[-1], audited=False)])

    def test_confirmation_requires_three_short_passes_and_one_hold_at_one_offer(self):
        reference = report.load('signers')
        live = list(reference)
        one = next(r for r in live if r['workload'] == 'fixed' and r['members'] == 1 and r['load_s'] == 300)
        live.remove(one)
        again = dict(one, order=len(live) + 1)
        key = 'fixed', 1
        self.assertNotIn(key, report.confirmed_offers(live, []))
        self.assertEqual(report.confirmed_offers(live, [again])[key], 45)
        self.assertNotIn(key, report.confirmed_offers(live, [dict(again, qualified=False, reason='late')]))
        for bad in [dict(again, run='2'), dict(again, order=1), dict(again, workers=101), dict(again, audited=False)]:
            with self.assertRaises(ValueError):
                report.confirmed_offers(live, [bad])
        with self.assertRaises(ValueError):
            report.confirmed_offers(reference, [dict(again, order=len(reference) + 1)])

    def test_confirmed_table_matches_published_runs(self):
        rows = report.load('repeat') + report.load('confirm')
        published = (report.DATA.parent / 'performance.md').read_text(encoding='utf-8')
        for k in report.OVERVIEW:
            cells = []
            for n in report.SIZES:
                selected = [r for r in rows if r['mode'] == 'open_loop' and r['workload'] == k and r['members'] == n]
                offers = []
                for (offer,), group in report.groups(selected, 'offered_tps').items():
                    if sorted(r['load_s'] for r in group) == [120, 120, 120, 300] and all(r['qualified'] for r in group):
                        offers.append(offer)
                cells.append(str(max(offers, default='—')))
            self.assertIn('| ' + ' | '.join(cells) + ' |', published, k)

    def test_mixed_results_require_matching_workloads_and_verified_settlements(self):
        original, rows = self.data['pools'], report.load('mixed')
        html = report.mixed_results(original, rows)
        self.assertIn('Both chains · updated engine', html)
        self.assertIn('one hour', html)
        text = (report.DATA.parent / 'performance.md').read_text(encoding='utf-8')
        for r in rows:
            self.assertIn(f"| {report.label(r)} | {r['members']} | {r['load_s']:,} | {r['offered_tps']} | "
                          f"{r['accepted']:,} | {r['drops']} | {r['failures']} | {r['terminal_tps']:.1f} | "
                          f"{r['settled_s']:.1f} | {r['p99_ms']:.1f} | {'Pass' if r['qualified'] else 'Miss'} |", text)
        for patch in (dict(workers=256), dict(accepted=0), dict(audited=False), dict(invalid_journal_rows=1),
                      dict(chain='solana'), dict(load_s=120), dict(per_signer='0 0')):
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                report.mixed_results(original, [dict(rows[0], **patch), *rows[1:]])
        with self.assertRaises(ValueError):
            report.mixed_results(original, rows[:-1])

    def test_worker_comparison_keeps_the_same_window_signers_and_offer(self):
        primary = report.load('repeat')
        sized = report.load('sized')
        text = (report.DATA.parent / 'performance.md').read_text(encoding='utf-8')
        self.assertEqual(len(sized), 15)
        for r in sized:
            self.assertEqual((r['members'], r['workers'], r['chain']), (256, 256, 'evm'))
            self.assertEqual(r['invalid_journal_rows'], 0)
            if r['audited']:
                report.check_profile(r, evm_workers=256)
                self.assertEqual(r['accepted'], r['final'])
            else:
                self.assertEqual(r['mode'], 'batch')
                self.assertLess(r['final'], r['accepted'])
                self.assertIsNone(r['total_tps'])
            self.assertEqual(r['accepted'] + r['drops'] + r['failures'], r['scheduled'])
        for window, offer in ((50, 200), (1024, 150)):
            for workers, records in ((100, primary), (256, sized)):
                rows = [r for r in records if (r['evm_window'], r['members'], r['workers']) == (window, 256, workers)]
                batch = [r for r in rows if r['mode'] == 'batch']
                self.assertEqual(len(batch), 3)
                passed = sum(r['audited'] and r['final'] == report.BATCH for r in batch)
                tests = [r for r in rows if r['offered_tps'] == offer]
                self.assertEqual(sorted(r['load_s'] for r in tests), [120, 120, 120, 300])
                total = sum(r['qualified'] for r in tests if r['load_s'] == 120)
                hold, = (r['qualified'] for r in tests if r['load_s'] == 300)
                speed = (f"{report.BATCH / report.med(batch, 'settled_s'):.1f}" if passed == 3
                         else f"— ({passed}/3)")
                self.assertIn(f"| {window:,} | {workers} | {speed} | {offer} | {total}/3 | "
                              f"{'Pass' if hold else 'Miss'} |", text)

    def test_timed_out_bursts_cannot_be_counted_as_completed_work(self):
        sized, width = report.load('sized'), report.load('width')
        html = report.burst_comparison(sized, width)
        missing = [r for r in sized + width if not r['audited']]
        self.assertIn(f'{len(missing)} of 24 batches exceeded', html)
        self.assertTrue(missing)
        for r in missing:
            self.assertIn(f"<td>{r['final']:,}</td><td>{r['accepted'] - r['final']:,}</td>", html)
        for patch in (dict(total_tps=25.7), dict(settled_s=480), dict(audited=True), dict(final=12_800),
                      dict(reason=''), dict(workers=100), dict(qualified=True), dict(invalid_journal_rows=1)):
            mutated = [dict(r, **patch) if r is missing[0] else r for r in sized + width]
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                report.burst_comparison(mutated[:len(sized)], mutated[len(sized):])
        with self.assertRaises(ValueError):
            report.burst_comparison(sized, width[:-1])

    def test_static_chart_labels_and_bar_lengths_match_the_settled_rates(self):
        rows = report.load('repeat')
        batches = report.batches(rows)
        chart = ElementTree.parse(report.DATA / 'repeat.svg')
        for k in report.OVERVIEW:
            for n in report.SIZES:
                with self.subTest(profile=k, signers=n):
                    batch = report.BATCH / report.med(batches[k][n], 'settled_s')
                    passing = max((r for r in rows if r['workload'] == k and r['members'] == n
                                   and r['load_s'] == 300 and r['qualified']),
                                  key=lambda r: r['offered_tps'], default=None)
                    final_minute = passing['terminal_tps'] if passing else 0
                    point = chart.find(f".//{{*}}g[@id='{k}-{n}']")
                    self.assertIsNotNone(point)
                    labels = [t.text for t in point.findall('{*}text')]
                    last = f'{final_minute:.1f}' if passing else '—'
                    self.assertEqual(labels, [str(n), f'{batch:.1f}', last])
                    # Each pair shares the same 216-unit axis from 0 to 600 TPS.
                    upper, lower = point.findall('{*}rect')
                    self.assertAlmostEqual(float(upper.get('width')) * 600 / 216, batch, delta=.002)
                    self.assertAlmostEqual(float(lower.get('width')) * 600 / 216, final_minute, delta=.002)

    def test_paced_comparison_uses_final_minute_of_three_runs_at_one_offer(self):
        rows = report.load('signers')
        timed = [r for r in rows if r['mode'] == 'open_loop' and r['load_s'] == 120]
        self.assertEqual(len(timed), 104)
        self.assertEqual(sum(r['qualified'] for r in timed), 81)
        rates = report.paced_results(rows)
        text = (report.DATA / 'earlier-signers.md').read_text(encoding='utf-8')
        for k in report.OVERVIEW:
            cells = []
            for n in report.SIZES:
                group = [r for r in timed if r['workload'] == k and r['members'] == n]
                offer = rates[k][n]
                chosen = [r for r in group if r['offered_tps'] == offer]
                self.assertEqual(len(chosen), 3)
                self.assertTrue(all(r['qualified'] for r in chosen))
                self.assertTrue(any(r['offered_tps'] > offer and not r['qualified'] for r in group))
                cells.append(f"{report.med(chosen, 'terminal_tps'):.1f} / {offer}")
            self.assertIn('| ' + ' | '.join(cells) + ' |', text, k)

    def test_five_minute_results_include_all_misses_before_lower_offers(self):
        rows = report.load('signers')
        rates = report.paced_results(rows)
        runs = [r for r in rows if r['mode'] == 'open_loop' and r['load_s'] == 300]
        self.assertEqual(len(runs), 25)
        self.assertEqual(sum(r['qualified'] for r in runs), 16)
        self.assertEqual(sum(r['qualified'] for r in runs[:16]), 9)
        self.assertEqual(len({(r['workload'], r['members']) for r in runs[:16]}), 16)
        chart = report.longer_checks(rows)
        self.assertEqual(chart.count('class="lower"'), 7)
        self.assertEqual(chart.count('class="miss"'), 7)
        text = (report.DATA / 'earlier-signers.md').read_text(encoding='utf-8')
        for k in report.OVERVIEW:
            cells = []
            for n in report.SIZES:
                group = [r for r in runs if r['workload'] == k and r['members'] == n]
                self.assertEqual(group[0]['offered_tps'], rates[k][n])
                self.assertTrue(group[-1]['qualified'])
                self.assertFalse(any(r['qualified'] for r in group[:-1]))
                mark = '†' if len(group) > 1 else ''
                cells.append(f"{group[-1]['terminal_tps']:.1f} / {group[-1]['offered_tps']}{mark}")
            self.assertIn('| ' + ' | '.join(cells) + ' |', text, k)

    def test_old_batch_medians_exclude_paced_traffic_and_use_final_settlement(self):
        document = report.report(self.data)
        first = document.split('</section>')[0]
        for expected in ('48.5', '296.9', '367.8', '531.0', '349.9', '350.7'):
            self.assertIn(f'>{expected}</b>', first)
        self.assertIn('65 of 92 paced checks qualified', document)
        self.assertIn('4,051,457', document)
        self.assertGreaterEqual(document.count('class="measurement"'), 92)
        self.assertIn('The dark tick marks the offer', document)

    def test_empty_supplement_cannot_fall_back_to_previous_comparison(self):
        with self.assertRaisesRegex(ValueError, 'empty signer comparison'):
            report.report(dict(self.data, signers=[]))

    def test_incomplete_or_mislabeled_batches_never_display_a_speedup(self):
        batch = [r for r in self.data['pools'] if r['mode'] == 'batch' and
                 r['workload'] == 'fixed' and r['members'] == 1]
        self.assertEqual(len(batch), 3)
        for key, value in [('accepted', 12799), ('final', 12799), ('audited', False),
                           ('invalid_journal_rows', 1), ('total_tps', 999), ('settled_s', 0),
                           ('run', batch[1]['run']), ('evm_window', 1024), ('workers', 256),
                           ('per_signer', '12800 0')]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                report.batches([{**batch[0], key: value}, *batch[1:]])
        with self.assertRaises(ValueError):
            report.batches(batch[1:])

    def test_only_repeated_passes_at_one_rate_can_support_a_paced_bar(self):
        # Keep the 3/3 rule independent of which targets the host sustains.
        trials = []
        for key in report.OVERVIEW:
            evm = key in ('fixed', 'wide')
            for n in report.SIZES:
                for i in (1, 2, 3):
                    trials.append(dict(workload=key, members=n, mode='open_loop', run=str(i),
                                       chain='evm' if evm else 'solana', queue_poll_ms=100,
                                       evm_window=50 if key == 'fixed' else 1024,
                                       workers=256 if key == 'solbatch' else 100,
                                       solana_poll_s=5 if key == 'solbatch' else 1,
                                       status_batch_ms=25 if key == 'solbatch' else 5,
                                       solana_recipients=1, preparation_concurrency=32, broadcast_concurrency=32,
                                       offered_tps=100, load_s=120, scheduled=12000, accepted=12000, final=12000,
                                       per_signer=' '.join(str(12000 // n + (j < 12000 % n)) for j in range(n)),
                                       journal_rows=36000, backlog_change_tps=0, unsigned_slope_tps=0,
                                       unsigned_first=0, unsigned_last=0,
                                       audited=True, invalid_journal_rows=0, qualified=True, reason='',
                                       drops=0, failures=0, max_dispatch_lag_ms=3, max_sample_ms=10,
                                       unsigned_monotone=False, late_window_s=60, admitted_tps=100,
                                       attempted_tps=100, included_tps=100, terminal_tps=100))
        high = [dict(r, offered_tps=110, scheduled=13200, accepted=13200, final=13200,
                     journal_rows=39600, per_signer='13200',
                     admitted_tps=110, attempted_tps=110, included_tps=110, terminal_tps=110)
                for r in trials[:3]]
        rates = report.paced_results
        self.assertEqual(rates(trials + high[:2])['fixed'][1], 100)
        self.assertEqual(rates(trials + high)['fixed'][1], 110)
        high[2].update(qualified=False, reason='late rate or backlog threshold failed', terminal_tps=97)
        self.assertEqual(rates(trials + high)['fixed'][1], 100)
        measured = [dict(r, terminal_tps=99.6) for r in trials]
        measured[0]['terminal_tps'] = 96
        measured[2]['terminal_tps'] = 104
        chart = report.paced_comparison(measured + high).split('<details>')[0]
        self.assertEqual(chart.count('>99.6</b>'), 16)
        self.assertEqual(chart.count('>100</b>'), 16)
        self.assertNotIn('>110</b>', chart)
        # A longer check can fail without changing a two-minute result.
        controls = []
        for r in measured[::3]:
            n = r['members']
            counts = ' '.join(str(30000 // n + (j < 30000 % n)) for j in range(n))
            controls.append(dict(r, scheduled=30000, accepted=30000, final=30000, load_s=300,
                                 journal_rows=90000, per_signer=counts, terminal_tps=100.1))
        controls[0].update(terminal_tps=83, qualified=False, reason='late rate or backlog threshold failed')
        with_checks = report.paced_comparison(measured + high + controls)
        self.assertIn(chart, with_checks)
        self.assertIn('15 of 16 setups passed', with_checks)
        self.assertIn('1<small class="miss">Miss</small>', with_checks)
        self.assertIn('83.0<small class="offer">/ 100</small>', with_checks)
        self.assertEqual(with_checks.count('class="pass"'), 15)
        lower = dict(controls[0], offered_tps=75, terminal_tps=74.8, accepted=22500,
                     scheduled=22500, final=22500, journal_rows=67500, per_signer='22500',
                     admitted_tps=75, attempted_tps=75, included_tps=75, qualified=True, reason='')
        retry = report.paced_comparison(measured + high + controls + [lower])
        self.assertIn('15 of 16 setups passed', retry)
        self.assertIn('83.0<small class="offer">/ 100</small>', retry)
        self.assertIn('Which lower offers passed?', retry)
        self.assertIn('<td>100</td><td>75</td><td>74.8</td>', retry)
        with self.assertRaisesRegex(ValueError, 'five-minute follow-ups'):
            rates(measured + controls + [lower, lower])
        for bad in [controls[1:], controls + [controls[0]], [dict(controls[0], run='2'), *controls[1:]],
                    [dict(controls[0], offered_tps=101, scheduled=30300, drops=300), *controls[1:]]]:
            with self.assertRaisesRegex(ValueError, 'five-minute follow-ups'):
                rates(measured + bad)
        for bad in [trials[1:], trials + [trials[0]], [dict(trials[0], drops=1), *trials[1:]],
                    [dict(trials[0], backlog_change_tps=5.1), *trials[1:]],
                    [dict(trials[0], unsigned_slope_tps=.2, unsigned_last=3), *trials[1:]]]:
            with self.assertRaises(ValueError):
                rates(bad)

    def test_untrusted_notes_are_text_in_both_display_and_embedded_rows(self):
        data = deepcopy(self.data)
        sample = next(r for r in data['pools'] if r['mode'] == 'open_loop' and not r['qualified'])
        sample['reason'] = '</script><b>missing & late</b>'
        html = report.report(data)
        self.assertIn('&lt;/script&gt;&lt;b&gt;missing &amp; late&lt;/b&gt;', html)
        self.assertEqual(html.count('</script>'), 1)

    def test_rate_miss_explains_work_that_was_still_unsigned(self):
        row = dict(reason='incomplete admission / late rate or backlog threshold failed',
                   offered_tps=200, admitted_tps=199.942, attempted_tps=197.842,
                   included_tps=198.459, terminal_tps=204.193, backlog_change_tps=-4.251,
                   unsigned_first=64, unsigned_last=190, unsigned_slope_tps=.422,
                   unsigned_monotone=False)
        self.assertEqual(report.rate_reason(row), 'incomplete admission / Unsigned queue grew from 64 to 190')
        skipped = dict(row, busy_drops=4, dispatch_lag_drops=18)
        self.assertIn('4 without a free client slot · 18 too late to dispatch', report.rate_reason(skipped))
        self.assertNotIn('rejected', report.rate_reason(skipped))
        row.update(attempted_tps=150, backlog_change_tps=11)
        self.assertIn('Below 95% on signing', report.rate_reason(row))
        self.assertIn('Unfinished work grew', report.rate_reason(row))
        row.update(attempted_tps=190, backlog_change_tps=10, unsigned_slope_tps=.1)
        self.assertEqual(report.rate_reason(row), row['reason'])

    def test_reject_nonfinite_measurements(self):
        with tempfile.TemporaryDirectory() as tmp:
            for bad in ['NaN', '-Infinity']:
                Path(tmp, 'cases.csv').write_text(f'settled_s\n{bad}\n')
                with self.assertRaises(ValueError):
                    report.load('cases', Path(tmp))

    def test_cli_creates_a_standalone_document_and_wont_overwrite_it(self):
        with tempfile.TemporaryDirectory() as tmp, redirect_stdout(StringIO()) as stdout:
            path = Path(tmp, 'local results.html')
            report.main([str(path)])
            self.assertEqual(Path(stdout.getvalue().strip()), path.resolve())
            document = path.read_bytes()
            self.assertTrue(document.startswith(b'<!doctype html>'))
            self.assertIn(b'<svg class="track"', document)
            for filename in [path, path.with_suffix('.csv')]:
                with self.assertRaises(SystemExit), redirect_stderr(StringIO()):
                    report.main([str(filename)])
            self.assertEqual(path.read_bytes(), document)
            self.assertFalse(path.with_suffix('.csv').exists())


if __name__ == '__main__':
    unittest.main()
