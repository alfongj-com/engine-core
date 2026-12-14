"""The offline report must contain the measured results before a browser runs anything."""
from copy import deepcopy
from contextlib import redirect_stderr, redirect_stdout
from html.parser import HTMLParser
from io import StringIO
import json
from pathlib import Path
import tempfile
import unittest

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
        source = dict(self.data)
        if (report.DATA / 'signers.csv').is_file():
            source['signers'] = report.load('signers')
        document = report.report(source)
        parsed = Markup(document)
        self.assertEqual(parsed.scripts, [{'type': 'application/json', 'id': 'data'}])
        self.assertNotIn('http://', document)
        self.assertNotIn('https://', document)
        self.assertIn("default-src 'none'", document)
        self.assertEqual(len(set(parsed.ids)), len(parsed.ids))
        self.assertEqual(parsed.labels, [control['id'] for control in parsed.inputs])
        for control in parsed.inputs:
            self.assertEqual(control['type'], 'radio')
            self.assertIn(control['aria-controls'], parsed.ids)
        for name in {r['name'] for r in parsed.inputs}:
            self.assertEqual([True for r in parsed.inputs if r['name'] == name and 'checked' in r], [True])
        html, payload = document.split('<script type="application/json" id="data">')
        self.assertEqual(json.loads(payload.split('</script>')[0]), source)
        self.assertIn('2.32× faster', html)
        self.assertIn('3.52× faster', html)
        self.assertGreater(parsed.bars, 35)
        self.assertEqual(html.split('</section>')[0].count('class="track"'), 16 if 'signers' in source else 12)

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
