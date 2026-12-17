#!/usr/bin/env python3
"""Build the local benchmark reader. Charts, controls and tables work without JavaScript."""

import argparse
from collections import defaultdict
import csv
from dataclasses import dataclass
from html import escape
import json
import math
from pathlib import Path
from statistics import median
from tempfile import mkdtemp

HERE = Path(__file__).resolve().parent
DATA = HERE.parents[1] / 'docs/benchmarks'
BATCH = 12_800
PROFILES = {
    'fixed': ('EVM', '50 in flight · default', 'teal'),
    'wide': ('EVM', '1,024 in flight · wide', 'blue'),
    'standard': ('Solana', '100 workers · default', 'clay'),
    'solbatch': ('Solana', '256 workers · tuned', 'violet'),
    'narrow': ('EVM', '16 in flight', 'blue'),
    'solmany': ('Solana', '16 recipients', 'clay'),
}
OVERVIEW = ('fixed', 'wide', 'standard', 'solbatch')
SIZES = (1, 5, 10, 256)


def parse(k, s):
    if k in ('workload', 'mode', 'chain', 'family', 'build', 'outcome', 'reason', 'per_signer', 'run'):
        return s
    if not s:
        return None
    if s in ('True', 'False'):
        return s == 'True'
    x = float(s)
    if not math.isfinite(x):
        raise ValueError(f'Nonfinite {k}')
    return int(x) if x.is_integer() else x


def load(name, directory=DATA):
    with (directory / (name + '.csv')).open(encoding='utf-8', newline='') as f:
        return [{k: parse(k, v) for k, v in r.items()} for r in csv.DictReader(f)]


def require(ok, context):
    if not ok:
        raise ValueError('Inconsistent benchmark data for ' + context)


def groups(rows, *fields):
    out = defaultdict(list)
    for row in rows:
        out[tuple(row[k] for k in fields)].append(row)
    return dict(sorted(out.items()))


def med(rows, key):
    return median(r[key] for r in rows)


def num(x, places=0):
    return '—' if x is None else f'{x:,.{places}f}'


def label(r):
    return 'EVM' if r['chain'] == 'evm' else 'Solana'


@dataclass(frozen=True)
class Rate:
    """A late-window measurement and its scheduled offer on the same scale."""
    measured: float
    offer: int
    limit: float


def cell(value):
    if isinstance(value, Rate):
        return (f'<td><span class="measurement">{bar(value.measured, value.limit, value.offer)}'
                f'<span>{num(value.measured, 1)}</span></span></td>')
    return f'<td>{escape(str(value))}</td>'


def table(caption, headings, rows):
    head = ''.join(f'<th scope="col">{escape(h)}</th>' for h in headings)
    cells = ''.join('<tr>' + ''.join(map(cell, row)) + '</tr>' for row in rows)
    return (f'<div class="scroll" tabindex="0" role="region" aria-label="{escape(caption)}">'
            f'<table><caption>{escape(caption)}</caption><thead><tr>{head}</tr></thead>'
            f'<tbody>{cells}</tbody></table></div>')


def details(title, contents):
    return f'<details><summary>{escape(title)}</summary>{contents}</details>'


def tabs(key, title, options):
    # Each radio immediately precedes its label and panel. The checked state
    # only changes visibility. Without a stylesheet all the panels are readable.
    out = [f'<div class="choices" role="group" aria-label="{escape(title)}">']
    for i, (name, content) in enumerate(options):
        ref = f'{key}-{i}'
        checked = ' checked' if i == 0 else ''
        out.append(f'<input type="radio" id="{ref}" name="{key}" aria-controls="{ref}-view"{checked}>'
                   f'<label for="{ref}" id="{ref}-label">{escape(name)}</label>'
                   f'<div class="view" id="{ref}-view" aria-labelledby="{ref}-label">{content}</div>')
    return ''.join(out) + '</div>'


def bar(x, limit, target=None):
    require(0 <= x <= limit and limit > 0, 'bar domain')
    marker = ''
    if target is not None:
        require(0 < target <= limit, 'target domain')
        offset = 100 * target / limit
        marker = (f'<path d="M{offset:.4f} 0v15" stroke="#fff" stroke-width="4"/>'
                  f'<path d="M{offset:.4f} 0v15" stroke="#112f3d" stroke-width="1.8"/>')
    # Include an SVG fill for readers which omit CSS backgrounds when printing.
    return (f'<svg class="track" aria-hidden="true" width="100%" height="15" '
            f'viewBox="0 0 100 15" preserveAspectRatio="none">'
            f'<rect width="100" height="15" fill="#e9eff1"/>'
            f'<rect width="{100 * x / limit:.4f}" height="15" fill="currentColor"/>{marker}</svg>')


def check_profile(r, *, evm_workers=100, evm_concurrency=32):
    profile = r['workload']
    context = f"{profile} with {r['members']} signers"
    require(profile in PROFILES and r['chain'] == PROFILES[profile][0].lower()
            and r['queue_poll_ms'] == 100, context)
    sizes = list(map(int, r['per_signer'].split()))
    require(len(sizes) == r['members'] and sizes and min(sizes) > 0 and sum(sizes) == r['accepted'],
            'per-signer totals')
    if r['chain'] == 'evm':
        window = {'fixed': 50, 'wide': 1024, 'narrow': 16}[profile]
        require(r['evm_window'] == window and r['workers'] == evm_workers and
                r['preparation_concurrency'] == r['broadcast_concurrency'] == evm_concurrency, context)
    else:
        settings = (100, 1, 5) if profile == 'standard' else (256, 5, 25)
        require((r['workers'], r['solana_poll_s'], r['status_batch_ms']) == settings and
                r['solana_recipients'] == (16 if profile == 'solmany' else 1), context)


def batches(rows):
    """Validate every repetition before drawing any TPS or speedup."""
    data = {}
    for (profile, n), trials in groups([r for r in rows if r['mode'] == 'batch'], 'workload', 'members').items():
        context = f'{profile} with {n} signers'
        require(len(trials) == 3 and {str(r['run']) for r in trials} == {'1', '2', '3'}, context)
        for r in trials:
            check_profile(r)
            require(r['audited'] is True and
                    r['scheduled'] == r['accepted'] == r['final'] == BATCH and
                    r['settled_s'] > 0 and abs(BATCH / r['settled_s'] - r['total_tps']) < .002 and
                    not r['invalid_journal_rows'] and r['journal_rows'] >= 3 * BATCH, context)
        data.setdefault(profile, {})[n] = sorted(trials, key=lambda r: int(r['run']))
    return data


def overview(values, metric, places, checks=None, original=None):
    counts = list(values['fixed'])
    require(1 in counts and all(list(group) == counts for group in values.values()), 'matched signer counts')
    cards = []
    highest = max(v or 0 for group in values.values() for v in group.values())
    if checks:
        highest = max(highest, max(r['offered_tps'] for r in checks.values()))
    limit = math.ceil(highest / 100) * 100
    for k, ordered in values.items():
        chain, note, color = PROFILES[k]
        body = []
        for n, tps in ordered.items():
            verdict, target, offer = '', '', None
            if checks:
                trial = checks[k, n]
                offer = trial['offered_tps']
                state = 'Pass' if trial['qualified'] else 'Miss'
                if original:
                    state = 'Lower' if offer < original[k, n]['offered_tps'] else 'Same'
                verdict = f'<small class="{state.lower()}">{state}</small>'
                target = f'<small class="offer">/ {offer}</small>'
            body.append(f'<div class="point"><span>{n}{verdict}</span>{bar(tps or 0, limit, offer)}'
                        f'<b>{num(tps, places)}{target}</b></div>')
        cards.append(f'<article class="card {color}"><h3>{chain}</h3><p>{note}</p>'
                     f'<div class="axis"><span>Addresses</span><span>{metric}</span></div>'
                     f'{"".join(body)}</article>')
    tick = ' The dark tick shows the offered rate.' if checks else ''
    return (f'<div class="overview count-{len(cards)}">' + ''.join(cards) + '</div>'
            f'<p class="foot">Shared scale from 0 to {limit:,} transactions per second.{tick}</p>')


def workload_panel(profile, ordered):
    chain, note, color = PROFILES[profile]
    scale = max(BATCH / med(t, 'settled_s') for t in ordered.values())
    lines, raw = [], []
    base = med(ordered[1], 'settled_s')
    for n, trials in ordered.items():
        elapsed = med(trials, 'settled_s')
        tps = BATCH / elapsed
        low, _, high = sorted(BATCH / r['settled_s'] for r in trials)
        lines.append(f'<div class="reading"><b>{n}</b>{bar(tps, scale)}<b>{num(tps, 1)}</b>'
                     f'<span>{elapsed:.1f} s</span><strong>{base / elapsed:.2f}×</strong>'
                     f'<span class="spread">{low:.1f}–{high:.1f}</span></div>')
        for r in trials:
            sizes = [int(v) for v in r['per_signer'].split()]
            raw.append([n, r['run'], num(r['final']), num(r['admissions_done_s'], 2),
                        num(r['settled_s'], 2), num(BATCH / r['settled_s'], 2), num(r['p99_ms'], 1),
                        f'{min(sizes):,}–{max(sizes):,}'])
    label = f'{chain} · {note}'
    box = (f'<div class="chart {color}"><h3>{label}</h3>'
           '<div class="reading columns"><span>Keys</span><span class="scale">Settled TPS</span>'
           '<span>TPS</span><span>Time</span><span>vs. one</span><span class="spread">TPS range</span></div>'
           + ''.join(lines) + '</div>')
    return box + details(f'Inspect all {len(raw)} runs', table(
        label, ['Addresses', 'Run', 'Settled', 'Admitted by (s)', 'Settled by (s)', 'TPS',
                'Admission p99 (ms)', 'Transfers per address'], raw))


def build_comparison(rows, long):
    count, seconds = (6000, 120) if long else (1500, 30)
    duration, latency = ('last_s', 'admission_p99_ms') if long else ('settled_s', 'p99_ms')
    cards, raw = [], []
    for family, name in [('evm', 'EVM'), ('solana', 'Solana')]:
        part = [r for r in rows if r['family'] == family]
        old, new = [[r for r in part if r['build'] == key] for key in ('main', 'new')]
        require(len(old) == len(new) == 3 and all(
            r['terminal_after_drain' if long else 'final'] == count for r in part), 'single signer')
        a, b = med(old, duration), med(new, duration)
        body = []
        for group, trial, value in [('Main', old, a), ('New', new, b)]:
            body.append(f'<div class="point"><span>{group}</span>{bar(value, max(a, b))}<b>{value:.1f} s</b></div>')
            raw.extend([[name, group, r['run'], num(r['admitted']), num(r['attempted']),
                         num(r['terminal']), num(r[latency]), num(r[duration], 2)] for r in trial])
        late = (f'<br>Final minute · {med(old, "terminal_tps"):.1f} → {med(new, "terminal_tps"):.1f} settled/s'
                if long else '')
        cards.append(f'<article class="card"><h3>{name} <strong>{a / b:.2f}× faster</strong></h3>'
                     f'<p>{count:,} transfers · time to settle</p>{"".join(body)}'
                     f'<p>Admission p99 · {num(med(old, latency))} → {num(med(new, latency))} ms{late}</p></article>')
    return '<div class="duo">' + ''.join(cards) + '</div>' + details('Inspect all 12 runs', table(
        f'Progress at {seconds} seconds and total settlement time',
        ['Chain', 'Build', 'Run', 'Admitted', 'Signed', 'Terminal', 'Admission p99 (ms)', 'Total (s)'], raw))


def rate_reason(row):
    """Explain a recorded miss without changing a verdict using rounded rates."""
    reason = row['reason']
    missed = []
    for key, text in [('busy_drops', 'without a free client slot'),
                      ('dispatch_lag_drops', 'too late to dispatch'), ('failures', 'rejected by HTTP 429')]:
        if row.get(key):
            missed.append(f'{row[key]:,} {text}')
    if missed:
        reason = reason.replace('incomplete admission', ' · '.join(missed))
    if row.get('max_sample_ms', 0) > 250:
        reason = reason.replace('incomplete load observations', f"Sample took {row['max_sample_ms']:,.1f} ms")
    generic = 'late rate or backlog threshold failed'
    if generic not in reason:
        return reason or '—'
    target = row['offered_tps']
    stages = [('admitted_tps', 'admission'), ('attempted_tps', 'signing'),
              ('included_tps', 'inclusion'), ('terminal_tps', 'settlement')]
    below = [stage for key, stage in stages if row[key] < .95 * target - .001]
    parts = []
    if below:
        parts.append('Below 95% on ' + ', '.join(below))
    if row['backlog_change_tps'] > .05 * target + .001:
        parts.append(f"Unfinished work grew by {row['backlog_change_tps']:.2f}/s")
    start, end = row['unsigned_first'], row['unsigned_last']
    if row['unsigned_monotone'] or (row['unsigned_slope_tps'] > .1 and end > start + 1):
        parts.append(f'Unsigned queue grew from {start:,} to {end:,}')
    return reason.replace(generic, ' · '.join(parts)) if parts else reason


def paced_table(rows, title):
    passes = sum(r['qualified'] for r in rows)
    limit = math.ceil(max(max(r['offered_tps'], r['terminal_tps'] or 0) for r in rows) * 1.05 / 10) * 10

    def render(r):
        setting = (f"Window {r['evm_window']:,} · {r['preparation_concurrency']}/{r['broadcast_concurrency']}"
                   if r['chain'] == 'evm' else
                   f"{r['workers']} · {r['solana_poll_s']} s · {r['status_batch_ms']} ms · {r['solana_recipients']} dest.")
        rate = Rate(r['terminal_tps'], r['offered_tps'], limit) if r['terminal_tps'] is not None else '—'
        return [label(r), r['members'], r['offered_tps'], rate,
                'Pass' if r['qualified'] else 'Miss', r['load_s'], num(r['accepted']),
                num(r['scheduled'] - r['accepted']), rate_reason(r), setting, r['run']]
    headers = ['Chain', 'Keys', 'Offer/s', 'Late TPS', 'Check', 'Load (s)', 'Admitted', 'Missed',
               'Reason', 'Settings', 'Run']
    data = [render(r) for r in rows]
    result = (f'<h3>{title} · {passes} of {len(rows)} passed</h3><p class="foot">'
              f'Bars show final decisions per second on a 0–{limit} scale. The dark tick marks the offer. '
              'EVM settings show the window and prepare/send limits. Solana shows workers, polling, '
              'collection time and recipients. Scroll sideways for details.</p>')
    if passes < len(rows):
        result += details('Show missed targets only', table(title + ' · misses', headers,
                                                          [x for x in data if x[4] == 'Miss']))
    return result + table(title + ' · all runs', headers, data)


def paced_archive(pools):
    definitions = [('Rising demand', ('scaled',)), ('Solana at 200/s', ('fixed', 'split')),
                   ('Both chains', ('mixed', 'soak')), ('Stress tests', ('stress',))]
    timed = [r for r in pools if r['mode'] == 'open_loop']
    panels = []
    for title, keys in definitions:
        rows = sorted((r for r in timed if r['workload'] in keys), key=lambda r: (
            r['chain'], r['members'], r['offered_tps'], r['load_s'], r['solana_recipients'] or 0, r['run']))
        panels.append((title, paced_table(rows, title)))
    return tabs('load', 'Earlier paced workloads', panels)


def repeated_offers(rows):
    timed = [r for r in rows if r['mode'] == 'open_loop']
    rates = {k: {} for k in OVERVIEW}
    for r in timed:
        check_profile(r)
        require(r['workload'] in OVERVIEW and r['members'] in SIZES and
                r['load_s'] in (120, 300) and r['scheduled'] == r['load_s'] * r['offered_tps']
                and r['accepted'] + r['drops'] + r['failures'] == r['scheduled']
                and r['journal_rows'] >= 3 * r['accepted']
                and r['audited'] and r['final'] == r['accepted'] and not r['invalid_journal_rows']
                and r['qualified'] == (not r['reason']), 'paced trial')
        if r['qualified']:
            require(r['accepted'] == r['scheduled'] and r['late_window_s'] >= 59
                    and not r['drops'] and not r['failures'] and r['max_dispatch_lag_ms'] <= 50
                    and r['max_sample_ms'] <= 250 and not r['unsigned_monotone']
                    and r['backlog_change_tps'] <= r['offered_tps'] * .05 + .001
                    and not (r['unsigned_slope_tps'] > .1 and r['unsigned_last'] > r['unsigned_first'] + 1)
                    and all(r[k] >= r['offered_tps'] * .95 - .001 for k in
                            ('admitted_tps', 'attempted_tps', 'included_tps', 'terminal_tps')),
                    'qualified rate')
    search = [r for r in timed if r['load_s'] == 120]
    for (k, n, offer), trials in groups(search, 'workload', 'members', 'offered_tps').items():
        require(len(trials) <= 3 and {int(t['run']) for t in trials} == set(range(1, len(trials) + 1)),
                'rate repetitions')
        if len(trials) == 3 and all(t['qualified'] for t in trials):
            rates[k][n] = max(rates[k].get(n, 0), offer)
    return timed, rates


def paced_results(rows):
    """For an adaptive search, validate the choices that led to the long trials."""
    timed, rates = repeated_offers(rows)
    require(all(tuple(g) == SIZES for g in rates.values()), 'missing three-pass rate')
    longer = [r for r in timed if r['load_s'] == 300]
    if longer:
        checks = groups(longer, 'workload', 'members')
        require(set(checks) == {(k, n) for k in rates for n in rates[k]}, 'five-minute follow-ups')
        for (k, n), trials in checks.items():
            # The first control always repeats the selected two-minute offer.
            # A separate, lower offer can only follow a miss.
            require(trials[0]['offered_tps'] == rates[k][n]
                    and all(str(r['run']) == '1' for r in trials)
                    and all(not prev['qualified'] and nxt['offered_tps'] < prev['offered_tps']
                            for prev, nxt in zip(trials, trials[1:])), 'five-minute follow-ups')
    return rates


def longer_checks(rows, anchor='five-minutes'):
    trials = [r for r in rows if r['mode'] == 'open_loop' and r['load_s'] == 300]
    if not trials:
        return ''
    by_size = groups(trials, 'workload', 'members')
    checks = {key: tests[0] for key, tests in by_size.items()}
    values = {k: {n: checks[k, n]['terminal_tps'] for n in SIZES} for k in OVERVIEW}
    followups = []
    for k in OVERVIEW:
        chain, note, _ = PROFILES[k]
        for n in SIZES:
            tests = by_size[k, n]
            if len(tests) > 1:
                last = tests[-1]
                followups.append([f'{chain} · {note}', n, tests[0]['offered_tps'],
                                  last['offered_tps'] if last['qualified'] else '—',
                                  num(last['terminal_tps'], 1) if last['qualified'] else '—'])
    reduced = ''
    charts = overview(values, 'Late / offered TPS', 1, checks)
    if followups:
        last = {key: tests[-1] for key, tests in by_size.items()}
        if all(t['qualified'] for t in last.values()):
            passed = {k: {n: last[k, n]['terminal_tps'] for n in SIZES} for k in OVERVIEW}
            charts = tabs('five', 'Five-minute offers', [
                ('Passing rates', '<p>Each rate passed one five-minute run. Same and Lower compare the offer '
                                  'with the one selected in the two-minute tests.</p>'
                 + overview(passed, 'Late / offered TPS', 1, last, checks)),
                ('Original offers', '<p>Each setup first tried its highest three-pass offer from the two-minute trials.</p>'
                 + charts)])
        reduced = ('<h3 class="longer">Which lower offers passed?</h3>'
                   '<p>For each miss, we stepped down one rate at a time on the same schedule. '
                   'We stopped at the first lower offer that passed one five-minute run.</p>'
                   + table('Separate five-minute trials at lower rates',
                           ['Setup', 'Keys', 'First offer/s', 'Lower offer/s', 'Late TPS'], followups))
    count = sum(r['qualified'] for r in checks.values())
    return (f'<h3 class="longer" id="{anchor}">What held for five minutes?</h3>'
            f'<p>{count} of {len(checks)} setups passed a separate five-minute run at the same offer. '
            'The bars show final-minute settlements per second. These checks did not affect rate selection.</p>'
            + charts
            + reduced + details('Inspect the five-minute checks', paced_table(trials, 'Five-minute checks')))


def paced_comparison(rows, anchor='five-minutes'):
    rates = paced_results(rows)
    options, measured = [], {}
    for k in OVERVIEW:
        chain, note, _ = PROFILES[k]
        trials = sorted((r for r in rows if r['workload'] == k and r['mode'] == 'open_loop'
                         and r['load_s'] == 120),
                        key=lambda r: (r['members'], r['offered_tps'], r['run']))
        measured[k] = {}
        for n, offer in rates[k].items():
            selected = [r for r in trials if r['members'] == n and r['offered_tps'] == offer]
            measured[k][n] = med(selected, 'terminal_tps')
        options.append((f"{chain} · {note.split()[0]}", paced_table(trials, f'{chain} · {note}')))
    selector = tabs('metric', 'Paced throughput', [
        ('Measured late TPS', overview(measured, 'Late TPS', 1)),
        ('Offered TPS', overview(rates, 'Offered TPS', 0))])
    return (selector
            + '<p>Both views use the highest offer tested here that passed three out of three two-minute trials. '
              'Measured late TPS is the median of the three final-minute rates. Offered TPS is the scheduled rate. '
              'We stopped testing a rate after its first miss. Different groups tried different rates.</p>'
            + details('Inspect the two-minute trials', tabs('pressure', 'Rate checks by setting', options))
            + longer_checks(rows, anchor))


def batch_changes(original, values):
    earlier = batches(original)
    rows = []
    for k in OVERVIEW:
        chain, note, _ = PROFILES[k]
        require(tuple(earlier.get(k, {})) == SIZES, 'earlier batch coverage')
        for n in SIZES:
            old = BATCH / med(earlier[k][n], 'settled_s')
            new = values[k][n]
            rows.append([f'{chain} · {note}', n, num(old, 1), num(new, 1), f'{100 * (new / old - 1):+.1f}%'])
    return details('Compare the same batches before and after review',
                   '<p>We used the same settings on the same machine at different times. '
                   'The changes include variation between runs. Both builds already had signer pools.</p>'
                   + table('Batch settlement rates in transfers per second',
                           ['Setup', 'Keys', 'Earlier · bd59900', 'Repeat · d510772', 'Change'], rows))


def confirmed_offers(repeat, followups):
    """Only count an offer with four clean runs at exactly the same settings."""
    require(all(r['mode'] == 'open_loop' and r['order'] == i
                for i, r in enumerate(followups, len(repeat) + 1)), 'follow-up order')
    trials, _ = repeated_offers(repeat + followups)
    confirmed = {}
    for (k, n, offer), group in groups(trials, 'workload', 'members', 'offered_tps').items():
        holds = [r for r in group if r['load_s'] == 300]
        require(len(holds) <= 1 and all(str(r['run']) == '1' for r in holds), 'independent hold')
        if len(group) == 4 and holds and all(r['qualified'] for r in group):
            confirmed[k, n] = max(confirmed.get((k, n), 0), offer)
    return confirmed


def confirmation_table(repeat, followups):
    passed = confirmed_offers(repeat, followups)
    rows = [[f'{PROFILES[k][0]} · {PROFILES[k][1]}', *(passed.get((k, n), '—') for n in SIZES)]
            for k in OVERVIEW]
    return ('<h3 class="longer">Which offers passed four checks?</h3>'
            '<p>These offers passed three two-minute trials and one five-minute trial at identical settings. '
            f'We added {len(followups)} trials to fill gaps in the fixed schedule, stepping down after a miss. '
            'The dash means no offer met all four checks. These offers describe the tested workload on this host.</p>'
            + table('Confirmed requests per second', ['Setup', '1 address', '5', '10', '256'], rows)
            + details('Inspect the additional trials', paced_table(followups, 'Additional trials')))


# These fields identify a run other than the elapsed dispatch time of a fixed batch.
CONTROLS = ('workload', 'mode', 'chain', 'members', 'workers', 'run', 'queue_poll_ms',
            'preparation_concurrency', 'broadcast_concurrency', 'evm_window',
            'solana_poll_s', 'status_batch_ms', 'solana_recipients', 'scheduled', 'offered_tps')


def mixed_results(pools, latest):
    """Keep shared-server experiments separate from the single-chain search."""
    original = [r for r in pools if r['workload'] in ('mixed', 'soak')]
    require(len(original) == len(latest) == 6, 'mixed trial count')
    for first, r in zip(original, latest):
        context = f"mixed run {first['run']} / {first['chain']}"
        counts = list(map(int, r['per_signer'].split()))
        require(all(first[k] == r[k] for k in CONTROLS) and first['load_s'] == r['load_s']
                and len(counts) == r['members'] and min(counts) > 0
                and r['accepted'] + r['drops'] + r['failures'] == r['scheduled']
                and r['accepted'] == r['final'] == sum(counts) and r['audited']
                and r['journal_rows'] >= 3 * r['final'] and not r['invalid_journal_rows']
                and r['qualified'] == (not r['reason']), context)
    return ('<h3 class="longer" id="mixed">What if both chains share one server?</h3>'
            '<p>One client offered the same rate to each chain, sharing 64 submission slots. '
            'Each chain used 180 workers. The first two pairs ran for five minutes and the '
            'last pair ran for one hour. Each bar shows the final minute on one chain.</p>'
            + paced_table(latest, 'Both chains · updated engine'))


def repeat_comparison(original, repeat):
    """Compare fixed offers without selecting new ones or dropping missed trials."""
    require(len(repeat) == len(original), 'repeated trial count')
    matched = {}
    for index, (first, trial) in enumerate(zip(original, repeat), 1):
        require(first['order'] == trial['order'] == index
                and all(first[k] == trial[k] for k in CONTROLS)
                and (trial['mode'] == 'batch' or first['load_s'] == trial['load_s']),
                f'repeated trial {index}')
        if first['mode'] == 'open_loop' and first['load_s'] == 300 and first['qualified']:
            key = first['workload'], first['members']
            require(key not in matched, 'one reference offer per setup')
            matched[key] = trial
    require(set(matched) == {(k, n) for k in OVERVIEW for n in SIZES}, 'matched five-minute offers')
    timed, rates = repeated_offers(repeat)
    values = {k: {n: matched[k, n]['terminal_tps'] for n in SIZES} for k in OVERVIEW}
    passes = sum(r['qualified'] for r in matched.values())
    summary = []
    for k in OVERVIEW:
        chain, note, _ = PROFILES[k]
        for n in SIZES:
            tests = [r for r in timed if r['workload'] == k and r['members'] == n]
            long = [r['offered_tps'] for r in tests if r['load_s'] == 300 and r['qualified']]
            summary.append([f'{chain} · {note}', n, rates[k].get(n, '—'), max(long, default='—'),
                            f"{sum(r['qualified'] for r in tests)} / {len(tests)}"])
    return ('<h3 class="longer" id="five-minutes">Did the same five-minute offers hold?</h3>'
            f'<p>{passes} of {len(matched)} setups passed again at the rate that passed on the earlier build. '
            'The bars show the new final-minute rate. A miss can reflect client lag or backlog growth even '
            'when the bar reaches the tick.</p>'
            + overview(values, 'Late / offered TPS', 1, matched)
            + '<h3 class="longer">Which offers passed on the fixed schedule?</h3>'
              '<p>This comparison excludes follow-ups. We repeated every earlier offer, including misses. '
              'Each column shows the '
              'highest tested offer that passed all three two-minute trials or one five-minute trial. '
              'A dash means no offer met that test. These are independent checks at a limited '
              'set of rates. The last column counts individual passes across both durations.</p>'
            + table('Passing offers in requests per second',
                    ['Setup', 'Keys', '2 min × 3', '5 min × 1', 'All passes'], summary)
            + details('Inspect every repeated offer', paced_table(timed, 'Repeated trials')))


def burst_comparison(sized, width):
    """Keep missed deadlines visible. Never estimate a median from surviving repetitions."""
    rows = [r for r in sized if r['mode'] == 'batch'] + width
    by_setting = groups(rows, 'preparation_concurrency', 'evm_window')
    require(set(by_setting) == {(c, w) for c in (1, 2, 4, 32) for w in (50, 1024)}, 'worker settings')
    results, misses = [], []
    for (limit, window), trials in by_setting.items():
        context = f'256-worker burst, concurrency {limit}, window {window}'
        require(len(trials) == 3 and {r['run'] for r in trials} == {'1', '2', '3'}, context)
        passed = []
        for r in trials:
            require(r['mode'] == 'batch' and r['chain'] == 'evm' and r['members'] == r['workers'] == 256
                    and r['broadcast_concurrency'] == limit and r['queue_poll_ms'] == 100
                    and r['scheduled'] == r['accepted'] == BATCH and r['invalid_journal_rows'] == 0, context)
            if r['audited'] is False:
                require(r['qualified'] is False and 0 <= r['final'] < BATCH and 'deadline' in r['reason']
                        and r['total_tps'] is None and r['settled_s'] is None and not r['per_signer'], context)
                misses.append([limit, num(window), r['run'], num(r['accepted']), num(r['final']),
                               num(BATCH - r['final'])])
                continue
            check_profile(r, evm_workers=256, evm_concurrency=limit)
            require(r['audited'] is True and r['final'] == BATCH and r['journal_rows'] >= 3 * BATCH
                    and r['settled_s'] and r['settled_s'] > 0 and r['total_tps']
                    and abs(BATCH / r['settled_s'] - r['total_tps']) < .002, context)
            passed.append(r)
        speed = num(BATCH / med(passed, 'settled_s'), 1) if len(passed) == 3 else '—'
        results.append([limit, num(window), f'{len(passed)} / 3', speed])
    detail = table('Batches still unfinished at the deadline',
                   ['Limit', 'Window', 'Run', 'Accepted', 'Final', 'Unresolved'], misses) if misses else ''
    return ('<h3 class="longer" id="workers">What if all 256 EVM senders have a worker?</h3>'
            '<p>The headline comparison uses 100 EVM workers. In this separate test we used 256 and '
            'varied the per-worker limit for preparation and broadcast. All batches admitted 12,800 transfers. '
            f'<b>{len(misses)} of {len(rows)} batches exceeded the 480-second drain deadline.</b> '
            'A dash means we could not verify all three runs. No rate is reported for that setting.</p>'
            + table('Batches with 256 senders and 256 workers',
                    ['Limit per worker', 'Window per sender', 'Audited', 'Median TPS'], results) + detail)



def report(source):
    pools = source['pools']
    old = batches(pools)
    extra = source.get('signers', [])
    require('signers' not in source or extra, 'empty signer comparison')
    repeat = source.get('repeat')
    if 'repeat' in source:
        require(repeat and extra, 'repeat and original results')
    if 'confirm' in source:
        require(repeat and source['confirm'], 'follow-up results')
    current = batches(repeat or extra) if extra else old
    series = OVERVIEW if extra else ('fixed', 'wide', 'solbatch')
    if extra:
        require(set(current) == set(series) and all(tuple(current[k]) == SIZES for k in series)
                and all(r['mode'] in ('batch', 'open_loop') for r in extra), 'signer coverage')
    values = {k: {n: BATCH / med(group, 'settled_s') for n, group in current[k].items()} for k in series}
    headline = overview(values, 'Settled TPS', 1)
    a, b = values['fixed'][1], values['wide'][1]
    high = max(current['fixed'])
    c = values['fixed'][high]
    d, e = values['solbatch'][1], values['solbatch'][high]
    if extra:
        evm = (f'At the default window, ten senders delivered {values["fixed"][10] / a:.2f}× the rate of one. '
               f'Widening the window raised one sender from {a:.1f} to {b:.1f} TPS. '
               'Check how many pending transactions your RPC allows per sender.')
        tuned = values['solbatch'].values()
        solana = (f'With one payer, changing the worker and polling settings raised throughput from '
                  f'{values["standard"][1]:.1f} to {d:.1f} TPS. The four tuned pools ranged from '
                  f'{min(tuned):.1f} to {max(tuned):.1f} TPS with a shared recipient.')
    else:
        evm = (f'Increasing the per-address nonce window from 50 to 1,024 took one sender from {a:.1f} '
               f'to {b:.1f} TPS. With the default window, {high} senders reached {c:.1f} TPS.')
        solana = (f'With tuned settings, one fee payer reached {d:.1f} TPS and {high} reached {e:.1f}. '
                  'Payers share the validator, storage and a writable recipient. Each transfer waits for finalized status.')
    panels = [('EVM · 50', 'fixed'), ('EVM · 1,024', 'wide'),
              ('Solana · default', 'standard'), ('Solana · tuned', 'solbatch')]
    original = [x for x in panels if x[1] != 'standard'] + [('EVM · 16', 'narrow'), ('Solana · 16 recipients', 'solmany')]
    other = tabs('earlier', 'Earlier batch settings', [(name, workload_panel(k, old[k])) for name, k in original])
    base = tabs('duration', 'Scheduled load duration', [
        ('2 minutes', build_comparison(source['steady'], True)),
        ('30 seconds', build_comparison(source['single'], False))])
    focus, traffic, audit = other, '', ''
    if extra:
        focus = tabs('work', 'Batch settings', [(name, workload_panel(k, current[k])) for name, k in panels])
        if repeat:
            focus += batch_changes(extra, values)
            if 'sized' in source or 'width' in source:
                require(source.get('sized') and source.get('width'), 'complete worker comparison')
                focus += burst_comparison(source['sized'], source['width'])
            previous = paced_comparison(extra, anchor='earlier-five-minutes')
            traffic = repeat_comparison(extra, repeat)
            if 'confirm' in source:
                traffic = confirmation_table(repeat, source['confirm']) + traffic
            if 'mixed' in source:
                traffic += mixed_results(pools, source['mixed'])
            traffic += details('Earlier rate search · bd59900', previous)
        elif any(r['mode'] == 'open_loop' for r in extra):
            traffic = paced_comparison(extra)
        focus += details('Earlier experiments with 1, 2, 4, 8 and 16 addresses', other)
        latest = repeat or extra
        audit = (f"<p>The fixed 1, 5, 10 and 256 address comparison covers {len(latest)} trials. "
                 f"Of {sum(r['scheduled'] for r in latest):,} scheduled transfers, "
                 f"{sum(r['accepted'] for r in latest):,} were admitted. Every admitted transfer passed "
                 f"the settlement audit. The benchmark checked {sum(r['journal_rows'] for r in latest):,} journal rows "
                 "without a forbidden transition.</p>")
    total = sum(r['accepted'] for r in pools)
    missed = sum(r['scheduled'] - r['accepted'] for r in pools)
    paced = [r for r in pools if r['mode'] == 'open_loop']
    worker_link = '<a href="#workers">256 workers</a>' if repeat and source.get('sized') else ''
    mixed_link = '<a href="#mixed">Both chains</a>' if repeat and source.get('mixed') else ''
    long_link = ('<a href="#five-minutes">Five-minute checks</a>'
                 if any(r['mode'] == 'open_loop' and r['load_s'] == 300 for r in extra) else '')
    require(all(r['audited'] and r['accepted'] == r['final'] and not r['invalid_journal_rows']
                for r in pools), 'pool settlement')
    build = 'd510772' if repeat else 'bd59900'
    body = f'''<section id="overview">
<div class="eyebrow">Local validators · Native transfers · {build}</div>
<h1>Throughput by signer count</h1>
<p class="lead">One shard is one funded address. Each bar shows the median of three batches of 12,800 transfers.
Settled TPS counts transfers per second from the first request through the last outcome.</p>
{headline}
<div class="explain"><p><b>EVM</b> {evm}</p><p><b>Solana</b> {solana}</p></div>
<p class="foot">These EVM results use 100 workers. A pool supports up to 256 addresses per chain. A larger pool does not guarantee more throughput.
These local batch averages cannot establish a sustained rate on a public chain.</p>
<nav aria-label="Report sections"><a href="#batches">Batch results</a>{worker_link}
<a href="#traffic">Paced traffic</a>{long_link}{mixed_link}<a href="#baseline">Previous build</a><a href="#method">Methods</a></nav>
</section>
<section id="batches"><div class="eyebrow">Equal work</div><h2>How much does each address add?</h2>
<p>Compare medians and the range across three runs. Each chart starts at zero and scales to its fastest pool.
Use the same nonce window when comparing EVM address counts.</p>
{focus}</section>
<section id="traffic"><div class="eyebrow">Paced traffic</div><h2>Which rates held under load?</h2>
<p>These tests schedule a fixed number of requests each second. Late TPS counts final decisions per second during the last minute of traffic.
Earlier work can finish in that minute, briefly pushing settlements above the offer. A run can settle every request later and still miss the target.</p>
{traffic}
<p class="note">In the earlier tests, eight EVM senders sustained 240/s for five minutes in all three runs.
Four Solana payers at the tuned settings sustained 300/s for two minutes in all three runs.</p>
{details('How a rate qualifies', '<p>Every transfer must be admitted and audited. Each of admission, signing, inclusion and terminal decisions must keep up with at least 95% of the offer. Growth of unfinished work may not exceed 5% of the offer. A steadily rising unsigned backlog, or a trend above 0.1/s with net growth above one, fails. Starts over 50 ms late, missing samples, reads over 250 ms or gaps over two seconds also fail. The final window must cover at least 59 seconds. The client never retries a skipped request.</p>')}
{paced_archive(pools)}</section>
<section id="baseline"><div class="eyebrow">One fixed signer</div><h2>What changed from main?</h2>
<p>Both builds received 50 requests/s per chain on their original endpoints. Bars show median time to finish, including drain.
Shorter is faster. Admission p99 includes the wait for a client thread.</p>{base}
<p class="foot">Both drivers poll every five seconds during drain. The EVM driver advances additional blocks during drain.
These comparisons use aggregate checks and a different client from the pool trials.</p></section>
<section id="method"><div class="eyebrow">Methods and limits</div><h2>What was verified?</h2>
{audit}
<p>The original {len(pools)} pool results include {total:,} admitted transfers. All passed the settlement audit.
The client had no free slot for {missed:,} arrivals.
{sum(r['qualified'] for r in paced)} of {len(paced)} paced checks qualified, including stress tests.
An earlier hour-long run lacked RPC history and was excluded. Its repeat passed the audit and missed the rate target.</p>
<p>Each pool audit checks the signer, request, signed bytes, on-chain result, fees and balances. One Apple M4 hosted
the client, Engine, Redis with AOF always, SQLite FULL and the active node. EVM used Anvil with one-second blocks and
depth two. Solana used Agave at finalized commitment. Batch tests used up to 64 clients, one shared recipient unless
specified and 100 EVM workers except in the separate 256-worker test. Solana defaults use 100 workers, one-second polling and 5 ms status collection.
Tuned Solana uses 256 workers, five-second polling and 25 ms status collection.</p>
<p>Formal verification covers finite protocol models and selected Rust properties. A single journal owner, reliable storage,
cryptography and a trustworthy RPC remain assumptions. These measurements do not establish mainnet capacity.</p></section>'''
    raw = json.dumps(source, allow_nan=False, ensure_ascii=False, separators=(',', ':')).replace('<', r'\u003c')
    css = (HERE / 'report.css').read_text(encoding='utf-8')
    dates = '14–16 Dec 2026 UTC' if repeat else ('14–15 Dec 2026 UTC' if traffic else '14 Dec 2026 UTC')
    return f'''<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'">
<title>Engine Core | Local throughput by signer count</title><style>{css}</style></head><body>
<header><div class="brand"><svg width="32" height="32" viewBox="0 0 32 32" aria-hidden="true">
<rect width="32" height="32" rx="8" fill="#112f3d"/><path d="M7 9h18M7 16h11M7 23h15" stroke="#9eead4" stroke-width="3" stroke-linecap="round"/></svg>
Engine Core</div><span>Benchmark report <span class="date">{dates}</span></span></header>
<main>{body}</main><footer>Engine Core · Local measurements · Apple M4<br>
Main <code>002440f</code> · Signer comparison <code>{build}</code> · Tables in <code>docs/benchmarks/</code>
<br>All charts and tables are stored in this file. No JavaScript or network access required.</footer>
<script type="application/json" id="data">{raw}</script></body></html>\n'''


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('output', type=Path, nargs='?', help='new .html file (default: temporary directory)')
    path = parser.parse_args(argv).output
    if path and path.suffix.lower() != '.html':
        parser.error('Specify a .html file')
    try:
        html = report({key: load(key) for key in ('single', 'steady', 'pools', 'signers', 'repeat', 'confirm', 'sized', 'width', 'mixed')})
    except (OSError, ValueError) as error:
        parser.error(str(error))
    if not path:
        path = Path(mkdtemp(prefix='engine-results-')) / 'engine-core-results.html'
    try:
        with path.open('x', encoding='utf-8') as f:
            f.write(html)
    except OSError as error:
        parser.error(str(error))
    print(path.resolve())


if __name__ == '__main__':
    main()
