"""Render the measured settings and every attempted run into a single offline page."""
from html import escape
from pathlib import Path
import math

from benchmarks.report import Rate, bar, num, table
from benchmarks.tuning import Setting


def rate_chart(runs, scale, chosen):
    """Keep the comparison in view even when the detailed table needs scrolling."""
    measured = [r for r in runs if r['late_tps'] is not None]
    if not measured:
        return ''
    if chosen:
        title = 'Final-minute settlements/s'
        rows = [r for r in measured if r['raw'] in chosen['trials']]
        detail = f"The median was {num(chosen['median_late_tps'], 1)}/s."
    else:
        title, rows = 'Recent final-minute settlements/s', measured[-3:]
        detail = 'See the table below for the verdict on each configuration.'
    steps = []
    for r in rows:
        if chosen:
            label = f"{escape(r['phase'].capitalize())} · {r['seconds']}s"
        else:
            outcome = '<small class="pass">Passed</small>' if r['passed'] else '<small class="miss">Missed</small>'
            label = f"#{runs.index(r) + 1} · {r['offered_tps']}/s{outcome}"
        steps.append(f"""<div class="point"><span>{label}</span>
            {bar(r['late_tps'], scale, r['offered_tps'])}<b>{num(r['late_tps'], 1)}</b></div>""")
    return f"""<article class="card blue"><h3>{title}</h3>{''.join(steps)}
<p>The dark tick marks the offered rate. Settlements above it include earlier arrivals. {detail}</p></article>"""


def render(summary):
    profile = summary['profile']
    runs = summary['trials']
    chosen = summary['recommendation']
    limit = max([max(r['late_tps'] or 0, r['offered_tps'] or 0) for r in runs] or [0])
    scale = max(10, math.ceil(limit / 10) * 10)
    network = escape(profile['target'])
    method = (f"Anvil · {profile['block_seconds']:g}s blocks ({profile['cadence_source']}) · "
              f"{profile['gas_limit']:,} gas · depth {profile['depth']}" if 'chain_id' in profile else
              f"Agave · finalized · writable destinations {profile['solana_recipients']}")
    delay = profile['rpc_delay_ms']
    if delay is not None:
        method += f' · {delay}ms per local HTTP request'
    if profile['probe']:
        method += ' · calibrated from read-only RPC calls'
    if summary['max_p99_ms']:
        method += f" · admission p99 limit {summary['max_p99_ms']:,} ms"
    if summary['max_rpc_rps']:
        method += f" · RPC limit {summary['max_rpc_rps']:,} calls/s"

    if summary['status'] in ('running', 'aborted'):
        if summary['status'] == 'running':
            title, verdict = 'Testing configurations', 'Search in progress'
            why = 'Refresh this page after each trial. A recommendation needs three independent passes.'
        else:
            title, verdict = 'Search stopped', 'No settings issued'
            why = summary.get('error_reason', f"Stopped by {summary['error']}.")
            if summary.get('pending_audit'):
                why += f" The unconfirmed run in {summary['pending_audit']} is excluded from the chart."
        body = f'<p class="lead">{escape(why)}</p>'
    elif chosen:
        setting = Setting(**chosen['setting'])
        what = 'EVM sender' if setting.window else 'Solana payer'
        title = f"{setting.members} {what}{'s' if setting.members != 1 else ''} at {chosen['offered_tps']:,} TPS"
        verdict = 'Confirmed in three local runs'
        env = '\n'.join(f'{k}={v}' for k, v in chosen['environment'].items())
        body = f"""<p class="lead">{setting.label()} · worst admission p99 {num(chosen['worst_admission_p99_ms'], 1)} ms</p>
<div class="duo">{rate_chart(runs, scale, chosen)}
<article class="card"><h3>Queue settings</h3><pre>{escape(env)}</pre>
<p>Review <code>recommendation.env</code> before deployment. These settings affect the entire process.</p></article></div>"""
    elif summary['status'] == 'smoke':
        title, verdict = 'Local setup works', 'Smoke test'
        body = '<p>One audited batch. Run without <code>--smoke</code> for a recommendation.</p>'
    else:
        title, verdict = 'No confirmed configuration', 'No settings issued'
        why = summary.get('constraint') or 'Check the missed trials below before trying a lower rate or a wider search.'
        body = f'<p class="lead">{escape(why)}</p>'

    if not chosen:
        body += rate_chart(runs, scale, None)
    rows = []
    for r in runs:
        rate = (Rate(r['late_tps'], offer=r['offered_tps'], limit=scale)
                if r['late_tps'] is not None else '—')
        rows.append([r['phase'].capitalize(), Setting(**r['setting']).label(), num(r['seconds']),
                     num(r['offered_tps']), rate, f"{r['accepted']:,}/{r['scheduled']:,}",
                     num(r['p99_ms'], 1), num(r['peak_rpc_rps']),
                     'Passed' if r['passed'] else 'Missed · ' + ', '.join(r['reasons']), r['raw']])
    headings = ['Stage', 'Configuration', 'Seconds', 'Offer/s', 'Last minute/s', 'Settled / scheduled',
                'p99 ms', 'Peak RPC/s', 'Result', 'Evidence']
    charts = table('All local trials, including failed offers', headings, rows) if rows else ''
    mobile = ''.join(f'td:nth-child({i})::before{{content:"{h}"}}' for i, h in enumerate(headings, 1))
    misses = ''.join(f'tbody tr:nth-child({i}) td:nth-child(9){{color:var(--clay)}}'
                     for i, row in enumerate(runs, 1) if not row['passed'])
    info = ('No transfers were submitted. None of the requested offers fit this profile.'
            if summary.get('constraint') else 'No audited trial is available yet.')
    if rows:
        info = (f"Signed transfers ran on a disposable {escape(profile['execution_chain'])} validator. "
                "Confirm your provider limits before using these settings.")
    if summary['status'] == 'smoke':
        details = '<p>A smoke test checks settlement only. The timed rate columns do not apply.</p>'
    else:
        details = f"""<p>Each bar starts at zero. The shared scale ends at {scale:,} TPS. Admission p99 includes the client wait.
Peak RPC counts individual Engine methods in a sliding second when metering is enabled.</p>
<p>A pass requires every transfer to settle, each stage to reach 95% of the offer in the last minute,
bounded backlogs and complete observations. Draining after the load ends cannot rescue a missed rate.</p>"""
    trials = f'<section><h2>Trials</h2>{charts}{details}</section>' if rows else ''
    binary = f" · Binary {summary['engine_sha256'][:12]}" if summary['engine_sha256'] else ''
    css = Path(__file__).with_name('report.css').read_text(encoding='utf-8')
    return f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'">
<title>Engine Core | Tuning {network}</title><style>{css}
h1{{text-wrap:balance}}
.lead+.card{{margin-top:18px}}
.track path{{vector-effect:non-scaling-stroke}}
.pass,td:nth-child(9){{color:var(--teal)}}.miss{{color:var(--clay)}}
.card .point,.duo .point{{grid-template-columns:7rem minmax(30px,1fr) 4rem}}
.lead+.card p:last-child{{margin:18px 0 0}}
pre{{white-space:pre-wrap;overflow-wrap:anywhere;font-size:.83rem}}
td,th{{padding:9px 8px}}
td:nth-child(2),th:nth-child(2),th:nth-child(9){{text-align:left}}
td:nth-child(2),td:nth-child(9){{white-space:normal;min-width:8rem}}
{misses}
.measurement{{grid-template-columns:4rem 3.3rem}}
@media screen and (max-width:1140px){{
.scroll{{max-height:none;border:0;background:none}}
table,tbody{{display:block}}thead{{position:absolute;clip-path:inset(50%);width:1px;height:1px;overflow:hidden}}
tr{{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,22rem),1fr));padding:10px 14px;
border:1px solid var(--line);border-radius:12px;background:var(--panel);margin-bottom:12px;column-gap:24px}}
td,td:nth-child(n){{display:flex;align-items:center;justify-content:space-between;gap:10px;text-align:right;
min-width:0;padding:5px 0;white-space:normal;border:0;overflow-wrap:anywhere}}
td::before{{color:var(--sub);text-align:left;font-weight:600;min-width:5rem}}{mobile}
.measurement{{flex-shrink:0}}
}}
@media screen and (max-width:460px){{pre{{font-size:.75rem}}}}
@media print{{.scroll{{display:block;max-height:none;overflow:visible}}
table{{font-size:.68rem}}td,th{{white-space:normal;overflow-wrap:anywhere;padding:3px}}
.measurement{{display:block}}td:nth-child(2),td:nth-child(9){{min-width:0}}}}</style></head>
<body><header><div class="brand">Engine Core</div><span>Pool tuning · {network}</span></header>
<main><section><div class="eyebrow">{verdict}</div><h1>{title}</h1>{body}
<p class="note">{method} · {summary['clients']} client slots. {info}</p>
</section>{trials}</main>
<footer>Engine Core · {escape(summary['started'])}{binary}</footer></body></html>
"""
