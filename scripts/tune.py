#!/usr/bin/env python3
"""Find a signer pool and queue settings for one chain using local signed transfers.

Specify --target-tps for the smallest tested setup or omit it for a rate search.
Trials always run on disposable validators. Only --probe-rpc reads a remote endpoint.
"""
import argparse
from dataclasses import asdict
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import signal
from statistics import median
import subprocess
import sys
import tempfile

from benchmarks.tuning import (CADENCE, EVM_STAGE_BUDGET, Invalid, capacity_hint, idle_offers,
                               network, probe, search, settings, skip_reason)
from capacity_campaign import SOLANA_LEDGER_SHRED_LIMIT, private_json, rate_assessment
from pool_benchmark import qualification_failures, trial
from pool_fixture import DEFAULT_GAS_LIMIT, build_binaries, local_fixture, preflight


def arguments(argv=None):
    p = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    p.add_argument('--chain', choices=['evm', 'solana'], required=True)
    p.add_argument('--chain-id', required=True, help='e.g. 8453 or solana:devnet')
    mode = p.add_mutually_exclusive_group()
    mode.add_argument('--plan', action='store_true', help='show settings without network, builds or writes')
    mode.add_argument('--smoke', action='store_true', help='audit one small batch without making a recommendation')
    load = p.add_mutually_exclusive_group()
    load.add_argument('--target-tps', type=int, help='require this offer, no slower fallback')
    load.add_argument('--rates', nargs='+', type=int, help='ascending offers in TPS (1–2,000)')
    p.add_argument('--signers', type=int, nargs='+', default=[1, 2, 5, 10], help='pool sizes to try, 1–256')
    p.add_argument('--workers', type=int, nargs='+',
                   help='executor counts 1–1000. EVM defaults to max(100, signers), Solana to 100 256')
    p.add_argument('--clients', type=int, default=64, help='concurrent submissions, 1–256')
    p.add_argument('--seconds', type=int, default=120, help='seconds per screen and repeat, 90–900 (default 120)')
    p.add_argument('--hold-seconds', type=int, help='seconds for the last check (default at least 300)')
    p.add_argument('--drain-seconds', type=int, default=480)
    p.add_argument('--max-trials', type=int, default=48, help='stop without settings when exhausted')
    p.add_argument('--max-p99-ms', type=int, help='maximum admission p99, including client wait')
    p.add_argument('--max-rpc-rps', type=int, help='reject runs above this peak Engine RPC method count per second')
    rpc = p.add_mutually_exclusive_group()
    rpc.add_argument('--probe-rpc', action='store_true', help='calibrate from ENGINE_TUNE_RPC_URL (read only)')
    rpc.add_argument('--rpc-delay-ms', type=int, help='simulate extra HTTP round trip time locally')
    evm = p.add_argument_group('EVM')
    evm.add_argument('--windows', type=int, nargs='+', help='pending per sender, default 50 256 1024')
    evm.add_argument('--max-window', type=int, help='cap all windows at the provider limit, 1–4096')
    evm.add_argument('--concurrency', type=int, nargs='+',
                     help=f'EVM preparation and broadcast limits per worker, 1–128 '
                          f'(start at {EVM_STAGE_BUDGET} divided by signer count, rounded down and capped '
                          'at 32, then try 1 if the initial limit was below 32)')
    evm.add_argument('--block-seconds', type=float, help='override simulated block time, 0.01–60')
    evm.add_argument('--gas-limit', type=int, help='override simulated block gas limit')
    evm.add_argument('--depth', type=int, help='local confirmation depth (default 2)')
    sol = p.add_argument_group('Solana')
    sol.add_argument('--solana-recipients', type=int, help='independent writable destinations, default 1')
    p.add_argument('--out', type=Path, help='new output directory (default a fresh temporary directory)')
    p.add_argument('--bin-dir', type=Path, help='use prebuilt binaries instead of building release')
    p.add_argument('--solana-bin-dir', type=Path, default=os.environ.get('SOLANA_BIN_DIR') or None)
    args = p.parse_args(argv)
    try:
        args.target = network(args.chain, args.chain_id)
    except Invalid as e:
        p.error(str(e))
    if args.chain == 'solana':
        if any(x is not None for x in (args.windows, args.max_window, args.concurrency,
                                       args.gas_limit, args.depth, args.block_seconds)):
            p.error('Use EVM windows and block settings only with --chain evm')
        args.workers = args.workers or [100, 256]
    elif args.solana_recipients is not None:
        p.error('Use --solana-recipients only with --chain solana')
    if args.smoke and any(x is not None for x in (args.rates, args.target_tps, args.max_p99_ms, args.max_rpc_rps)):
        p.error('--smoke audits a fixed batch and takes no throughput or latency budget')
    args.rates = ([args.target_tps] if args.target_tps is not None else
                  args.rates or [5, 10, 25, 50, 100, 150, 200, 250, 300, 350, 400])
    if args.hold_seconds is None:
        args.hold_seconds = max(300, args.seconds)
    for name, lo, hi in [('seconds', 90, 900), ('hold_seconds', args.seconds, 1800),
                         ('drain_seconds', 10, 3600), ('max_trials', 3, 200),
                         ('clients', 1, 256), ('rpc_delay_ms', 0, 5000),
                         ('max_rpc_rps', 1, 1_000_000), ('max_p99_ms', 1, 60000),
                         ('max_window', 1, 4096), ('block_seconds', .01, 60),
                         ('depth', 1, 256), ('gas_limit', 21000, 2**64 - 1),
                         ('solana_recipients', 1, 64)]:
        v = getattr(args, name)
        if v is not None and not lo <= v <= hi:
            p.error(f"--{name.replace('_', '-')} must be between {lo} and {hi}")
    for name, hi in [('rates', 2000), ('workers', 1000), ('windows', 4096),
                     ('concurrency', 128), ('signers', 256)]:
        values = getattr(args, name)
        if values and (len(values) > 32 or not 1 <= min(values) <= max(values) <= hi
                       or values != sorted(set(values))):
            p.error(f'Choose up to 32 distinct ascending {name} between 1 and {hi}')
    if args.hold_seconds * max(args.rates) > 500_000 and not args.smoke:
        p.error('Reduce rates or duration to at most 500,000 transfers per trial')
    return args


def chain_profile(args, observed=None):
    sample = observed or {}
    local = args.target if args.chain == 'evm' else 'solana:local'
    delay = sample.get('delay_ms', args.rpc_delay_ms)
    if args.max_rpc_rps and delay is None:
        delay = 0
    profile = dict(target=args.target, execution_chain=local, probe=observed, rpc_delay_ms=delay)
    if args.chain == 'evm':
        number = int(args.target.split(':')[1])
        seconds = args.block_seconds or sample.get('block_seconds') or CADENCE.get(number, 1)
        origin = ('manual' if args.block_seconds else 'RPC sample' if observed else
                  'preset' if number in CADENCE else 'generic simulation')
        depth = args.depth or 2
        profile.update(chain_id=number, block_seconds=seconds, cadence_source=origin, depth=depth,
                       gas_limit=args.gas_limit or sample.get('gas_limit', DEFAULT_GAS_LIMIT))
        warmup = math.ceil((depth + 2) * seconds)
        if not args.smoke and not (args.plan and args.probe_rpc) and args.seconds < 60 + warmup:
            if 60 + warmup > 900:
                raise Invalid('This block interval and depth exceed the 900-second screen limit.')
            raise Invalid(f'Allow for block depth before measuring. Use --seconds {60 + warmup} or more.')
    else:
        profile.update(solana_recipients=args.solana_recipients or 1, commitment='finalized')
    if not args.smoke:
        if skipped := idle_offers(args, profile):
            profile['idle_offers'] = skipped
    return profile


def local_trial(args, binaries, profile, setting, rate, seconds):
    options = dict(workers=setting.workers, queue_poll_ms=100, rpc_delay_ms=profile['rpc_delay_ms'])
    if args.chain == 'evm':
        options.update(window=setting.window, evm_chain_id=profile['chain_id'], gas_limit=profile['gas_limit'],
                       preparation_concurrency=setting.concurrency, broadcast_concurrency=setting.concurrency,
                       block_seconds=profile['block_seconds'], depth=profile['depth'])
    else:
        options.update(poll_seconds=setting.poll_seconds, status_batch_ms=setting.status_batch_ms,
                       solana_recipients=profile['solana_recipients'], solana_bin_dir=args.solana_bin_dir,
                       ledger_shred_limit=10_000_000 if seconds + args.drain_seconds > 900 else SOLANA_LEDGER_SHRED_LIMIT)
    load = argparse.Namespace(seconds=seconds, clients=args.clients, drain_seconds=args.drain_seconds,
                              batch=32 if rate is None else None)
    with local_fixture(binaries, (args.chain,), setting.members, **options) as fixture:
        # Check that the config we will print was actually applied in the trial.
        for key, value in setting.environment().items():
            if fixture.env.get(key) != value:
                raise Invalid(f'Untested setting for {key}')
        result, = trial(fixture, load, rate)
    return result, fixture.proxy.snapshot() if fixture.proxy else None


def check_meter(proxy, delay, accepted):
    if (proxy is None) != (delay is None):
        raise Invalid('RPC metering does not match the selected profile')
    if proxy is None:
        return
    counts = {name: m['count'] for name, m in proxy['methods'].items()}
    if (proxy['proxy_overloads'] or proxy['proxy_failures'] or proxy['http_transport']['failures']
            or proxy['active'] or proxy['accepted_unique_wires'] < accepted
            or proxy['http_delay_ms'] != delay or proxy['dropped_responses']
            or type(proxy['peak_calls_per_second']) is not int
            or not 0 < proxy['peak_calls_per_second'] <= sum(counts.values())
            or counts != proxy['calls'] or any(m['errors'] for m in proxy['methods'].values())):
        raise Invalid('RPC meter or method failure. Inspect the raw report.')


def late_misses(assessment, rate):
    """Explain the existing benchmark verdict without changing its thresholds."""
    reasons = []
    tolerance = assessment['relative_tolerance']
    slow = [name for name, tps in assessment['rates_tps'].items() if tps < rate * (1 - tolerance)]
    if slow:
        reasons.append('below 95% in last minute (' + ', '.join(slow) + ')')
    if assessment['terminal_backlog_growth_per_second'] > rate * tolerance:
        reasons.append('settlement backlog growing')
    if assessment['unsigned_growth_detected'] or assessment['unsigned_monotonic_growth']:
        reasons.append('unsigned backlog growing')
    return reasons or ['late rate or backlog threshold failed']


def assess(args, setting, rate, seconds, result, proxy, delay):
    """Separate a clean capacity miss from any uncertainty about settlement."""
    accepted = result['accepted']
    expected = 32 if rate is None else rate * seconds
    drops = sum(result['client_drops'].values())
    errors = sum(result['load_errors'].values())
    if (result['verified'] is not True or result['drained_before_deadline'] is not True
            or result['client_failures'] or result.get('verification_error')
            or result['invalid_journal_rows'] or result['journal_rows'] < 3 * accepted
            or result['chain'] != args.chain or result['members'] != setting.members
            or result['offered_tps'] != rate or result['scheduled'] != expected
            or type(accepted) is not int or not 0 < accepted <= expected
            or any(type(v) is not int or v <= 0 for field in ('client_drops', 'load_errors')
                   for v in result[field].values())
            or accepted + drops + errors != expected
            or set(result['load_errors']) - {args.chain + ' admission returned 429'}
            or set(result['client_drops']) - {'schedule_lag', 'client_capacity', 'batch_timeout'}
            or result['final'] != dict.fromkeys(('admitted', 'attempted', 'included', 'terminal'), accepted)
            or any(type(n) is not int or n < 0 for n in result['per_signer'])
            or len(result['per_signer']) != setting.members or sum(result['per_signer']) != accepted):
        raise Invalid('Unverified trial. Inspect the settlement audit and drain in the raw report.')
    check_meter(proxy, delay, accepted)
    for field, stat in [('admission_ms', 'p99'), ('dispatch_lag_ms', 'max')]:
        value = result[field].get(stat)
        if (result[field]['count'] != accepted or type(value) not in (float, int)
                or not math.isfinite(value) or value < 0):
            raise Invalid('Missing or invalid client measurements')
    if rate is None:
        if result['mode'] != 'batch' or accepted != expected:
            raise Invalid('Incomplete smoke test')
        return []
    if (result['mode'] != 'open_loop' or result['load_seconds'] != seconds or
            result['assessment'] != rate_assessment(result['samples'], args.chain, seconds, rate)):
        raise Invalid('Trial does not match the requested rate or observation period')
    failures = qualification_failures(result)
    sustainable = not failures
    if failures != result['qualification_failures'] or result['sustainable'] is not sustainable:
        raise Invalid('Inconsistent trial outcome')
    if 'late rate or backlog threshold failed' in failures:
        failures.remove('late rate or backlog threshold failed')
        failures.extend(late_misses(result['assessment'], rate))
    samples = [s for s in result['samples'] if s['phase'] == 'load']
    if ('incomplete load observations' not in failures
            and (len(samples) < seconds + 1 or any(args.chain not in s['chains'] for s in samples)
                 or any(a['seconds'] >= b['seconds'] for a, b in zip(samples, samples[1:])))):
        failures.append('incomplete load observations')
    if not min(result['per_signer']):
        failures.append('one or more signers unused')
    if args.max_p99_ms and result['admission_ms']['p99'] > args.max_p99_ms:
        failures.append('admission p99 above budget')
    if args.max_rpc_rps and proxy['peak_calls_per_second'] > args.max_rpc_rps:
        failures.append('RPC calls above budget')
    return failures


def describe(args, profile, candidates):
    print(f"Target {args.target} · local execution on {profile['execution_chain']}")
    if args.chain == 'evm':
        print(f"{profile['block_seconds']:g}s blocks ({profile['cadence_source']}), "
              f"gas limit {profile['gas_limit']:,}, simulated depth {profile['depth']}")
        if args.target == 'evm:1628':
            print('Chain 1628 limits the pending window to 20 per sender.')
        if any(min(c.members, c.workers) * c.concurrency > EVM_STAGE_BUDGET for c in candidates):
            print('High aggregate concurrency. Watch RPC pressure during bursts and test lower --concurrency values.')
    else:
        print(f"Finalized Agave transfers · writable destinations {profile['solana_recipients']}. "
              "Execution always uses the local validator genesis.")
    if args.probe_rpc and args.plan:
        print('Preview only. An actual run will check the target and calibrate with read-only RPC calls.')
    elif profile['rpc_delay_ms'] is not None:
        print(f"Metering Engine RPC with {profile['rpc_delay_ms']}ms added per HTTP request.")
    print('Signed transfers stay local. Use these measurements as starting points for this workload.')
    if args.smoke:
        print('Smoke test only. No recommendation will be issued.')
        return
    print(f"Signers {args.signers} · offers {args.rates} TPS · {len(candidates)} configurations")
    print(f"Require {args.seconds}s + {args.seconds}s + {args.hold_seconds}s at the same offer. "
          f"At most {args.max_trials} trials, including misses.")
    print(f"Minimum load time for confirmation: {(2 * args.seconds + args.hold_seconds) / 60:g} min "
          "plus setup, drain and audits.")
    if args.max_p99_ms or args.max_rpc_rps:
        print(f"Budgets: admission p99 {args.max_p99_ms or 'unlimited'} ms, "
              f"peak RPC {args.max_rpc_rps or 'unlimited'} methods/s.")
    hint = capacity_hint(candidates, args.rates, profile)
    if hint:
        print(hint)
    if args.plan:
        for setting in candidates:
            offers = [rate for rate in args.rates if not skip_reason(setting, rate, profile)]
            reason = f'eligible offers {offers}' if offers else skip_reason(setting, args.rates[0], profile)
            print(f"  {setting.label()} · {reason}")


def recommendation(selection):
    setting, rate, runs = selection
    if (len(runs) != 3 or [r['phase'] for r in runs] != ['screen', 'repeat', 'hold']
            or len({r['raw'] for r in runs}) != 3
            or any(r['passed'] is not True or r['setting'] != asdict(setting)
                   or r['offered_tps'] != rate for r in runs)):
        raise Invalid('Missing independent confirmation evidence')
    return dict(setting=asdict(setting), environment=setting.environment(), offered_tps=rate,
                median_late_tps=median(r['late_tps'] for r in runs), hold_late_tps=runs[-1]['late_tps'],
                worst_admission_p99_ms=max(r['p99_ms'] for r in runs), trials=[r['raw'] for r in runs])


def env_text(summary):
    pick = summary['recommendation']
    n = pick['setting']['members']
    noun = 'signer' if n == 1 else 'signers'
    return (f"# Local transfer test for {summary['profile']['target']} at {pick['offered_tps']} requests/s\n"
            f"# Use {n} funded {noun}. These queue settings affect the whole Engine process.\n"
            + ''.join(f'{key}={value}\n' for key, value in pick['environment'].items()))


def publish(path, contents):
    """Expose only complete files, including during an interrupted write."""
    fd, temporary = tempfile.mkstemp(dir=path.parent)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as f:
            f.write(contents)
            f.flush()
            os.fsync(f.fileno())
        os.replace(temporary, path)
    finally:
        Path(temporary).unlink(missing_ok=True)


def write_summary(directory, summary):
    publish(directory / 'summary.json', json.dumps(summary, indent=2, allow_nan=False) + '\n')


def write_report(directory, summary):
    from benchmarks.tuning_report import render
    publish(directory / 'report.html', render(summary))


def run(args):
    candidates = settings(args)
    if args.plan:
        describe(args, chain_profile(args), candidates)
        return 0
    if args.out and (args.out.exists() or args.out.is_symlink()):
        raise Invalid('--out must name a new directory')
    url = os.environ.pop('ENGINE_TUNE_RPC_URL', '')
    observed = probe(args.target, url) if args.probe_rpc else None
    profile = chain_profile(args, observed)
    describe(args, profile, candidates)
    hint = None if args.smoke else capacity_hint(candidates, args.rates, profile)
    if not hint:
        preflight((args.chain,), args.solana_bin_dir)
    directory = args.out or Path(tempfile.mkdtemp(prefix='engine-tune-'))
    if args.out:
        directory.mkdir(mode=0o700, parents=True, exist_ok=False)
    print(f'Evidence: {directory.resolve()}', flush=True)
    summary = dict(status='running', profile=profile, started=datetime.now(timezone.utc).isoformat(),
                   target_tps=args.target_tps, engine_sha256=None, constraint=hint,
                   clients=args.clients, max_p99_ms=args.max_p99_ms, max_rpc_rps=args.max_rpc_rps,
                   offers=[] if args.smoke else args.rates, seconds=args.seconds,
                   hold_seconds=args.hold_seconds, drain_seconds=args.drain_seconds, max_trials=args.max_trials,
                   candidates=[asdict(s) for s in candidates], trials=[], recommendation=None)
    write_summary(directory, summary)

    def measure(setting, rate, phase):
        index = 1 + len(summary['trials'])
        if index > args.max_trials:
            raise Invalid('Trial limit reached before confirmation. Narrow the search or raise --max-trials.')
        seconds = args.hold_seconds if phase == 'hold' else args.seconds
        work = f'{rate}/s for {seconds}s' if rate else '32 transfers'
        print(f'[{index}] {phase} · {setting.label()} · {work}', flush=True)
        result, rpc = local_trial(args, binaries, profile, setting, rate, seconds)
        filename = f'trial-{index:03}.json'
        private_json(directory / filename, dict(phase=phase, setting=asdict(setting), profile=profile,
                     engine_sha256=summary['engine_sha256'], result=result, rpc=rpc))
        summary['pending_audit'] = filename
        failures = assess(args, setting, rate, seconds, result, rpc, profile['rpc_delay_ms'])
        if result['version'] != summary.setdefault('validator', result['version']):
            raise Invalid('Validator version changed between trials')
        if engine_hash() != summary['engine_sha256']:
            raise Invalid('Engine binary changed between trials')
        late = result['assessment'].get('rates_tps', {}).get('terminal')
        row = dict(raw=filename, setting=asdict(setting), phase=phase, seconds=result['load_seconds'],
                   offered_tps=rate, late_tps=late, p99_ms=result['admission_ms']['p99'],
                   scheduled=result['scheduled'], accepted=result['accepted'],
                   signed_per_member=result['per_signer'], journal_rows=result['journal_rows'],
                   peak_rpc_rps=rpc['peak_calls_per_second'] if rpc else None,
                   passed=not failures, reasons=failures)
        summary['trials'].append(row)
        del summary['pending_audit']
        write_summary(directory, summary)
        if rate is not None:
            write_report(directory, summary)
            if index == 1:
                print(f"Progress chart: {(directory / 'report.html').resolve()} (refresh after each trial)")
        verdict = ', '.join(failures) if failures else 'passed'
        speed = f'{late:.1f} late TPS, ' if late is not None else ''
        print(f"    {result['accepted']}/{result['scheduled']} settled, {speed}"
              f"admission p99 {row['p99_ms']}ms · {verdict}", flush=True)
        return row

    def engine_hash():
        return hashlib.sha256((binaries / 'thirdweb-engine').read_bytes()).hexdigest()

    try:
        if not hint:
            binaries = build_binaries(args.bin_dir)
            summary['engine_sha256'] = engine_hash()
        if hint:
            summary['status'] = 'no_match'
        elif args.smoke:
            measure(candidates[0], None, 'smoke')
            summary['status'] = 'smoke'
        else:
            selection = search(args.rates, candidates, profile, measure)
            if selection:
                summary['recommendation'] = recommendation(selection)
                summary['status'] = 'confirmed'
            else:
                summary['status'] = 'no_match'
        summary['finished'] = datetime.now(timezone.utc).isoformat()
        write_report(directory, summary)
        write_summary(directory, summary)
        if summary['recommendation']:
            publish(directory / 'recommendation.env', env_text(summary))
    except BaseException as e:
        (directory / 'recommendation.env').unlink(missing_ok=True)
        (directory / 'report.html').unlink(missing_ok=True)
        summary.update(status='aborted', recommendation=None, error=type(e).__name__)
        if isinstance(e, Invalid):
            summary['error_reason'] = str(e)
        write_summary(directory, summary)
        # Preserve completed measurements even on interruption. If the
        # renderer itself failed, keep the original failure and raw evidence.
        try:
            write_report(directory, summary)
        except Exception as render_error:
            print(f'Could not write the stopped report ({type(render_error).__name__}). '
                  'See summary.json.', file=sys.stderr)
        raise
    print(f"Report: {(directory / 'report.html').resolve()}")
    if summary['status'] == 'no_match':
        print('No configuration passed all three trials. No settings issued.')
        return 2
    if summary['recommendation']:
        pick = summary['recommendation']
        print(f"Recommended: {selection[0].label()} at {pick['offered_tps']}/s. "
              f"Final minute of hold: {pick['hold_late_tps']:.1f} settled/s.")
        print(env_text(summary), end='')
        print(f"Review {(directory / 'recommendation.env').resolve()} before applying.")
    return 0


def main(argv=None):
    try:
        return run(arguments(argv))
    except KeyboardInterrupt:
        print('Tuning interrupted.', file=sys.stderr)
        return 130
    except (Invalid, AssertionError, OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
        print(f'Tuning stopped: {error}', file=sys.stderr)
        return 1


if __name__ == '__main__':
    def interrupt(*_):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, interrupt)
    sys.exit(main())
