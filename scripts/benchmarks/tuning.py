"""Pool tuning policy. Only a measured, repeated offer can produce settings."""
from contextlib import closing
from dataclasses import dataclass
import math
import re
from statistics import median
import time

from pool_balances import GENESIS, Invalid, Rpc, quantity, require, solana_key, u64
from pool_fixture import expected_member


# Local block intervals, not settlement guarantees. See docs/tuning.md for
# sources and overrides. The ID is also used by Anvil, Engine and the audit.
CADENCE = {1: 12, 11155111: 12, 10: 2, 11155420: 2, 8453: .2, 42161: .25, 31337: 1}

# Bound the starting width of each stage across one active lane per signer.
# 256 workers at width 32 can overwhelm the node during a burst. This is
# a search heuristic. Receipt polling and other RPCs also consume capacity.
EVM_STAGE_BUDGET = 512


def network(family, value):
    if family == 'evm':
        match = re.fullmatch(r'(?:evm:)?([1-9][0-9]{0,19})', value)
        require(match and int(match[1]) < 2**64, 'Use a positive decimal EVM chain ID')
        return 'evm:' + match[1]
    name = value if value.startswith('solana:') else 'solana:' + value
    require(family == 'solana' and name in (*GENESIS, 'solana:local'),
            'Use solana:local, solana:devnet or solana:mainnet')
    return name


def block(rpc, number):
    data = rpc('eth_getBlockByNumber', [hex(number), False])
    require(isinstance(data, dict) and quantity(data.get('number')) == number
            and isinstance(data.get('hash'), str)
            and re.fullmatch(r'0x[0-9a-fA-F]{64}', data.get('hash') or ''), 'Missing EVM block')
    timestamp, gas = quantity(data.get('timestamp')), quantity(data.get('gasLimit'))
    require(timestamp < 2**64 and 21000 <= gas < 2**64, 'Invalid EVM timestamp or gas limit')
    return data['hash'], timestamp, gas


def probe(target, url):
    """At most ten serial, read-only requests. Never give this URL to a fixture."""
    require(url, 'Set ENGINE_TUNE_RPC_URL to use --probe-rpc')
    evm = target.startswith('evm:')
    try:
        with closing(Rpc(url, target, reconnect=False)) as rpc:
            if evm:
                require(f"evm:{quantity(rpc('eth_chainId', []))}" == target, 'RPC chain ID mismatch')
            else:
                genesis = rpc('getGenesisHash', [])
                require(solana_key(genesis) and (genesis == GENESIS[target] if target in GENESIS
                        else target == 'solana:local' and genesis not in GENESIS.values()),
                        'RPC genesis mismatch')
            times, positions = [], []
            for _ in range(5):
                begin = time.monotonic()
                position = (quantity(rpc('eth_blockNumber', [])) if evm else
                            u64(rpc('getSlot', [{'commitment': 'finalized'}])))
                times.append((time.monotonic() - begin) * 1000)
                require(position < 2**64, 'Invalid RPC head')
                require(not positions or position >= positions[-1], 'RPC head moved backwards')
                positions.append(position)
            delay = math.ceil(median(times))
            require(delay <= 5000, 'RPC response too slow to model')
            result = dict(head=positions[-1], read_median_ms=round(median(times), 3),
                          read_max_ms=round(max(times), 3), delay_ms=delay)
            if evm:
                height = positions[-1]
                span = min(128, height)
                require(span, 'Need EVM block history to measure the block interval')
                head = block(rpc, height)
                previous = block(rpc, height - span)
                require(head == block(rpc, height), 'EVM block changed during probe')
                require(f"evm:{quantity(rpc('eth_chainId', []))}" == target, 'RPC chain ID changed')
                cadence = (head[1] - previous[1]) / span
                require(.01 <= cadence <= 60, 'Invalid block cadence')
                result.update(block_seconds=cadence, gas_limit=head[2], sampled_blocks=span)
            else:
                require(rpc('getGenesisHash', []) == genesis, 'RPC genesis changed')
            return result
    except Invalid as error:
        # Rpc is shared with the pool balance checker.
        raise Invalid(str(error).replace('ENGINE_POOL_RPC_URL', 'ENGINE_TUNE_RPC_URL')) from None
    except Exception:
        # URLs can carry credentials. Do not include transport exceptions or
        # arbitrary server responses in diagnostics or shareable reports.
        raise Invalid('Read-only RPC probe failed. Check the endpoint and network.') from None


@dataclass(frozen=True)
class Setting:
    members: int
    window: int = 0
    workers: int = 100
    poll_seconds: int = 1
    status_batch_ms: int = 5
    concurrency: int = 32

    def label(self):
        plural = '' if self.members == 1 else 's'
        if self.window:
            return (f'{self.members} signer{plural}, window {self.window}, concurrency {self.concurrency}, '
                    f'{self.workers} workers')
        return (f'{self.members} payer{plural}, {self.workers} workers, '
                f'{self.poll_seconds}s poll, {self.status_batch_ms}ms collection')

    def environment(self):
        # Never recommend changing a chain's endpoint or finality policy.
        settings = {'APP__QUEUE__POLLING_INTERVAL_MS': '100'}
        if self.window:
            settings.update(APP__QUEUE__EOA_MAX_INFLIGHT=str(self.window),
                            APP__QUEUE__EOA_EXECUTOR_WORKERS=str(self.workers),
                            APP__QUEUE__EOA_PREPARATION_CONCURRENCY=str(self.concurrency),
                            APP__QUEUE__EOA_BROADCAST_CONCURRENCY=str(self.concurrency))
        else:
            settings.update(APP__QUEUE__SOLANA_EXECUTOR_WORKERS=str(self.workers),
                            APP__QUEUE__SOLANA_CONFIRMATION_POLL_INTERVAL_SECONDS=str(self.poll_seconds),
                            APP__SOLANA__STATUS_BATCHING_ENABLED='true',
                            APP__SOLANA__STATUS_BATCH_WINDOW_MS=str(self.status_batch_ms))
        return settings


def evm_concurrency_limits(members):
    """Keep the usual width on small rosters. Try less RPC pressure on large ones."""
    initial = min(32, EVM_STAGE_BUDGET // members)
    return (initial, 1) if 1 < initial < 32 else (initial,)


def settings(args):
    """Try fewer funded addresses first, then smaller windows or worker pools."""
    if args.chain == 'evm':
        ceiling = 20 if args.target == 'evm:1628' else 4096
        if args.max_window is not None:
            ceiling = min(ceiling, args.max_window)
        windows = sorted({min(n, ceiling) for n in (args.windows or [50, 256, 1024])})
        # Keep the same per-signer limit when comparing explicit worker counts.
        # Operators can also sweep wider values with --concurrency.
        return [Setting(n, window=w, concurrency=c, workers=k)
                for n in args.signers for w in windows
                for c in (args.concurrency or evm_concurrency_limits(n))
                for k in (args.workers or [max(100, n)])]
    return [Setting(n, workers=w, poll_seconds=p, status_batch_ms=b)
            for n in args.signers for w in args.workers for p, b in ((1, 5), (5, 25))]


def idle_offers(args, profile):
    """Check the same ID prefixes as the load driver before paying for a screen.

    Routing depends on membership position, not the generated key material.
    Once every bucket is reached, every longer prefix covers the roster too.
    """
    skipped = {}
    for count in args.signers:
        pool = {'name': 'payments', args.chain: list(range(count))}
        remaining = set(pool[args.chain])
        index = 0
        for rate in args.rates:
            while remaining and index < args.seconds * rate:
                identifier = f'{args.chain}-{index}'
                remaining.discard(expected_member(pool, args.chain, identifier, profile.get('chain_id')))
                index += 1
            if not remaining:
                break
            skipped.setdefault(str(count), []).append(rate)
    return skipped


IDLE = 'the scheduled IDs leave some signers unused'


def skip_reason(setting, rate, profile):
    """Prune undersized EVM windows and workloads that cannot exercise the pool."""
    if setting.window:
        per_block = math.ceil(rate * profile['block_seconds'])
        if per_block * 21000 > profile['gas_limit']:
            return 'one block of arrivals exceeds the simulated gas limit'
        if per_block > setting.members * setting.window:
            return 'one block of arrivals exceeds the combined nonce windows'
    if rate in profile.get('idle_offers', {}).get(str(setting.members), ()):
        return IDLE
    return None


def capacity_hint(candidates, offers, profile):
    """State the constraint that rules out *all* candidates, if any."""
    if any(not skip_reason(s, r, profile) for r in offers for s in candidates):
        return None
    rate = offers[0]
    if any(skip_reason(s, rate, profile) == IDLE for s in candidates):
        return ('No feasible offer exercises every signer. Try fewer signers or a longer --seconds interval.')
    transfers = math.ceil(rate * profile['block_seconds'])
    if transfers * 21000 > profile['gas_limit']:
        return (f'One block of {transfers:,} transfers needs {transfers * 21000:,} gas. '
                'More signers cannot fix a block gas limit.')
    window = max(s.window for s in candidates)
    count = math.ceil(transfers / window)
    return (f'One block of {transfers:,} arrivals needs at least {count} signers '
            f'at window {window}. This is an estimate before load testing.')


def search(offers, candidates, profile, measure):
    """Screen ascending offers, then confirm the best in two fresh fixtures.

    A miss rules out that setting at this and higher rates. A failed
    confirmation can still leave a different setting at the same rate, or a
    lower tested rate. Never combine successes across settings or offers.
    The caller aborts on an audit failure, interruption or exhausted budget.
    """
    screened = {}
    missed = {}

    def attempt(setting, rate, phase):
        result = measure(setting, rate, phase)
        if result['passed'] is not True:
            missed[setting] = rate
            return None
        return result

    def available(rate):
        for setting in candidates:
            if rate >= missed.get(setting, math.inf) or skip_reason(setting, rate, profile):
                continue
            key = (setting, rate)
            first = screened.get(key) or attempt(setting, rate, 'screen')
            if first:
                screened[key] = first
                yield setting, first

    passed_rates = []
    for rate in offers:
        # A larger offer can cover a roster the shorter ID prefix missed.
        if next(available(rate), None) is not None:
            passed_rates.append(rate)
    for rate in reversed(passed_rates):
        for setting, first in available(rate):
            second = attempt(setting, rate, 'repeat')
            if second:
                last = attempt(setting, rate, 'hold')
                if last:
                    return setting, rate, [first, second, last]
    return None
