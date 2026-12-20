# Reproduce the local benchmarks

Start with [the chart](repeat.svg) or [the results](../performance.md).
Run `python3 scripts/benchmarks/report.py` or `just report` and open the
printed HTML path to explore the recorded data offline.
For a quick test of your own machine, run `just benchmark` from the repository root.
[Other local commands](../../scripts/benchmarks/README.md)

For Solana, compare [priority fee policies](solana-landing.md) and
[direct leader delivery](solana-delivery.md) under competing traffic.

[Measurements](#what-the-pool-benchmark-measures) ·
[Rate criteria](#when-a-rate-qualifies) ·
[Signer count comparison](#compare-one-signer-with-5-10-or-256) ·
[Pool commands](#reproduce-the-pool-trials) ·
[Mixed loads](#mixed-loads-and-one-hour-test) ·
[Higher rates](#reproduce-the-higher-rate-tests) ·
[Baseline commands](#reproduce-the-single-signer-comparison) ·
[Reading results](#follow-every-assignment) ·
[Scheduling](#solana-poll-timing-and-collection-window) ·
[Worker limits](#evm-preparation-and-broadcast-limits) ·
[Receipt checks](#evm-receipt-polling-under-load) ·
[Build identity and checks](#builds-and-verification)

For time to inclusion and actual fees under Solana congestion, see the
[landing comparison](solana-landing.md) and its [CSV](solana-landing.csv).

## Read the data

- [single.csv](single.csv) has one row for each build, family and repetition.
  `main` means the baseline revision in the build table. The counts from
  `admitted` through `terminal` are the last sample during load. `final` is
  the terminal count after drain. `received` uses the EVM sender’s mined
  nonce or Solana recipient’s finalized balance change in transfers.
- [steady.csv](steady.csv) uses the original endpoints for two minutes.
  `chain_count` and `chain_tps` use the same chain observations as
  `received`. Rates use the differences between the two sample times.
  `last_s` includes drain. Check `outcome` and the counts after drain
  before comparing settlement times.
- [pools.csv](pools.csv) has one row per family per trial. In mixed and soak
  runs the two rows with the same run name share one server and elapsed time.
  `members` gives the addresses **per family**. `status_batch_ms` records the
  Solana collection window. `order` is the position in the report. `per_signer` lists audited settlements per public address
  in the generated roster's order. Every trial starts with fresh addresses.
  For `mode=batch`, `load_s` is elapsed time through dispatch of the last
  ID and `admissions_done_s` includes waiting for all responses. These
  trials have no offered rate and are excluded from rate qualification.
  EVM uses `fixed` for the default window and `narrow` and `wide` for the
  two alternatives. On Solana, `solbatch` and `solmany` compare batches
  with one and 16 recipients. `fixed` and `split` compare the same two
  arrangements under a constant offered rate.
- [mixed.csv](mixed.csv) repeats the [mixed and one-hour runs](#mixed-loads-and-one-hour-test)
  from `pools.csv` on the updated engine. The matching `run` and `chain`
  identify the equivalent original workload. The two chains share 64
  client slots. Each has 180 workers and its own set of addresses.
- [confirm.csv](confirm.csv) contains the [additional paced checks](#additional-rate-checks).
  The `order` and `run` numbers continue from `repeat.csv`.
- [width.csv](width.csv) measures 18 batches with 256 EVM workers and
  256 senders. Set both `--preparation-concurrency` and
  `--broadcast-concurrency` to the per-worker limit in each row.
- [sized.csv](sized.csv) measures 256 EVM addresses with 256 workers, using
  the same profiles as `repeat.csv`. To rerun, set `--workers 256`.
  The first batch missed its 480-second drain deadline. For that row,
  `final` counts final journal decisions at cutoff. The settlement time,
  rate and signer breakdown are blank. The raw JSON from the earlier
  driver divided accepted requests by elapsed time even on failure. We
  excluded that value. [The fix](https://github.com/alfongj-com/engine-core/commit/69347aac201a64871fee6b5e3e603a52706eff89)
  records a null rate for every unverified run.
- [repeat.csv](repeat.csv) is the 16 December 2026 UTC rerun of all 177 signer
  trials, with the duration, offered rate and order fixed in advance. Use it
  for the current [throughput comparison](../performance.md#throughput-by-signer-count).
- [signers.csv](signers.csv) uses the same columns for the follow-up at
  one, five, ten and 256 addresses per chain on 14–15 December 2026 UTC.
  `order` gives the chronological
  position in this comparison. `run` counts repetitions at one setting, size
  and offer. Rows include missed offers. All transfers use one recipient.
- [tuning.csv](tuning.csv) records the [six tuner searches](../tuning.md#what-the-tuner-caught-on-one-machine)
  from 16 December 2026 UTC. These separate runs use `d510772`, 64 clients and one recipient. EVM simulates chain 10 with two-second
  blocks and 31337 with one-second blocks, both at 100 million gas and depth two. Solana uses local finalized
  history. The four stage rates cover the last minute of load. Queue growth
  and trend are in transfers/s. `passed` is the individual verdict.
  `selected` identifies the screen, repeat and hold behind each recommendation.
  The `search` column distinguishes
  different searches on the same chain. For 256 senders, `evm-256` uses the
  original limit of two. `evm-width` uses an explicit list and `evm-auto`
  checks the new automatic fallback at the same 200/s target.
  `solana-300` tries a single payer with larger worker pools. A missed trial
  includes its `reason`. An unsuccessful search has no selected rows. The
  [selector test](../../scripts/test_tune.py) replays the trial order and results.
- [reading.csv](reading.csv) compares polling each ID separately with reading
  up to 32 at a time on `d510772`. Six [development experiments](#evm-latency-at-low-traffic)
  isolate wakeup, polling, receipt checks, status collection, EVM worker limits
  and recovery behavior.
- [models.csv](models.csv) gives the finite verification counts by model.
  A fault, witness or boundary case passes when TLC finds the specific
  counterexample the configuration requires.

In `single.csv` and `pools.csv`, latency percentiles measure admission.
In the development experiments, the column name identifies the event.
A `_s` suffix means
seconds and `_ms` means milliseconds. A blank field is unavailable or does
not apply. In the pool data, compare the four late-window rates with
`offered_tps`. `total_tps` includes drain. `attempted`, `included` and
`terminal` are load-end counts. `final` is the count after drain.
`audited` covers accepted IDs. Check `scheduled`, `accepted`, `drops`,
`failures`, `qualified` and `reason` before interpreting the rate.

`drops` counts missed client dispatches. In an audited row, any
`failures` must be definite HTTP 429 responses. Uncertain requests fail
the audit. The largest load sample, SQLite read and balance check are
`max_sample_ms`, `max_journal_ms` and `max_chain_ms`. These maxima can
come from different samples. Each balance check in a mixed run covers
both chains.

## What the pool benchmark measures

Each trial runs one release server, a fresh SQLite journal, a fresh Redis
primary and one local validator per active chain. The driver calls the pool
API over loopback with real signatures. It uses one recipient per chain
except in the 16-recipient controls and the mixed soak. Operation counts
use distinct IDs. Starting the processes and funding accounts happen
before measurement. Mining continues at the configured cadence during drain.

| Setting | Value |
| --- | --- |
| Host | Apple M4, 10 CPU cores, 16 GiB RAM, macOS 26.6.2, Rust 1.98.1, Python 3.14.2 |
| Durability | SQLite WAL, `synchronous=FULL`, `fullfsync=ON`, Redis 7.4.2 AOF `appendfsync always` |
| EVM | Anvil 1.8.1, 1-second blocks, 100 million gas per block, depth 2, 100 workers, 32 concurrent broadcasts per worker, 1 wei and 21,000 gas per transfer |
| Solana | Agave 4.2.2 test validator, finalized commitment, 180 workers, 5-second ordinary confirmation interval, 1,000 lamports plus an ID memo |
| Scheduler | 100 ms queue polling interval, 600-second leases, a dedicated worker budget for the active family |
| Client | At most 64 concurrent requests per server. No request retries. |

**Fixed batches on both families** use `--batch 12800`. The next request waits for a
client slot before it starts. The 90-second issue deadline bounds that wait.
If any ID remains undispatched, the trial fails. Latency runs from dispatch
to the admission response. Time to settle includes all client waiting.

**Timed loads** schedule arrivals independently of previous responses.
Latency runs from the scheduled request time to the admission response.
When all clients are busy, the driver counts that arrival as a drop.
No skipped ID is retried.

The table gives the standard settings for the original open-loop pool comparisons.
The original Solana batch tests use 256 workers and collect status requests
for 25 ms. The [per-run data](pools.csv) record the settings for
mixed loads and additional stress tests.
In a mixed run, both families share the same process and 64 client slots.
The driver measures each family separately against the same deadline.
Time to settle ends when **both** finish. Both audits must succeed.
The worker setting applies separately to each family.

The [load driver](../../scripts/pool_benchmark.py) samples journal and node
progress once a second. It reads new rows from a single SQLite snapshot
and counts each ID once per stage. It checks the totals with full queries
after the timed run. The Agave fixture uses a limit of 1,000,000 ledger shreds for the
post-load history check. The one-hour repeat uses 10,000,000. `admitted` counts durable intents and `attempted`
counts intents with a recorded signed identity. `included` comes from the
recipient balance at EVM latest or Solana finalized. For multiple Solana
recipients, one `getMultipleAccounts` call reads all balances at the same
finalized slot. `terminal` counts journal outcomes. The reads happen in sequence, so sample boundaries can
differ by a few operations.

The reader checks every newly visible journal row against the
[modeled per-ID transitions](../../formal/pools.md#check-intervening-journal-writes).
`journal_rows` counts those checks. The minimum for a verified run is
three times the admitted count, with additional attempts possible on EVM.
Any `invalid_journal_rows` fail verification. This check covers the
single-process pool trials in `pools.csv`, `signers.csv` and `repeat.csv`. The original single-signer
scripts and earlier tuning experiments use their own observers.

**Time to settle** runs from the start of dispatch through the last
observed terminal outcome, including the offered load interval and drain.
The driver checks for completion about every 200 ms. Every accepted ID must
settle, the pending checkpoint must clear and the journal must remain healthy.

After timing, the [audit](../../scripts/pool_fixture.py) streams a consistent
journal snapshot and checks
routing, the original replay identity, winning signed bytes, matching receipt
or slot, and the balance changes including fees for every transfer. It also
checks EVM nonce continuity per sender and the Solana transfer instruction
and memo. Each recipient must have the exact expected credit. A trial
with a dropped request can pass an audit of the accepted
subset, but it cannot count as a complete run.

### When a rate qualifies

The [rate check](../../scripts/capacity_campaign.py) compares the last minute
under load, excluding drain. A passing trial needs all of the following.

- All scheduled requests were admitted and the settlement audit passed.
  No failures, client drops or starts more than 50 ms late.
- Samples cover the start and end of load within 250 ms. No sample took
  more than 250 ms, no read failed and no gap exceeded two seconds.
- The measured window spans at least 59 seconds. Each of the four rates
  reaches 95% of the offered rate. Growth in admitted but nonterminal
  work stays at or below 5% of that rate.
- The unsigned backlog does not grow monotonically. A positive fitted
  slope above 0.1 operations/s together with net growth above one also
  fails the trial.

Fixed batches and timed loads shorter than a minute cannot qualify a rate. Even a passing two-minute trial leaves long-term
storage growth, RPC quotas, public finality delays, congestion and contract
execution costs unmeasured.

## Compare one signer with 5, 10 or 256

Use the [local tools](../../LOCAL_TESTING.md#tools) and run one command
at a time. The [signer comparison](repeat.csv) uses 64 clients, a
100 ms queue poll, the same server executable and a fresh fixture for
each trial. Both the address count and the offer are **per chain**.
We ran EVM and Solana separately. The only differences between profiles
within each chain are the settings in the table.

| Workload | Chain | Workers | Window per address | Confirmation poll | Status collection |
| --- | --- | ---: | ---: | ---: | ---: |
| `fixed` | EVM | 100 | 50 | — | — |
| `wide` | EVM | 100 | 1,024 | — | — |
| `standard` | Solana | 100 | — | 1 s | 5 ms |
| `solbatch` | Solana | 256 | — | 5 s | 25 ms |

The EVM driver changes `APP__QUEUE__EOA_MAX_INFLIGHT`. Check the
[provider and delegation limits](../operations.md#observe-and-tune)
before using a larger window. The Solana driver changes
`APP__QUEUE__SOLANA_EXECUTOR_WORKERS`,
`APP__QUEUE__SOLANA_CONFIRMATION_POLL_INTERVAL_SECONDS` and
`APP__SOLANA__STATUS_BATCH_WINDOW_MS` together. Both Solana profiles
wait for finalized status.

The following commands run one batch for each profile and pool size.
Run three rounds with fresh report directories, varying the order across
rounds. The CSV preserves the exact order used here.

```sh
cargo build --release --locked -p thirdweb-engine --bins
reports="$(mktemp -d)"
signer_batch() {
  python3 scripts/pool_benchmark.py --bin-dir target/release \
    --members 1 5 10 256 --batch 12800 --seconds 90 --drain-seconds 480 "$@"
}
signer_batch --chain evm --window 50 --report "$reports/fixed.json"
signer_batch --chain evm --window 1024 --report "$reports/wide.json"
signer_batch --chain solana --workers 100 --poll-seconds 1 \
  --status-batch-ms 5 --report "$reports/standard.json"
signer_batch --chain solana --workers 256 --poll-seconds 5 \
  --status-batch-ms 25 --report "$reports/solbatch.json"
```

For **paced runs**, choose one size and one offered rate, keep the profile
settings and replace the batch with two minutes of scheduled traffic.
For example, this command tests one EVM address at 45 requests per second.

```sh
python3 scripts/pool_benchmark.py --bin-dir target/release --chain evm \
  --members 1 --window 50 --rate 45 --seconds 120 --drain-seconds 480 \
  --report "$reports/evm-one-45.json"
```

For the [fixed repeat](repeat.csv), use the `order` column. Keep every
scheduled rate, including after a miss. For each paced row, use `members`,
`workers`, `offered_tps` and `load_s` for `--members`, `--workers`, `--rate`
and `--seconds`. Keep the other profile settings from the table above.
A dash on the [results page](../performance.md#what-rate-passed-three-times)
means no tested offer passed that check in the fixed repeat. The
following search adds lower offers in a separate CSV.

### Additional rate checks

An offer needs three passing 120-second runs and one passing 300-second
run at the same profile and signer count to enter the
[confirmed table](../performance.md#which-offers-passed-four-checks).
We take the highest offer with that evidence in `repeat.csv` and
`confirm.csv` combined. We do not include any row from the earlier build,
the 256-worker controls or the separate tuner searches.

For each configuration still missing this evidence, consider offers
below its lowest miss. Finish the one requiring the fewest additional
seconds of load, preferring the higher rate in a tie. If no lower result
exists, try 80% of the lowest miss, rounding down in 25 TPS steps for
misses of 125 or more and 5 TPS steps otherwise. Never go below 5 TPS.
Run the missing short checks first. Stop after confirming an offer or
after three different rates miss in follow-up. Cycle through the pending
configurations one trial at a time. The CSV retains every result.

### How we originally chose the offers

For the [original search](signers.csv), we chose the starting rates and
increments before sending paced traffic.
The numbers below are total offered transfers per second in each pool.

| Profile | 1 address | 5 | 10 | 256 |
| --- | ---: | ---: | ---: | ---: |
| EVM, 50 | 45 | 200 | 300 | 250 |
| EVM, 1,024 | 300 | 350 | 350 | 250 |
| Solana, default | 150 | 150 | 150 | 150 |
| Solana, tuned | 300 | 300 | 300 | 300 |

Each configuration tried one run per round. We rotated the order between
rounds. Three passes at the same rate moved the next trial up one step.
The first miss ended that rate and moved the next trial down one step.
We stopped when adjacent rates had three passes at the lower rate and
at least one miss at the higher rate, or when we reached the end of the
range. A later drain cannot turn a miss into a pass.

- One EVM sender with a window of 50 used 10, 20, 30 and then steps of 5
  through 60.
- Other EVM settings used 10, 25 and then steps of 25 through 200, steps
  of 50 through 600 and steps of 100 through 800. Five senders with a
  window of 50 also included 225.
- Default Solana used the same steps as five EVM senders with a window of
  50. Tuned Solana used 10, 25, 50, 75, 100, 150 and 200, followed by steps
  of 25 through 400, 50 through 600 and 100 through 800.

Test each selected rate once more with `--seconds 300` to check it over
five minutes. Use another fresh fixture and keep the same settings,
offer and pass criteria. Group rows by `mode`, profile, member count,
`load_s` and `offered_tps` when comparing paced runs. The five-minute
trial stands alone and has no effect on the selected two-minute rate.

After all 16 five-minute tests, we tried a lower offer for each setup
that missed. We moved down one step at a time on the same list of rates,
using one new five-minute run per step. We stopped at the first pass.
These lower offers were a follow-up to the longer tests. They need only
one passing five-minute run and may have no two-minute trials.

| Rows by `order` | Work per trial | Purpose |
| --- | --- | --- |
| 1–48 | 12,800 transfers | Median time to clear a batch |
| 49–152 | 120 s | Find an offer that passed three times |
| 153–168 | 300 s | Check those same offers over a longer run |
| 169 onward | 300 s | Try lower offers after a miss |

These discrete rates bound what the experiment can report. A slower run
can fail the [observation or backlog checks](#when-a-rate-qualifies) even
if it eventually settles every transfer. Do not interpolate an untested
rate or infer an absolute capacity limit.

The first seven trials of that search used the driver from `6fb99aa`. The remaining
trials used `4441efe`, which raised the benchmark parser's member limit
from 64 to the engine's 256. The measurement and audit code was identical
in those two revisions. See the [build digests](#builds-and-verification).

**One historical sample completed out of order.** In row 26, a periodic
balance query overlapped the end of dispatch. The older journal snapshot
(10,704 admissions) returned 0.1 ms after a newer one (12,745). The raw
report retains that order. It was a batch, so the TPS calculation uses
the 12,800 final settlements over 22.1302 seconds. No paced trial showed
this reversal. After the comparison we changed the driver to wait for the
periodic read before taking the final load sample. A separate Anvil check
deliberately held the balance reply and observed 0, 10 and 20 admissions
in order. All 20 transfers settled and the observation delay disqualified
the rate. That diagnostic contributes nothing to the performance tables.

## Reproduce the pool trials

Use the [local prerequisites](../../LOCAL_TESTING.md#tools). Set
`SOLANA_BIN_DIR` to the directory containing `solana-test-validator`.
Run one trial at a time, with enough free space for the validator and
journal. Each command creates a new report and refuses to overwrite one.
Use a fresh output directory for each repetition.

```sh
cargo build --release --locked -p thirdweb-engine --bins
reports="$(mktemp -d)"
pool_trial() {
  python3 scripts/pool_benchmark.py --bin-dir target/release --members 1 2 4 8 "$@"
}

# Same EVM work for every sender count.
pool_trial --chain evm --window 50 --batch 12800 --seconds 90 \
  --drain-seconds 480 --report "$reports/evm-fixed.json"

# Repeat with a smaller and a larger per-sender nonce window.
python3 scripts/pool_benchmark.py --bin-dir target/release --members 1 2 4 8 16 \
  --chain evm --window 16 --batch 12800 --seconds 90 \
  --drain-seconds 1250 --report "$reports/evm-narrow.json"
pool_trial --chain evm --window 1024 --batch 12800 --seconds 90 \
  --drain-seconds 480 --report "$reports/evm-wide.json"

# Fixed work on Solana, using one destination and then 16.
for destinations in 1 16; do
  pool_trial --chain solana --solana-bin-dir "$SOLANA_BIN_DIR" \
    --batch 12800 --seconds 90 --workers 256 --poll-seconds 5 \
    --status-batch-ms 25 --drain-seconds 480 --solana-recipients "$destinations" \
    --report "$reports/solana-batch-$destinations.json"
done

# Same Solana load for every payer count.
pool_trial --chain solana --solana-bin-dir "$SOLANA_BIN_DIR" \
  --workers 180 --poll-seconds 5 --rate 200 --seconds 90 \
  --report "$reports/solana-fixed.json"

# Same Solana offer with separate destinations, independent of payer choice.
pool_trial --chain solana --solana-bin-dir "$SOLANA_BIN_DIR" \
  --workers 180 --poll-seconds 5 --rate 200 --seconds 90 \
  --solana-recipients 16 --report "$reports/solana-split.json"

# Raise the offer in proportion to the number of addresses.
pool_trial --chain evm --window 50 --rate-per-member 35 --seconds 120 \
  --report "$reports/evm-scaled.json"
pool_trial --chain solana --solana-bin-dir "$SOLANA_BIN_DIR" \
  --workers 180 --poll-seconds 5 --rate-per-member 25 --seconds 120 \
  --report "$reports/solana-scaled.json"
```

For runs two and three, change the member order to `8 4 2 1` and
`4 1 8 2`. The five-size control uses `16 8 4 2 1` and `4 1 8 16 2`.
Read each report's `trials` for `verified`, `sustainable`,
`qualification_failures`, `assessment`, `per_signer` and the full sample
series. Add `--require-sustainable` to make a failed rate check exit nonzero.
Incomplete admission or a failed audit already exits nonzero.

### Reproduce the single-signer comparison

Build each revision in its own checkout. Set `binary` to the absolute path
of the release binary. Run the same commands in the benchmark checkout for
both binaries. The legacy scripts retain private temporary log directories.
Treat them as sensitive test data.

```sh
binary="$PWD/target/release/thirdweb-engine"
reports="$(mktemp -d)"
python3 scripts/local_eoa_throughput.py --engine-bin "$binary" \
  --rate 50 --seconds 30 --max-inflight 1024 --block-seconds 1 --depth 2 \
  --redis-fsync always --drain-seconds 240 --report "$reports/evm.json"
python3 scripts/local_solana_throughput.py --engine-bin "$binary" \
  --solana-bin-dir "$SOLANA_BIN_DIR" --workers 100 \
  --rate 50 --seconds 30 --redis-fsync always --drain-seconds 240 \
  --report "$reports/solana.json"
```

For the [longer comparison](steady.csv) set `--seconds 120`
and `--drain-seconds 660` for both commands. Keep the other arguments
and choose new report paths. Both runs use the original load generator.
An unlimited client queue can wait for the next of 64 threads. Admission
times include that queue. The pool runner records missed slots separately.

### Mixed loads and one-hour test

Use the same server and driver. Each command offers the specified rate
to **each chain**. EVM uses one recipient. The short runs have one
Solana recipient. The longer run has 16.

```sh
reports="$(mktemp -d)"
for rate in 120 180; do
  python3 scripts/pool_benchmark.py --bin-dir target/release --chain both \
    --solana-bin-dir "$SOLANA_BIN_DIR" --window 50 --members 8 --workers 180 \
    --poll-seconds 5 --rate "$rate" --seconds 300 --drain-seconds 360 \
    --report "$reports/both-$rate.json"
done

python3 scripts/pool_benchmark.py --bin-dir target/release --chain both \
  --solana-bin-dir "$SOLANA_BIN_DIR" --window 50 --members 4 --workers 180 \
  --poll-seconds 5 --rate 50 --seconds 3600 --drain-seconds 360 \
  --solana-recipients 16 --report "$reports/one-hour.json"
```

The one-hour command above reproduces the traffic and settlement audit.
The driver exits unsuccessfully if it misses a scheduled request. Inspect
the saved report in that case. During our run, a separate monitor sampled
resident memory, disk space, SQLite file sizes and the availability of
the first Solana transaction every minute. We also stopped and reopened the
server after timing and audited a sample of retries. Those extra checks
are separate from the public load driver.

### Individual load checks

Start with the commands for the [higher rates](#reproduce-the-higher-rate-tests)
below. On EVM, use the rate and member count in the results table and set
`--preparation-concurrency` and `--broadcast-concurrency` to the two limits
in the table, in that order. On Solana, use the worker count and set the
status poll interval in seconds with `--poll-seconds` and the collection
window in milliseconds with `--status-batch-ms`. Use one recipient and
the same 120-second duration throughout. Check each individual report
before starting the next run.

### Longer EVM follow-up

After the 280/s trial with growing unsigned work, we added three
five-minute trials at 30/s per signer. These use the default window of
50. They are separate from the two-minute rate sweep. Their run names in
[pools.csv](pools.csv) are `duration-a`, `duration-b` and `duration-c`.

```sh
reports="$(mktemp -d)"
for trial in a b c; do
  python3 scripts/pool_benchmark.py --bin-dir target/release --chain evm \
    --window 50 --members 8 --rate 240 --seconds 300 --drain-seconds 360 \
    --report "$reports/duration-$trial.json"
done
```

### Reproduce the higher-rate tests

Run these from the same checkout with the release server built. Each
command starts new validators and a new journal. A trial with an incomplete
offer returns a nonzero exit status after writing the report. Inspect and
retain that result too.

```sh
reports="$(mktemp -d)"
for rate in 350 450 550 650; do
  python3 scripts/pool_benchmark.py --bin-dir target/release --chain evm \
    --members 8 --window 1024 --workers 100 --rate "$rate" --seconds 120 \
    --drain-seconds 360 --report "$reports/evm-$rate.json"
done
for rate in 300 400 500 600; do
  python3 scripts/pool_benchmark.py --bin-dir target/release --chain solana \
    --solana-bin-dir "$SOLANA_BIN_DIR" --members 4 --workers 256 \
    --poll-seconds 5 --status-batch-ms 25 --rate "$rate" --seconds 120 \
    --drain-seconds 360 --report "$reports/solana-$rate.json"
done
```

Repeat three times in total. In our runs we interleaved the two families.
We counted the initial 450/s EVM and 300/s Solana checks with these
settings as their first trials. We then ran the other first trials in
ascending order, followed by a descending pass and a third pass in order
3, 1, 4, 2 from the four listed rates. In [pools.csv](pools.csv) these
trials have workload `stress` and run names `evm450`, `sol300batch` and
`curve-` followed by the pass, family initial and rate.

## Follow every assignment

[reading.csv](reading.csv) compares two ways to watch one busy pool. Each
trial runs the mixed workload for 95 seconds with eight signers per chain,
a 50-nonce window, 180 Solana workers, a five-second poll interval and
16 Solana recipients. The offered rate is **per chain**. Every request
with a valid admission reply joins a separate process that watches its ID
until it observes a successful terminal result.

Once a second, a sweep starts with all outstanding IDs, oldest first.
Eight threads use persistent HTTP connections. Each call requests one ID
by GET or up to 32 IDs by POST. A sweep that takes more than a second
delays the next one. The reader never overlaps sweeps. New arrivals wait
for the following sweep. Terminal IDs leave the set. The test checks the
order, assignment, state progression and nonce or signature on every
read, then audits the chain separately.

Compare the median sweep and tail times with the one-second target.
`gap_p95_ms` measures the observed time between successive responses for
the same ID. `peak_outstanding` is the largest set at the start of a
sweep. Terminal timings here begin at the HTTP 202 reply and end when
this reader sees the terminal result. They include the reader's own delay.
The number of observed IDs includes repeats across sweeps. A faster reader
can see more intermediate states, so comparing request totals alone can
understate the difference.

To repeat the experiment, use the standard mixed pool command with
`--seconds 95`, `--members 8`, `--rate 80` or `--rate 140` and
`--solana-recipients 16`. Follow the
[status API](../signer-pools.md#read-several-results-together) as above.
The local evidence bundle includes the exact driver in `tools/readers.py`.
Set `PYTHONPATH` to the repository's `scripts` directory and run it in
place of `scripts/pool_benchmark.py` with `--readers 8` and either
`--page 1` or `--page 32`.

## EVM latency at low traffic

[Six development runs](wake.csv) tested one address at four transfers
per second for 45 seconds. A wallet that has work awaiting finality can
be asleep when a new ID arrives. The newer version wakes it on a fresh
admission. A retry of an old ID cannot shorten its delay. See the
[Redis scheduling checks](../../formal/group-commit.md#eoawake).

| Median of three runs | Fixed timer · `1fd4133` | Wake on admission · `0bcf217` |
| --- | ---: | ---: |
| First signed attempt, p50 | 598 ms | 102 ms |
| First signed attempt, p99 | 1,167 ms | 163 ms |
| Terminal evidence, p50 | 6.03 s | 5.13 s |

Both versions used a nonce window of 50, 100 workers, a 100 ms queue
poll, one-second blocks and depth two. Runs alternated A, B, B, A, A, B.
Time starts at each scheduled arrival. A read-only SQLite connection
checked for new signed attempts and terminal evidence about every 10 ms.
Times end at first observation of a committed record and exclude any
further wait for publication. The largest interval between scans was
17.42 ms. After publication we checked every status and audited all
1,080 transfers. This small, evenly spaced workload measures wakeup
latency. It does not test capacity. The local evidence bundle includes
the driver in `tools/latency.py`.

## Solana status polling experiment

The [24 development trials](polling.csv) compare two polling policies.
This experiment used revision `3005c86a1ebd6563b5d680c85d44159a8e19f893`
with and without the original [confirmed-status delay](../../formal/solana.md#scheduling-a-confirmed-transaction).
Both policies require the same evidence for settlement.

- `fixed` used the configured poll interval after a pending status.
- `progress` applied a bounded delay only when the validator returned a
  provisional `confirmed` status with a count. For this experiment the
  estimate used the `32x400-cap10` policy [below](#solana-poll-timing-and-collection-window).
  The base interval is a floor.
- Each pair of adjacent rows used four payers, one recipient and the same
  offer, duration and worker settings. Use the Solana pool command above
  with `--members 4` and the row's workers, floor, rate and duration.
  For the fixed policy, build the earlier revision in a separate worktree.
- After drain, we read the `status_logical_poll` and
  `rpc_get_signature_statuses` phases of
  `tw_engine_executor_operation_duration_seconds_count` on `/metrics`.
  Multiple logical polls can share one status RPC.

Across the 12 pairs, status requests fell from 98,636 to 81,469. Every
pair used fewer status requests under the progress policy. Ten pairs
finished sooner. At 20 transfers/s over 90 seconds, the new policy used
725 calls instead of 2,574 but took 0.59 seconds longer to finish.
Both policies qualified in six runs. Out of 281,400 scheduled operations
per policy, the fixed policy admitted 281,259 and the progress policy
admitted 281,373. All admitted operations passed the settlement audit.

These trials informed the scheduling choice. They mix offered rates
and worker settings and include missed load targets. The main tables
measure the release build separately.

## Solana poll timing and collection window

[scheduling.csv](scheduling.csv) compares nine development builds made
from `34af1ba47b2e524dfb370b60e6045ea5df498650`. The controls change two
decisions. Neither is evidence of execution or settlement.

- On a **confirmed** observation with a count, estimate the remaining
  wait. `32x400-cap10` multiplies the remaining count up to 32 by 400 ms,
  rounds down to seconds and caps the estimate at ten seconds.
  `34x500-cap12` and `34x500-cap16` use a target of 34 and 500 ms per
  remaining confirmation, preserving half seconds and capping the result
  at 12 or 16 seconds. The configured base interval remains a floor.
- Collect overlapping history requests for 5, 13 or 25 ms. A full batch
  of 32 signatures flushes early when transport capacity is available.
  A larger collection window can save RPC calls and occupy workers longer.

Each combination ran once at each of three loads on Agave. At 200/s we
ran two more comparisons of the control and the two 16-second schedules
with 5 and 25 ms collection windows. The order rotates so each appears
first, second and third once. The trial labels `o2` and `o3` mark repeats.

We also checked the same two 16-second policies closer to saturation.
The `q` trials offer 235/s at 100 workers and the `r` trials offer 300/s
at 256 workers. Each has two runs per setting, reversing the order for
the second run. All trials use fresh addresses and a fresh validator.

Use the Solana pool command above with four payers, one recipient and 64 clients.
Use the row's rate, worker count and poll interval. The 80/s runs last
90 seconds. The others last 110 seconds. Every trial audits accepted IDs.
A miss or rising backlog counts against qualification even when the
remaining queue eventually drains. The 80/s and 275/s loads each have
a single observation per setting.

A separate read-only SQLite connection takes a snapshot about every
25 ms, recording the first appearance of each admission, attempt and
terminal evidence record. A row committed between the start of the
previous scan and the end of the scan that saw it. For two observed
records, subtract the latest possible start from the earliest possible
finish, flooring at zero, and the earliest possible start from the latest
possible finish. Percentiles of those limits give the `low` and `high`
columns. These are bounds on elapsed time between local commits.
They omit checkpoint publication and HTTP polling. `max_scan_gap_ms`
is the largest individual measurement interval. The observer adds work.

The local evidence bundle includes the patches, configuration key,
raw timing intervals, metrics counters and `tools/residence.py`. Use
`PYTHONPATH` pointing to the repository's `scripts` directory and
invoke the script with the pool benchmark flags above in place of
`scripts/pool_benchmark.py`. Set `ROW_TIMES` to a fresh output path
to keep the sample intervals for independent verification.

### Comparison at 200 transfers per second

Across all 41 development runs, 902,450 of 902,450 scheduled transfers
were admitted. Every accepted transfer passed the audit. At 200/s with
100 workers, fewer early polls left more time to sign new requests.
The table shows medians of three runs for each setting. The timing
ranges use the local commit estimates above. RPC counts are per run.

| Confirmed estimate and collection window | Qualified | Status calls | Median admission to first signature | p99 admission to terminal |
| --- | ---: | ---: | ---: | ---: |
| Original estimate · 5 ms | 2 / 3 | 9,557 | 2,596–2,660 ms | 24.10–24.18 s |
| Updated estimate · 5 ms | 3 / 3 | 8,036 | 90–154 ms | 17.46–17.53 s |
| Updated estimate · 25 ms | 2 / 3 | 3,435 | 97–162 ms | 17.60–17.68 s |

### Collection window under load

Both settings below use the same 16-second cap on an estimated wait
after a confirmed observation. Each row shows both runs at one load
and collection window. The interval is the base status poll interval.
Changing worker count and interval together prevents attributing any
difference between 235/s and 300/s to either setting alone.

| Offered/s | Workers | Interval | Collection | Qualified | Status calls | Time including drain |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 235 | 100 | 1 s | 5 ms | 0 / 2 | 8,760 and 8,231 | 134.04 s and 149.73 s |
| 235 | 100 | 1 s | 25 ms | 0 / 2 | 3,739 and 3,734 | 137.54 s and 137.51 s |
| 300 | 256 | 5 s | 5 ms | 2 / 2 | 9,202 and 9,115 | 127.85 s and 127.85 s |
| 300 | 256 | 5 s | 25 ms | 2 / 2 | 3,635 and 3,596 | 127.86 s and 127.85 s |

The current build keeps a 5 ms default and uses the updated confirmed
estimate. The shorter window held fewer worker slots while requests were
being collected. With capacity to spare, the 25 ms option saved RPC calls.
Compare both on your own node using `--status-batch-ms 5` and
`--status-batch-ms 25` in the pool benchmark. Set
`APP__SOLANA__STATUS_BATCH_WINDOW_MS` on the server for deployment.

These local trials cannot predict finalization speed on another network.
A faster cluster can finalize earlier than the estimate, delaying discovery
of success or a fork. No estimate can trigger settlement or a new signature.

## EVM receipt polling under load

[settlement.csv](settlement.csv) isolates the time between receipt checks
and the number of concurrent terminal writes allowed per sender. All eight
builds start from `1b4d854c5af55c41e0b8e022a91ddcff8e690ae1` and share
the same measurement counters. The control checked up to 1,024 eligible
attempts every five seconds per wallet. At that cadence the checks can
cover at most 204.8 attempts per second per sender, even before retries.

| Candidate | Earliest next check | Required prior page | Concurrent terminal writes |
| --- | --- | --- | ---: |
| p140 | 5 seconds | None | 32 |
| p141 | 1 second | None | 32 |
| p142 | 1 second | At least 512 | 32 |
| p143 | 1 second | At least 256 | 32 |
| p145 | 5 seconds | None | 96 |
| p146 | 1 second | At least 256 | 96 |
| p156 | 1 second | At least 256 | 32 / 96 |
| p157 | 1 second | At least 512 | 32 / 96 |

For p156 and p157, the current page size also
controls terminal-write concurrency. A page below the specified size
retains 32. On a large page the bound rises to 96. Independently, only
a fully reconciled large page permits an early next poll.

For a conditional schedule, the previous page must reach the threshold
and reconcile every requested attempt. Missing, failed or conflicting
reads lose the early check. Every trial permits up to **32 concurrent
receipt lookups** per worker. The terminal-write column limits the
number of decisions a worker can have outstanding at the journal.
The journal retains one SQLite writer.

All trials use one-second Anvil blocks, depth two, 64 clients, 100
workers, the 100 ms queue poll setting and an in-flight broadcast limit
of 32 per sender. Each trial offers work for 100 seconds and allows
300 seconds for drain. Follow the EVM pool command above, with the
corresponding candidate binary, the row's member count, window and rate.
The three loads are denoted by the first character in `trial`.

| Trial | Addresses | Nonce window per sender | Total offered/s |
| --- | ---: | ---: | ---: |
| a | 1 | 1,024 | 280 |
| b | 8 | 50 | 280 |
| c | 2 | 1,024 | 365 |

The [same sampling method](#solana-poll-timing-and-collection-window)
bounds admission, signature and terminal commit times. `candidates` counts
executions of the receipt-eligibility check and `receipt_rpc` counts
individual receipt lookups in this path. Neither measures every RPC made
by Engine. The local evidence bundle contains the eight patches, ordered
run records, sampling intervals and observer script.

Across 48 runs the client scheduled 1,480,000 transfers.
The audit checked all 1,476,037 accepted transactions.
The table includes every candidate with at least two runs per load.
The CSV also lists the single trials for p141, p142 and p145.

Each time is a median over runs, including runs that missed offers.
The p99 column bounds the median of the trial p99 times from journal
admission to terminal commit. “Missed” counts scheduled transfers that
were never accepted. A faster drain with fewer accepted transfers does
not establish a speedup at equal work.

| Trial | Build | Qualified | Missed | Time through drain | p99 terminal time |
| --- | --- | ---: | ---: | ---: | ---: |
| a | p140 | 0/3 | 0 | 164.99 s | 92.60–92.68 s |
| a | p143 | 0/3 | 885 | 126.63 s | 47.28–47.35 s |
| a | p146 | 0/3 | 0 | 118.29 s | 37.80–37.88 s |
| a | p156 | 0/2 | 0 | 120.25 s | 44.15–44.23 s |
| a | p157 | 0/2 | 0 | 119.90 s | 43.79–43.87 s |
| b | p140 | 3/3 | 0 | 108.24 s | 9.56–9.63 s |
| b | p143 | 1/3 | 4 | 107.16 s | 9.43–9.50 s |
| b | p146 | 1/3 | 612 | 108.84 s | 9.51–9.58 s |
| b | p156 | 2/2 | 0 | 107.28 s | 9.58–9.65 s |
| b | p157 | 2/2 | 0 | 108.23 s | 9.42–9.49 s |
| c | p140 | 0/3 | 1,356 | 124.26 s | 30.72–30.80 s |
| c | p143 | 0/3 | 4 | 112.02 s | 23.18–23.25 s |
| c | p146 | 0/3 | 82 | 108.72 s | 15.28–15.36 s |
| c | p156 | 0/2 | 14 | 108.89 s | 14.62–14.70 s |
| c | p157 | 0/2 | 0 | 108.76 s | 14.33–14.41 s |

Engine uses **p157**. On load **a** it cleared exactly the same amount
of work as the control in 27% less time. It leaves the existing limits
in place on small pages. On **b**, both adaptive builds passed both
runs. Their small samples and different run order provide little basis
to rank the two by speed. The stricter 512 threshold kept the higher
limit confined to larger pages and made fewer candidate checks in both
single-sender trials than the 256 threshold.

All four adaptive **c** runs returned 101 load samples. In each, the
slowest chain balance read took more than 400 ms and the slowest journal
read stayed under 10 ms. The 250 ms sampling limit applies to the whole
read. These runs also missed the backlog test. A quicker drain with the
larger pages does not establish 365 sustained transfers per second.

## EVM preparation and broadcast limits

[stages.csv](stages.csv) separates three limits on one sender. Preparation
includes gas checks and signing. Broadcast limits in-flight submissions.
Each group needs a durable authorization before broadcast. A larger group
covers more first sends with one authorization. Recovery keeps groups of at
most 32 because it also checks for receipts.

All builds start from `50e1a7c893ca086a593b64b9e7b262708a1d599b`. The
local evidence archive includes patches for the changed builds and the
observer. Use the matching build and set `--broadcast-concurrency` to
the value in **Send**. Preparation and group sizes were compiled into
these trials.

| Build | Parallel preparation | Maximum first-send group |
| --- | ---: | ---: |
| p160 | 32 | 32 |
| p161 | 32 | 64 |
| p162 | 96 | 32 |
| p163 | 96 | 64 |

Every trial uses one-second Anvil blocks, depth two, 100 workers,
a 100 ms queue poll, 64 clients and a 300-second drain allowance. As
in the [receipt experiments](#evm-receipt-polling-under-load), the trial
prefix identifies the offered load.

| Trial | Senders | Nonce window each | Offers/s | Seconds |
| --- | ---: | ---: | ---: | ---: |
| a | 1 | 1024 | 280 | 100 |
| b | 8 | 50 | 280 | 100 |
| c | 2 | 1024 | 365 | 100 |
| d | 8 | 1024 | 420 | 120 |
| e | 1 | 1024 | 235 | 100 |
| f | 2 | 1024 | 330 | 100 |

The audit checked 2,362,863 accepted transfers of
2,365,700 offers across 70 runs. Misses sum all offers
that did not result in admission. Other columns give medians per setting.
Signed p50 and terminal p99 bound the corresponding median percentile in
seconds from journal admission. Time includes drain. Use the qualification
check to distinguish sustained load from a backlog cleared after load.

| Trial | Build | Send | Qualified | Misses | Signed p50 | Terminal p99 | Time |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| a | p160 | 32 | 0/3 | 0 | 24.58–24.65 s | 49.89–49.96 s | 121.35 s |
| a | p160 | 128 | 0/3 | 14 | 16.26–16.34 s | 41.81–41.89 s | 122.45 s |
| a | p161 | 128 | 0/3 | 0 | 16.05–16.13 s | 30.66–30.74 s | 113.85 s |
| a | p162 | 128 | 0/3 | 3 | 7.43–7.49 s | 24.09–24.15 s | 113.00 s |
| a | p163 | 128 | 0/3 | 849 | 1.60–1.67 s | 18.19–18.26 s | 109.47 s |
| b | p160 | 32 | 1/3 | 3 | 0.45–0.52 s | 9.68–9.75 s | 108.03 s |
| b | p160 | 128 | 2/3 | 160 | 0.51–0.58 s | 9.57–9.64 s | 108.27 s |
| b | p161 | 128 | 2/3 | 0 | 0.43–0.50 s | 9.58–9.65 s | 108.90 s |
| b | p162 | 128 | 0/1 | 8 | 0.58–0.66 s | 9.82–9.89 s | 108.47 s |
| b | p163 | 128 | 2/3 | 11 | 0.42–0.49 s | 9.44–9.52 s | 108.44 s |
| c | p160 | 32 | 0/3 | 441 | 2.71–2.79 s | 12.80–12.87 s | 107.15 s |
| c | p160 | 128 | 1/3 | 0 | 1.62–1.69 s | 12.17–12.24 s | 108.19 s |
| c | p161 | 128 | 0/3 | 628 | 1.05–1.12 s | 11.95–12.03 s | 106.72 s |
| c | p162 | 128 | 0/1 | 0 | 8.55–8.63 s | 29.05–29.12 s | 112.80 s |
| c | p163 | 128 | 0/3 | 0 | 0.55–0.62 s | 11.45–11.52 s | 108.53 s |
| d | p160 | 32 | 0/3 | 199 | 0.23–0.30 s | 9.84–9.91 s | 128.43 s |
| d | p160 | 128 | 0/3 | 505 | 0.22–0.30 s | 9.58–9.65 s | 128.40 s |
| d | p161 | 128 | 0/3 | 0 | 0.22–0.29 s | 9.67–9.74 s | 128.42 s |
| d | p162 | 128 | 0/1 | 16 | 27.85–27.92 s | 63.82–63.89 s | 152.38 s |
| d | p163 | 128 | 1/3 | 0 | 0.22–0.29 s | 9.60–9.67 s | 128.36 s |
| e | p160 | 32 | 0/2 | 0 | 10.97–11.04 s | 26.00–26.07 s | 112.93 s |
| e | p160 | 128 | 0/2 | 0 | 8.45–8.51 s | 23.06–23.13 s | 112.29 s |
| e | p161 | 128 | 0/2 | 0 | 2.72–2.79 s | 13.75–13.83 s | 105.24 s |
| e | p163 | 128 | 0/2 | 0 | 0.67–0.74 s | 10.94–11.01 s | 105.71 s |
| f | p160 | 32 | 0/2 | 0 | 1.61–1.68 s | 11.20–11.28 s | 106.65 s |
| f | p160 | 128 | 1/2 | 0 | 1.12–1.19 s | 10.90–10.97 s | 107.54 s |
| f | p161 | 128 | 1/2 | 0 | 0.65–0.72 s | 10.53–10.61 s | 105.41 s |
| f | p163 | 128 | 1/2 | 0 | 0.27–0.34 s | 10.75–10.83 s | 105.94 s |

The CSV includes cumulative worker time in the handler, send, durable
authorization and confirmation phases. Authorization is part of send.
Handlers on different wallets can overlap. These values include waiting
time and should not be added to estimate CPU or elapsed time.

The observer took one metrics snapshot after drain. The `authorizations`
and `broadcast_rpc` columns count worker authorization groups and
individual send calls. The number of [timed SQLite commits](../../core/src/recovery.rs)
across the process and their total duration appear under `sql_commits`
and `sql_commit_sum_s`. These include other work such as admission and
settlement. Storage latency can vary between trials even with identical
durability settings.

On **a**, p160 with 32 sends and p161 with 128 sends both admitted and
settled all 84,000 scheduled transfers across their three trials. Median
authorization calls per run fell from 879 to 445 and the time inside
authorization fell from 33.01 to 18.25 seconds. The median time to clear
28,000 transfers fell 6.2%. Even with 128 send slots, p160 still needed
882 authorization calls in the median run. The larger first-send groups
removed about half the calls to that specific part of the worker.
Each transaction still needs its own durable reservation.

The shortest median time for **a** came from p163. In its second run
849 offers never obtained a free client slot. The individual runs varied
even when the settings were identical. For example, the second p160 trial
on **a** at 128 send slots spent 73.0 seconds committing SQLite transactions,
well above the 44.4-second median. These runs reveal sensitivity to
shared storage, client capacity and RPC timing.

At **e** the two p163 trials reduced median time to signing to about
0.71 s, down from about 11 s on p160 with 32 sends. Median p99 time to
a terminal decision fell from about 26 s to 11 s. All eight runs cleared
23,500 transfers each. No run qualified at 235/s. Both p163 runs had
gaps in observations. At **f**, signing still benefited, but the median
time to clear all 33,000 transfers changed by less than a second between
those configurations. Only one of two p163 runs qualified at 330/s.

The shipped defaults keep 32 preparation tasks and 32 broadcasts per
worker. Raising the broadcast limit above 32 allows larger first-send
grants. To test the p163 limits on the new build, pass
`--preparation-concurrency 96 --broadcast-concurrency 128` to the
[pool benchmark](../../scripts/benchmarks/README.md) and set the same
nonce window. Check signing latency, queue growth and settlement together
before applying either change to a service. Multiple active wallets
can each reach those limits.

## EVM crash recovery experiment

[Six restart trials](recovery.csv) compare recovery before and after
Engine began authorizing up to 32 reserved transactions together. The
two development revisions also differ in how they validate signed rows
and RPC replies. The runs alternate in the order A, B, B, A, A, B.
A preliminary pair tested the crash barrier and is excluded.

Each run used one EVM sender, 256 transfers, a nonce window of 256,
eight workers, 32 concurrent broadcasts, a 12-second lease and depth 5.
A loopback proxy held the first nonce lookup until every admission had
finished. It then blocked the first 32 sends and checked the signed bytes
against SQLite. We killed Engine with SIGKILL before any send reached Anvil.
At that point Redis held all 256 reservations and SQLite had authorized
32 sends. We restarted Engine against Anvil directly with the same stores.

| Build | Grants after restart | Worker time, s | Restart to settlement, s |
| --- | ---: | ---: | ---: |
| A · `156febb` | 256 | 2.972 (2.946–2.990) | 20.07 (19.91–24.54) |
| B · `0048a11` | 8 | 0.143 (0.141–0.149) | 16.99 (16.98–17.17) |

Each row gives the median and range of three runs. `worker_s` sums the
`recover_borrowed` phase on the restarted server. `settled_s` measures
wall time from process launch to all terminal outcomes, including waiting
for the previous lease to expire and for blocks to confirm. Both builds
performed 256 receipt probes and 256 broadcasts on restart in every run.
All 1,536 transfers passed the receipt, nonce, status and balance checks.
No reservation remained. This cut measures a burst of unsent transactions.
Other [crash tests](../../LOCAL_TESTING.md#fault-scenarios) cover sends
whose outcome Engine cannot yet tell.

## Builds and verification

The original measurements ran on 13–15 December 2026 UTC. On 16 December
we repeated the signer comparison, the single-signer workloads, the
status reads, the mixed loads and the two tuning examples. We also tried a larger
EVM roster and more Solana workers.
One Apple M4 ran the client, Redis, Engine and the local validators.
All release builds used the locked Rust workspace. The hashes identify
the measured macOS binaries.

| Build | Source revision | SHA-256 of `thirdweb-engine` |
| --- | --- | --- |
| Previous `main` | `002440fece1642860b7838714f7efaa8911342f0` | `b8113d2ce21222c8439862dccfb6cbc28937317c0fc3acf240009481b6325766` |
| Original pool build | `bd599000e79833adc2ad91c4b018de609e778801` | `69cb06c8129da7da99020f729e670d841de051189b3ea1a8cdbb80a2345d7d77` |
| Updated engine | `d510772b4173e634eddf19086b7446b432b1aef2` | `2e39fa428b6a0ee98f6e5036ced0745ac0aeb855d1dd688ae86b06706e96ba5e` |

The updated engine and the fixed repeat driver came from `d510772`. The
remaining worker, mixed and status trials use the reporting fix above.
The first five [tuner searches](../tuning.md) used `7a484d6`, which
reduces the starting concurrency for large EVM rosters. For the
`evm-auto` search we used `e6b8c62`, which also tries one preparation
and one broadcast per worker after a miss. The measured server is
unchanged. The
[single-signer comparison](../performance.md#single-signer-comparison)
used the same scripts and arguments on both binaries. For those timings
we used the EVM driver from main and the Solana driver with automatic
validator port selection, both as checked in at `d510772`. The
[signer comparison](repeat.csv) kept the original 64-client limit and
the four profiles unchanged.

The current local drivers also [escape journal paths](../../scripts/local_journal.py)
when opening SQLite in read-only mode, close connections after each read
and release HTTP error responses. The timing tables retain the original
measurements. These changes leave the server and the pool load driver
unchanged.

The [earlier pool results](earlier-pools.md) use `bd59900`.
Its hour-long repeat used the driver from
`6fb99aacaf008c6f5d6bf787243c191703f82c8a`. That change increased
local validator history for long trials and made missing receipts
explicit audit failures. The development experiments above specify
their own revisions and settings. Rebuilding in a different environment
can change binary hashes.

### Dependency changes

The new `Cargo.lock` lists 740 packages, down from 797. The build graph
of `thirdweb-engine` shrank by 57 distinct packages on each target.
These counts include the server, build tools selected by Cargo and
workspace crates. They exclude development-only dependencies.

| Target | Previous | New |
| --- | ---: | ---: |
| Apple Silicon | 574 | 517 |
| Linux arm64 | 569 | 512 |
| Linux x86-64 | 570 | 513 |

To reproduce, run this command on each revision and replace the target
as needed. Both Linux counts use the GNU environment.

```sh
cargo tree --locked -p thirdweb-engine --target aarch64-apple-darwin --edges normal,build --prefix none --format '{p}' --charset ascii | sed 's/ ([*])$//' | LC_ALL=C sort -u | wc -l
```

We ran `cargo audit` 0.22.2 on both lockfiles with no advisory exclusions.
At RustSec database revision `9af89d8dc6de67777f9d58b78106c8add835ea2b`
the baseline had one reported vulnerability and two yanked releases.
The new lockfile had zero of either. Both had six warnings for unmaintained
versions. [Signing dependencies and remaining risks](../design/dependency-security.md)

### Verification results

The [verification suite](../../formal/README.md) checks behavior separately
from timing. On macOS, `just test` recorded **580 Rust test passes**,
including targeted runs against a disposable Redis, plus 339 Python tests
and 32 Node.js tests. `just verify` also passed 62 runner checks and 24
Rust reference tests. The 339 Python tests and 62 runner checks passed
on Python 3.9.6 and 3.14.2. Both generated identical offline reports.

At [e6b8c62](https://github.com/alfongj-com/engine-core/commit/e6b8c62042a8d30c293181359f4f01e7543bf873)
the [Linux suite](https://github.com/alfongj-com/engine-core/actions/runs/49802228793)
passed all 15 local-chain scenarios. All 12 scenarios that counted
duplicate effects reported zero. They exercise crashes, lost responses,
queue loss, Redis rollback and EVM reorgs. The
[formal checks](https://github.com/alfongj-com/engine-core/actions/runs/49802228959)
cover every combination of a missed screen, repeat, hold or three passes
for both concurrency limits at one offer on a 256-sender roster.

We also repeated the recovery and size checks on the updated engine.

- Eight successive process kills raced overlapping submissions to both
  families. On the last cut, 554 IDs had durable records and clients had
  received successful replies for 512 distinct IDs. Resubmitting the original
  IDs yielded 800 verified transfers on each chain.
- A maximum-size roster used 256 addresses per family. IDs were selected
  deliberately to exercise each member exactly four times. After the process
  was killed, all 2,048 transfers settled on restart before any client retry.
  Every subsequent retry preserved its signer. Both checks reconciled signed
  transactions, fees and recipient balances and checked each status response.

### Linux and Docker

The updated [Compose deployment](../../server/DOCKER.md) uses an
authenticated, memory-bounded Redis primary. We checked credential
handling, health, provisioning, restart, reattachment and adding signers.
Run the [demo](../../LOCAL_TESTING.md#fastest-end-to-end-check) with
disposable keys before setting up a persistent journal.

In an earlier deployment check the Linux arm64 builder passed 551 Rust
test executions with a disposable Redis and no external network. The build
context included 293 files and excluded planted test keys, a journal,
environment files and local settings. We ran the [Compose deployment](../../server/DOCKER.md)
on a disposable virtual machine. Its chain was a separate local Anvil node.

After 64 transfers we paused block production, admitted 64 more and killed
the server. Compose restarted it once. After mining resumed, all 128
settled without client retries. We checked token rotation, grew and drained
the pool, retired signers, added a second pool and tested startup with a
missing key file. The broken deployment stopped after three restart attempts.
After fixing it and restarting Redis, we checked all 384 receipts, hashes,
nonces and balances across ten active wallets.

We also ran the offline demo on a read-only filesystem with loopback
networking. We exported the image, imported it again, and repeated the
32-transfer default and the 128-transfer queue rebuild with eight signers.
These deployment checks are separate from the throughput runs.

### State space and Rust checks

The macOS and [Linux checks](https://github.com/alfongj-com/engine-core/actions/runs/49676051006)
agreed on every model outcome, Rust assertion and replay observation on
`08adf98`. This snapshot counts a configuration as successful only when it
produces the specified result.

- TLC exhausted 77 positive configurations across 56 models. The sum of
  per-configuration distinct state counts was 11,695,593. Another 408 fault
  cases, 141 reachability witnesses and 20 boundary cases produced their
  required counterexamples. [Per-model results](models.csv)
- Kani verified 45 properties. The suite rejected 107 deliberately broken
  variants at their named assertions. The [fee proofs](../../formal/fees.md#exact-arithmetic-argument)
  cover every `u32` multiplier for the capped replacement calculation.
  The [history invariant](../../formal/pools.md#history-invariant)
  covers sequences of journal policy decisions. [108 database cases](../../formal/pools.md#journal-transition-tests)
  check the real SQLite and Redis transitions against the decision table.
- [Model replay](../../formal/pools.md#replay-the-journal) exercised all 2,514
  distinct durable changes in the two-intent pool model and checked both
  intents and the Redis checkpoint after each of 6,970 steps. Further runs
  raced 3,156 competing or duplicate writes.
- The [benchmark reader](../../formal/pools.md#check-intervening-journal-writes)
  matched 8,586 trace positions and all 48 inputs to its per-ID check.
- [HTTP retries after recovery](../../formal/pools.md#poolretry) covered all 244
  projected replies over 37 original admissions, including a full EVM queue.
- [Pool reads and restarts](../../formal/pools.md#poolviews) link four models.
  The HTTP replay covered 784 pairs of rows and 256 page cases. Signer checks
  covered 900 combinations of completed and unfinished assignments and rosters
  in addition to 450 restart decisions. [Status batching](../../formal/shared-reads.md#replay-response-positions)
  covered 42,696 positions in 1,944 HTTP requests.

State counts belong to separate finite models whose domains overlap.
The models do not cover every state of the running service. See the
[coverage inventory](../../formal/coverage.md) for the proof assumptions,
including trusted RPCs, functioning storage and one journal owner.
