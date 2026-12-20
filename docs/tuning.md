# Tune a signer pool for a chain

**Pick a chain and a transaction rate.** Engine will try different pool sizes
and queue settings on your machine. It reports how many funded addresses
to use and which settings passed three independent runs. All transfers
stay on disposable local validators. No wallet, token or live funds needed.

## Run it

Install the [local tools](../LOCAL_TESTING.md#tools). Both chains need
Python, Rust and Redis. EVM needs Anvil. Solana needs Agave's
`solana-test-validator`. Run one test at a time from the repository root.

```sh
# Preview the plan without services or network access.
python3 scripts/tune.py --chain evm --chain-id 8453 --target-tps 100 --plan

# Find the smallest tested setup that holds 100 transfers/s.
python3 scripts/tune.py --chain evm --chain-id 8453 --target-tps 100

# Find the best confirmed offer from this list.
python3 scripts/tune.py --chain solana --chain-id local --rates 100 200 250 300 350
```

With the optional `just` command runner, use this shortcut for the
same [Python script](../scripts/tune.py).

```sh
just tune evm 10 --target-tps 120 \
  --signers 1 2 5 10 --max-window 128 --out "$HOME/engine-tune-op"
```

Use a new output directory each time. Omit `--out` for a private temporary
directory. The first run builds the release binaries. Use `--bin-dir target/release`
to reuse a known build. **For a quick installation check**, replace the rate
flags with `--smoke`. It audits 32 transfers and issues no recommendation.

A passing target needs at least **nine minutes of load**, plus startup,
drain and receipt checks. Trying more settings or rates takes longer.
With no rate flags the search starts at 5 TPS and steps up to 400 TPS.
Use `--target-tps` to answer one capacity question quickly.

## Choose limits that match deployment

| Goal | Example flags | What they control |
| --- | --- | --- |
| Limit funding | `--signers 1 2 4 8` | Try these pool sizes, in order. Default 1, 2, 5 and 10. Maximum 256 per chain. |
| Respect an EVM sender queue | `--max-window 64` | Cap every candidate at the provider's pending transaction limit per sender. Supply the limit yourself. |
| Explore EVM width | `--windows 16 50 128 --concurrency 8 32` | Pending nonces per sender, then parallel preparation and broadcast per worker. Default windows are 50, 256 and 1,024. Above 16 senders, the tuner tries a reduced limit and can fall back to one. |
| Size EVM workers | `--workers 100 128 256` | Try each count for every signer and window setting. By default each trial has at least 100 workers and at least one per signer. Each active wallet and chain pair needs a worker for independent progress. |
| Model a different EVM chain | `--block-seconds 2 --gas-limit 30000000 --depth 3` | Simulated block interval, block gas limit and confirmation depth. Manual values take precedence over calibration. |
| Explore Solana width | `--workers 64 100 256 --solana-recipients 16` | Test executor counts with 1 s polling and 5 ms status collection, then 5 s and 25 ms. Defaults are 100 and 256 workers and one shared destination. |
| Model the RPC connection | `--rpc-delay-ms 20` | Add 20 ms per Engine HTTP request through a local proxy. The independent audit uses a direct connection. |
| Set budgets | `--max-p99-ms 250 --max-rpc-rps 800` | Reject a trial above the admission latency or RPC peak. The peak counts each method in a batch in a sliding second. This measures demand and does not throttle it. |
| Limit the search | `--clients 64 --max-trials 24` | Bound concurrent HTTP submissions and total trials. Defaults are 64 and 48. Reaching the limit before confirmation issues no settings. |

**EVM** uses the selected chain ID for signing, routing and receipt checks.
The simulated defaults are depth two and 100 million gas per block.
Cadence presets use [Ethereum](https://ethereum.org/developers/docs/blocks/)
at 12 s (1 and 11155111), [OP Mainnet](https://docs.optimism.io/op-stack/transactions/transaction-finality)
at 2 s (10 and 11155420), [Base](https://docs.base.org/specifications/transactions/transaction-finality)
at 200 ms (8453) and [Arbitrum One](https://docs.arbitrum.io/how-arbitrum-works/deep-dives/sequencer)
at 250 ms (42161). Other IDs use a one-second local interval unless overridden.
These presets only set local mining cadence. Choose a separate
[finality policy](design/chain-compatibility.md) for deployment.

A window is the number of fresh nonces allowed in flight per address.
For 120 transfers/s and two-second blocks, one block brings about 240
arrivals. A 128-wide window needs at least two addresses, with room to
spare for uneven routing and RPC delays. The tuner skips settings where
one block of arrivals exceeds either the combined windows or the gas
limit at 21,000 gas per transfer. Chain 1628 caps the window at 20.
The test uses ordinary EOAs. Delegation or a failed delegation check
limits fresh work to one per sender.

**Large EVM pools** can overwhelm one RPC during a burst. With 256
active workers and 32 preparations each, as many as 8,192 preparations
can overlap. A local 12,800-transfer burst at those settings still had
6,064 IDs without a final decision after eight minutes of drain.

Unless you specify `--concurrency`, the tuner starts with the smaller
of 32 and 512 divided by the number of senders, rounded down. It applies
that limit to each worker for preparation and separately for broadcast.
This gives 32 for ten senders, eight for 64 and two for 256.
Above 16 senders the tuner also tries **one at a time per worker**
if the first limit misses. A recommendation still needs a new screen,
repeat and hold for that limit. To restrict the search to specific limits, list them
with `--concurrency`. The server still defaults to 32 for both settings.
Receipt checks, other queues and other chains add RPC traffic. Check the
budgets and test bursts separately from steady load.

```sh
python3 scripts/tune.py --chain evm --chain-id 31337 --target-tps 200 \
  --signers 256 --windows 50 --concurrency 1 2 4
```

**Solana** accepts `local`, `devnet` and `mainnet` with or without the
`solana:` prefix. A payer has no EVM nonce window. Worker count and
confirmation polling can matter more than payer count. All tests use
`solana:local` at finalized commitment. The public cluster selection
controls the expected genesis for calibration. Without calibration the
three labels run the same local workload.

### Tune a Solana priority budget

After choosing a pool size, hold the workload steady and compare inclusion
and cost under contention. This example uses five payers, six requests
per slot, a transfer plus a 240-byte memo and a two-slot target.

```sh
just landing --members 5 --arms sized adaptive --batch 6 --slots 48 \
  --target 2 --cap 50000 --work-bytes 240
```

`sized` spends zero on priority. `adaptive` can spend up to 50,000 lamports
per transaction here. Try lower caps with the same offered load and compare
the fraction on time and fees per success. Include late and failed sends
in the denominator for the on-time rate. If neither meets the target, check
queue delay and account contention before increasing the budget. Change
`--work-bytes` to `0` for a plain transfer. Add `--price 125000 --surge 400000`
to change competitors’ bids in the middle third. These are local scenarios.
Validate the [fee settings](solana-landing.md) on your own workload before
relying on a [measured rate](benchmarks/solana-landing.md).

### Separate fee pressure from delivery delays

Keep the payer count and bid fixed while testing a slow RPC. Both runs
use a disposable validator. The relay holds the first RPC send for every
fourth transfer for 1.2 seconds.

```sh
just landing --members 5 --arms adaptive --slots 12 --relay delay
just landing --members 5 --arms adaptive --slots 12 --relay delay --leader-routing
```

Compare the fraction included within two slots and the fee per success.
The relay checks whether each delayed signature already appeared on the
validator before forwarding. Repeat with `--relay clean` to measure overhead.
The automated pool search uses RPC alone. Recheck its chosen settings
with the [routed throughput test](benchmarks/solana-delivery.md#reproduce)
before enabling [leader routing](solana-delivery.md).

## Use your RPC

Set `ENGINE_TUNE_RPC_URL` through your secret manager and opt in explicitly.
Use HTTPS or loopback HTTP. Keep credentials out of command arguments.
The endpoint is separate from Engine's deployment configuration.

```sh
python3 scripts/tune.py --chain evm --chain-id 8453 --probe-rpc --target-tps 100 --max-window 64
python3 scripts/tune.py --chain solana --chain-id devnet --probe-rpc --target-tps 200
```

Point the variable at the matching network for each command. The probe
reads the EVM chain ID or Solana genesis twice and samples five head
reads. EVM also reads three headers for the latest gas limit and mean
block interval over up to 128 blocks. The median head-read time, rounded
up to milliseconds, becomes extra local HTTP delay. A mismatched identity,
changed EVM header or backward head stops the run.

The probe makes at most ten serial reads. It never sends a signed transaction
to that endpoint. It cannot infer pending limits, throttling under load,
provider billing weights or real block contention. Supply known budgets.
The local metering proxy adds its own cost, even at zero delay.

## Read the result

Open the printed **`report.html`** in a browser. Its charts and numbers
are embedded and work with JavaScript disabled. Refresh after each trial
to see new measurements. An interrupted search keeps the completed trials
without recommending settings. **`summary.json`** records
the profile, binary digest, tested settings, every verdict and the three
winning filenames. **`trial-*.json`** contains per-second samples, signer
counts, the settlement audit outcome and optional RPC measurements.

The search favors fewer addresses, then smaller windows or worker pools.
It checks how the scheduled IDs would route before starting. If a short
sample leaves a signer idle, it skips that pair and still considers larger
offers. A measured miss rules out that setting at the same and higher
rates. The automatic search tries to confirm the highest screened offer,
falling back if needed.
`--target-tps` never falls back to a lower rate. This bounded search can
miss a viable setting after a transient slowdown.

Each screen and repeat lasts 120 seconds. The final hold lasts 300 seconds.
All three use the same setting and offer in fresh environments with Redis
AOF synced on every write and SQLite FULL. Change the durations with
`--seconds` and `--hold-seconds`. The drain deadline defaults to 480 seconds.

- Every scheduled transfer must be accepted, each signer must do work
  and every transfer must pass the [settlement audit](../formal/pools.md#check-the-boundary).
- Client dispatch must stay within 50 ms of schedule. Each stage must
  reach at least 95% of the offer during the last minute with complete
  observations and [bounded backlogs](performance.md#what-rate-passed-three-times).
  Work completed during drain does not count toward that rate.
- Admission p99 includes client wait. RPC and latency budgets apply to
  every timed trial. Uncertain admission, failed verification, an RPC
  meter error or an incomplete drain aborts the search.

Only a confirmed run writes **`recommendation.env`**. Exit code 0 means
confirmation or a successful smoke check. Code 2 means no match or invalid
arguments. A failed trial audit or exhausted trial limit returns 1.
Check the console and available evidence before changing the offer.

## What the tuner caught on one machine

These six searches used one Apple M4, 64 client slots, one recipient
and no added RPC delay. EVM chain 10 had two-second blocks and 31337 had
one-second blocks. Both used depth two. Solana used finalized status.
Each search started fresh and kept its own misses.

**Read the settings** from left to right. EVM lists senders, workers,
nonce window and concurrency per worker. Solana lists payers, workers,
poll interval and time to collect status reads. Hold TPS covers the
final minute of the five-minute run. The p99 column gives the highest
admission p99 across the three qualifying runs.

| Search | Trials | Settings | Offer/s | Hold TPS | p99, ms |
| --- | ---: | --- | ---: | ---: | ---: |
| EVM 10 | 7 | 5 / 100 / 50 / 32 | 120 | 119.6 | 82.3 |
| Solana 200/s | 5 | 1 / 100 / 5 s / 25 ms | 200 | 201.3 | 114.7 |
| EVM 31337, limit of two | 7 | 256 / 256 / 50 / 2 | 100 | 99.6 | 135.7 |
| EVM 31337, limits 1, 2, 4 | 3 | 256 / 256 / 50 / 1 | 200 | 200.3 | 147.2 |
| EVM 31337, automatic | 3 | 256 / 256 / 50 / 2 | 200 | 199.2 | 151.6 |
| Solana 300/s | 9 | No match | — | — | — |

**All 929,995 accepted transfers settled** out of 930,000
scheduled. The [data from all 34 trials](benchmarks/tuning.csv) include
misses and the three selected runs for each recommendation.

**A larger window does not guarantee enough capacity.** On chain 10,
two senders with 128 pending slots each reached 117.8 settlements/s
at an offer of 120/s. The unsigned queue grew from 62 to 101 in the
last minute. Five senders with just 50 slots each passed all three
checks at 120/s. The hold finished its last minute at 119.6/s.

**A second payer was unnecessary at 200/s.** With one Solana payer,
100 workers, one-second polling and 5 ms collection, the repeat ended
with 230 unsigned requests, up from 57. Keeping the same payer and worker
count and switching to five-second polling with 25 ms collection passed
all three checks. We changed both timing settings together.

**More workers were insufficient at 300/s.** Across 320, 384 and 512
workers with both polling schedules, none of the six settings confirmed
the target. Three passed their first screen. All three missed a repeat.
Of 324,000 scheduled transfers, 323,995 were admitted and all settled.
The tuner issued no recommendation for that search.

**One good run can mislead.** With 256 EVM senders, two preparations and
two broadcasts per worker, the first trials at 150 and 200/s both passed.
On repeat at 200/s, the last minute reached 199.0 settlements/s, but the
unsigned queue grew from 93 to 99 with a fitted trend of 0.121/s. At
150/s it grew from 68 to 80 at 0.112/s. Both exceeded the 0.1/s limit.
The tuner went back to 100/s and confirmed it. In a separate 200/s
search with limits of one, two and four, the first setting passed all
three trials. All 108,000 transfers settled. We added the lower limit as
an automatic fallback for large rosters and repeated the 200/s search.
This time the initial limit of two passed all three trials, with 199.2/s
in the last minute. The tuner never needed the fallback on that run.
Both results matter when choosing headroom. See also the
[burst tests at 256 workers](performance.md#reducing-per-worker-concurrency).

**Run these searches locally** with the same chain and load flags.
Each line is an independent search. Use the [build table](benchmarks/README.md#builds-and-verification)
to identify the measured server.

```sh
just tune evm 10 --rates 20 40 80 120 --signers 1 2 5 --max-window 128
just tune solana local --target-tps 200 --signers 1 2
just tune evm 31337 --rates 100 150 200 --signers 256 --windows 50 --concurrency 2
just tune evm 31337 --target-tps 200 --signers 256 --windows 50 --concurrency 1 2 4
just tune evm 31337 --target-tps 200 --signers 256 --windows 50
just tune solana local --target-tps 300 --signers 1 --workers 320 384 512
```

We applied the first two recommendations to one local server with a
single pool generated using `--evm 5 --solana 1`. Pool sizes for the two
chains can differ.
After restarting it with 128 submitted requests, we retried every ID.
All kept the same signer, settled and returned the same assignment on
another retry. Each of the nine settings was rejected when we tried an
invalid value. This small restart test checks the configuration. For
simultaneous traffic see the [mixed load tests](performance.md#both-chains-on-one-server).

## Apply the result

1. Review the recommended member count against your funding and permission
   requirements. Use that count in `--evm` or `--solana` when
   [creating a pool](signer-pools.md#1-create-the-keys-offline). For an
   existing pool, [add or drain members](signer-pools.md#5-add-or-retire-addresses)
   while preserving the keys for unfinished work.
2. Copy the reviewed values into your [service environment](operations.md#observe-and-tune)
   or [Compose environment file](../server/DOCKER.md#1-create-private-settings-for-engine-and-redis).
   Queue settings affect **the whole Engine process**. The tuner never
   edits a deployment, provisions permanent keys or changes finality.
3. Validate representative calls on staging with headroom. Watch unsigned
   work, settlement rate, RPC limits and payer balances. Recheck combined
   traffic if chains share a process. Local native transfers do not predict
   contract execution, program account contention, remote signing or mainnet TPS.
