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

The window estimate is a starting point. On one Apple M4, the
[benchmark build](benchmarks/README.md#builds-and-verification) ran
the following search with two-second Anvil blocks, depth two and
64 client slots. No extra RPC delay was configured.

```sh
just tune evm 10 --rates 20 40 80 120 --signers 1 2 5 --max-window 128
```

One sender passed the screens at 20 and 40 TPS. Two passed at 80.
The remaining trials all offered 120 TPS.

| Senders | Pending per sender | Screen | Repeat | Five-minute hold | Decision |
| ---: | ---: | ---: | ---: | ---: | --- |
| 2 | 128 | 113.3 | — | — | Below the 114 TPS floor |
| 5 | 50 | 121.8 | 122.0 | 120.6 | Unsigned backlog grew from 60 to 83 with a fitted trend of 0.347/s |
| 5 | 128 | 123.0 | 123.6 | 122.2 | Confirmed at 120 TPS with worst admission p99 of 75.5 ms |

Each rate is **settlements/s during the last minute**. Earlier arrivals
can settle in that minute, so a reading above 120 does not increase the
recommended offer. All 160,800 transfers across ten trials eventually
settled. The final settlement count alone would have hidden both misses.

On the same machine, `just tune solana local --target-tps 200 --signers 1 2`
kept **one payer**. With 100 workers, two polling configurations passed
both short trials but fell to 186.3 and 175.1 settlements/s during the
last minute of the hold. With 256 workers, one-second polling and 5 ms
collection, the last minute reached 199.9/s. The unsigned queue started
and ended that minute at 22. All 324,000 transfers settled across nine trials.

[All 19 trials](benchmarks/tuning.csv) include missed offers, queue growth,
per-signer counts and the runs behind each recommendation. Run the search
on your own hardware before choosing a deployment size.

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
