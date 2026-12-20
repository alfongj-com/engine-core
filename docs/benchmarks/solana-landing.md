# Solana landing under congestion

These trials compare bids. The [delivery trials](solana-delivery.md)
hold the bid policy fixed and change how signed transactions reach validators.

**The five-payer surge hit 97.61% on time at 32,147 lamports per success
with adaptive pricing.** Keeping the original bid hit 58.72% at 19,500.
Paying the full priority budget hit 100% at 55,000. For simple transfers,
sizing alone reached 100% at 16 requests per slot. At 48 it fell to 17.30%
while adaptive bidding still reached 100%.

On time means the transfer succeeded and landed within **two slots** of
submission. We checked every result at finalized commitment. All trials
ran on disposable local Agave validators. These figures describe this
workload and machine. Public networks have different programs, leaders,
contention and RPC latency.

[Choose a fee policy](../solana-landing.md) · [Trial CSV](solana-landing.csv) ·
[Method](#how-to-read-the-results) · [Reproduce](#reproduce)

## When the competing price changes

![Five-payer test over 72 batches. During the surge 94.21% of adaptive transfers and 12.73% at the starting price landed on time. The full priority budget reached 100%.](solana-landing-surge.svg)

We sent six heavier transactions per slot. Other traffic paid 125,000
micro-lamports per compute unit (CU), then 400,000 for the middle 24
batches, then 125,000 again. Each policy below ran three times for
1,296 transfers. Costs are in lamports and include the signature fee.

| Policy | Before | Surge | After | Overall | Per success | Per timely success |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Main · starting bid | 98.61% | 12.73% | 64.81% | 58.72% | 19,500 | 33,209 |
| Main · full budget | 100% | 100% | 100% | 100% | 55,000 | 55,000 |
| **Adaptive** | **98.61%** | **94.21%** | **100%** | **97.61%** | **32,147** | **32,935** |

- Holding the starting bid missed **535** deadlines. Adaptive missed
  **31**. Each policy paid for its late transactions. Including those
  fees, the cost per timely success was nearly equal.
- The full-budget policy bought the last 31 timely inclusions. Adaptive
  saved **41.6%** per success, with p95 inclusion in two slots and p99
  in six. Its three on-time rates ranged from 97.45% to 97.69%.
- The backlog took time to clear. In all three adaptive runs, expensive
  competitors still landed in the 11th slot after new bids fell.
  Engine returned to the initial price after 14 batches at the lower
  offer. The post-surge mean fee was 34,517, up from 17,927 before it.

[Per-batch CSV](solana-landing-surge.csv) · Each row includes 18 submissions
per policy. `competitor_bid` is the price offered for new competing work.
`*_lamports` sums foreground fees. The phase percentages use all 432
submissions per policy in that phase.

### Does a surge reach every shard?

We repeated the surge with one and ten payers and tested a jump from
zero to 400,000 at all three pool sizes. Each row shows the percentage
on time across all three phases. The hand-tuned control on main uses
premeasured compute and data limits and holds the initial price. Each
cell covers 432 transfers except the five-payer adaptive result starting
at 125,000, which combines the three runs above.

| Initial competing price | Policy | 1 payer | 5 payers | 10 payers | Lamports per success |
| ---: | --- | ---: | ---: | ---: | ---: |
| 125,000 | Main · hand-tuned | 60.88% | 57.41% | 58.56% | 18,570 |
| 125,000 | **Adaptive** | **97.69%** | **97.61%** | **97.45%** | **32,147** |
| 0 | Main · hand-tuned | 59.49% | 58.80% | 61.11% | 5,000 |
| 0 | **Adaptive** | **97.69%** | **97.69%** | **97.69%** | **25,684** |

In the five-payer run starting at zero, the hand-tuned control met 15 of
144 deadlines during the expensive phase. Adaptive met 136. Paying the
full budget throughout met all 144 at 55,000 lamports per success. A
stall on one payer can trigger a [check for higher prices](../solana-landing.md#how-the-optional-price-check-works)
on the shared account. Each payer still enforces its own cap.

## Steady congestion by pool size

These columns show the fraction **on time**. The last column shows the
mean total fee in lamports per successful transfer, pooled across all three
sizes. The offered rate stays constant as the pool grows. More payers share
the same account bottleneck. This test does not estimate maximum TPS.

For the two primary workloads, the default, full-budget, sizing-only and
adaptive policies ran three times per pool size, varying the run order.
The heavier workload also included three starting-bid runs per size.
Hand-tuned controls and the legacy estimator ran once per size. We pooled
counts across runs. The trials share one machine, so observed ranges are
more useful here than confidence intervals treating transfers as independent.

### Simple transfers

Each run submitted 768 transfers at 16 per slot.

| Policy | 1 payer | 5 payers | 10 payers | Lamports per success |
| --- | ---: | ---: | ---: | ---: |
| Main · default | 2.17% | 2.13% | 2.21% | 5,000 |
| Main · full budget | 55.56% | 57.73% | 58.03% | 10,000 |
| Main · hand-tuned, zero priority | 97.92% | 98.31% | 97.92% | 5,000 |
| Main · hand-tuned, starting bid | 100% | 100% | 100% | 8,530 |
| Legacy estimator | 0.91% | 1.04% | 1.17% | 56,500 |
| **Sizing alone** | **100%** | **100%** | **100%** | **5,000** |
| Adaptive bid | 100% | 100% | 100% | 7,246 |

Sizing alone landed **6,912 of 6,912** on time at the signature fee.
Main’s default landed **150 of 6,912** on time. The median sized transfer
consumed 8,164 CU and requested 8,981. The original hand-tuned transfer
consumed 12,834 and requested 14,118. Part of this difference is the
shorter ID memo. At zero priority the hand-tuned build was already close,
with 2,259 of 2,304 on time.

Sizing needed 48 simulations and 6,912 calls to `sendTransaction`. The
original default made 79,743 sends including rebroadcasts. That is
**91.3% fewer sends**. The p95 inclusion delay fell from 76 slots to one
in each pool size. These are counts of send calls, excluding other RPCs.

### Three times as many simple transfers

We raised the offer to 48 transfers per slot for 36 slots. Each cell
below covers one run of 1,728 transfers. After seeing how sharply the
zero-priority results dropped, we added the full-budget and hand-tuned
controls on main at the same rate.

| Policy | 1 payer | 5 payers | 10 payers | Lamports per success |
| --- | ---: | ---: | ---: | ---: |
| Main · default | 1.33% | 1.39% | 1.27% | 5,000 |
| Main · full budget | 10.13% | 10.94% | 9.09% | 10,000 |
| Main · hand-tuned, starting bid | 100% | 100% | 100% | 8,530 |
| Sizing alone | 18.00% | 15.45% | 18.46% | 5,000 |
| **Adaptive bid** | **100%** | **100%** | **100%** | **7,246** |

Main’s default met 69 of 5,184 deadlines. Sizing alone met 897. Adaptive
and hand-tuned main each met all 5,184 with one send per transfer and
p95 inclusion in two slots. Adaptive saved **15.1%** per success against
hand-tuned main. The full-budget control spent more with looser limits
and missed most deadlines.

### Heavier instructions

Each run submitted 288 transfers at six per slot. Each transfer included
a 240-byte memo instruction in addition to Engine’s ID memo.

| Policy | 1 payer | 5 payers | 10 payers | Lamports per success |
| --- | ---: | ---: | ---: | ---: |
| Main · default | 0% | 0% | 0% | 5,000 |
| Main · starting bid | 8.33% | 7.41% | 7.29% | 34,000 |
| Main · full budget | 100% | 100% | 100% | 55,000 |
| Main · hand-tuned, starting bid | 100% | 100% | 100% | 32,139 |
| Legacy estimator | 100% | 100% | 100% | 106,500 |
| Sizing alone | 9.14% | 8.91% | 7.75% | 5,000 |
| **Adaptive bid** | **100%** | **100%** | **100%** | **30,854** |

Sizing alone hit 223 of 2,592 deadlines. Both adaptive and full-budget
pricing hit all 2,592. The adaptive fee was **43.9% lower** than paying
the full budget and **4.0% lower** than careful manual tuning. Both
hand-tuned and adaptive runs had p95 inclusion in two slots. The median
adaptive transaction consumed 94,014 CU and requested 103,416. Engine
simulated each of these transactions separately.

The hand-tuned policy used the same starting price and 1 MiB data
allowance throughout. It landed every steady-load transfer on time, then
hit 248 of 432 deadlines in a separate five-payer surge run. Only 13 of 144
met the target during the high-price phase. The mean fee was 18,570.

## Where a bid did not help

- **Quiet validator.** At five payers, main’s default, its full-budget
  bid and adaptive each landed 768 of 768 on time. The default and
  adaptive fees were 5,000. The full bid cost 10,000.
- **Different recipient.** Moving competing writes to another recipient
  left both main’s default and adaptive at 768 of 768 on time. The first
  cost 5,000 and the second 7,246. Both had p95 inclusion in one slot.
  A positive fee reading does not establish that paying it is necessary.
- **Tight cap.** With five payers on the heavier workload, a 5,000-lamport
  priority cap brought the total fee to 10,000. Adaptive hit 22 of 288
  deadlines. Tuned main hit 25. Both needed substantially more budget to
  reach the rates in the steady comparison.

## What the RPC sees

Lamport totals exclude provider charges. An accurate fixed bid can be
cheaper to serve. In the steady heavier workload, adaptive pricing added
2,592 simulations, 432 processed slot reads and 1,768 fee history reads
over the full-budget policy. Both used 2,592 sends.

For the three five-payer surge runs, Engine reported these call counts
across 1,296 transfers per row. `getTransaction` includes the 1,296
finalized receipts. The 52 additional adaptive reads checked two recent
transactions for each of the 26 address lookups during stalls.

| Policy | Sends | Simulations | Slot reads | Fee history | Address lookups | `getTransaction` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Main · starting bid | 2,837 | 0 | 0 | 0 | 0 | 1,296 |
| Main · full budget | 1,296 | 0 | 0 | 0 | 0 | 1,296 |
| Adaptive | 1,330 | 1,296 | 216 | 1,026 | 26 | 1,348 |

Shards share some reads, but each payer changes the writable account set.
At 16 simple transfers per slot, adaptive pricing needed 286 fee history
reads with one payer, 829 with five and 1,303 with ten, each over 2,304
transfers. Sizing alone needed none.

## How to read the results

Across 139 trials, all **88,656 foreground transfers** eventually succeeded.
The difference was how soon they landed and what they cost. We also
verified 954,830 successful competing transactions in the measured windows.

One Apple M4 with ten CPU cores and 16 GiB of memory ran both sides of
the comparison. Each trial used a locked release build with Rust 1.98.1,
a local Agave 4.2.2 validator, Redis 7.4.2 with AOF and `appendfsync always`,
the SQLite journal, 128 Solana workers, one-second confirmation polling
and a 5 ms status collection window. The trial CSV records each Engine
executable’s SHA-256 digest. The original build was compiled from an
archive of `6349802`. The benchmarks ran sequentially.

The unit of work is one admitted transfer of 1,000 lamports. A hit requires
a **successful, finalized receipt** with inclusion at most two slots after
the processed slot sampled immediately before its HTTP request. This counts
queueing, simulation, signing and network delivery. The benchmark waits for
finality to validate the slot. A send acknowledgement alone earns no credit.
The Engine metric starts at the quote and can show a shorter delay.

| Policy | Engine and request |
| --- | --- |
| `default` | [Original main](https://github.com/alfongj-com/engine-core/commit/6349802d4dac28c2525763a3fc24a4256afe567e), no price or compute override |
| `fixed` | Original main with a manual CU limit and the highest unit price that fits the priority cap |
| `matched` | Original main with that limit and the initial competing price clipped to the cap, held constant across the surge |
| `tuned` | Original main with premeasured limits, 1 MiB of account data and the initial unit price clipped to the budget |
| `auto` | Branch build exposing the existing fixed-signer p75 estimator through a pool, with no explicit limit or cap |
| `sized` | Adaptive mode with `maxLamports: 0`, automatic compute and account data sizing, and a shorter ID memo |
| `adaptive` | Same sizing plus writable-account bids, target of two slots and bounded feedback |

The original pool route accepted a fixed unit price or no price. Compare
`default`, `fixed`, `matched` and `tuned` for direct old-build results. Compare
`sized` with `adaptive` to isolate the value of pricing on the new build.
Comparing `default` with `sized` includes the effect of the shorter public
memo and the loaded account data limit.

- **Transfers** offer 16 requests per observed slot for 48 slots. The manual
  limit is 20,000 CU and the priority budget is 5,000 lamports.
- **Heavier instructions** offer six requests per slot for 48 slots. A
  240-byte SPL Memo instruction accompanies the System Program transfer.
  The manual limit is 116,000 CU and the priority budget is 50,000 lamports.
  This adds reproducible compute work without depending on a live exchange.
- **Competition** offers 200 independently signed zero-lamport transfers
  per observed slot from a separate funded payer. Each locks the same
  recipient and executes a unique 800-byte memo with a 300,000 CU limit.
  The unit price is 250,000 micro-lamports unless specified. Competition
  starts 12 observed slots before the foreground and continues four slots
  after it. Foreground arrival time varies within each slot.
- **Surge** runs the heavier workload for 72 slots. Competitors start at
  125,000 micro-lamports per CU, bid 400,000 in the middle third and return
  to 125,000 for the last third. `matched` holds the original 125,000 bid.
  The quiet control removes competition. The disjoint control moves the
  competitor's writes to a different recipient.
- **Manual tuning** gives the original engine a Compute Budget instruction
  for 1 MiB of loaded account data and sets `--tuned-cu` to 110% of the
  measured old-format work, rounded up. These runs require a caller who
  knows the workload and the initial price. The zero-priority variant
  keeps the same size limits.
- **Additional controls** use a lower cap for the heavier workload, a
  surge starting at a zero unit price and a higher offer of 48 simple
  transfers per observed slot for 36 slots.

Each trial uses a new pool and a new ledger. Same-size trials submit the
same IDs and independently check the expected payer index. After draining,
the driver decodes each wire, matches its bytes and slot to the finalized
transaction, verifies the budget, credits and debits, and reconciles payer
balances. It audits competing signatures by actual inclusion slot and
requires coverage in at least 90% of the measured slots for loaded runs.
It also checks the positive-cap adaptive metrics against receipt totals
on these short runs.

The [CSV](solana-landing.csv) has one row per trial, in run order.
`by_1` through `by_8` count timely successes among **all** submissions.
`p95_slots` and `p99_slots` use successful transfers. `per_success` and
`per_on_target` divide **all** foreground transaction fees including
late transactions and reverts by the respective success count. A missing
denominator leaves a blank. Each fee includes the local 5,000-lamport
signature fee and excludes the transfer amount and background traffic.
`cap` is the experiment setting, ignored by `default` and `auto` and
overridden to zero for `sized`. `per_payer` lists outcomes by roster index.
RPC counts come from Engine, excluding the benchmark observer and competitors.

## Reproduce

Use the [local tools](../../LOCAL_TESTING.md#tools) on a quiet machine.
The short version uses your current build for all policies.

```sh
just landing --members 5 --arms default sized adaptive --slots 12 --batch 6
```

For the full comparison, run the following from the repository root. It
builds two releases and writes JSON reports to a new directory. Each trial
creates and removes its own Redis, SQLite journal, Agave ledger and local
keys. It sends no transactions to a public network.

```sh
work="$(mktemp -d)"
mkdir "$work/main"
git archive 6349802d4dac28c2525763a3fc24a4256afe567e | tar -x -C "$work/main"
(
  cd "$work/main"
  CARGO_TARGET_DIR="$work/base" cargo build --locked --release -p thirdweb-engine --bins
)
export CARGO_TARGET_DIR="$work/candidate"
cargo build --locked --release -p thirdweb-engine --bins

measure_landing() {
  label="$1"
  shift
  python3 scripts/solana_landing.py \
    --baseline-binaries "$work/base/release" --binaries "$work/candidate/release" \
    --report "$work/$label.json" "$@"
}

measure_landing transfers --members 1 5 10 --arms default fixed auto sized adaptive \
  --slots 48 --batch 16
measure_landing programs --members 10 5 1 --arms adaptive matched fixed sized default auto \
  --slots 48 --batch 6 --work-bytes 240 --cap 50000
measure_landing surge --members 5 --arms matched adaptive fixed \
  --slots 72 --batch 6 --work-bytes 240 --cap 50000 --price 125000 --surge 400000
measure_landing quiet --members 5 --arms default adaptive fixed \
  --slots 48 --batch 16 --pressure 0
measure_landing disjoint --members 5 --arms adaptive default \
  --slots 48 --batch 16 --disjoint
measure_landing programs2 --members 1 5 10 --arms default sized fixed matched adaptive \
  --slots 48 --batch 6 --work-bytes 240 --cap 50000
measure_landing transfers2 --members 10 5 1 --arms adaptive sized fixed default \
  --slots 48 --batch 16
measure_landing surge2 --members 5 --arms fixed adaptive matched \
  --slots 72 --batch 6 --work-bytes 240 --cap 50000 --price 125000 --surge 400000
measure_landing transfers3 --members 5 10 1 --arms sized default adaptive fixed \
  --slots 48 --batch 16
measure_landing programs3 --members 5 1 10 --arms fixed adaptive sized default matched \
  --slots 48 --batch 6 --work-bytes 240 --cap 50000
measure_landing surge3 --members 5 --arms adaptive matched fixed \
  --slots 72 --batch 6 --work-bytes 240 --cap 50000 --price 125000 --surge 400000

measure_landing manual_heavy --members 1 5 10 --arms tuned \
  --slots 48 --batch 6 --work-bytes 240 --cap 50000 --tuned-cu 108553
measure_landing manual_transfer --members 10 5 1 --arms tuned \
  --slots 48 --batch 16 --tuned-cu 14118
measure_landing manual_zero --members 5 1 10 --arms tuned \
  --slots 48 --batch 16 --cap 0 --tuned-cu 14118
measure_landing manual_surge --members 5 --arms tuned \
  --slots 72 --batch 6 --work-bytes 240 --cap 50000 --price 125000 --surge 400000 --tuned-cu 108553
measure_landing small_cap --members 5 --arms adaptive tuned \
  --slots 48 --batch 6 --work-bytes 240 --cap 5000 --tuned-cu 108553
measure_landing cold --members 5 --arms tuned adaptive fixed \
  --slots 72 --batch 6 --work-bytes 240 --cap 50000 --price 0 --surge 400000 --tuned-cu 108553
measure_landing stress --members 1 5 10 --arms default sized adaptive \
  --slots 36 --batch 48
measure_landing warm_shards --members 1 10 --arms adaptive tuned \
  --slots 72 --batch 6 --work-bytes 240 --cap 50000 --price 125000 --surge 400000 --tuned-cu 108553
measure_landing cold_shards --members 10 1 --arms tuned adaptive \
  --slots 72 --batch 6 --work-bytes 240 --cap 50000 --price 0 --surge 400000 --tuned-cu 108553
measure_landing stress_main --members 10 5 1 --arms tuned fixed \
  --slots 36 --batch 48 --tuned-cu 14118

python3 scripts/benchmarks/landing_csv.py \
  "$work/transfers.json" "$work/programs.json" "$work/surge.json" \
  "$work/quiet.json" "$work/disjoint.json" "$work/programs2.json" \
  "$work/transfers2.json" "$work/surge2.json" "$work/transfers3.json" \
  "$work/programs3.json" "$work/surge3.json" \
  "$work/manual_heavy.json" "$work/manual_transfer.json" "$work/manual_zero.json" \
  "$work/manual_surge.json" "$work/small_cap.json" "$work/cold.json" \
  "$work/stress.json" "$work/warm_shards.json" "$work/cold_shards.json" \
  "$work/stress_main.json" \
  > "$work/landing.csv"
echo "$work/landing.csv"
```

If any admission is lost, the foreground misses its window, a receipt is
inconsistent, background coverage is inadequate or drain exceeds 150
seconds, the driver exits with an error. A partial file contains only
completed trials. The CSV exporter rejects an incomplete trial list. Keep
the failed log and start with a fresh report path.

[Benchmark driver](../../scripts/solana_landing.py) ·
[Competition generator](../../solana-core/examples/solana_pressure.rs) ·
[CSV checks](../../scripts/benchmarks/landing_csv.py) ·
[Verification scope](../../formal/solana-landing.md)
