# Does direct Solana delivery help?

**Yes, when the RPC was slow or failed to forward a transaction.**
With one in four first sends affected, routing raised two-slot success
from **75% to 100%** at 16 transfers per slot. In the loss test it
also lowered the average on-chain fee per success by **25.8%**.

Healthy forwarding already hit every deadline at that load. With
routing enabled, [matched batches](#throughput-with-healthy-rpc)
ran **2.2% slower** at the median. Leave routing off unless delivery
delays cost you deadlines. These results come from a single local
validator with controlled faults.

[Enable routing](../solana-delivery.md) · [Higher load](#what-happens-at-higher-load) ·
[Sustained rates](#how-much-can-one-payer-sustain) · [Reproduce](#reproduce)

[Delivery CSV](solana-delivery.csv) · [Batch CSV](solana-delivery-throughput.csv) ·
[Continuous load CSV](solana-delivery-sustained.csv)

## One in four first sends affected

![Local Solana experiments. Healthy RPC reached 100% on time with either path. Delays and dropped forwards cut RPC-only results to 75%. Adding leader delivery brought both back to 100%.](solana-delivery.svg)

Each bar combines three trials at each of **one, five and ten payers**.
The pool submitted 16 transfers per slot against 200 competing offers.
On average, 140 competing transactions landed per slot.
We kept the adaptive policy and 5,000-lamport priority cap the same.
All **41,472** foreground transfers ultimately succeeded.

| RPC condition | On time with RPC | On time with RPC + leaders | p95 inclusion in slots, RPC → routed |
| --- | ---: | ---: | ---: |
| Healthy | 6,912 / 6,912 | 6,912 / 6,912 | 1 → 1 |
| First send delayed 1.2 s | 5,184 / 6,912 | 6,912 / 6,912 | 4 → 1 |
| First forward dropped | 5,184 / 6,912 | 6,912 / 6,912 | 5 → 1 |

Every pool size had the same on-time percentages. For **all 1,728 delayed
sends** with routing, the validator reported the inclusion slot and
outcome before the relay forwarded the transaction. For **all 1,728
dropped forwards** with routing, the transaction finalized without any
RPC forward.

### Why did fees fall only with dropped forwards?

In the delay test, every success cost 7,246 lamports on either path. When
forwards were dropped, RPC alone needed 1,728 extra sends. The
[stall response](../solana-landing.md#shards-retries-and-monitoring)
increased bids on **later transactions**. With RPC alone, 5,865 transfers
paid the full priority cap. With routing, every transfer paid 2,246
lamports in priority fees plus the 5,000 base fee. Retries always used
the original signed price.

The mean fee fell from 9,761 to 7,246 lamports per success and from
13,014 to 7,246 per **on-time** success. These figures assume the
deliberate fault rate in this experiment.

### How many RPC calls did Engine make?

Each configuration submitted 6,912 transfers. Counts include unsuccessful
and cancelled calls. We excluded relay checks, the independent audit and
competing traffic. Provider pricing varies.

| RPC condition | All RPC calls, off → on | Sends, off → on | Extra signed simulations |
| --- | ---: | ---: | ---: |
| Healthy | 21,134 → 22,118 | 6,912 → 6,912 | 0 |
| Delayed | 22,751 → 25,468 | 6,912 → 6,912 | 1,728 |
| Dropped | 29,890 → 22,181 | 8,640 → 6,912 | 0 |

Each routed group used nine contact-list requests, 27 schedule requests
and 765 extra slot reads. The rest of the difference includes status,
blockhash and fee queries. A slower send can trigger a second preflight.
Fewer retries and price checks offset those reads in the loss test.

## What if the competing price changes?

Both paths used the same [adaptive fee policy](../solana-landing.md)
with a 50,000-lamport priority cap. We added a 240-byte memo, submitted
six transfers per slot and moved the competing price from 125,000 to
400,000 micro-lamports per compute unit for the middle 24 of 72 batches.
We used a healthy RPC and three runs per pool size.

| Delivery | Success within two slots | p95 inclusion | Lamports per success |
| --- | ---: | ---: | ---: |
| RPC | 3,791 / 3,888 (97.51%) | 2 slots | 32,147 |
| RPC + leaders | 3,789 / 3,888 (97.45%) | 2 slots | 32,147 |

The two-transfer difference gives no evidence that another delivery path
helps with an underpriced bid. See [the fee comparison](solana-landing.md)
for the separate effect of adjusting the bid.

## What happens at higher load?

We ran three more pairs per condition with five payers and 36 batches
per trial. The competing price, recipient, two-slot deadline and
one-in-four fault schedule stayed the same. The table counts successful
transfers included on time and shows the average fee across **all**
successes in lamports.

| Transfers per slot | RPC condition | RPC only | RPC + leaders | Fee, off → on |
| ---: | --- | ---: | ---: | ---: |
| 48 | Healthy | 5,184 / 5,184 (100%) | 5,184 / 5,184 (100%) | 7,246 → 7,246 |
| 48 | Delayed | 3,888 / 5,184 (75%) | 5,184 / 5,184 (100%) | 7,246 → 7,246 |
| 48 | Dropped | 3,888 / 5,184 (75%) | 5,184 / 5,184 (100%) | 9,740 → 7,246 |
| 96 | Healthy | 10,131 / 10,368 (97.71%) | 10,122 / 10,368 (97.63%) | 7,246 → 7,246 |
| 96 | Delayed | 7,487 / 10,368 (72.21%) | 9,359 / 10,368 (90.27%) | 7,246 → 7,246 |
| 96 | Dropped | 7,554 / 10,368 (72.86%) | 9,905 / 10,368 (95.53%) | 9,775 → 7,246 |

At 96 transfers per slot, **all 2,592 delayed signatures** appeared
on the validator before the RPC forward. Only 2,069 of those transfers
met the deadline. In the loss test all 2,592 affected transfers finalized
without RPC forwarding, with 2,384 on time. Direct delivery can recover
a lost send. A validator can still include the transaction late.

All 93,312 transfers in the table ultimately succeeded. At 96 transfers
per slot, the healthy runs ranged from 96.99% to 98.26% on time. The
nine-transfer difference between healthy paths was smaller than the
variation across repeats.

## Can we tell which path delivered the transaction?

We ran seven additional five-payer controls with no competing work, 12
batches of eight requests, and **all** first sends selected for each
fault. Each configuration ultimately finalized 96 successful transfers.
Every transfer cost 5,000 lamports.

| RPC behavior | On time via RPC alone | On time with routing | How we checked |
| --- | ---: | ---: | --- |
| Healthy | 96/96 | 96/96 | Both configurations sent 96 RPC requests. |
| Dropped first forward | 0/96 | 96/96 | RPC alone needed 192 sends. All 96 routed transfers finalized without a single RPC forward. |
| Delayed first forward | 0/96 | 96/96 | The validator already knew all 96 routed signatures before the relay forwarded them. |
| Validator contacts unavailable | — | 96/96 | Zero direct writes. All 96 settled through RPC. |

The difference was **when** the transfer landed. All 96 RPC-only
transfers eventually landed in each failure case. The p95 delay fell
from five slots to one with dropped forwards, and from three slots to
one with delayed forwards.

## Throughput with healthy RPC

We compared the [base commit](https://github.com/alfongj-com/engine-core/commit/f12b110f1eca9b7e2b09b78a2e6f55c06558a2de)
with the new release in both modes. We rotated the order across three
rounds. Each cell is the median of three 12,800-transfer batches,
measured through the last settlement. The ordinary policy left fees at
their defaults. The adaptive policy used a two-slot target and a
713-lamport priority cap.

| Settled transfers/s | 1 payer | 5 payers | 10 payers |
| --- | ---: | ---: | ---: |
| Base, ordinary | 328.2 | 323.6 | 328.4 |
| New, ordinary, RPC only | 330.1 | 331.2 | 334.2 |
| New, ordinary, RPC + leaders | 324.0 | 325.1 | 324.4 |
| Base, adaptive | 259.2 | 330.4 | 327.5 |
| New, adaptive, RPC only | 329.3 | 327.3 | 259.8 |
| New, adaptive, RPC + leaders | 318.4 | 317.2 | 318.7 |

All **691,200 transfers** settled. The audit checked 2,073,600 journal
rows and found zero invalid transitions. Each run used one shared
recipient, 64 clients, 256 workers, five-second polling and a 25 ms
status collection window.

**The extra path had a cost.** Across all 18 runs per configuration,
the median was 327.8 TPS on the base, 329.7 with routing disabled and
323.7 enabled. Comparing the same round, pool size and fee policy, the
median change from off to on was **−2.2%**. The first sample with all
recipient credits arrived after a median of 37.8 seconds with routing off
and 38.7 seconds with it on.

**The slowest batches spent longer recording settlement.** In 14 of the
54 runs, the final journal entries took another 9.7–11.8 seconds after
we first observed all recipient credits. This affected six base, five
RPC-only and three routed trials. Two such runs can shift a three-run
median by more than 60 TPS. Treat the large differences in individual
adaptive cells with care. The [fixed-work CSV](solana-delivery-throughput.csv)
includes the timing samples and every slow run.

**Direct capacity ran out during bursts.** Of 230,400 routed sends, the
local QUIC stack accepted 82,309 complete streams (35.7%). The other
148,091 could not finish immediately. Engine kept the normal RPC send
and skipped the extra copy in those cases. No ownership checks timed out
during these fixed batches.
The local network has only one distinct leader. The cost and coverage
can change with network distance and a second eligible leader.

## How much can one payer sustain?

We sent requests at a fixed rate with a healthy RPC, one payer and one
recipient. The table counts passing trials out of **three two-minute
runs and one five-minute run**. A rate qualifies here only if **all four**
pass the [existing checks](README.md#when-a-rate-qualifies), including
the last minute while requests are still arriving.

| Fee policy | Offered per second | Base | New, RPC only | New, RPC + leaders |
| --- | ---: | ---: | ---: | ---: |
| Ordinary | 225 | 3/4 | **4/4** | 3/4 |
| Ordinary | 200 | — | **4/4** | **4/4** |
| Adaptive | 225 | 1/4 | 2/4 | 2/4 |
| Adaptive | 200 | — | 2/4 | 2/4 |
| Adaptive | 175 | — | **4/4** | **4/4** |

With ordinary fees, the new RPC-only build passed at 225/s. The base
and routed builds both missed the five-minute check. In the last minute,
the unsigned queue grew from 409 to 643 requests on the base and from
529 to 742 with routing. At 200/s both new configurations passed, and
the local transport accepted all 132,000 routed copies.

Adaptive pricing adds simulation work. At 200 and 225/s it passed two
of four trials in either new configuration. At 175/s, **both paths
passed** and all 231,000 requests settled.

All **1,649,722 accepted requests** settled. The generator missed
278 of 1,650,000 planned requests before submission.
All misses occurred in five-minute adaptive runs. At 225/s, all clients
were busy for 168 scheduled requests on the base and 36 on the new
RPC-only build. At 200/s with routing, the generator skipped 26 requests
due to busy clients and 48 due to scheduling lag. In that run 40 extra
ownership checks timed out. Engine withheld those direct copies and RPC
delivery succeeded.

Other trials failed on growing backlogs. We kept every result in the
[continuous load CSV](solana-delivery-sustained.csv). We alternated the
two new configurations, stepped down when a rate missed, then ran the
base separately at 225/s. Dashes indicate untested rates. Treat passing
rates as starting points for [local tuning](../tuning.md). Test your own
workload before choosing a production rate.

## How we measured delivery

We built [the routed version](https://github.com/alfongj-com/engine-core/commit/d8bd277d46421f9aa9cfd1747732e223e11078e4)
in release mode with Rust 1.98.1. One Apple M4 with ten CPU cores and
16 GiB of memory ran Engine, Redis 7.4.2 with AOF always, a full-sync
SQLite journal and Agave 4.2.2. Each run started a fresh test validator
and generated new payer keys. The CSVs include the engine binary digest.

The [delivery CSV](solana-delivery.csv) covers 115 trials and 143,232
foreground transfers. Requests went through the pool HTTP API with 128
executor workers. The relay and competing transactions ran locally.
The foreground and background both wrote to the same recipient.

We sampled the processed slot immediately before submitting each request.
An on-time result requires a **successful, finalized** transaction included
no later than two slots after that sample. We checked the signed wire,
payer, requested fee limits, charged fees and balance changes. Fees per
on-time success include fees for late and reverted transactions. Provider
charges, if any, are separate.

The relay saw every Engine RPC send, including retries. A separate client
read the validator directly for the audit. We alternated the order of paired
trials using the same relay and release binary.

| Relay | What the fixture did | Evidence of delivery |
| --- | --- | --- |
| `clean` | Forward every RPC request. | A finalized receipt proves inclusion. Either path could have delivered the transaction. |
| `drop` | Simulate the exact signed first send on Agave, return its signature on success and suppress that first forward. Allow retries through. | `direct_only` counts finalized wires that **never** reached the validator through the relay. A retry disqualifies the wire from this count. |
| `delay` | Hold the first send for 1.2 seconds, check the signature on the validator, then forward it. | `before_forward` counts signatures already visible before any RPC forward. The observed inclusion slot and outcome must match the final receipt. |
| `blocked` | Return an RPC error for `getClusterNodes`. | Require a discovery failure, zero direct streams and independently checked receipts. |

The main run selected IDs 0, 4, 8 and so on for each fault. The control
run selected every ID. The extra signed check in the drop fixture and
the status check in the delay fixture are excluded from Engine's RPC
counts. A local QUIC write by itself receives no credit
for landing. The relay and auditor check that the configured fault
actually ran and that the bytes on every RPC retry match the receipt.

The steady trials targeted 48 batches of 16 foreground transfers. For each
observed slot we submitted 200 competing transactions at 250,000
micro-lamports per compute unit. We warmed up with 12 batches of competing
traffic and continued it for four batches after the foreground window.
The auditor requires actual competing receipts in at least 90% of the
measured slots. The CSV reports the number that landed during the window.
An offer of 200 per slot does not imply that 200 were included.

Every pool size saw the same total offered traffic in the main comparison.
This isolates delivery under contention. It cannot establish a scaling
factor per payer. Runs on one host share sources of variation.

## Limits

The local validator is its own leader. Rotating authenticated peers,
duplicate identities, stale views and connection reuse are covered in
[separate tests](../../executors/src/solana_executor/leaders/tests.rs).
A read-only public Devnet check verified the cluster and completed a QUIC
handshake with a scheduled leader. It sent no transaction.

These experiments isolate missing and slow forwards. They do not measure
how often those faults occur at a real provider. Mainnet includes network
distance, changing leaders, provider policies and competition for access
to each leader. Direct delivery still needs working RPC preflight and
discovery. It cannot bypass an insufficient bid, an invalid transaction
or a saturated account.

## Reproduce

Install the [local tools](../../LOCAL_TESTING.md#tools). Run from the
repository root with other CPU- and disk-intensive jobs stopped. These
examples create new reports without reusing an existing ledger or signer.

```sh
cargo build --locked --release -p thirdweb-engine --bins
out=$(mktemp -d)
echo "$out"

# One steady pair at five payers. Use clean or delay to change the relay.
for way in off on; do
  set --
  if [ "$way" = on ]; then set -- --leader-routing; fi
  python3 scripts/solana_landing.py --binaries target/release \
    --arms adaptive --members 5 --target 2 --cap 5000 \
    --slots 48 --batch 16 --warmup 12 --pressure 200 --price 250000 \
    --relay drop --fault-every 4 --delay-ms 1200 "$@" \
    --report "$out/drop-$way.json"
done
python3 scripts/benchmarks/landing_csv.py "$out"/drop-*.json > "$out/drop.csv"
```

Repeat at one and ten members. Use a new output directory for each pair.
Change the following settings to reproduce the other workloads.

| Workload | Changes to the steady pair |
| --- | --- |
| Heavier load | Use five payers, `--slots 36` and either `--batch 48` or `--batch 96`. |
| Price surge | Set `--relay clean --work-bytes 240 --slots 72 --batch 6 --cap 50000 --price 125000 --surge 400000`. |
| Controls | Use five payers and `--warmup 0 --pressure 0 --slots 12 --batch 8 --fault-every 1`. Run `blocked` with routing enabled. |

```sh
# Fixed work with the ordinary fee policy. Add --adaptive to both runs
# for a two-slot target and a 713-lamport priority cap.
for way in off on; do
  set --
  if [ "$way" = on ]; then set -- --leader-routing; fi
  python3 scripts/pool_benchmark.py --bin-dir target/release \
    --chain solana --members 1 --batch 12800 --seconds 90 --drain-seconds 480 \
    --workers 256 --poll-seconds 5 --status-batch-ms 25 "$@" \
    --report "$out/batch-$way.json"
done
```

For the prior build, compile [the base commit](https://github.com/alfongj-com/engine-core/commit/f12b110f1eca9b7e2b09b78a2e6f55c06558a2de)
separately. Use this branch's harness, point `--bin-dir` at that release
directory and leave routing disabled. Compare `end_to_end_tps` only after
checking `verified`, `accepted`, `final`, `per_signer` and
`invalid_journal_rows`. A fixed batch always reports that it has no
offered rate.

For continuous load, replace `--batch 12800 --seconds 90` with
`--rate 200 --seconds 120` and give each run a separate report path.
Use one payer, three 120-second trials and one 300-second trial per
configuration. Change the rate and fee policy to match the table.
Keep any report that fails the [qualification criteria](README.md#when-a-rate-qualifies),
including incomplete admission.
