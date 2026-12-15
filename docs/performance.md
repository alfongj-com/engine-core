# Local transaction benchmarks

[View the chart](benchmarks/signers.svg) or open the full report for
interactive charts and per-run tables. From the repository root, run
`python3 scripts/benchmarks/report.py` or `just report` and open the
printed HTML path. The report works offline with JavaScript disabled.

| Question | Where to look |
| --- | --- |
| What improved over the previous server? | [Same endpoint and client on both builds](#single-signer-comparison) |
| How many addresses should I use? | [1, 5, 10 and 256 signers](#throughput-by-signer-count) · [Earlier pool sizes](#same-work-different-numbers-of-addresses) |
| Which settings fit my chain and target rate? | [Run the tuner](tuning.md) |
| Does the server keep up as traffic grows? | [Two-minute runs](#what-rate-passed-three-times) · [Five-minute checks](#what-held-for-five-minutes) · [Earlier rate checks](#how-much-load-did-the-same-setup-handle-repeatedly) |
| Can EVM and Solana share one server? | [Mixed tests and one-hour run](#both-chains-on-one-server) |
| What happens when a process dies? | [Recovery checks](#recovery-under-load) · [Models and proofs](benchmarks/README.md#builds-and-verification) |
| How do I reproduce the results? | [Settings, commands and pass criteria](benchmarks/README.md) · [Single-signer data](benchmarks/single.csv) · [Pool data](benchmarks/pools.csv) |

One Apple M4 host ran the server, client, Redis, Anvil with one-second
blocks and depth 2, and Agave at finalized commitment. The workloads used
native transfers, Redis AOF with every write synced, and SQLite FULL.
These results describe local validators. Public RPC capacity, block space,
program execution, account contention and disk latency can change them.

**Settlement** includes time to clear outstanding work. A **rate check**
also requires complete admission, timely observations and progress during
the last minute of load. [Exact thresholds](benchmarks/README.md#when-a-rate-qualifies)

## Throughput by signer count

A shard is a funded address. **256 is the largest roster per chain in one
pool.** Every signer handled transfers in every trial. The client used
the same 64 submission slots at every size. Each run started with fresh
addresses and a fresh journal. Only one chain ran at a time.

![Batch and final-minute settlement rates by chain, settings and address count](benchmarks/signers.svg)

The blue bars include the wait for the last transfer in each batch.
The green bars count settlements during the last minute of a separate
[five-minute test](#what-held-for-five-minutes). The offered rate varied
by setting. Each green bar shows a rate we observed under that load.

### How quickly did the pool settle a batch?

| Median settled transactions/s | 1 address | 5 | 10 | 256 |
| --- | ---: | ---: | ---: | ---: |
| EVM · default, 50 pending per sender | 48.5 | 216.3 | 378.1 | 359.9 |
| EVM · 1,024 pending per sender | 402.4 | 574.2 | 578.4 | 389.8 |
| Solana · default | 246.2 | 247.7 | 249.6 | 247.0 |
| Solana · tuned workers and polling | 351.9 | 351.3 | 350.9 | 347.7 |

Each value is 12,800 transfers divided by the median time from first
dispatch through final settlement in three trials. The client waited
for a slot whenever all slots were busy. **All 614,400 transfers passed
the audit** across the 48 batches. The observer checked 1,843,200 journal
rows and found no forbidden transition. At 256 signers, each EVM sender
settled 30–73 transfers and each Solana payer settled 31–71. The IDs and
pool name were fixed, so the same work went to each position in the roster
on every repetition.

**EVM.** At 50 in flight per signer, five senders reached 4.46× the
single-sender rate and ten reached 7.80×. Each sender adds an independent
nonce window. At 1,024 in flight, one sender cleared the batch in 31.8 s.
Five finished in 22.3 s and ten in 22.1 s. Their ranges overlap, and
every 256-sender run was slower than every five- or ten-sender run at
that window. Check your node's per-sender pending limit before widening
the window. The client, journal, RPC and block space remain shared.

**Solana.** One payer can sign many recent-blockhash transfers at once.
All payers wrote to the same recipient. With one payer, changing from
100 to 256 workers, polling every five seconds instead of every second
and increasing the status collection window from 5 to 25 ms raised median
throughput by 43%. These changes were tested together. The tuned medians
stayed between 347.7 and 351.9 TPS across all four payer counts.

[Every trial](benchmarks/signers.csv) ·
[Settings and commands](benchmarks/README.md#compare-one-signer-with-5-10-or-256)

### What rate passed three times?

Each cell gives **measured TPS / offered TPS**. The first number is the
median settlement rate during the final minute of three two-minute runs.
The second is the highest scheduled rate we tested that passed all three
times. Settlements can briefly outpace arrivals as earlier transfers finish.
Drain time contributes nothing to these rates.

| Setup | 1 address | 5 | 10 | 256 |
| --- | ---: | ---: | ---: | ---: |
| EVM · default | 44.3 / 45 | 177.6 / 175 | 302.4 / 300 | 199.9 / 200 |
| EVM · 1,024 per sender | 125.0 / 125 | 298.3 / 300 | 248.6 / 250 | 149.2 / 150 |
| Solana · default | 175.0 / 175 | 200.1 / 200 | 200.0 / 200 | 199.8 / 200 |
| Solana · tuned | 325.1 / 325 | 299.9 / 300 | 274.9 / 275 | 274.9 / 275 |

**The fastest batch can give a poor estimate of a continuous rate.**
One EVM sender with a window of 1,024 cleared the short batch at
402.4 TPS. Offering it 300/s for two minutes grew the unsigned queue
from 6,220 to 12,695 during the final minute. It settled all 36,000
transfers eventually, with only 209.1 settlements/s in that last minute.

We stopped testing each rate at its first miss. The next higher offer
in every configuration missed at least once. For example, ten default
EVM senders passed twice at 350/s. In the third trial, the unsigned queue
grew from 145 to 239, so the highest three-pass offer was 300/s. A
small difference between two reported offers can reflect the chosen
increments, the client or the [queue and timing checks](benchmarks/README.md#when-a-rate-qualifies).
Treat the table as tested operating points on this host.

Of 104 two-minute trials, 81 qualified. The client scheduled 2,722,200
arrivals. With ten wide-window EVM senders it skipped 18 late starts
at 300/s and had no free slot for four more arrivals at 350/s.
All **2,722,178 admitted transfers passed the settlement audit**.
The observer checked 8,166,534 journal rows without a forbidden transition.
The [CSV](benchmarks/signers.csv) retains every miss and the stage rates.

### What held for five minutes?

Each cell gives **measured TPS / offered TPS** in one passing five-minute
run. The first number counts settlements per second in the final minute.
We tried each of the 16 selected offers above once for five minutes.
Nine passed. **†** marks the seven setups that passed at a lower offer
in a fresh five-minute run. These checks are separate from the three-run
comparison above.

| Setup | 1 address | 5 | 10 | 256 |
| --- | ---: | ---: | ---: | ---: |
| EVM · default | 45.0 / 45 | 172.1 / 175 | 204.6 / 200† | 175.2 / 175† |
| EVM · 1,024 per sender | 123.0 / 125 | 249.1 / 250† | 176.4 / 175† | 149.9 / 150 |
| Solana · default | 174.9 / 175 | 175.1 / 175† | 175.1 / 175† | 174.8 / 175† |
| Solana · tuned | 325.6 / 325 | 299.9 / 300 | 272.9 / 275 | 274.8 / 275 |

For this workload, **five EVM senders with a wider window passed at
250/s**. All four tuned Solana pools passed at their original offers,
including **one payer at 325/s**. Adding addresses cannot raise the
client's concurrency limit or remove contention on the shared recipient.

All five-minute misses are listed below. Each new trial used the next
lower step on the [same rate schedule](benchmarks/README.md#compare-one-signer-with-5-10-or-256).

| Setup | Addresses | Missed offers/s | Observations |
| --- | ---: | ---: | --- |
| EVM · default | 10 | 300, 250 | The client skipped 23 arrivals at 300. At 250 the unsigned queue grew from 112 to 116 with a fitted slope over 0.1/s. |
| EVM · default | 256 | 200 | The client skipped 117 arrivals. The unsigned queue grew from 127 to 151. |
| EVM · 1,024 | 5 | 300 | The unsigned queue grew from 58 to 83. |
| EVM · 1,024 | 10 | 250, 200 | The client skipped 23 arrivals at 250 and two at 200. |
| Solana · default | 5, 10, 256 | 200 each | The three pools settled 185–186/s in the last minute. Unfinished work grew by 14–15/s. |

Across 25 five-minute trials the client scheduled 1,581,000 requests.
It ran out of slots for 165. **All 1,580,835 admitted transfers passed
the settlement audit.** The observer found no forbidden transition in
4,742,505 journal rows. A pass at one rate does not establish a capacity
limit or predict public-chain performance.

## Earlier comparisons

The original [pool results](benchmarks/pools.csv) cover 155 chain results, counting
both chains separately in a mixed run. The client scheduled 4,060,200
transfers and ran out of submission slots for 8,743. **All 4,051,457
admitted transfers passed the settlement audit.** The monitor observed
12,154,371 journal rows and no forbidden transition. All 63 fixed batches
completed. Of 92 paced checks including the overload tests, 65 qualified.
The [first hour-long attempt](#what-happened-after-an-hour) produced no
report and contributes nothing to these totals. The single-signer,
reader, recovery and [signer-count trials](benchmarks/signers.csv) have separate counts.

## Single-signer comparison

Both versions received 50 requests/s for 30 seconds on the original
single-signer endpoints. They used the same unmodified load scripts, native
transfers, 64 client threads and storage settings. The EVM sender had a
1,024-transaction window and the Solana executor had 100 workers. Both
versions settled all 1,500 transfers in each trial. The build order was
baseline, new, new, baseline, baseline, new. Each run used EVM followed
by Solana.

| Chain | Build | Admitted at 30 s | Signed at 30 s | Terminal at 30 s | Admission p99, ms | All settled, s |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| EVM | `main` baseline | 1,433 | 26 | 0 | 1,371 (714–2,184) | 76.5 (70.8–77.3) |
| EVM | New build | 1,498 | 1,492 | 1,230 | 70 (60–71) | 35.0 (35.0–40.1) |
| Solana | `main` baseline | 1,117 | 336 | 16 | 9,848 (9,818–10,919) | 115.1 (115.0–121.1) |
| Solana | New build | 1,496 | 1,491 | 628 | 135 (131–137) | 50.1 (50.1–50.1) |

Entries are medians of three trials. Parentheses give the minimum and
maximum of the three per-run values. Client latency includes time waiting
for an available thread. The [raw counts](benchmarks/single.csv) include
the EVM sender's latest mined nonce or the change in finalized Solana
recipient balance at the end of load, expressed in transfers.

Compare builds **within** each chain. The [EVM script](../scripts/local_eoa_throughput.py)
uses an RPC counting proxy and advances extra blocks while draining. The
[Solana script](../scripts/local_solana_throughput.py) waits for finalized
balances. Both scripts poll every five seconds during drain.
A one-poll difference need not mean five extra seconds of engine work.
Their checks use aggregate balances and journal counts. The pool runs
below check each transfer separately.

### What finished during a longer run?

Each build received 6,000 transfers at 50 per second for two minutes.
The final minute excludes startup and drain. It counts distinct IDs signed
and final journal decisions per second. Five-second sampling means that
the measured window can be slightly shorter than 60 seconds. The same
storage, endpoints and chain settings apply as in the shorter comparison.

| Chain | Build | Trials | Signed/s | Terminal/s | Admission p99, ms | Completed by 120 s | Settled, s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| EVM | `main` baseline | 3 | 0.1 | 0.0 | 5,792 | 0 | 301.4 |
| EVM | New build | 3 | 50.0 | 49.3 | 73 | 5,730 | 130.1 |
| Solana | `main` baseline | 3 | 10.3 | 3.4 | 41,779 | 333 | 492.9 |
| Solana | New build | 3 | 50.0 | 50.0 | 135 | 5,125 | 140.1 |

The new build reached a median of 49.3 EVM and 50.0 Solana final decisions
per second in the last minute. The baseline EVM runs made their first
final decisions after the scheduled load ended. **All twelve runs
settled all 6,000 requests**, including those still in the client's queue
at 120 seconds.

The total time fell by 57% on EVM and 72% on Solana. The p99 figures
include time waiting for an available client thread. [Every run and
sampling interval](benchmarks/steady.csv)

## Same work, different numbers of addresses

Across 111 trials, all 1,562,400 transfers passed the per-ID audit. The
driver checked 4,687,200 newly observed journal rows without an invalid
transition. For each configuration we tried three orders of pool sizes.
Reported times are medians with the full range in parentheses. The batches
below changed the sender count on the new build. Their results use a
different client and chain setup from the comparison with `main`.

### EVM

Each pool processed the same 12,800 one-wei transfers. Up to 64 clients
sent the next request as soon as one finished. Each address had the default
in-flight window of 50. Time to settle includes submission and drain.
Speedup is the single-sender median divided by the corresponding pool median.

![Time to settle 12,800 transfers at each sender count](benchmarks/sharding.svg)

| Senders | All settled, s | Speedup | All admission replies, s | Admission p99, ms |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 264.1 (263.0–264.8) | 1.00× | 11.3 | 78 (75–82) |
| 2 | 136.8 (136.0–137.4) | 1.93× | 11.8 | 80 (79–81) |
| 4 | 74.2 (74.2–75.2) | 3.56× | 12.0 | 84 (83–84) |
| 8 | 43.1 (38.6–44.4) | 6.13× | 12.9 | 98 (97–104) |

New EVM senders add independent nonce windows. They still share the client,
journal, RPC and chain. This batch measures elapsed time for equal work.
It does not measure a sustained arrival rate.

### Changing the EVM window

Two controls repeat the same 12,800-transfer test. Window 16 models a
provider with a smaller per-sender queue. Window 1,024 tests what happens
when a single sender has many nonce slots. The worker count, RPC, chain,
client limit and durability stay fixed. Speedups use the one-address median
for the corresponding window.

| Window | Senders | All settled, s | Speedup | All admission replies, s | Admission p99, ms |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 16 | 1 | 806.8 (806.1–807.1) | 1.00× | 11.6 | 77 (76–78) |
| 16 | 2 | 406.5 (405.8–408.8) | 1.98× | 11.9 | 82 (82–82) |
| 16 | 4 | 210.6 (210.5–210.9) | 3.83× | 12.4 | 85 (84–86) |
| 16 | 8 | 110.4 (109.3–110.7) | 7.31× | 12.9 | 99 (92–100) |
| 16 | 16 | 64.1 (59.0–64.1) | 12.60× | 14.1 | 115 (111–116) |
| 1,024 | 1 | 34.8 (30.8–35.1) | 1.00× | 11.1 | 75 (73–81) |
| 1,024 | 2 | 28.8 (25.3–31.6) | 1.21× | 11.1 | 78 (76–86) |
| 1,024 | 4 | 23.3 (23.2–24.7) | 1.50× | 11.7 | 91 (87–103) |
| 1,024 | 8 | 24.1 (22.6–25.7) | 1.44× | 13.0 | 114 (92–121) |

**Try a larger window before funding extra wallets if the node accepts
that much work.** In this fixture the fastest median was 23.3 seconds at four
senders and 1,024 in flight per sender. At that window the ranges at four
and eight overlapped, so these trials give little reason to choose eight.
At the default window of 50, eight senders finished 6.13× faster than one.
At 16 slots the speedup was 7.31× for eight senders and 12.60× for 16.

Larger windows need suitable nonce queues and more funds available for
pending transactions. Unrelated senders cannot unblock a particular
sender's stuck nonce. [Size a pool](signer-pools.md#4-size-the-pool)

### Solana at fixed work

Each trial scheduled 12,800 transfers with the same limit of 64 clients.
The Solana runs used 256 workers, a 5-second confirmation interval and
25 ms for collecting status requests. Speedup uses the single-payer
median with the same number of recipients. A comparison requires all
three runs of both groups to admit and settle every transfer.

| Recipients | Payers | Complete | All settled, s | Speedup | All admission replies, s | Admission p99, ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 3/3 | 36.6 (36.4–39.2) | 1.00× | 14.1 | 103 (103–122) |
| 1 | 2 | 3/3 | 36.5 (36.3–36.5) | 1.00× | 14.2 | 105 (103–108) |
| 1 | 4 | 3/3 | 36.4 (36.2–36.5) | 1.01× | 14.1 | 104 (103–108) |
| 1 | 8 | 3/3 | 36.5 (36.5–36.5) | 1.00× | 14.2 | 108 (106–108) |
| 16 | 1 | 3/3 | 36.4 (36.3–37.1) | 1.00× | 14.1 | 104 (104–105) |
| 16 | 2 | 3/3 | 36.3 (36.3–36.4) | 1.00× | 14.2 | 104 (102–107) |
| 16 | 4 | 3/3 | 36.5 (36.4–36.6) | 1.00× | 14.2 | 107 (102–108) |
| 16 | 8 | 3/3 | 36.4 (36.3–36.4) | 1.00× | 14.2 | 104 (103–105) |

**Extra fee payers produced no material speedup here.** With one
recipient, moving from one to eight payers changed the median by less than
0.1 s. With 16 recipients, both took about 36.4 s. Finalization time and
the work shared by all payers still count. Test the accounts your program
writes before adding more payers.

### Solana at a fixed arrival rate

Each pool received 18,000 transfers at the same 200/s for 90 seconds.
One series sent every payment to the same recipient. The other rotated
through 16 funded recipients by scheduled request number. Payer selection
was independent of receiver selection. Both series used one finalized bank
per sample and reconciled every destination after drain.

| Recipients | Payers | All settled, s | Late terminal/s | Admission p99, ms | Qualified |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 107.8 (107.8–108.0) | 200.2 (200.0–200.3) | 97 (95–99) | 3/3 |
| 1 | 2 | 108.0 (107.7–108.0) | 200.1 (199.9–200.1) | 95 (94–96) | 3/3 |
| 1 | 4 | 108.0 (107.8–108.0) | 200.1 (199.7–200.2) | 98 (95–111) | 3/3 |
| 1 | 8 | 108.0 (107.9–108.0) | 200.0 (199.8–200.2) | 97 (97–113) | 3/3 |
| 16 | 1 | 108.0 (107.9–108.1) | 200.0 (199.7–200.1) | 96 (95–98) | 3/3 |
| 16 | 2 | 107.8 (107.8–107.9) | 199.8 (199.8–200.0) | 96 (96–97) | 3/3 |
| 16 | 4 | 108.0 (107.9–108.1) | 199.9 (199.7–200.2) | 97 (96–99) | 3/3 |
| 16 | 8 | 108.0 (108.0–108.1) | 200.3 (199.6–200.3) | 96 (94–113) | 3/3 |

## Increasing demand with the pool

This is a separate test. Every EVM sender adds 35 offered transfers/s and
every Solana payer adds 25/s. Each run lasts 120 seconds before drain.
The rates in the next table count terminal outcomes during the late
measurement window. Raising the offer by a factor of eight does not show
that eight signers increased capacity by that factor.

| Chain | Addresses | Offered/s | Late terminal/s | Admission p99, ms | Qualified |
| --- | ---: | ---: | ---: | ---: | ---: |
| EVM | 1 | 35 | 34.4 (33.9–34.5) | 47 (47–49) | 3/3 |
| EVM | 2 | 70 | 70.9 (70.6–71.5) | 61 (60–61) | 3/3 |
| EVM | 4 | 140 | 142.5 (141.5–143.2) | 69 (68–70) | 3/3 |
| EVM | 8 | 280 | 279.6 (276.1–282.2) | 84 (84–85) | 2/3 |
| Solana | 1 | 25 | 25.0 (25.0–25.0) | 98 (90–101) | 3/3 |
| Solana | 2 | 50 | 50.0 (50.0–50.1) | 102 (94–108) | 3/3 |
| Solana | 4 | 100 | 100.0 (100.0–100.1) | 94 (93–96) | 3/3 |
| Solana | 8 | 200 | 200.1 (200.0–200.2) | 97 (96–115) | 3/3 |

Of 48 paced trials, **47 passed**. The third eight-sender EVM trial at
280/s admitted and settled all 33,600 transfers in 127.6 seconds. Its late
terminal rate reached 279.6/s. Yet the unsigned queue grew from 124 to
156, with a fitted slope of 0.129 transfers/s. That exceeded the 0.1/s
threshold. Provisioning for 280/s on this evidence alone would ignore
that miss.

At **240/s with eight EVM senders**, three longer runs met every rate
criterion. Each ran for five minutes and settled all 72,000 transfers.
The median time including drain was 307.4 seconds. The final-minute
rates ranged from 239.6 to 240.7 terminal decisions/s.
[Reproduce the five-minute checks](benchmarks/README.md#longer-evm-follow-up)

## How much load did the same setup handle repeatedly?

We picked four offered rates for each chain and ran each rate three
times for two minutes. Each trial started with a new pool, validator and
journal. These tests use one recipient, 64 client slots and the same
durability settings as the other pool tests.

- EVM used eight senders, a 1,024-transaction window, 100 workers and the
  default limits of 32 preparations and 32 broadcasts per worker.
- Solana used four payers, 256 workers, five-second confirmation polling
  and 25 ms for collecting status requests.

The pass count uses the [same full rate check](benchmarks/README.md#when-a-rate-qualifies)
on every attempt. Counts of scheduled, audited and missed requests are sums
across three trials. Missed requests include client drops and HTTP 429
responses. Late terminal rate and p99 are medians of per-run measurements,
including misses. The range in parentheses gives the lowest and highest
late rate. A dash would indicate an incomplete measurement.

| Chain | Offered/s | Passed | Scheduled | Audited | Missed | Late terminal/s | Admission p99, ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| EVM | 350 | 1/3 | 126,000 | 126,000 | 0 | 339.7 (338.8–353.6) | 91 |
| EVM | 450 | 1/3 | 162,000 | 162,000 | 0 | 451.6 (449.0–467.1) | 90 |
| EVM | 550 | 0/3 | 198,000 | 197,852 | 148 | 545.4 (540.2–552.7) | 99 |
| EVM | 650 | 0/3 | 234,000 | 229,119 | 4,881 | 554.8 (458.7–590.8) | 119 |
| Solana | 300 | 3/3 | 108,000 | 108,000 | 0 | 300.3 (299.9–300.3) | 99 |
| Solana | 400 | 0/3 | 144,000 | 143,998 | 2 | 366.9 (322.2–370.7) | 105 |
| Solana | 500 | 0/3 | 180,000 | 179,909 | 91 | 447.9 (443.5–451.0) | 113 |
| Solana | 600 | 0/3 | 216,000 | 213,111 | 2,889 | 451.3 (449.3–458.4) | 122 |

All three trials at **300/s on Solana** met every rate criterion. At
400/s and above, the unsigned queue grew even in trials where the client
placed every request. Adding more submissions did not close that gap.

On EVM, both 350/s and 450/s cleared every scheduled transfer in all
three trials. Only one run at each rate qualified. The 350/s misses
both showed unsigned backlog growth. At 450/s, two runs had observations
lasting over 600 ms. One of those also crossed the backlog threshold.
At 550/s and 650/s some arrivals had no available client. A high rate
in the last minute can include work left from earlier in the run.

These are operating points for one machine. The client, validator and
server shared its CPU and storage. A miss can reflect any of them.
For a service, repeat the tests with the real transaction mix, node
limits and finality policy.

## Both chains on one server

These tests use one Engine process, journal and Redis instance. Addresses
and offered rates are **per chain**. Both families share 64 HTTP slots.
Both rows in a pair use the time until the last transfer on either chain
settled. Late rates exclude that final wait. The p99 columns on this page
measure admission latency unless otherwise specified.

At 120/s per chain for five minutes, all 72,000 transfers settled. At
180/s the client ran out of slots once on each chain. Those two requests
never reached Engine. The 107,998 transfers it did accept all passed
the audit. Both rows miss the complete-admission requirement.

| Chain | Signers | Load, s | Offered/s | Accepted | Client drops | HTTP 429 | Late terminal/s | Total, s | p99, ms | Rate check |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| EVM | 8 | 300 | 120 | 36,000 | 0 | 0 | 121.8 | 318.1 | 129.4 | Pass |
| Solana | 8 | 300 | 120 | 36,000 | 0 | 0 | 120.0 | 318.1 | 121.5 | Pass |
| EVM | 8 | 300 | 180 | 53,999 | 1 | 0 | 180.6 | 318.3 | 141.1 | Miss |
| Solana | 8 | 300 | 180 | 53,999 | 1 | 0 | 179.9 | 318.3 | 133.3 | Miss |
| EVM | 4 | 3,600 | 50 | 179,630 | 370 | 0 | 48.5 | 3,618.6 | 323.2 | Miss |
| Solana | 4 | 3,600 | 50 | 179,640 | 360 | 0 | 50.0 | 3,618.6 | 311.6 | Miss |

### A client that keeps its backlog

A separate drill used the [Node.js example](../examples/submit-pool.mjs)
to submit 108,000 prewritten requests over 300 scheduled pages. Each
second another page became eligible with 180 EVM and 180 Solana transfers.
Two callers ran in parallel with up to 32 requests each. The next page
could wait on disk for the previous one to finish. This measures recovery
of a buffered client, separate from the paced tests above.

We killed the client and server twice after Engine had accepted work but
before the client saved its responses. The first crash left 360 assignments
unrecorded by the client and the second left 180. Each time, a fresh
process read the last completed page and replayed the unfinished one.
All 540 repeated assignments kept their original signer.

The client saved the last reply at 299.5 s. All operations settled by
317.6 s. The client verified the status of every ID in 3,600 page
requests. We checked every signed transfer, receipt and balance separately.
These were controlled process crashes between writes. The test does not
cover partial writes to the client's files or storage loss.

### What happened after an hour?

One process received traffic for both chains, with four signers each.
The workload scheduled 50 requests/s per chain for an hour. The client
ran out of slots for **730 of 360,000** arrivals. Those requests never
left the driver. Six of 3,601 progress reads took longer than 250 ms.
Two spent most of that time reading the journal and four waiting for
local nodes. Both problems disqualify the rate. The data do not isolate
a root cause.

**All 359,270 admitted transfers passed the audit.** The last one
settled 18.6 seconds after load ended. There were no invalid transitions
in 1,077,810 journal rows. The journal reached 856 MiB and the highest
once-per-minute sample of Engine's resident memory was 172 MiB. These
measurements cover one hour. Plan for continued growth of retained history.

With that journal, the restarted process served health and roster checks
after 0.75 seconds. We retried 512 IDs from each chain, including the
earliest and latest. The original statuses, signers, balances, receipt
counts and signed attempt counts all matched.

An earlier hour-long attempt produced **no usable result**. Agave
returned no transaction for a finalized signature during the audit.
The original driver stopped without a report. We increased the validator's
ledger history limit from one to ten million shreds, added explicit
missing-history checks and repeated the full hour on the same Engine
binary. The earliest scheduled Solana transfer remained queryable in
all 61 follow-up samples on the repeat.

To isolate the failure, we ran a separate validator with a 10,000-shred
limit and 16 ticks per slot. One transfer at slot 34 passed the audit.
When the first available block advanced to 2,639, the same lookup
returned no transaction. The journal still had the original outcome.
The updated driver correctly failed the audit and identified slot 34.
This reproduces the symptom. We did not record the oldest available block
during the original run, so its cause remains unconfirmed.

### Watching every ID while requests arrive

Eight readers tried to check every outstanding ID once a second. They
used either one GET per ID or a POST for up to 32 IDs. Each test ran
both chains for 95 seconds on one server with eight signers per chain.
The rates are per chain. Times and call counts are medians of three runs.
Slow sweeps count every pass that took over a second across all three.
A slow pass delays the next one.

| Offer/s | IDs per call | HTTP calls | Sweep p50, ms | Sweep p99, ms | Slow sweeps |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 80 | 1 | 27,191 | 2,221.9 | 14,171.1 | 42 / 62 |
| 80 | 32 | 6,077 | 270.6 | 332.8 | 0 / 339 |
| 140 | 1 | 29,910 | 12,034.6 | 32,718.8 | 24 / 26 |
| 140 | 32 | 10,661 | 506.0 | 623.0 | 0 / 339 |

All **250,800** transfers settled and were observed through the API.
No status request failed. At 140/s per chain the p95 interval between
observations of the same ID fell from 11.4 to 1.03 seconds, taking
the median across three runs. With faster sweeps the reader saw many more intermediate states.

In two of the three 140/s runs with pages, the unsigned EVM backlog
grew beyond the rate test's threshold.
The other 22 chain results passed. If outstanding work grows, slow down
polling and measure both admission and terminal progress.
[Reader setup](benchmarks/README.md#follow-every-assignment) ·
[Per-run data](benchmarks/reading.csv)

## Individual load checks

These are single runs lasting two minutes before drain. They illustrate
how much changing the worker settings can matter. The 450/s EVM run
and the 300/s Solana run at 25 ms are the **first observations** in
their respective three-run groups above. They count once in the CSV.

On EVM each signer used a 1,024-transaction window. The preparation and
broadcast columns give limits per worker. At 420/s raising those limits
from 32 and 32 to 96 and 128 coincided with a growing unsigned queue.
We kept both limits at 32 by default.

On Solana the first two rows use the defaults of 100 workers, one-second
confirmation polling and a 5 ms status collection window. At 200/s the
unsigned queue grew from 21 to 220 in the last minute. The 200/s
fixed-rate tests above use 180 workers and a five-second interval.
The [tuning data](benchmarks/README.md#solana-poll-timing-and-collection-window)
also show how status collection affects RPC calls.

### EVM with a wider nonce window

| Signers | Prepare / send | Offered/s | Accepted | Client drops | HTTP 429 | Late terminal/s | Total, s | p99, ms | Rate check |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 8 | 32 / 32 | 420 | 50,400 | 0 | 0 | 420.1 | 128.2 | 89.2 | Pass |
| 8 | 32 / 32 | 450 | 54,000 | 0 | 0 | 451.6 | 128.4 | 89.3 | Pass |
| 2 | 96 / 128 | 365 | 43,800 | 0 | 0 | 350.2 | 128.0 | 72.7 | Pass |
| 8 | 96 / 128 | 420 | 50,400 | 0 | 0 | 412.8 | 128.6 | 98.0 | Miss |

### Solana with four payers

| Workers | Poll / collect | Offered/s | Accepted | Client drops | HTTP 429 | Late terminal/s | Total, s | p99, ms | Rate check |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 100 | 1 s / 5 ms | 100 | 12,000 | 0 | 0 | 100.0 | 137.6 | 94.3 | Pass |
| 100 | 1 s / 5 ms | 200 | 24,000 | 0 | 0 | 195.5 | 138.5 | 104.8 | Miss |
| 180 | 5 s / 5 ms | 225 | 27,000 | 0 | 0 | 225.3 | 138.0 | 100.7 | Pass |
| 180 | 5 s / 5 ms | 240 | 28,800 | 0 | 0 | 239.9 | 138.2 | 115.6 | Pass |
| 180 | 5 s / 5 ms | 250 | 30,000 | 0 | 0 | 249.9 | 138.1 | 116.3 | Pass |
| 256 | 5 s / 5 ms | 275 | 33,000 | 0 | 0 | 275.3 | 138.0 | 98.2 | Pass |
| 256 | 5 s / 5 ms | 300 | 36,000 | 0 | 0 | 300.3 | 138.1 | 99.2 | Pass |
| 256 | 5 s / 25 ms | 300 | 36,000 | 0 | 0 | 299.9 | 138.1 | 99.2 | Pass |
| 256 | 5 s / 25 ms | 320 | 38,400 | 0 | 0 | 319.9 | 138.1 | 104.1 | Miss |

## Recovery under load

The following local drills used separate deployments. None involved
live funds.

- **Loss of a response.** A proxy dropped calls or returned incorrect
  transaction identifiers before forwarding and after RPC success. We
  killed Engine with 129 attempts and zero outcomes recorded for 192 IDs.
  Engine recovered all 96 EVM transfers and all 96 Solana transfers without
  client replay. We verified every retry against the original assignment.
- **Loss of a worker.** The test blocked sends to both validators,
  killed Engine with 33 live queue leases and restarted it. Each run
  recovered all 64 transfers with unchanged signed attempts. In three
  runs, settlement took 20.1–20.8 seconds from the restart command.
  The shortest remaining lease at the crash was over 598 seconds.
  Two more checks switched between releases in opposite directions while
  preserving the signed attempts.
- **Loss of contact during submission.** The process was killed eight
  times. At the last cut it had durable records for 558 IDs and clients
  had received acceptance replies for 518. After replay with the same IDs,
  all 1,600 transfers passed the audit.
- **Full rosters.** A separate test selected exactly four IDs per
  address across 256 EVM senders and 256 Solana fee payers. After the
  crash, all 2,048 settled before any client retry. This checks coverage
  of every address. It does not estimate the load distribution of random
  IDs or establish a rate at 256 addresses.
- A local RPC proxy held Agave's finalized status reply while Engine was
  killed. The stopped fixture had seeded one reconciliation counter at 499
  and eleven at 500. The last check was spent before the crash, and recovery
  parked the original signature without repeating that check. Twelve
  [operator requests](signer-pools.md#check-a-parked-solana-signature)
  recorded the twelve receipts. Twelve repeats reused them. The audit found
  no new attempts or broadcasts and no change to the original signed bytes,
  counters or queue schedule by the operator endpoint.

See [how to run fault scenarios](../LOCAL_TESTING.md#fault-scenarios),
[deployment tests and verification](benchmarks/README.md#builds-and-verification)
and [the recovery guide](operations.md#restart-and-recovery). The tests
assume the original journal remains intact and one server owns it.
