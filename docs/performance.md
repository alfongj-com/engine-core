# Local transaction benchmarks

[View the chart](benchmarks/repeat.svg) or open the full report for
interactive charts and per-run tables. From the repository root, run
`python3 scripts/benchmarks/report.py` or `just report` and open the
printed HTML path. The report works offline with JavaScript disabled.

| Question | Where to look |
| --- | --- |
| What improved over the previous server? | [Same endpoint and client on both builds](#single-signer-comparison) |
| How many addresses should I use? | [1, 5, 10 and 256 signers](#throughput-by-signer-count) · [Earlier pool sizes](benchmarks/earlier-pools.md#same-work-different-numbers-of-addresses) |
| Which Solana bid reduces time to inclusion and what does it cost? | [Landing under congestion](benchmarks/solana-landing.md) · [Request options](solana-landing.md) |
| Which settings fit my chain and target rate? | [Run the tuner](tuning.md) |
| Does the server keep up as traffic grows? | [Offers with four passes](#which-offers-passed-four-checks) · [Two minutes](#what-rate-passed-three-times) · [Five minutes](#what-held-for-five-minutes) |
| Can EVM and Solana share one server? | [Mixed tests and one-hour run](#both-chains-on-one-server) |
| What happens when a process dies? | [Recovery checks](#recovery-under-load) · [Models and proofs](benchmarks/README.md#builds-and-verification) |
| How do I reproduce the results? | [Settings, commands and pass criteria](benchmarks/README.md) · [Single-signer data](benchmarks/single.csv) · [Signer data](benchmarks/repeat.csv) |

One Apple M4 host ran the server, client, Redis, Anvil with one-second
blocks and depth 2, and Agave at finalized commitment. The workloads used
native transfers, Redis AOF with every write synced, and SQLite FULL.
These results describe local validators. Public RPC capacity, block space,
program execution, account contention and disk latency can change them.

**Settlement** includes time to clear outstanding work. A **rate check**
also requires complete admission, timely observations and progress during
the last minute of load. [Exact thresholds](benchmarks/README.md#when-a-rate-qualifies)

## Throughput by signer count

A shard is a funded address. A pool supports up to 256 addresses per
chain. Every signer handled transfers in every trial. Each trial started
with fresh addresses, Redis, a journal and a local validator. The client
used 64 submission slots. We ran one chain at a time.

We repeated the [earlier search](benchmarks/earlier-signers.md) on the
updated engine using the same settings, order and offered rates. The
[177 trials](benchmarks/repeat.csv) include all misses. See the
[build digests and driver changes](benchmarks/README.md#builds-and-verification).

![Batch and final-minute settlement rates by chain, settings and address count](benchmarks/repeat.svg)

Blue bars include the wait for the last transfer in each batch.
Green bars show how many transfers settled per second during the last
minute of a passing five-minute run. Offers varied by setting.
The chart covers the 177 scheduled trials. The
[four-check table](#which-offers-passed-four-checks) also includes
follow-up tests at lower offers.

### How quickly did the pool settle a batch?

| Median settled transactions/s | 1 address | 5 | 10 | 256 |
| --- | ---: | ---: | ---: | ---: |
| EVM · default, 50 pending per sender | 49.1 | 215.7 | 376.2 | 378.3 |
| EVM · 1,024 pending per sender | 389.1 | 516.7 | 496.9 | 271.1 |
| Solana · default | 237.3 | 244.4 | 237.5 | 238.2 |
| Solana · tuned workers and polling | 331.1 | 332.7 | 265.7 | 327.9 |

Each cell is 12,800 transfers divided by the median time from first
dispatch to last settlement in three trials. The client waited whenever
all submission slots were busy. All **614,400 transfers** across the 48
batches passed the audit. The observer found no forbidden transition in
1,843,200 journal rows. At 256 addresses each EVM sender settled 30–73
transfers and each Solana payer settled 31–71. The test used the same
IDs and pool name, so the distribution across positions stayed fixed.

**EVM.** Each additional sender has its own nonce window. At 50 pending
per sender, five delivered 4.39× the rate of one and ten delivered 7.65×.
Increasing the window to 1,024 let one sender clear the batch in 32.9 s.
With five senders the median was 24.8 s and with ten 25.8 s. Their ranges
overlap. At 256 senders the wide window was slower in every trial than
the default. Check the node's per-sender pending limit before widening
the window. The client, journal, RPC and block space stay shared.

**Solana.** A single payer can sign many recent-blockhash transactions
concurrently. Moving from 100 to 256 workers, polling every five seconds
instead of every second and collecting statuses for 25 ms instead of 5 ms
raised the single-payer median by 40%. We changed those settings together.
All payers wrote to a shared recipient. The ten-payer runs ranged from
264.7 to 330.0 TPS. One payer ranged from 261.6 to 331.5 TPS.

**Variation between builds.** The default ten-sender EVM median changed
by less than 1%. Two of the larger drops were with 256 wide-window EVM
senders (−30.5%) and ten tuned Solana payers (−24.3%). The two sets
ran at different times on a shared host. They cannot isolate the effect
of any particular change.

### Which offers passed four checks?

These offers passed **three two-minute runs and one five-minute run**
at the same rate and settings. A miss in any of the four disqualifies
the offer. We kept the original schedule intact and ran
[53 additional trials](benchmarks/confirm.csv) to fill in missing
checks or try lower rates. This table uses both sets. The two-minute and
five-minute breakdowns below use only the 177 scheduled trials.

| Confirmed offer, requests/s | 1 address | 5 | 10 | 256 |
| --- | ---: | ---: | ---: | ---: |
| EVM · default | 25 | 80 | 150 | 200 |
| EVM · 1,024 per sender | — | 250 | 125 | 150 |
| Solana · default | 150 | 175 | 175 | 150 |
| Solana · tuned | 225 | 175 | 200 | 200 |

Of the additional trials, 45 passed. All 1,162,196 admitted
transfers settled out of 1,162,200 scheduled. No forbidden transition
appeared in 3,486,588 journal rows. The [follow-up procedure](benchmarks/README.md#additional-rate-checks)
aims to confirm an operating point. Different settings saw different
offers, so a higher entry does not establish greater maximum capacity.

For example, the single wide-window EVM sender missed at 100/s
because the unsigned queue grew, at 80/s because the client skipped
two arrivals, and at 60/s because final decisions reached 56.972/s,
just below the required 57. All 7,200 transfers in that last trial
settled. A dash means we stopped without four passes at one offer.

### What rate passed three times?

Each cell shows **measured TPS / offered TPS**. The offer is the highest
tested rate that passed all three two-minute runs. The measured rate is
the median settlement rate in their final minutes. Earlier transactions
can finish in that minute and briefly push settlement above the offer.
Drain time contributes nothing. A dash means no tested offer qualified
three times. The original schedule tested some rates only once or twice.

| Setup | 1 address | 5 | 10 | 256 |
| --- | ---: | ---: | ---: | ---: |
| EVM · default | — | — | — | 199.5 / 200 |
| EVM · 1,024 per sender | — | — | — | 149.8 / 150 |
| Solana · default | 149.8 / 150 | 175.1 / 175 | 175.1 / 175 | 175.1 / 175 |
| Solana · tuned | — | — | — | — |

**Batch throughput can overstate capacity.** A wide-window EVM sender
settled the batch at 389.1 TPS. When offered 300/s, it settled 183.5/s
in the final minute and the unsigned queue rose from 6,409 to 12,441.
The client skipped two late dispatches. All 35,998 admitted transfers
eventually settled. This run missed the
[rate criteria](benchmarks/README.md#when-a-rate-qualifies).

Of 104 trials, 57 passed. The client scheduled 2,722,200 requests.
The client skipped 20 late starts.
Engine returned no HTTP 429 responses. All **2,722,180 admitted transfers
passed the settlement audit**. The observer found no forbidden
transition in 8,166,540 journal rows.

#### How did the two-minute results change?

The updated engine passed fewer rate checks. Its time to clear the
scheduled work changed less. For each profile, the last two columns
divide all settled transfers by the sum of run times through final
settlement. Those averages include the time after load stopped. They
can conceal a growing queue.

| Profile | Trials | Earlier passes | Repeat passes | Earlier TPS | Repeat TPS |
| --- | ---: | ---: | ---: | ---: | ---: |
| EVM · default | 19 | 15 | 9 | 186.1 | 186.1 |
| EVM · 1,024 per sender | 26 | 15 | 14 | 206.4 | 204.3 |
| Solana · default | 37 | 33 | 25 | 153.6 | 153.5 |
| Solana · tuned | 22 | 18 | 9 | 261.7 | 251.0 |
| All profiles | 104 | 81 | 57 | 195.4 | 193.1 |

For ten default EVM senders at 300/s, one run settled 300.4/s in its
final minute. The unsigned queue still grew from 127 to 239. With one
tuned Solana payer at 300/s, signing slowed to 271.5/s and settlements
to 238.7/s in that minute. Both missed. The earlier build's results
determined which rates to repeat. These paired settings help explain
the changes but cannot separate every code change from host variation.

**Alternating the builds** with ten tuned Solana payers at 300/s gave
one pass in three on each. Each build settled all 108,000 transfers.
Both medians through drain were 260.7 TPS. In the slowest run on the
updated engine, the last minute reached 238.6/s and the unsigned queue
grew from 1,377 to 3,942. We alternated the order within pairs and
collected queue timings at the end. These six diagnostic runs are
separate from the fixed schedule and confirmation trials.

### What held for five minutes?

Each cell shows **measured TPS / offered TPS** for the highest tested
offer that passed a single five-minute trial. A dash means no tested
offer passed for five minutes. We tried the same 25 offers as before,
including the lower offers after earlier misses. A five-minute pass and
three two-minute passes answer different questions.

| Setup | 1 address | 5 | 10 | 256 |
| --- | ---: | ---: | ---: | ---: |
| EVM · default | 45.7 / 45 | — | — | 200.9 / 200 |
| EVM · 1,024 per sender | — | 252.4 / 250 | 174.7 / 175 | 150.2 / 150 |
| Solana · default | 174.9 / 175 | 174.9 / 175 | 174.9 / 175 | — |
| Solana · tuned | 325.2 / 325 | — | — | 275.1 / 275 |

Of 25 trials, 11 passed. The client scheduled 1,581,000 requests.
The client skipped 37 late starts and ran out of slots for 174 requests.
Engine returned no HTTP 429 responses. All **1,580,789 admitted transfers
passed the settlement audit**. The observer found no forbidden
transition in 4,742,367 journal rows.

#### Why did the pass count fall?

Across the 129 two- and five-minute trials, **40 earlier passes became
misses and 11 earlier misses passed**. Of the rest, 57 passed both times
and 21 missed both times. We checked the updated verdicts against the
individual samples.

- In 20 of the 40 new misses, the only failure was a growing queue of
  accepted requests waiting for a signature. Enough transfers settled
  during the final minute to meet the rate threshold.
- In 15 others, the settlement rate fell below 95% of the offer. Eleven
  of those 15 used tuned Solana settings.
- The remaining five had a client, observation, signing or inclusion
  failure even though their final settlement rate reached 95%.

The [CSV](benchmarks/repeat.csv) preserves every offer, the measured
rate at each stage, the unsigned backlog and the reason for each miss.
These are tested operating points on one host. Use the
[tuner](tuning.md) to choose settings for your own workload.

### What changes with one worker per EVM sender?

The preceding tests kept 100 EVM workers even at 256 addresses. These
[15 additional runs](benchmarks/sized.csv) use 256 workers, one per sender.
Both sets allow 32 concurrent preparations and 32 broadcasts per worker.
We report a batch median only if all three 12,800-transfer batches passed
the audit. A dash gives the count that passed instead.

| Window | Workers | Median batch TPS | Offer/s | 2 min | 5 min |
| ---: | ---: | ---: | ---: | ---: | --- |
| 50 | 100 | 378.3 | 200 | 3/3 | Pass |
| 50 | 256 | — (2/3) | 200 | 2/3 | Pass |
| 1,024 | 100 | 271.1 | 150 | 3/3 | Pass |
| 1,024 | 256 | 337.4 | 150 | 3/3 | Pass |

The additional five-minute check at 175/s with a window of 50
missed the rate criteria.
The client skipped five requests in that run. Even with the wider
window, the three 256-worker batches took between 37.4 and
226.8 seconds. The median alone hides that variation.

**The first burst with 256 workers timed out.** The client received all
12,800 admission replies in 17.6 seconds. At the end of the 480-second
drain, the journal had signed attempts for 10,431 IDs and final outcomes
for 6,736. The destination balance reflected 10,132 transfers. At the
last diagnostic sample, the 10,431 distinct IDs had 10,431 different
sender and nonce pairs. Anvil had stayed on block 16 for several minutes
while gas checks timed out and Anvil logged repeated nonce errors. We
could not verify settlement. This run has no throughput result.

#### Reducing per-worker concurrency

At 256 workers, a limit of 32 per worker allows up to 8,192 preparations
at once. We tried [18 more batches](benchmarks/width.csv) on fresh
fixtures with limits of one, two and four. The settings apply to both
preparation and broadcast. The last row repeats the 256-worker batches
from the table above.

| Limit per worker | Window 50, TPS | Window 1,024, TPS |
| ---: | ---: | ---: |
| 1 | 287.7 | 327.1 |
| 2 | 262.5 | 262.4 |
| 4 | 234.6 | 263.3 |
| 32 | — (2/3) | 337.4 |

**All 18 narrower bursts passed the audit.** One preparation and one
broadcast per worker produced the best median of the three lower settings
at both windows. With limits of one, two and four, the slowest batch
across both windows reached 221.4, 254.8 and 229.7 TPS respectively.
The tuner starts with two at 256 senders. If that setting misses, it
can try one per worker. Test your own workload before deploying.

Across all 33 additional trials, 32 passed the settlement audit
for 577,895 transfers. The remaining trial is the timeout above.
[Check your worker and RPC limits](tuning.md#choose-limits-that-match-deployment).

#### Restarting with less RPC pressure

We paused mining before a separate 12,800-transfer burst. With 256 workers
and a per-worker limit of 32, we killed the server after all admissions.
It had 5,522 signed attempts and no final decisions. We resumed mining
and restarted the same owner with one preparation and one send per worker.

All 12,800 settled within 18.3 seconds of restart, without client
replay. We verified receipts, balances and status for every ID. All 5,522
original attempts were preserved. Retrying every request left the signer
assignments and attempt counts unchanged. This drill used a fresh validator
and journal. It cannot establish how the earlier timed-out burst ended.

## Single-signer comparison

Both versions received 50 requests/s for 30 seconds on the original
single-signer endpoints. They used the same load scripts, native
transfers, 64 client threads and storage settings. The EVM sender had a
1,024-transaction window and the Solana executor had 100 workers. Both
versions settled all 1,500 transfers in each trial. The build order was
baseline, new, new, baseline, baseline, new. Each run used EVM followed
by Solana.

| Chain | Build | Admitted at 30 s | Signed at 30 s | Terminal at 30 s | Admission p99, ms | All settled, s |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| EVM | `main` baseline | 1,440 | 30 | 0 | 1,222 (1,144–1,299) | 76.4 (76.3–76.5) |
| EVM | Updated engine | 1,498 | 1,490 | 1,229 | 73 (71–74) | 40.1 (35.0–40.1) |
| Solana | `main` baseline | 1,113 | 336 | 12 | 10,699 (10,006–10,777) | 115.9 (115.1–115.9) |
| Solana | Updated engine | 1,496 | 1,490 | 630 | 131 (130–133) | 50.1 (50.1–50.1) |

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
check each transfer separately.

### What finished during a longer run?

Each build received 6,000 transfers at 50 per second for two minutes.
The final minute excludes startup and drain. It counts distinct IDs signed
and final journal decisions per second. Five-second sampling means that
the measured window can be slightly shorter than 60 seconds. The same
storage, endpoints and chain settings apply as in the shorter comparison.

| Chain | Build | Trials | Signed/s | Terminal/s | Admission p99, ms | Completed by 120 s | Settled, s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| EVM | `main` baseline | 3 | 0.3 | 0.0 | 4,939 | 0 | 304.9 |
| EVM | Updated engine | 3 | 50.0 | 47.6 | 75 | 5,678 | 130.1 |
| Solana | `main` baseline | 3 | 10.7 | 3.3 | 39,287 | 338 | 485.1 |
| Solana | Updated engine | 3 | 50.0 | 50.0 | 132 | 5,128 | 140.1 |

At the same offered rate, the updated engine reached a median of
47.6 EVM and 50.0 Solana final decisions/s in the last minute.
The `main` build recorded 0.0 and 3.3/s. All twelve trials settled all
6,000 transfers, including those still waiting in the client at 120 s.

Median time to settle the same workload fell by 57% on EVM and
71% on Solana. Admission p99 includes time waiting for a client
thread. [Every run and sampling interval](benchmarks/steady.csv)

## Both chains on one server

These tests use one Engine process, journal and Redis instance. Addresses
and offered rates are **per chain**. Both families share 64 HTTP slots.
Both rows in a pair use the time until the last transfer on either chain
settled. Late rates exclude that final wait. The p99 columns on this page
measure admission latency unless otherwise specified.

On the updated engine we [repeated three workloads](benchmarks/mixed.csv)
from the [original trials](benchmarks/pools.csv). Each row retains the admission
misses, even when all accepted transfers subsequently settled. We restarted
the server after each run and retried 512 IDs from each chain. All 3,072
retries returned the original assignments and left the attempt counts
and balances unchanged.

| Chain | Signers | Load, s | Offered/s | Accepted | Client drops | HTTP 429 | Late terminal/s | Total, s | p99, ms | Rate check |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| EVM | 8 | 300 | 120 | 35,979 | 21 | 0 | 120.1 | 318.0 | 132.6 | Miss |
| Solana | 8 | 300 | 120 | 35,979 | 21 | 0 | 119.9 | 318.0 | 126.7 | Miss |
| EVM | 8 | 300 | 180 | 53,991 | 9 | 0 | 181.7 | 318.2 | 140.5 | Miss |
| Solana | 8 | 300 | 180 | 53,992 | 8 | 0 | 180.0 | 318.2 | 134.5 | Miss |
| EVM | 4 | 3,600 | 50 | 179,026 | 974 | 0 | 50.6 | 3619.0 | 580.9 | Miss |
| Solana | 4 | 3,600 | 50 | 179,033 | 967 | 0 | 49.4 | 3619.0 | 570.7 | Miss |

The 64 shared client slots filled during both five-minute tests.
At 120/s per chain, 42 scheduled requests never left the client. At
180/s per chain it skipped 17. The two runs admitted 179,941 transfers.
All settled. EVM at 180/s also ended its last minute with 134 unsigned
transfers, up from 81. Neither load passed on both chains. These brief
stalls are one reason to keep requests in a durable client queue.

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

For 298 of 300 pages, all replies arrived within one second of the
scheduled start. The other two pages were the ones interrupted by a
crash. The median time from schedule to all replies was 493 ms and
the longest was 1,386 ms. Keep the original ID and body in durable
storage until you can reconcile the response.

The client saved the last reply at 299.6 s. All operations settled by
317.6 s. The client verified the status of every ID in 3,600 page
requests. We checked every signed transfer, receipt and balance separately.
These were controlled process crashes between writes. The test does not
cover partial writes to the client's files or storage loss.

### What happened after an hour?

One server received 50 scheduled requests per second on each chain
for one hour, with four signers each. Of 360,000 scheduled transfers,
**all 358,059 admitted transfers passed the audit**. The last one
settled 19.0 seconds after load ended. The observer checked
1,074,177 journal rows without a forbidden transition.

**This run missed the rate target on both chains.** For 1,941 arrivals
(0.54%) the client had no free submission slot. No request received an
HTTP 429. The observer completed all 3,601 scheduled samples, but 53
took longer than the 250 ms limit. The longest took 871 ms. The first
ten minutes had no slow samples. Short runs would have hidden the
stalls. Inspect the [mixed workload data](benchmarks/mixed.csv).

The once-per-minute samples peaked at 851 MiB for the journal and
165 MiB for Engine's resident memory. The earliest scheduled Solana
transaction remained available in all 61 follow-up samples. Plan
for continued growth of retained history beyond this one-hour test.

On restart, health and roster checks succeeded after
0.86 seconds. SQLite passed its integrity check and the
retries included the earliest and latest assignments on both chains.

On the original pool build an earlier hour-long attempt produced
**no usable result**. Agave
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

| Offer/s | IDs per call | HTTP calls | Sweep p50, ms | Sweep p99, ms | Slow sweeps | Gap p95, s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 80 | 1 | 29,299 | 1,276.5 | 14,209.7 | 39 / 71 | 8.23 |
| 80 | 32 | 6,075 | 274.3 | 326.2 | 0 / 339 | 1.02 |
| 140 | 1 | 30,564 | 5,422.2 | 32,197.5 | 25 / 36 | 10.87 |
| 140 | 32 | 10,645 | 505.8 | 579.5 | 0 / 339 | 1.03 |

The gap is the time between observations of the same ID. Faster sweeps
can record more intermediate states. Of 250,800 scheduled transfers,
**all 250,800 accepted IDs reached a successful terminal response**
and passed the independent settlement audit. Of 230,904 status requests,
0 failed. Across the twelve mixed runs, 21 of 24 chain results
met the rate criteria.

[Reader setup](benchmarks/README.md#follow-every-assignment) ·
[Per-run data](benchmarks/reading.csv)

## Recovery under load

The following local drills used disposable validators. We repeated the
eight process kills and the full roster test on `d510772`. The lost reply,
worker and parked signature examples describe earlier experiments.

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
  times. At the last cut it had durable records for 554 IDs and clients
  had received acceptance replies for 512. After replay with the same IDs,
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
