# Earlier pool measurements

These trials used the [original pool build](README.md#builds-and-verification).
For the current build see [batch and paced tests](../performance.md)
and [sizing by chain ID](../tuning.md).

[Equal batches](#same-work-different-numbers-of-addresses) ·
[Increasing the offer](#increasing-demand-with-the-pool) ·
[Repeated rate checks](#how-much-load-did-the-same-setup-handle-repeatedly) ·
[Worker settings](#individual-load-checks)

The original `bd59900` [pool results](pools.csv) cover 155 chain results, counting
both chains separately in a mixed run. The client scheduled 4,060,200
transfers and ran out of submission slots for 8,743. **All 4,051,457
admitted transfers passed the settlement audit.** The monitor observed
12,154,371 journal rows and no forbidden transition. All 63 fixed batches
completed. Of 92 paced checks including the overload tests, 65 qualified.
The [first hour-long attempt](../performance.md#what-happened-after-an-hour) produced no
report and contributes nothing to these totals. The single-signer,
reader, recovery and [signer-count trials](earlier-signers.md) have separate counts.

## Same work, different numbers of addresses

Across 111 trials, all 1,562,400 transfers passed the per-ID audit. The
driver checked 4,687,200 newly observed journal rows without an invalid
transition. For each configuration we tried three orders of pool sizes.
Reported times are medians with the full range in parentheses. The batches
below changed the sender count on `bd59900`. Their results use a
different client and chain setup from the [comparison with `main`](../performance.md#single-signer-comparison).

### EVM

Each pool processed the same 12,800 one-wei transfers. Up to 64 clients
sent the next request as soon as one finished. Each address had the default
in-flight window of 50. Time to settle includes submission and drain.
Speedup is the single-sender median divided by the corresponding pool median.

![Time to settle 12,800 transfers at each sender count](sharding.svg)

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
sender's stuck nonce. [Size a pool](../signer-pools.md#4-size-the-pool)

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
[Reproduce the five-minute checks](README.md#longer-evm-follow-up)

## How much load did the same setup handle repeatedly?

We picked four offered rates for each chain and ran each rate three
times for two minutes. Each trial started with a new pool, validator and
journal. These tests use one recipient, 64 client slots and the same
durability settings as the other pool tests.

- EVM used eight senders, a 1,024-transaction window, 100 workers and the
  default limits of 32 preparations and 32 broadcasts per worker.
- Solana used four payers, 256 workers, five-second confirmation polling
  and 25 ms for collecting status requests.

The pass count uses the [same full rate check](README.md#when-a-rate-qualifies)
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
The [tuning data](README.md#solana-poll-timing-and-collection-window)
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
