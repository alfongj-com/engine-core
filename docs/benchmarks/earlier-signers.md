# Earlier signer benchmarks

These results show the first search on `bd59900` on 14–15 December
2026 UTC. We chose the next offer after each result. The
[repeat on the updated engine](../performance.md#throughput-by-signer-count)
used the same 177 settings in the same order.

## Throughput by signer count

A shard is a funded address. **256 is the largest roster per chain in one
pool.** Every signer handled transfers in every trial. The client used
the same 64 submission slots at every size. Each run started with fresh
addresses and a fresh journal. Only one chain ran at a time.

![Batch and final-minute settlement rates by chain, settings and address count](signers.svg)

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

[Every trial](signers.csv) ·
[Settings and commands](README.md#compare-one-signer-with-5-10-or-256)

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
increments, the client or the [queue and timing checks](README.md#when-a-rate-qualifies).
Treat the table as tested operating points on this host.

Of 104 two-minute trials, 81 qualified. The client scheduled 2,722,200
arrivals. With ten wide-window EVM senders it skipped 18 late starts
at 300/s and had no free slot for four more arrivals at 350/s.
All **2,722,178 admitted transfers passed the settlement audit**.
The observer checked 8,166,534 journal rows without a forbidden transition.
The [CSV](signers.csv) retains every miss and the stage rates.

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
lower step on the [same rate schedule](README.md#compare-one-signer-with-5-10-or-256).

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
