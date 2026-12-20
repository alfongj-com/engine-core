# Benchmark local transactions

To choose a configuration for a chain and rate, run
`just tune evm 8453 --target-tps 100` or see the [tuning guide](../../docs/tuning.md).

For Solana priority fees, run `just landing --members 5 --slots 12`.
The [landing benchmark](../../docs/benchmarks/solana-landing.md) records
inclusion slots and charged fees under competing traffic.
To test RPC forwarding loss, run
`just landing --members 5 --arms adaptive --relay drop --fault-every 4 --slots 12`
twice, adding `--leader-routing` on the second run. The
[delivery comparison](../../docs/benchmarks/solana-delivery.md) explains
which receipts prove direct delivery.

**[View the chart](../../docs/benchmarks/repeat.svg)** for a comparison
of 1, 5, 10 and 256 signers. No setup required.

For the full report, run `python3 scripts/benchmarks/report.py` or
`just report` from the repository root. Open the printed HTML path in
a browser. On macOS you can generate and open it in one step.

```sh
open "$(python3 scripts/benchmarks/report.py)"
```

The first charts are visible immediately. Select a setting to compare
batches or expand a table to inspect individual runs, including missed
rates. The file works offline with JavaScript disabled. It uses the
[checked-in measurements](../../docs/benchmarks/README.md).

For a permanent copy, give Python a new output filename. No node, validator
or extra Python packages are needed to read the results.

```sh
python3 scripts/benchmarks/report.py "$HOME/engine-core-results.html"
```

## Run a new benchmark

From the repository root, run `just benchmark`. Use `just benchmark solana`
or `just benchmark both` to include a local Agave validator. See the
[required local tools](../../LOCAL_TESTING.md#tools).

The default offers 25 transfers per signer per second with one, two and
four signers, for 90 seconds each. A mixed run offers that rate to each
chain. The command prints the path to its JSON report. Check `verified`,
`sustainable` and `qualification_failures` separately. A completed drain
alone cannot establish that the pool kept up with the offered rate.
Use `just benchmark evm 5` for a short smoke test. Runs shorter than
a minute cannot qualify a rate.

The old `bun run benchmark:eoa` command from `scripts/` now runs the same
disposable EVM test. It ignores live endpoints, signing credentials and
benchmark settings in `.env`. Its old HTTP callback was incompatible with
the [webhook policy](../../docs/design/webhook-egress.md). The new test
compares signed transactions and receipts directly with the local node.

Set `--preparation-concurrency` and `--broadcast-concurrency` independently
to tune the EVM worker. Both default to 32 and allow 1–128. Count gas
lookups and remote signatures against the provider's budget. A high
send limit does not raise the in-flight nonce window.

## Measure the time to clear a batch

Run `just batch` to send 3,200 EVM transfers at each of one, two, four
and eight addresses. The second argument sets the number of transfers
per chain for each pool size. One run of the [fixed-work comparisons](../../docs/benchmarks/earlier-pools.md#same-work-different-numbers-of-addresses)
uses the following commands.

```sh
just batch evm 12800
just batch solana 12800
```

Both use the same 64-client limit, a 90-second issue deadline and 480
seconds for drain. Solana uses 256 workers, a 5-second confirmation
interval, a 25 ms collection window and a single destination. With
`just batch both`, each chain gets the full transfer count and its own
256 workers. Both share the same client slots.

To choose the output location or change individual settings, invoke
the Python driver directly.

```sh
reports="$(mktemp -d)"
python3 scripts/pool_benchmark.py --chain evm --members 1 2 4 8 \
  --batch 3200 --report "$reports/evm.json"
```

A batch waits for a free client slot before issuing each request. The
`--seconds` option limits the time allowed to issue the batch. The default
is 90 seconds. A timeout leaves an explicit count of unsent transfers.
Compare `end_to_end_seconds` only after checking that `verified` is true
and `accepted` equals `scheduled`.

Use `--rate` or `--rate-per-member` for a sustained load. Timed tests
count missed arrivals and record the reasons. A batch cannot qualify a
rate. See [the measurement protocol](../../docs/performance.md).

## Compare settings

Keep all other arguments fixed while changing one setting at a time.

| Option | Purpose |
| --- | --- |
| `--members` | Test one or more pool sizes in order, from 1 to 256 funded addresses per chain. Each size gets a fresh fixture. |
| `--window` | Limit new EVM transactions awaiting nonce progress per sender. |
| `--preparation-concurrency` | Limit concurrent EVM gas estimates, builds and signatures per worker. |
| `--broadcast-concurrency` | Limit EVM broadcast concurrency per worker. |
| `--clients` | Bound total concurrent HTTP submissions across all chains. The default is 64, with a range of 1–256. |
| `--workers` | Change the worker count for each active family. |
| `--queue-poll-ms` | Change the queue polling interval. Workers can also wake when a slot opens. |
| `--status-batch-ms` | Set the Solana history collection window to 1–25 ms. The default is 5. Compare RPC calls and outstanding work together. |
| `--poll-seconds` | Set the ordinary Solana confirmation interval. |
| `--solana-recipients` | Spread transfers over multiple writable destinations independently of payer selection. |
| `--adaptive` | Give every Solana transfer in `pool_benchmark.py` a two-slot target and a 713-lamport priority cap. |
| `--leader-routing` | Enable direct Solana delivery for this local trial. A routed run requires evidence of QUIC writes. |

When `client_drops.client_capacity` is positive, the client exhausted
its slots. Compare `client_peak` with `clients` in the report. Rerun at
the same rate with more clients to distinguish client pressure from a
growing queue inside Engine. Engine limits both concurrent HTTP mutations
and outstanding journal admissions to 64 each. A burst above that can
produce HTTP 429 responses. The benchmark never silently retries them.
A dropped arrival or rejected request disqualifies that run.
After an explicit 429 the driver can still audit accepted IDs if the
journal and chain totals agree. It exits nonzero for incomplete admission
even when `verified` is true. An ambiguous error prevents that audit.

Use `end_to_end_tps` only for verified transfers. If the drain deadline
passes or the audit fails, the field is `null`. The report retains elapsed
time and the last counts for diagnosis. Check `final.terminal` against
`accepted` to see how many IDs still lacked a final decision.

The [driver](../pool_benchmark.py) records the settings, release binary
digest, validator version, counts, latencies and per-signer totals.
For Solana, it asks the local validator to retain up to 1,000,000 ledger
shreds, or 10,000,000 when the load and drain deadlines together exceed
15 minutes. Leave space for the ledger, journal and report. The audit
looks up even the earliest signed transfers after timing stops. Missing
history fails the trial even if every journal entry reached a terminal state.

`journal_rows` counts newly observed admissions, attempts and evidence
rows, including EVM replacements. A nonzero `invalid_journal_rows`
fails verification even if all final counts match. The [model replay](../../formal/pools.md#check-intervening-journal-writes)
checks which rows can follow each observed state. The reader sees one
snapshot at a time and cannot order writes across tables within it.
