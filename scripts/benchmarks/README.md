# Benchmark local transactions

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

For fixed-work comparisons, window sizes, larger pools or custom rates,
use [the Python driver](../pool_benchmark.py) and the
[benchmark protocol](../../docs/performance.md).
