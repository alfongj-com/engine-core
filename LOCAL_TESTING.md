# Local verification

Run from the repository root. The commands below use disposable loopback
services. They need no production credentials, public RPC or funds.
Keep test keys, ledgers and exports out of the repository.

## Fastest end-to-end check

With Docker Compose, use the [disposable EVM demo](compose.demo.yaml).

```sh
docker compose -f compose.demo.yaml run --rm --build demo
```

The first build downloads tools and compiles Engine. The Linux amd64 and
arm64 demo image includes Python, Redis and Anvil. Its container runs as
a non-root user without a network connection, host mounts or published
ports. Temporary files, test keys and the journal live in memory until
the container stops. To exercise the full EVM restart and repair path, run
the built image again with a larger pool.

```sh
docker compose -f compose.demo.yaml run --rm demo --members 8 --count 128 --check-rebuild
```

On Unix with the [local tools](#tools) installed, run the same demo
natively. Add `--chain solana` or `--chain both` to use a local Solana validator.

```sh
python3 scripts/local_pool.py
```

You can also run `just demo` with the `just` command runner. The first
native invocation builds the release binaries. The default demo starts Redis
with AOF always, initializes a private SQLite journal and funds four fresh
addresses on Anvil. It sends 32 one-wei transfers plus concurrent retries,
rejects conflicting IDs, reconciles each receipt, nonce and balance and
cleans up the processes and keys. It never uses your configured Redis URL.

## Send your own transactions

```sh
python3 scripts/local_pool.py --serve --members 8
```

This starts an empty journal and a funded pool on local Anvil. For both
chains, add `--chain both` or run `just dev both 8`. The manual mode
accepts 1–256 members per family. It prints a loopback URL and `curl`
commands to list members, submit a transfer and poll the result. Paste
the commands into a second terminal on the same machine. Repeat the POST
with the same ID to try a retry, or change the ID to send a new transfer.
Poll the matching ID until the state is `terminal` and check `outcome`.

The temporary header file holds the token, so keep it private. Ctrl+C in
the first terminal stops the servers and removes the test keys, journal
and credentials. Use [persistent deployment](docs/signer-pools.md) for
anything you need to keep.

## Restart and rebuild checks

```sh
# Reuse the build and exercise both families.
python3 scripts/local_pool.py --bin-dir target/release --chain both --check-restart
```

The longer exercise kills Engine during live work, fences startup without the
original signers or EVM network settings and doubles pool membership.
It rotates the operator token and checks that the old one fails on every
pool route, including an exact retry and an archived receipt check.
It rejects early retirement, allows draining keys to settle existing IDs,
pauses all new assignments, then resumes one funded member per family.
It checks contract creation, unsigned rejection, a mined revert, custom
Solana instructions and exact retries after retirement. A repeated Solana
receipt check must return the archived result. In a mixed run,
eight requests race for one new ID. Only one intent and its exact retry
can win, and the recipient balances must show one transfer. The last checks
look for leaked secrets in fixture data and remove a Redis checkpoint. The
last step deliberately triggers a recovery halt inside the disposable fixture.

To also remove the stopped fixture’s queue projections, replace
`--check-restart` with `--check-rebuild`. This variant needs `redis-cli`. It
checks that missing keys block offline repair, rebuilds twice, compares the
retained evidence after each pass and restarts on a wrong EVM network.
Only a chain-ID check may reach that endpoint. Restoring the right RPC must
let the original work finish without another client submission. Use
`just recovery` to run this case on both chains.

## Solana landing under congestion

With the [local tools](#tools), run a short comparison of a transfer's
inclusion slot and actual fee with and without adaptive pricing.

```sh
just landing --members 5 --arms default sized adaptive --slots 12 --batch 6
```

Each trial starts a disposable validator and shares the recipient with a
competing workload. See [the full comparison](docs/benchmarks/solana-landing.md)
to change the workload, try a burst of higher prices or compare builds.

To isolate delivery, keep the fee policy fixed and drop one in four
first RPC forwards. Compare the number of transfers that land within two
slots. The [delivery benchmark](docs/benchmarks/solana-delivery.md) explains
how to check which transfers reached the validator through the direct path.

```sh
just landing --members 5 --arms adaptive --slots 12 --relay drop
just landing --members 5 --arms adaptive --slots 12 --relay drop --leader-routing
```

## Tools

The [chain tuner](docs/tuning.md) uses the same local tools as the demo.
Check the setup with `python3 scripts/tune.py --chain evm --chain-id 8453 --smoke`
or preview a Solana search with `python3 scripts/tune.py --chain solana --chain-id local --plan`.

| Tool | Needed for |
| --- | --- |
| Rust through rustup | [Pinned toolchain](rust-toolchain.toml) and locked builds. On Debian/Ubuntu install `pkg-config libssl-dev cmake` and a C/C++ build toolchain. |
| Python 3.9+ with SQLite, Redis 7.4+ | Local harnesses. Put `redis-server` on PATH or set `REDIS_SERVER_BIN`. Some recovery scripts also need `redis-cli`. |
| Foundry | `anvil` on PATH or set `ANVIL_BIN` for EVM. Put `cast` on PATH or set `CAST_BIN` for independent wire checks. |
| Agave | Put `solana-test-validator` on PATH, set `SOLANA_BIN_DIR` for the pool commands or pass `--solana-bin-dir /path/to/bin`. The fault harness needs the accompanying Solana CLI tools. |
| Java 21 and Kani 0.68.0 | [Model and Rust checks](formal/README.md). TLC is downloaded with a pinned checksum unless a matching jar is already available. |
| Node.js 22 | Offline RPC gateway and load driver tests. |

[Correctness CI](.github/workflows/ci-hardening.yaml) pins the Linux node
downloads and runs the commands against a debug build. The pool scripts
accept `--bin-dir target/debug` after
`cargo build --locked -p thirdweb-engine --bins`.

## Rust and Redis

With the [tools above](#tools), `just test` runs the commands here and the
[harness tests](#harness-regressions-and-load). Some harness tests skip
when the corresponding Foundry binary is missing.

```sh
cargo fmt --all --check
python3 scripts/local_redis_tests.py
```

For a quick check without Redis, run `cargo test --locked --workspace`.
The Python command runs that suite and then starts a private Redis for
recovery, queue, executor, HTTP, cancellation and offline rebuild tests.
It ignores any existing `TEST_REDIS_URL`, verifies its child’s process ID
and stops it afterwards. Use `--suite workspace` or `--suite redis` to
run just one group. The manual admission benchmark is excluded.

## Formal gates

After [setting up the verifier](formal/README.md), run `just verify` or
use the individual commands below.

```sh
cargo fmt --manifest-path formal/rust/Cargo.toml --check
python3 -m unittest discover -s formal -p 'test_*.py' -v
python3 formal/check.py --timeout 360
python3 formal/replay.py
cargo test --locked --manifest-path formal/rust/Cargo.toml
python3 formal/rust/check.py --timeout 600 --jobs 2
```

The model gate checks the source map before exploring states. Each positive
case must exhaust its model. A fault, witness or boundary case must produce
the expected counterexample. [Model replay](formal/pools.md#replay-the-journal)
drives the Rust journal through every modeled durable change in PooledExecution
using SQLite and a private Redis process. It also exercises [EVM checkpoint
races](formal/finality.md#replay-checkpoint-races), receipt checks, rotation
and public pool status. The Rust proofs also check intentionally broken
variants. See [coverage and assumptions](formal/coverage.md). Generated
reports live under `formal/results/` and `formal/rust/results/`.

## Fault scenarios

Build the debug binaries first. Pick a fresh private output directory.
These scripts start and stop their own validators and Redis. Run the cases
sequentially so timing and fixed validator port ranges do not interfere.

```sh
cargo build --locked -p thirdweb-engine --bins
out="$(mktemp -d)"
python3 scripts/local_eoa_recovery.py --report "$out/eoa.json"
python3 scripts/local_eoa_recovery.py --transactions 8 --rebuild-queues --report "$out/rebuild.json"
python3 scripts/local_eoa_recovery.py --redis-crash --revert --report "$out/revert.json"
python3 scripts/local_eoa_preparation_failure.py --report "$out/rejection.json"
python3 scripts/local_eoa_reorg.py --report "$out/reorg.json"
python3 scripts/local_redis_disaster.py --loss flush --report "$out/loss.json"
python3 scripts/local_redis_disaster.py --loss rollback --report "$out/rollback.json"
python3 scripts/local_solana_recovery.py --solana-bin-dir "$SOLANA_BIN_DIR" --report "$out/solana.json"
python3 scripts/local_solana_recovery.py --solana-bin-dir "$SOLANA_BIN_DIR" --adaptive \
  --transactions 8 --drop-attempts-on-restart --rebuild-queues --report "$out/adaptive.json"
```

Set `SOLANA_BIN_DIR` to the Agave binary directory for the Solana commands. If
a harness reports unresolved state, preserve its artifacts and logs for
diagnosis. Never clear a safety fence to make a scenario pass.

## Harness regressions and load

```sh
python3 -m unittest discover -s scripts -p 'test_*.py' -v
python3 -m unittest discover -s scripts -p 'capacity*test.py' -v
node --test scripts/rpc/budget-gateway.test.mjs scripts/rpc/load-probe.test.mjs examples/submit-pool.test.mjs
```

These test the harnesses offline. Run `just benchmark` for a
[local EVM comparison](scripts/benchmarks/README.md) with one, two and four
addresses. Use `just benchmark both` for both validators.
To hold the work constant across one, two, four and eight addresses, run
`just batch evm 12800` or `just batch solana 12800`.

The public write tools are separate and
use real credentials and fee budgets. For load generation, build with
`--release`, stop unrelated workloads and follow [the benchmark protocol](docs/performance.md).
Queue-only numbers, HTTP response rates and final settlements answer
different questions.
