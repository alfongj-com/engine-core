# Engine Core

**Send EVM and Solana transactions through one self-hosted API.** Give
Engine a pool of funded addresses. Send it an operation and a stable ID.
Engine chooses a signer, manages nonces or blockhashes, signs the transaction
and follows it through finality.

If your client loses a response or Engine restarts, **retry the same
request with the same ID**. Engine remembers the original sender and signed
attempts as long as you retain its journal. A conflicting request under
that ID is rejected.

[Run locally](#try-it-locally) · [Deploy a signer pool](docs/signer-pools.md) ·
[Throughput](#how-fast-is-it) · [Tuning](#size-a-pool-for-your-chain) · [Recovery](docs/operations.md) ·
[Verification](formal/README.md) · [All guides](docs/README.md)

## Try it locally

From the repository root, run the demo with Docker Compose.

```sh
docker compose -f compose.demo.yaml run --rm --build demo
```

The first build compiles Engine from source. The demo runs offline inside
one container. It funds **four disposable addresses** on a local EVM chain,
sends 32 transfers and checks every receipt, nonce and balance. The container
and test keys disappear on exit. No RPC account or real funds needed.

To send your own requests, install the [local tools](LOCAL_TESTING.md#tools)
and start a funded pool. Paste the printed `curl` commands into a second
terminal. Press Ctrl+C to clean up.

```sh
python3 scripts/local_pool.py --serve --members 8
```

Add `--chain both` to run Solana alongside EVM with `solana-test-validator`.
[Local setup, restart tests and recovery drills](LOCAL_TESTING.md)

## How fast is it?

**Ten EVM senders delivered 7.65× the throughput of one** at the default
nonce window. One tuned Solana payer reached **331.1 TPS** with a shared
recipient. More payers gave no consistent gain. One shard is one
funded address. A pool supports up to 256 per chain.

| Local batch, settled transactions/s | 1 address | 5 | 10 | 256 |
| --- | ---: | ---: | ---: | ---: |
| EVM · default, 50 pending per sender | 49.1 | 215.7 | 376.2 | 378.3 |
| EVM · 1,024 pending per sender | 389.1 | 516.7 | 496.9 | 271.1 |
| Solana · default | 237.3 | 244.4 | 237.5 | 238.2 |
| Solana · tuned workers and polling | 331.1 | 332.7 | 265.7 | 327.9 |

Each cell is the median of three batches of 12,800 signed transfers, timed
through the last settlement. One Apple M4 ran Engine, Redis AOF always,
SQLite FULL and a local validator. Anvil used one-second blocks and depth
two. Agave used finalized status and a shared recipient. Production rates
depend on your RPC, storage, block space and workload.

For **continuous traffic**, five EVM senders with the wider window
passed at **250 requests/s**. One tuned Solana payer with ordinary fees
and RPC delivery passed at **225/s**. Both offers passed three two-minute
runs and a five-minute run.
[See all sustained rates and misses](docs/performance.md#which-offers-passed-four-checks).

The EVM comparison used 100 workers at every size. With 256 workers,
one batch timed out at high concurrency.
[How to size large pools](docs/performance.md#what-changes-with-one-worker-per-evm-sender)

[View the chart](docs/benchmarks/repeat.svg) or run
`python3 scripts/benchmarks/report.py` and open the printed HTML path for
the interactive report. Both work offline.

[Compared with main](docs/performance.md#single-signer-comparison), the
median time to settle the same 6,000 transfers fell by **57% on EVM**
and **71% on Solana** on the original single-signer routes.
[Reproduce the trials](docs/benchmarks/README.md)

### What happens when Solana is congested?

On a local validator with one, five and ten payers writing to a busy
recipient, automatic sizing landed **6,912 of 6,912** simple transfers
within two slots at 16 requests per slot. The default landed 150 at
the same fee. At **48 requests per slot**, sizing alone landed 897 of
5,184 on time. Adding capped priority bids landed **5,184 of 5,184**.
[Compare landing rates and costs](docs/benchmarks/solana-landing.md) ·
[Choose a fee policy](docs/solana-landing.md)

**If your RPC forwards late**, Engine can also send the same signed
transaction directly to scheduled validators. At 16 transfers per slot,
delaying or dropping one in four first sends in a local test cut on-time
inclusion to 75%. [Leader routing](docs/solana-delivery.md) restored
it to 100% in both tests. It defaults to off. Healthy RPC already hit
every deadline at that load, and [matched batches ran 2.2% slower with
routing](docs/benchmarks/solana-delivery.md).

## Size a pool for your chain

With the [local tools](LOCAL_TESTING.md#tools) installed, pick a chain ID
and a target rate. Omit `--target-tps` to search a range of rates.

```sh
python3 scripts/tune.py --chain evm --chain-id 8453 --target-tps 100
python3 scripts/tune.py --chain solana --chain-id local --target-tps 200
```

The [tuner](docs/tuning.md) sends signed transfers to disposable local
validators. After three passing runs it recommends the smallest pool it
confirmed, the EVM nonce window or Solana worker settings, and writes
an offline chart and a configuration file. Add `--plan` to preview the
search or [calibrate it with read-only RPC calls](docs/tuning.md#use-your-rpc).

## One pool, multiple addresses

**Use a pool when any member can perform the operation.** Every member needs
funds and the right permissions. If a call requires a specific sender, use a
[fixed signer](docs/operations.md#other-api-paths). If it depends on an
earlier call, wait for that call to succeed before submitting it.

Follow the [Docker deployment guide](server/DOCKER.md) to set up a
persistent pool. A single Engine process owns the journal for all its
addresses. You can [add or retire signers](docs/signer-pools.md#5-add-or-retire-addresses)
without changing the pool URL.

<details>
<summary>Generate four EVM and four Solana keys with the Rust CLI</summary>

Build the CLI first, then go offline to generate keys. The CLI prints public
addresses for funding and writes a **private, unencrypted** file outside
the repo.

```sh
cargo build --locked --release -p thirdweb-engine --bins
export ENGINE_BIN="$PWD/target/release"
export ENGINE_HOME="$HOME/.local/share/engine-payments"
umask 077
mkdir -p "$ENGINE_HOME/keys" "$ENGINE_HOME/data"
export ENGINE_SIGNER_POOLS_FILE="$ENGINE_HOME/keys/payments.pool.json"

"$ENGINE_BIN/engine-pool" generate --name payments --evm 4 --solana 4 \
  --out "$ENGINE_SIGNER_POOLS_FILE"
```

Back up the keys, [fund each member](docs/signer-pools.md#check-balances-before-sending-traffic)
and [start Engine](docs/signer-pools.md#2-configure-a-single-engine-owner).

</details>

Send independent requests [in parallel](docs/signer-pools.md#send-a-batch-from-nodejs).
**Keep the signing token on a trusted server.** It authorizes spending from
every pool.

```http
POST /v1/pools/payments/evm
Content-Type: application/json
x-engine-signing-token: <operator-token>

{
  "chainId": 31337,
  "idempotencyKey": "invoice-1042",
  "transaction": {
    "to": "0x1111111111111111111111111111111111111111",
    "value": "0x1",
    "gasLimit": 21000
  }
}
```

HTTP `202` returns the transaction ID and selected sender. Poll
`GET /v1/pools/payments/transactions/invoice-1042` with the same header
for the outcome. For higher volume, [check up to 32 IDs together](docs/signer-pools.md#read-several-results-together).
[Solana transfers and instructions](docs/signer-pools.md#solana) use the
same workflow. For automatic compute sizing and a two-slot target, add
`"priorityFee": {"type":"adaptive","targetSlots":2,"maxLamports":5000}`
to the request. Use `maxLamports: 0` to size without paying a priority fee.
[Solana request examples](docs/solana-landing.md#send-through-a-pool)

## What survives a crash?

In a [local recovery drill](docs/performance.md#a-client-that-keeps-its-backlog),
we killed the client and Engine twice during 108,000 transfers. The client
replayed 540 requests whose replies it hadn't saved. All 108,000 transfers
settled and every retry kept its original signer.

- **Intent and signer.** An independent SQLite journal retains the assignment
  across retries, changes in pool size and Redis queue expiry.
- **Broadcast identity.** Engine records the signed attempt before sending.
  EVM replacements retain the nonce. Solana recovery reuses the signed bytes.
- **Outcome.** Engine checks canonical receipts and finality. An ambiguous
  response stays unresolved. Lost checkpoint continuity stops execution.

Run one active owner per journal. Never restore a stale journal or share its
signers with another sender. [Operating limits and recovery steps](docs/operations.md)

[TLA+ models and Rust proofs](formal/README.md) check protocol transitions
and production decision rules. [Fault tests](LOCAL_TESTING.md#fault-scenarios)
exercise real processes, storage and chain nodes. With the [local tools](LOCAL_TESTING.md#tools)
installed, run `just test` for implementation tests and `just verify` for
model checking, replay and Rust proofs. [What remains outside the proofs](formal/coverage.md)

---

Engine Core is written in Rust and forked from
[thirdweb-dev/engine-core](https://github.com/thirdweb-dev/engine-core/tree/b6b7a0bbdc737b3a2b09611305b71b1bf6aba6e8).
The original server binary name, `thirdweb-engine`, is retained.
