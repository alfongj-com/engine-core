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
[How fast is it?](#how-fast-is-it) · [Recovery](docs/operations.md) ·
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

With **one signer**, Engine settled 6,000 transfers in 130 seconds on
local EVM and 140 seconds on local Solana. The same client offered 50
requests/s for 30 or 120 seconds on this build and [the previous `main`](https://github.com/alfongj-com/engine-core/commit/002440fece1642860b7838714f7efaa8911342f0).
Times include the wait for the last transfer. Each row shows the median
of three runs per build.

| Local chain | Transfers | Previous `main` | This build | Speedup |
| --- | ---: | ---: | ---: | ---: |
| EVM · Anvil | 1,500 | 76.5 s | **35.0 s** | 2.18× |
| EVM · Anvil | 6,000 | 301.4 s | **130.1 s** | 2.32× |
| Solana · Agave | 1,500 | 115.1 s | **50.1 s** | 2.30× |
| Solana · Agave | 6,000 | 492.9 s | **140.1 s** | 3.52× |

**Eight EVM senders finished the same batch 6.13× faster than one** with
the default limit of 50 transactions in flight per sender. Each address
adds an independent nonce window.

![Time to settle 12,800 local EVM transfers with one, two, four and eight signers](docs/benchmarks/sharding.svg)

**Check the bottleneck before adding keys.** With Engine's window raised
to 1,024 on Anvil, one EVM sender cleared the batch in 34.8 seconds.
On Solana the same-sized batch took about 36.5 seconds with either one or
eight payers. [Compare pool sizes and settings](docs/performance.md#same-work-different-numbers-of-addresses)

These local tests used real signatures, Redis AOF always and SQLite FULL.
RPC limits, block space, shared writable accounts and storage can all cap
throughput. Reproduce the chart with `just batch evm 12800`. Run
`just benchmark` for a [paced load test](scripts/benchmarks/README.md).
[Results, failed load checks and reproduction commands](docs/performance.md)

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
same workflow.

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
