# Run a pool of signing addresses

Give Engine a set of funded keys and send one request for each operation.
You choose the network, the call and a stable ID. Engine chooses a member,
stores the assignment, signs and tracks the result. The client never needs a
private key, a nonce allocator or a list of busy wallets.

**Use a pool only when every member can perform the same operation.** The
selected address is the EVM sender or Solana fee payer. A token balance,
allowance, program authority or contract role held by one address does not
follow a request to another. Use a fixed sender for dependent operations.
The pool does not impose ordering across requests.

For a self-contained trial, run `python3 scripts/local_pool.py`. It creates
local accounts and funds them on a disposable chain. The steps below set up
persistent accounts on infrastructure you operate.

[Create keys](#1-create-the-keys-offline) · [Run the server](#2-configure-a-single-engine-owner) ·
[Send on EVM](#evm) · [Send on Solana](#solana) · [Check results](#read-the-result) ·
[Retry safely](#retry-rules) · [Node.js client](#send-a-batch-from-nodejs) ·
[Size the pool](#4-size-the-pool) · [Change membership](#5-add-or-retire-addresses)

## 1. Create the keys offline

Run these commands from the repository root on a Unix host with Rust
installed through rustup.

```sh
cargo build --locked --release -p thirdweb-engine --bins
export ENGINE_BIN="$PWD/target/release"
export ENGINE_HOME="$HOME/.local/share/engine-payments"
umask 077
mkdir -p "$ENGINE_HOME/keys" "$ENGINE_HOME/data"
export ENGINE_SIGNER_POOLS_FILE="$ENGINE_HOME/keys/payments.pool.json"

"$ENGINE_BIN/engine-pool" generate --name payments --evm 4 --solana 4 \
  --out "$ENGINE_SIGNER_POOLS_FILE"
"$ENGINE_BIN/engine-pool" inspect --file "$ENGINE_SIGNER_POOLS_FILE"
```

Omit a family you don't use. Both commands print **public addresses only**.
Use a real private directory (0700) on a local Unix filesystem supporting hard
links. The CLI writes a hidden 0600 file, syncs and verifies the roster, then
publishes the complete file without overwriting an existing path. It syncs
the directory before printing addresses. After a power loss, inspect the
requested output before funding. Protect stray `.engine-recovery-export-*.tmp`
files as private keys. Keep the JSON file outside the checkout and container
image with mode 0600 or 0400. Keep an independently protected backup and check that you can
recover the same public roster before funding it. The file is plaintext.

Each member needs its own gas or SOL balance and any application privileges
on each network it will use. Provision and monitor all members. A single
depleted member can stall or fail its assigned work. Engine never moves an
existing ID to a better funded wallet. Reserve each EOA for this Engine,
including while you upgrade or restore it.

### Check balances before sending traffic

The [balance check](../scripts/pool_balances.py) reads the **public** output
of `engine-pool inspect` on standard input. You can take that output to a
separate host with RPC access. No signing token or key file goes to the
checker. It never sends transactions.

Run once per network. These examples use local validators and arbitrary
test thresholds. Set your own minimum **per member** in wei or lamports.

```sh
"$ENGINE_BIN/engine-pool" inspect --file "$ENGINE_SIGNER_POOLS_FILE" |
  ENGINE_POOL_RPC_URL=http://127.0.0.1:8545 python3 scripts/pool_balances.py \
    --pool payments --chain evm:31337 --minimum 1000000000000000

"$ENGINE_BIN/engine-pool" inspect --file "$ENGINE_SIGNER_POOLS_FILE" |
  ENGINE_POOL_RPC_URL=http://127.0.0.1:8899 python3 scripts/pool_balances.py \
    --pool payments --chain solana:local --minimum 10000000
```

The JSON report lists each address, balance and shortfall as strings to
preserve integer precision. Exit status `0` means every member met the
minimum, `1` means at least one was below it and `2` means the check could
not complete. Repeat after extending a pool and during operation. The check
includes [draining members](#pause-and-resume-individual-addresses).

Use a trusted HTTPS RPC. Plain HTTP requires a literal `127.0.0.1` or
`[::1]` address. The checker retries a dropped connection once. EVM reads
pin one recent block height and recheck its hash and the chain ID. The
default batch of 64 balances per POST checks 256 addresses in eight
requests including those checks. Use `--evm-batch-size 1` for providers
without JSON-RPC batch support. Solana reads use
finalized slots in batches of up to 100 accounts and check genesis on
both sides of the read. `solana:local` requires loopback and accepts a
custom genesis. Balances can change after sampling. The check excludes
pending costs, tokens, allowances and program permissions.

## 2. Configure a single Engine owner

Use a dedicated Redis primary with persistence, no eviction and an empty
namespace for a fresh install. The SQLite journal must live on independent,
persistent local storage. Keep the same journal, namespace and Redis instance
across Engine restarts. See [operations](operations.md) and the
[Docker example](../server/DOCKER.md).

This example targets a local Anvil instance with timed blocks on port 8545,
a local Solana validator on port 8899 and Redis on port 6379. Use independent
random secrets. Save them in your secret manager and supply the same values on
restart.

```sh
export ENGINE_SIGNING_TOKEN="$(openssl rand -hex 32)"
export APP__SERVER__DIAGNOSTIC_ACCESS_PASSWORD="$(openssl rand -hex 32)"
export APP_ENVIRONMENT=production
export APP__SERVER__HOST=127.0.0.1
export APP__SERVER__PORT=8080
export APP__REDIS__URL=redis://127.0.0.1:6379
export APP__QUEUE__EXECUTION_NAMESPACE=payments
export APP__RECOVERY__JOURNAL_PATH="$ENGINE_HOME/data/recovery.sqlite"

export APP__EVM_RPC__ENDPOINTS__31337__URL=http://127.0.0.1:8545
export APP__EVM_RPC__ENDPOINTS__31337__FINALITY__MODE=depth
export APP__EVM_RPC__ENDPOINTS__31337__FINALITY__CONFIRMATIONS=2
export APP__SOLANA__LOCAL__HTTP_URL=http://127.0.0.1:8899
export APP__SOLANA__LOCAL__WS_URL=ws://127.0.0.1:8900

cd server
# Run once, only for a new deployment with no earlier work.
"$ENGINE_BIN/thirdweb-engine" --initialize-recovery
# Normal start and subsequent restarts, from server/ with the same environment.
"$ENGINE_BIN/thirdweb-engine"
```

Use the numeric EVM chain ID as the endpoint key. The default EVM policy
requires a `finalized` head. Depth mode counts blocks after the receipt and
accepts reorg risk. Choose it explicitly for a network you have qualified.
The journal pins the rule at admission. Keep it unchanged across restarts.

For a new pooled request and before wallet processing, Engine checks
`eth_chainId`. It shares successful checks for 60 seconds per configured
chain and drops them on restart. Keep each RPC on a trusted, stable network.
A matching ID cannot rule out a fork or an endpoint that changes networks
between checks.

Solana uses `solana:local`, `solana:devnet` or `solana:mainnet`, with the
corresponding `LOCAL`, `DEVNET` or `MAINNET` endpoint variables. Public Solana
clusters have configured defaults and a genesis check. Keep test and production
keys separate. [Network requirements](design/chain-compatibility.md)

**Possession of the signing token authorizes spending from every configured
pool.** It is an operator credential, at least 32 bytes long. Use a private
network and authenticated TLS at the service boundary. Apply tenant, destination,
amount and rate policies in a trusted service before it calls Engine. Keep
tokens out of browser clients, logs, command arguments and URLs. Never send
legacy signer or provider headers with a pool request.

To rotate the token, pause clients, stop the owner, replace
`ENGINE_SIGNING_TOKEN` in its private configuration and restart with the same
journal and keys. Update clients and resume traffic. Old credentials can no
longer read results or retry requests. Already admitted work can still spend
funds. If the token was exposed, review pending work before restarting.

## 3. Submit and follow an operation

In a client shell with `ENGINE_SIGNING_TOKEN` available, set up a helper.
It passes the header over standard input. These examples use local funds.

```sh
engine_request() {
  printf 'x-engine-signing-token: %s\n' "$ENGINE_SIGNING_TOKEN" |
    curl --fail-with-body --silent --show-error --header @- \
      --header 'Content-Type: application/json' "$@"
}
base=http://127.0.0.1:8080/v1/pools
engine_request "$base"
```

### EVM

```sh
engine_request "$base/payments/evm" --data '{
  "chainId": 31337,
  "idempotencyKey": "invoice-1042",
  "transaction": {
    "to": "0x1111111111111111111111111111111111111111",
    "value": "0x1",
    "gasLimit": 21000
  }
}'
```

This sends one wei. For contract calls, set `to` and supply hex `data`.
For creation, omit `to` and supply initialization bytecode in `data`.
`value` defaults to zero. Supply a positive gas limit or let the executor
estimate it. Fees are integer wei per gas. Use legacy `gasPrice` or dynamic
`maxFeePerGas` and `maxPriorityFeePerGas`. Omit fees for automatic pricing.
[Fee caps and replacements](design/eoa-fee-recovery.md)

### Solana

Replace `RECIPIENT` with a funded local public key outside the pool.

```sh
engine_request "$base/payments/solana" --data '{
  "chainId": "solana:local",
  "idempotencyKey": "invoice-1043",
  "transfer": { "to": "RECIPIENT", "lamports": 1000 }
}'
```

Alternatively, use a nonempty `instructions` array in place of `transfer`.
This is the same System Program transfer encoded as an instruction.

```json
{
  "chainId": "solana:local",
  "idempotencyKey": "invoice-1044",
  "instructions": [{
    "programId": "11111111111111111111111111111111",
    "accounts": [
      { "pubkey": "$payer", "isSigner": true, "isWritable": true },
      { "pubkey": "RECIPIENT", "isSigner": false, "isWritable": true }
    ],
    "encoding": "hex",
    "data": "02000000e803000000000000"
  }]
}
```

Only `$payer` may sign. Use literal public keys for non-signers. Encodings
are `hex` or `base64`.

For [automatic sizing and a capped priority fee](solana-landing.md), add
`"priorityFee": {"type":"adaptive","targetSlots":2,"maxLamports":5000}`
at the top level of either body. Use `maxLamports: 0` for sizing alone.
An explicit `computeUnitLimit` skips simulation. To set a fixed bid, use
`microLamportsPerUnit` in place of `priorityFee`.

Engine compiles a recent-blockhash
transaction and adds a public memo containing the ID. Keep IDs free of
personal information and secrets. The entire signed message including the
memo must fit in 1,232 bytes. Precompiled transactions, extra signers and
durable nonces are outside this API.

### Read the result

Both POSTs return HTTP `202` with a `result` containing `transactionId`,
`pool`, `chainId` and `signerAddress`. Admission means Engine recorded the
intent. To learn the outcome, poll the following GET with backoff.

```sh
engine_request "$base/payments/transactions/invoice-1042"
```

| `result.state` | Meaning | What to do |
| --- | --- | --- |
| `admitted` | The assignment is durable. No signed attempt has been recorded. | Wait. If a POST was interrupted, repeat the same request. |
| `attempted` | Engine recorded a signed attempt before permitting broadcast. Delivery or inclusion may still be unknown. | Follow the same ID. An EVM replacement can change the hash while retaining the nonce. |
| `terminal` | `outcome` is `success`, `reverted` or `preparationFailed`. | Account for the result. A revert can spend fees. Preparation failure means no broadcast was authorized. |
| `quarantined` | Recovery fenced an unresolved operation. Already signed bytes may land. | Stop automated retries and reconcile with the journal and chain. |

When available, EVM adds `nonce`, `transactionHash` and `blockNumber`.
`depth` appears for depth finality. Solana adds `signature` and finalized
`slot`. An exact terminal retry returns the original assignment even after
Redis history expires. A repeat EVM POST still needs a configured endpoint
for the chain. The journal retains replay history permanently.

A quarantined ID stays blocked even after key retirement. An exact retry
returns HTTP 503 with `RECOVERY_REQUIRED`. Restoring the key cannot clear
that fence. Check the [retry rules](../formal/pools.md#poolretry) and
reconcile the original intent before taking further action.

### Read several results together

Save each request and ID in a durable outbox before submitting it.
Check outstanding operations in groups of **up to 32**. Include the same
operator token as for the single-ID GET.

```sh
engine_request "$base/payments/statuses" \
  --data '{"transactionIds":["invoice-1042","invoice-1043","invoice-1042"]}'
```

This POST only reads the journal. It never submits, retries or probes the
chain. The `result` array follows input order. Each entry is the same
object as a single-ID GET or `null` for an unknown ID or one outside this
pool. A repeated ID repeats the same observation. Both families can share
a page. A missing row can race a submission and gives no permission to
send the same transfer under another ID.

- Every ID must be valid. A malformed request fails the entire page.
- A page can load at most 1 MiB of matching stored requests, latest EVM
  attempts and terminal witnesses. Repetitions count. On HTTP `413`,
  split the page or use the GET for one large record.
- Start with one reader. Single-ID GETs and status pages share eight slots.
  Disconnecting retains the slot until the underlying read ends. Back off
  with jitter on `429`. An unhealthy journal returns `503`. Keep all
  unresolved rows and investigate the recovery status.
- Each page has its own snapshot. An older response can arrive later.
  Avoid overlapping sweeps and keep the terminal result once observed.

At 140 transfers/s on each of two local chains, eight readers took
12.0 seconds per sweep with individual GETs and 0.51 seconds with
pages of 32. The unsigned EVM queue grew in two of the three paged
runs. [Check the effect on writes as well as reads](performance.md#watching-every-id-while-requests-arrive).

### Check a parked Solana signature

Each automatic reconciliation round consumes one of 500 checks **before**
the RPC returns. A prolonged outage can exhaust that budget. So can a
crash during the last check, even if the transaction already finalized.
The worker then parks the transaction. First read the original status.
For a pooled Solana transaction still in `attempted`, an operator can
request **one fresh receipt check** using its recorded signature.

```sh
engine_request -d '{"signature":"SIGNATURE_FROM_STATUS"}' \
  "$base/payments/transactions/invoice-1043/reconcile-solana"
```

Use the actual ID in the path. The response is the same status object as
the GET. A matching finalized receipt records success or revert. No receipt
or only a provisional status leaves the intent unresolved. A repeated check
after settlement returns the recorded result without another chain lookup.

The check cannot sign, resend, grant new retries or clear a quarantine.
It consumes RPC calls outside the background budget. Up to four checks can
run together. A disconnect or 30-second HTTP timeout can leave the check
running and holding its slot. Use the GET for normal polling. For 429 or 503, check status,
provider availability and journal health before requesting another check.
[Verification and limitations](../formal/solana.md#operator-receipt-checks)

### Retry rules

- Persist the ID and request in your own system **before** the first POST.
  IDs are global to this journal across pools, families and execution routes.
  Use 1–128 ASCII characters matching `[A-Za-z0-9][A-Za-z0-9._:-]*`.
  `noop` is reserved. A random UUID or opaque outbox ID works well.
- After a timeout, lost response, HTTP 429 or 5xx, check the original ID.
  For transient failures, retry the identical request with bounded
  exponential backoff and jitter. Investigate configuration errors and
  unsupported features before resubmitting.
  Honor `Retry-After`. Engine adds a one-second minimum on local overload.
  Apply jitter **after** that wait. A 404 can race an in-flight admission.
  Reusing the same ID closes that race. An admission pending response can
  require replay of the POST to complete queue publication.
- A changed intent under the same ID is rejected. Investigate 400 responses
  before doing anything else. A recovery halt requires operator intervention.
  Never generate a replacement ID just because a response timed out.
- Use bounded parallel requests for independent work. Start with 8–16 and
  increase while observing p99 latency, unsigned backlog and terminal rate.
  The server limits concurrent mutations to 64 across clients.

### Send a batch from Node.js

The [Node.js 22 example](../examples/submit-pool.mjs) uses built-in `fetch`.
Run it on a trusted server. Keep the signing token and Engine origin under
your control. Disable Node environment proxies and use the default fetch
dispatcher. Take a small page of independent, **already persisted** request
bodies. Use the same EVM and Solana JSON shapes as above.

```js
import { readPoolPage, submitPool } from "./examples/submit-pool.mjs"

const config = {
  origin: "http://127.0.0.1:8080",
  pool: "payments",
  token: process.env.ENGINE_SIGNING_TOKEN,
  concurrency: 16,
}
const replies = await submitPool(config, rowsFromYourOutbox)

for (const { id, assignment, status, type, diagnostic, skipped } of replies) {
  if (assignment) console.log(id, assignment.signerAddress)
  else console.warn(id, skipped ? "unsent" : status ?? "unknown", type ?? diagnostic)
}

// On a later sweep, read one page of outstanding IDs.
const ids = replies.filter(r => r.assignment).map(r => r.id).slice(0, 32)
if (ids.length) {
  const page = await readPoolPage(config, ids)
  page.forEach((row, i) => console.log(ids[i], row?.state ?? "unknown"))
}
```

Each POST is independent. Results follow input order. The example validates
IDs and integer precision and serializes the whole page before sending.
Use hex strings for large EVM values. Supply an HTTPS origin off loopback.

An assignment confirms HTTP acceptance. [Follow each ID](#read-the-result)
through finality. The [page reader](#read-several-results-together) makes
one request and throws on a failed or inconsistent response. Match the
chain and signer to the saved assignment before updating your records.
Keep rows without an assignment for reconciliation, including when the
process exits before recording replies. The example makes up to
four identical attempts with jitter, a ten-second timeout per attempt and
no redirects. Both methods stop reading at 1 MiB of decoded data. A long
`Retry-After` goes back to the caller. Respect it before replaying.

Transport errors, unreadable acceptance replies and HTTP 408, 429, 502,
503 and 504 can trigger a retry. Configuration errors and oversized
responses require investigation. On `RECOVERY_REQUIRED` the batch stops new
requests and retries. It still records in-flight replies. Only rows with
`skipped: true` are known to have had no attempts in this invocation.

## 4. Size the pool

Run the [chain tuner](tuning.md) before funding real keys. For example,
`just tune evm 10 --target-tps 100 --max-window 64` tests signer counts
with at most 64 fresh transactions in flight per sender. Use your
provider's actual per-sender limit.

**EVM** gives each sender an independent nonce sequence. Estimate how many
transactions will be waiting for a nonce advance at the same time. Divide
that number by the usable per-sender window and round up.

For example, at 100 transfers/s with a two-second wait for Engine to
observe inclusion, roughly 200 nonces are in use. A window of 50 gives
a starting estimate of four addresses. Allow extra capacity for uneven
assignment, slow blocks and provider limits. A transaction can keep
waiting for finality after its nonce is consumed. Retained attempts also
have a [separate limit](design/eoa-lifecycle.md).

On **Solana**, recent-blockhash transactions can share a payer without a
sequential nonce. Each transfer writes to its payer’s account. Spreading
those writes across payers can reduce contention. Transactions can still
compete for writes to a shared recipient or program account. Test both
the payer count and the actual set of writable accounts.

Keep the workload fixed while you change pool size. A pool supports up to
256 addresses per chain. Compare terminal throughput, unsigned backlog and
latency with the [local tests at 1, 5, 10 and 256 signers](performance.md#throughput-by-signer-count).
Stop adding members when funding, permissions or shared capacity become
the constraint.

## 5. Add or retire addresses

```sh
"$ENGINE_BIN/engine-pool" extend --name payments --file "$ENGINE_SIGNER_POOLS_FILE" \
  --evm 4 --solana 4 --out "$ENGINE_HOME/keys/next.pool.json"
```

The counts are additions. This grows the original four addresses to eight
per family. Back up the new file and fund every new address before deploying
it. Stop the single owner, point `ENGINE_SIGNER_POOLS_FILE` at the new file
and restart with the **same** journal. Verify the roster with `GET /v1/pools`.
There is no initialization step on rotation.

For new IDs the server orders public keys by their bytes, hashes the framed
pool name, chain and ID with SHA-256, and maps the first 64 bits into the
member range. The [rounding bias](../formal/pools.md#signer-distribution)
is at most one hash value out of 2⁶⁴. Real traffic can be uneven. Clients can
deliberately choose a hot bucket. A membership change only affects **new**
assignments. The durable pin wins for existing IDs. Startup refuses to run
if an active assignment has lost its named signer.

### Pause and resume individual addresses

Use `drain` to stop new assignments to selected members. Each
`--address` takes an exact public EVM address or Solana public key from
`inspect`. Repeat the option to change several members in one file.

```sh
# Set ADDRESS to the public address you want to drain.
"$ENGINE_BIN/engine-pool" drain --name payments --file "$ENGINE_SIGNER_POOLS_FILE" \
  --address "$ADDRESS" --out "$ENGINE_HOME/keys/paused.pool.json"
```

Deploy that file with the same stop, switch and restart procedure. The
`evm` and `solana` lists still include the draining keys. A separate
`draining` list shows which addresses are reserved for existing IDs.
It is omitted when empty. New IDs use the remaining addresses. Draining
all members of a family pauses fresh submissions for that family with HTTP
400. Existing IDs can still sign, send and settle on the original address.
Keep funds, permissions and keys available for those transactions.

**Draining cannot revoke a compromised key.** It also cannot move a stuck
transaction. For a suspected compromise, isolate the service and reconcile
outstanding transactions before taking further action.

### Check for unfinished work

After the restart, use the [authenticated helper](#3-submit-and-follow-an-operation)
to check every member of the installed pool.

```sh
engine_request "$base/payments/activity"
```

`GET /v1/pools/{pool}/activity` returns `result.evm` and `result.solana`
maps keyed by the same public addresses shown by `inspect`. Each entry
aggregates all networks for that address. Each unfinished ID counts once,
including an EVM transaction with multiple fee replacements.

| Field | Meaning |
| --- | --- |
| `draining` | This Engine owner keeps the key for existing work only. |
| `admitted` | The journal has the request and no durable replay key yet. |
| `attempted` | The journal has a replay key and no terminal result yet. A network send may still be in doubt. |
| `quarantined` | Automatic execution is blocked. Reconcile the original transaction separately. |

Before retiring a member, confirm `draining` is true and all three counts
are zero. The [rotation model](../formal/pools.md#poolrotation) checks that
a draining member cannot gain assignments while this roster stays active.
Startup checks live pins again after a file change. Keep the previous file
until you have verified the replacement.

`result.uninstalledQuarantined` counts quarantines for keys absent from
this pool. Investigate those separately. The activity report is a snapshot
of the local journal. It cannot tell you about transactions sent outside
Engine. Use it during rotation or occasional checks. It scans unfinished
work and only one scan runs at a time per journal. Retry a `429` later.
If the journal fails its continuity check, treat the counts as unknown.

### Resume or retire a drained address

To put the member back in service use `resume`. To remove its private key
from the next configuration use `retire` only after its work is settled.
Both commands require that the selected address is already draining. These
commands prepare alternative files. Deploy only the one you intend to use.

```sh
"$ENGINE_BIN/engine-pool" resume --name payments --file "$ENGINE_HOME/keys/paused.pool.json" \
  --address "$ADDRESS" --out "$ENGINE_HOME/keys/resumed.pool.json"

"$ENGINE_BIN/engine-pool" retire --name payments --file "$ENGINE_HOME/keys/paused.pool.json" \
  --address "$ADDRESS" --out "$ENGINE_HOME/keys/retired.pool.json"
```

Offline commands cannot check the journal. Starting Engine with a missing
live signer will fail. Restore the previous file and reconcile the pending
IDs. Preserve old files and recovery data securely. A retired member's
terminal results remain readable with the original pool name. At least one
key must remain in a pool. To remove the last member of a family, keep
another family in the pool or extend it with a replacement first.

### Separate workloads

To create another named pool without copying private key material by hand,
use `add`. This leaves the other pools and their draining lists intact.

```sh
"$ENGINE_BIN/engine-pool" add --file "$ENGINE_SIGNER_POOLS_FILE" --name refunds \
  --evm 2 --solana 2 --out "$ENGINE_HOME/keys/with-refunds.pool.json"
```

Fund and authorize the new addresses before switching files. Both pools
share one signing token and one global ID namespace. Use separate
deployments, journals and keys when callers need different access rights.

### Bring existing keys

The strict version 1 JSON file accepts 1–32 named pools. Each pool has a
`name` matching `[A-Za-z0-9][A-Za-z0-9_-]{0,63}`, an optional `evm` array of
hex-encoded 32-byte private keys and an optional `solana` array of 64-byte
keypairs (each a JSON array of integers). Include 1–256 keys per enabled
family. Each key must be unique across the entire file. The optional `draining`
array contains distinct public addresses from the same pool. The file must be a
regular file, at most 4 MiB. Symlink inputs and group or world permissions
fail on Unix. Use `engine-pool inspect --file PATH` before starting.

The outer structure below uses placeholders. It is deliberately invalid as
key material.

```json
{
  "version": 1,
  "pools": [
    { "name": "payments", "evm": ["0x<private key>"] },
    { "name": "rewards", "solana": [["<64 integer bytes>"]] }
  ]
}
```

Pool keys stay in the process and private file. Queue and recovery records
carry the pool name and public identity. Protect both stores anyway. They
contain signed transactions, intents and, on other execution paths,
potentially sensitive credentials. See the [recovery guide](design/redis-disaster-recovery.md)
and [formal coverage](../formal/pools.md).
