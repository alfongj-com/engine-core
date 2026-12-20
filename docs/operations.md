# Operating Engine Core

Start with the [pool setup](signer-pools.md) or [Docker walkthrough](../server/DOCKER.md).
If an older deployment has already accepted work, read the
[upgrade guide](upgrade-from-legacy.md) before initializing anything.
Journal schema 3 has no in-place downgrade. Review [rollback constraints](design/redis-disaster-recovery.md#schema-upgrade-and-rollback)
before a release.

[Configuration](#configure-the-service) · [Tuning](#observe-and-tune) ·
[Upgrades](#upgrade-an-existing-journal) · [Maintenance](#maintenance) ·
[Recovery](#restart-and-recovery) · [Rust compatibility](#rust-integration-compatibility)

## What has to survive

One active process owns one SQLite recovery journal, a dedicated Redis
namespace and its signing keys. Run the owner on a Unix host with a
persistent local filesystem. Keep the journal independent of Redis. Scale
the number of addresses inside the owner. Do not start replicas from copies
of a journal or let another system send from the same EVM account.

| Component | What it owns | Operational requirement |
| --- | --- | --- |
| SQLite | Original intent, signer assignment, replay binding, authorized attempts, final evidence and a Redis checkpoint | Preserve the latest database and its WAL. Keep FULL sync and reliable filesystem locks. Budget for permanent history. |
| Redis | Scheduling, leases, attempt projections, wallet state and a checkpoint | Use a dedicated writable primary, persistence and no eviction. Engine needs transactions, scripts and access to server and replication identity. |
| Keys | Ability to sign the next transaction and resume outstanding work | Keep encrypted backups, verify the public roster and protect every copy. Pool files are plaintext. |
| RPC | Chain identity, fees, block data, historical status and receipts | Verify the network, historical access, rate limits and finality behavior. A dishonest provider is outside the proof assumptions. |

An HTTP acceptance, a signed attempt, chain inclusion and terminal settlement
are separate events. A missing response at any layer leaves uncertainty.
Engine records a signed identity **before** it permits a network send. A retry
can send the same bytes again. EVM fee replacements stay on the same nonce.
Solana recovery retains the exact signature and blockhash. Network sends
and database commits cannot be atomic.

An unsigned permanent preparation failure also closes the ID. Engine stores
that decision before reporting it for EOA, Solana and ERC-4337. A later build
error cannot close an intent once a signed attempt is on record. Check the
[confirmation and cancellation rules](design/confirmation-identity.md) before
issuing another ID.

## Configure the service

Use `thirdweb-engine --help`, `engine-pool --help` and `engine-recovery --help`
to inspect the installed commands without starting workers.

The server reads [base](../server/configuration/server_base.yaml) and
[production](../server/configuration/server_production.yaml) YAML relative to
its working directory. Run from `server/` on the host or `/app` in the image.
Set `APP_ENVIRONMENT=production`. Double underscores in `APP__...` select nested
settings. Supply credentials through the service's secret mechanism.

| Setting | Use |
| --- | --- |
| `APP__SERVER__HOST`, `APP__SERVER__PORT` | Bind a private listener. The examples use port 8080. The YAML default is 3069. |
| `APP__REDIS__URL` | Dedicated primary. Protect any embedded credentials. |
| `APP__QUEUE__EXECUTION_NAMESPACE` | Stable deployment name. Choose a fresh namespace only for a new install or explicit disaster recovery. |
| `APP__RECOVERY__JOURNAL_PATH` | Absolute path in a private, persistent directory with mode 0700. |
| `APP__SERVER__DIAGNOSTIC_ACCESS_PASSWORD` | Independent secret for privileged diagnostics. Keep administration off the client network. |
| `ENGINE_SIGNER_POOLS_FILE`, `ENGINE_SIGNING_TOKEN` | Private pool file and high-entropy operator token of at least 32 bytes. |
| `APP__EVM_RPC__ENDPOINTS__<id>__URL` | Operator-selected EVM RPC. Select finality per network. |
| `APP__SOLANA__STATUS_BATCH_WINDOW_MS` | Collect overlapping history checks for 1–25 ms. The default is 5. Test 25 if RPC calls are scarce and workers have spare capacity. [Measurement guide](benchmarks/README.md#solana-poll-timing-and-collection-window) |
| `APP__SOLANA__STATUS_BATCHING_ENABLED` | Set to `false` for providers that cannot handle shared calls. Also disables shared finalized blockhash lookups. |
| `APP__SOLANA__<network>__HTTP_URL`, `...__WS_URL` | Local, devnet or mainnet endpoints. The local profile is for isolated validators with arbitrary genesis. |
| `APP__SOLANA__<network>__LEADER_ROUTING` | Default `false`. Enable [direct QUIC delivery alongside RPC](solana-delivery.md) for one network. Requires trusted leader discovery and outbound UDP. |
| `ENGINE_WEBHOOK_ALLOWED_ORIGINS` | Explicit allowed HTTPS origins for webhook-capable routes. [Egress policy](design/webhook-egress.md) |

Keep the service private. Terminate TLS, authenticate application users and
enforce spending policy in front of the operator API. Treat Redis, journal
exports, backups, debug logs, metrics and admin endpoints as sensitive. Never
put a signing key or RPC secret in a request ID. Solana ID memos are public.

### Other API paths

The [OpenAPI document](http://127.0.0.1:8080/api.json) and
[interactive reference](http://127.0.0.1:8080/reference) describe a running
instance on the example port.

| Use case | Route or configuration |
| --- | --- |
| Fixed EVM signer | `POST /v1/write/transaction`. Use `ENGINE_PRIVATE_KEY` with the signing token for a local key. |
| Fixed Solana payer | `POST /v1/solana/transaction`. Use `ENGINE_SOLANA_KEYPAIR_FILE` with the signing token. Keep the original key available until all admitted work settles. |
| Account abstraction | ERC-4337 uses the separate bundler path. Configure `APP__EVM_RPC__ENDPOINTS__<chain_id>__BUNDLER_URL` / `PAYMASTER_URL` (and endpoint-scoped `BUNDLER_HEADERS` / `PAYMASTER_HEADERS` if cross-origin). [Signing](design/userop-signing.md) and [confirmation](design/confirmation-identity.md) require network-specific setup. |
| Cancel an unsigned user operation | `POST /v1/transactions/{id}/cancel` applies to ERC-4337. Pool operations have no cancellation endpoint. |

Legacy AWS KMS signing requires an independent `ENGINE_ACCESS_TOKEN` of at least
32 bytes and the corresponding AWS KMS credential headers. Never mix them with
`x-engine-signing-token`. The [KMS protocol tests](design/kms-protocol-tests.md)
cover local vectors only. Verify the workload identity, credential lifetime and
access policy of the actual service before use. Keep
[dependency checks](design/dependency-security.md) enabled.

The fixed-signer EOA route accepts one direct type-4 transaction with a
recipient. Engine recovers each [EIP-7702 authority](https://eips.ethereum.org/EIPS/eip-7702#behavior).
It rejects the sender, the configured local key and installed pool members,
including draining ones. An authorization can consume a nonce reserved for
a different transfer. Keep other managed addresses, including externally
configured signers unknown to this deployment, out of these lists too.
Pool requests and pool signers reject type-4 transactions.
The disabled bundled EIP-7702 executor and its idle queues have been removed.
Read [the attribution requirements](design/confirmation-identity.md).

## Upgrading from hosted Thirdweb RPC or IAW

1. Stop new submissions. Drain IAW-signed EOA and ERC-4337 jobs on the previous
   version. A different RPC cannot restore a removed signer. Preserve the journal
   and Redis evidence for any uncertain jobs. [Queue repair](design/queue-reconstruction.md)
   counts retained IAW jobs under `requires_reconciliation` and skips them.
2. Before startup, configure `APP__EVM_RPC__ENDPOINTS__<chain_id>__URL` for
   **every** active EVM network using a supported signer. Offline repair
   skips previously attempted ERC-4337 jobs and their endpoint checks. Include the
   [bundler and paymaster settings](design/rpc-and-solana-recovery.md#configuration)
   where needed. Workers check the execution network using `eth_chainId`.
   A wrong or unreachable network leaves the work queued for retry.
3. Keep the original IDs, payloads and credentials in protected storage. Jobs
   signed by a local key or AWS KMS can retain legacy Thirdweb RPC fields for
   journal comparison and Redis repair. Engine never forwards those fields
   as provider headers. Do not rewrite fingerprints or resubmit uncertain work.
4. Migrate clients to pre-encoded calldata and transaction submission. Contract
   read, encode and write helpers, stateless message, typed-data and Solana
   signing routes, and bundled EIP-7702 execution have been removed. Reconcile
   any [legacy replay identifiers](replay-migration.md#behavior) before cutover.

## Observe and tune

- `GET /health` returns 200 only after a successful recovery check. A 503 can
  reflect a timeout, saturation or a fence. Health does not establish RPC
  availability, funding or progress for each wallet.
- `GET /metrics` exposes Prometheus data. Track HTTP acceptance, queue age,
  attempts, inclusion, terminal outcomes and per-address balance. Alert on
  sustained growth in unsigned work, stalled nonces, repeated RPC throttling
  and recovery halts. See [queue diagnostics](design/queue-diagnostics.md).
- Preserve the journal, Redis persistence and a record of the running binary
  and configuration. Watch disk use and test recovery before putting funds
  at risk. [Compaction](design/journal-maintenance.md) can reclaim free space.
  It does not delete active or historical replay identities.

| Queue setting under `APP__QUEUE__` | Default | Trade-off |
| --- | ---: | --- |
| `EOA_MAX_INFLIGHT` | 50 | Fresh nonce window per address and chain, 1–4096. Chain 1628 caps it at 20. Delegated senders or failed delegation reads cap it at one. Stay within the provider's sender queue and your fee budget. |
| `EOA_PREPARATION_CONCURRENCY` | 32 | 1–128 gas checks, builds and signatures per worker. Size for RPC and signer capacity. Legacy NOOPs run one at a time and stop on an uncertain response. |
| `EOA_BROADCAST_CONCURRENCY` | 32 | 1–128 per worker. Initial grants cover up to 64 transactions, recovery grants up to 32. Higher values can increase provider pressure. |
| `EOA_EXECUTOR_WORKERS` | 100 | Enough workers for independent wallet and chain pairs. |
| `SOLANA_EXECUTOR_WORKERS` | 100 | Covers initial submissions and subsequent reconciliation work. |
| `SOLANA_CONFIRMATION_POLL_INTERVAL_SECONDS` | 1 | Base interval of 1–5 seconds. A [confirmed observation](../formal/solana.md#scheduling-a-confirmed-transaction) with a count can request up to 16 seconds before the next check. |
| `POLLING_INTERVAL_MS` | 100 | Shorter idle polling can reduce scheduling delay and increase Redis load. |

Set each worker count and the poll interval to a positive integer. Engine
checks all five active queues before opening the journal for serving. The
webhook, bundler and confirmation counts are `WEBHOOK_WORKERS`,
`EXTERNAL_BUNDLER_SEND_WORKERS` and `USEROP_CONFIRM_WORKERS`. Queue lease
and completed record TTLs must also be positive and fit in Redis. The old
global `LOCAL_CONCURRENCY`, `ALWAYS_POLL`, `MAX_SUCCESS` and `MAX_FAILED`
settings did not tune these workers. Use the queue-specific controls.

Start with the [chain tuner](tuning.md) for a recommended pool size and
queue settings. Check the [pool size](signer-pools.md#4-size-the-pool)
against your own workload with [the benchmark](performance.md). Keep the finality
policy, offered workload, durability and node cadence fixed. A larger address
pool cannot remove a saturated RPC, storage or chain limit.

If gas checks time out or the RPC falls behind, **reduce concurrency
before adding workers**. At 256 active senders and 256 workers,
use the [tuner](tuning.md#choose-limits-that-match-deployment) to try
two concurrent preparations and broadcasts per worker, then one of each.
If signing falls behind admission while the signer and RPC have capacity,
try increasing preparation concurrency. If signed work waits for broadcast,
measure the send limit separately. Raising it above 32 lets first sends
share larger journal grants. Each active wallet can consume a full worker
limit. Budget for the combined demand. [EVM concurrency measurements](benchmarks/README.md#evm-preparation-and-broadcast-limits)

For a pooled Solana signature that remains unresolved after a provider
outage, [check its receipt](signer-pools.md#check-a-parked-solana-signature)
without issuing a new transaction. An absent history entry cannot prove
that the operation failed.

### EVM receipt checks

Per sender and network, Engine checks up to 1,024 eligible attempts every
five seconds, with at most 32 receipt requests in flight per worker.
A [fully settled page](../formal/finality.md#eoapoll) of at least 512
attempts lets the worker check again after one second. Incomplete pages,
unknown receipts and missed policy reads return to the ordinary interval.
These are minimum gaps between poll starts. Queueing and RPCs can add time.

A page of 512 or more can have 96 terminal decisions awaiting journal
writes per worker. Smaller pages allow 32. Engine keeps a single SQLite
writer and a separate limit of 32 receipt RPCs per worker.

Watch the `finality_candidates` and `rpc_settlement_receipt` phases of
`tw_engine_executor_operation_duration_seconds_count` on `/metrics`.
The first counts policy nonce checks, which can be local for depth zero.
The second counts individual receipt lookups in this confirmation path.
Both include unsuccessful attempts. Neither measures the number of
transactions settled. Use the terminal counts and oldest outstanding
assignments to spot a growing backlog.

## Upgrade an existing journal

Signer pools are optional. Existing fixed-signer clients can keep using
their routes and keys. A pool requires its own keys. Do not give two
senders control of the same account or move a pending request to a pool.

1. Pause admission, finish or reconcile outstanding work and stop the old
   owner. Preserve the binary, configuration, keys, and a consistent copy
   of both stores. Check the [schema rules](design/redis-disaster-recovery.md#schema-upgrade-and-rollback)
   before opening a journal with the new binary.
2. Keep the journal path, Redis deployment, execution namespace, signing
   credentials, chain identities and finality policies. Verify the active
   queues have positive worker counts and lease durations. Do **not**
   initialize the journal again.
3. If you use the bundled Redis, [configure its private password and memory limits](../server/DOCKER.md#1-create-private-settings-for-engine-and-redis).
   Recreating Redis changes its process identity. Keep Engine stopped while
   you [verify and reattach the existing stores](../server/DOCKER.md#restart-and-recovery).
4. Start one owner. Check health and reconcile a known operation before restoring live
   traffic. A successful startup advances the checkpoint. Old untagged
   execution leases may have to expire. Preserve the latest authority if
   anything fails. A backup made before cutover can be stale after startup.

The administrative idempotency reset returns HTTP 400 for protected or
busy queues. Local overload responses carry `Retry-After`. Use the
[retry rules](signer-pools.md#retry-rules) and keep the ID and payload unchanged.

A stalled EVM intent now has a [replacement schedule and history budget](design/eoa-fee-recovery.md#replacement-schedule).
Replacements stop at 64 signed identities including the original, or when
the combined payload and wire history would exceed 32 MiB. At the limit, Engine
can replay and settle existing attempts. Reconcile a blocked nonce before
sending more work on that address.

For a deployment without a recovery journal, follow the separate
[legacy cutover](upgrade-from-legacy.md).

## Maintenance

The old Bun `cleanup` command and direct Redis deletion scripts targeted a
fixed deployment. They have been retired. Avoid deleting job metadata,
individual transaction keys or diagnostic lists behind a running owner.
Use the [queue diagnostics](design/queue-diagnostics.md) to inspect failures,
the [offline recovery procedure](#restart-and-recovery) for missing work and
[journal compaction](design/journal-maintenance.md) to reclaim unused SQLite
pages. Compaction preserves transaction identities and is separate from
Redis retention.

## Restart and recovery

On a routine restart, drain traffic, stop Engine gracefully and restart with
the original configuration. Never initialize in a restart hook. Keep clients
retrying their durable **original ID and payload** when service resumes.

Send SIGTERM or Ctrl+C to stop intake, drain handlers and finish owned
journal writes. Allow time for in-flight requests and RPCs to finish.
An unexpected HTTP task or queue worker exit triggers the same shutdown
and a nonzero exit code. Configure your supervisor to restart the **same
owner** after it exits. A single failed handler leaves unfinished work
for lease recovery. [Shutdown behavior and limits](../formal/queue.md#shutdown-correspondence)

On each normal server start, the journal advances **one checkpoint** before
workers start. A new owner can reclaim the previous owner's tagged EVM
sender and Solana jobs on the next queue poll, even with time left on a
600-second lease. A queue lease controls scheduling. A new worker still
has to reconcile any signed attempt before sending. Never shorten the
lease to force a retry or delete an active lease manually.

Untagged leases from older releases, external bundler jobs and webhooks
keep their usual timeout. Allow time for them when upgrading.
[Startup protocol and assumptions](../formal/queue.md#workergeneration)

When continuity is uncertain, stop new submissions and the owner. Preserve
all evidence before making repairs. With `ENGINE_BIN` and the journal path set
as in the pool guide, inspect the offline state first.

```sh
"$ENGINE_BIN/engine-recovery" status --path "$APP__RECOVERY__JOURNAL_PATH"
```

| Situation | Safe next step |
| --- | --- |
| Engine crashed, Redis and journal intact | Restart normally. Exact pending checkpoint transitions can be repaired. Retry interrupted submissions with the same IDs. |
| An active EVM request has lost its configured RPC, or its pool policy changed | Restore an endpoint on the original network and the original finality settings. Do this before startup or queue repair. |
| The EVM network probe fails | Verify `eth_chainId` and RPC availability. New pool admissions fail and wallet jobs stay queued. `/health` alone does not establish connectivity. |
| Redis restarted with the exact checkpoint | Follow [reattachment](design/redis-disaster-recovery.md#redis-restart-with-intact-data) with the owner stopped. |
| An EVM request is missing, malformed or belongs to another wallet | The [reader](../formal/eoa.md#eoahydration) preserves the queue entry and stops that read. Stop the owner, save both stores and reconcile the original ID, sender, chain, nonce and signed bytes. Partial or contradictory records can block automatic reconstruction. |
| An EVM send returns an unexpected transaction hash | The attempt remains unresolved. Check the RPC against the journal's original hash. Keep the nonce reserved and let recovery check the original receipt. |
| Scheduling records missing, continuity intact | Review [offline queue reconstruction](design/queue-reconstruction.md). Use the original pool keys. |
| Checkpoint missing or stale | Preserve both stores. Follow [disaster recovery](design/redis-disaster-recovery.md#redis-loss-or-stale-snapshot) into a fresh namespace. Attempted unresolved work may be quarantined. |
| Inconsistent recovery history | Startup and offline recovery refuse dangling records or contradictory live attempt histories. Preserve the database, WAL and Redis. Compare with independent records before any repair. |
| Original journal missing, rolled back or duplicated | Stop. Reconcile against independent records and the chains. A stale journal cannot establish which sends were authorized. |
| Finalized evidence contradicts retained evidence | Preserve the halt. Investigate provider, chain and record consistency before any further use. |

Never edit the checkpoint, clear an idempotency set or issue another ID to
work around an uncertain send. A quarantined transaction can still be included.
[Recovery protocol and fault boundaries](design/redis-disaster-recovery.md)

## Rust integration compatibility

Review custom TWMQ hooks before upgrading. Prefer `queue_job` for dispatch.
The [supported Redis commands](../formal/queue.md#queue-retries) are checked
before any hook writes. Other commands fail the completion. Keep application
keys separate from queue state.

Recompile clients that import workspace crates. Exhaustive matches on
`SigningCredential` must handle the new `EvmPool` and `SolanaPool` variants.
Code that constructs EVM worker settings directly needs
`broadcast_concurrency` and `preparation_concurrency`. Set
`QueueConfig.eoa_preparation_concurrency` as well. Each defaults to 32. An explicit
`EoaHealth` initializer needs `fast_finality_poll: false`. Existing Redis
records default to false. Exhaustive matches on `ExecutorOperation`
must cover `FinalityCandidates` and `RpcSettlementReceipt`.

A direct `SolanaConfig` initializer needs `status_batch_window: Default::default()`
for the standard 5 ms window. The existing `SolanaRpcCache` constructors
continue to use that default when batching is enabled.

Add `leader_routing: false` to direct `SolanRpcConfigData` initializers
to retain RPC-only delivery. Exhaustive matches on `ExecutorOperation`
also need `RpcGetSlotLeaders` and `RpcGetClusterNodes`.

The serialized Solana RPC error shape is unchanged.
Rust callers constructing `SolanaRpcErrorKind::RpcError` directly should use
`data: Box::new(data)` and match a borrowed value with `data.as_ref()`.
This keeps space for a simulation failure out of every `EngineError`.

`SigningCredential::solana_keypair()` now returns a `solana-keypair` 4
keypair. Use the version 4 `solana_signer::Signer` trait for that key.
The version 3 transaction crate expects an older trait in
`VersionedTransaction::try_new`. Engine [signs the serialized message](../core/src/signer.rs)
and checks all required signatures. Existing key files and signed attempts
retain their formats.
