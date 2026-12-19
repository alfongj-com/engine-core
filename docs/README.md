# Engine Core guides

[Start here](../README.md) for a local transfer and a first look at the API.

## Run an engine

| I want to… | Guide |
| --- | --- |
| Run local chains, send transfers and try a crash | [Local verification](../LOCAL_TESTING.md) |
| Generate or import keys, submit transactions, poll status and grow a pool | [Signer pools](signer-pools.md) |
| Submit many independent requests from a Node.js service | [Example client](signer-pools.md#send-a-batch-from-nodejs) |
| Find underfunded members before sending traffic | [Check balances](signer-pools.md#check-balances-before-sending-traffic) |
| Check outstanding work before retiring a signer | [Pool activity](signer-pools.md#check-for-unfinished-work) |
| Deploy one owner with persistent volumes | [Docker Compose](../server/DOCKER.md) |
| Configure endpoints, understand the other API routes or tune workers | [Operations](operations.md) · [Network requirements](design/chain-compatibility.md) |
| Upgrade an existing journal and keep fixed signers | [Upgrade steps](operations.md#upgrade-an-existing-journal) · [Rust callers](operations.md#rust-integration-compatibility) |
| Upgrade a deployment that predates the journal | [Legacy upgrade](upgrade-from-legacy.md) · [Replay identity migration](replay-migration.md) |
| Cap Solana priority fees and choose a target in slots | [Landing guide](solana-landing.md) · [Congestion results](benchmarks/solana-landing.md) |
| Compare one signer with a pool | [Measured throughput](performance.md) · [Benchmark design](design/testing-and-benchmarks.md) |
| Choose the number of signers, EVM window or Solana workers for a target rate | [Tune a chain](tuning.md) |

## Diagnose and recover

If the journal or Redis checkpoint may be stale, stop new work and preserve
both stores before attempting repairs. Start with [restart and recovery](operations.md#restart-and-recovery).

| Situation | Details |
| --- | --- |
| A wallet is stuck | [Queue diagnostics](design/queue-diagnostics.md) · [EVM status](design/eoa-execution-status.md) · [Nonce gaps](design/eoa-gap-recovery.md) |
| Transactions are waiting for finality | [Finality and reorgs](design/finality-and-recovery.md) · [EVM fees and replacements](design/eoa-fee-recovery.md) |
| Redis restarted or lost data | [Disaster recovery](design/redis-disaster-recovery.md) · [Checkpoint publication](design/recoverable-projection.md) |
| Jobs or signed attempts are missing from Redis | [Offline reconstruction](design/queue-reconstruction.md) · [Retained Solana attempts](design/retained-solana-recovery.md) |
| The database is growing | [Journal maintenance](design/journal-maintenance.md) · [History indexes](design/recovery-history-indexes.md) |

## Review the implementation

- **EVM** · [EOA lifecycle](design/eoa-lifecycle.md) · [User operation signing](design/userop-signing.md) · [Confirmation identity](design/confirmation-identity.md)
- **Solana** · [Signing and replay](design/rpc-and-solana-recovery.md) · [Worker ownership](design/solana-processing-locks.md) · [Status batching](design/solana-status-batching.md)
- **Security** · [Dependency checks](design/dependency-security.md) · [Webhook egress](design/webhook-egress.md) · [KMS tests](design/kms-protocol-tests.md)
- **Verification** · [Models and proofs](../formal/README.md) · [Assumptions and gaps](../formal/coverage.md) · [Historical evidence](test-evidence.md)

The [security audit](audit-security.md), [queue audit](audit-queue.md),
[lane ordering audit](audit-multilane-ordering.md) and [review follow-ups](review-followups.md)
describe specific earlier revisions. Use the current runbooks above for deployment.
