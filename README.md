<a id="readme-top"></a>

<div align="center">

# Engine Core

**High-throughput, crash-recoverable Rust transaction infrastructure for EVM & Solana**

*Atomic Redis job queuing · Durable SQLite recovery journal · Canonical finality & reorg safety · TLA+ & Kani formally verified core protocols*

[![Rust Correctness Gates](https://github.com/alfongj-com/engine-core/actions/workflows/ci-hardening.yaml/badge.svg)](https://github.com/alfongj-com/engine-core/actions/workflows/ci-hardening.yaml)
[![Formal Verification](https://github.com/alfongj-com/engine-core/actions/workflows/formal.yaml/badge.svg)](https://github.com/alfongj-com/engine-core/actions/workflows/formal.yaml)
[![Multi-Arch Docker](https://github.com/alfongj-com/engine-core/actions/workflows/docker-nightly.yaml/badge.svg)](https://github.com/alfongj-com/engine-core/actions/workflows/docker-nightly.yaml)
[![Rust 1.98.1](https://img.shields.io/badge/rust-1.98.1-orange.svg)](rust-toolchain.toml)
[![Platforms](https://img.shields.io/badge/docker-linux%2Famd64%20%7C%20linux%2Farm64-blue.svg)](server/Dockerfile)

[About](#about-the-project) ·
[Formal Verification](#formal-verification) ·
[Measured Performance](#measured-performance) ·
[Architecture](#architecture) ·
[Getting Started](#getting-started) ·
[HTTP API](#http-api) ·
[Documentation](#documentation)

</div>

---

<details>
<summary>Table of Contents</summary>

1. [About The Project](#about-the-project)
2. [Key Highlights](#key-highlights)
3. [Formal Verification](#formal-verification)
4. [Measured Performance](#measured-performance)
5. [Architecture](#architecture)
6. [Getting Started](#getting-started)
   - [Prerequisites](#prerequisites)
   - [Run with Docker](#run-with-docker)
   - [Build & Run Locally](#build--run-locally)
   - [Security & Operational Defaults](#security--operational-defaults)
7. [HTTP API](#http-api)
8. [Testing & Verification](#testing--verification)
9. [Documentation](#documentation)
10. [Provenance](#provenance)

</details>

---

## About The Project

**Engine Core** is a production-hardened Rust transaction server forked from [thirdweb-dev/engine-core](https://github.com/thirdweb-dev/engine-core) (`b6b7a0b`) with private thirdweb Vault dependencies removed and core queuing, recovery, finality, and security boundaries rebuilt for zero-duplicate execution under crashes, restarts, reorgs, and Redis data loss.

It combines:
- An atomic, lease-fenced Redis job queue (**`twmq`**) with single-lane and fair round-robin multilane scheduling
- A **mandatory independent SQLite recovery journal** (`FULL` sync) that preserves intent identity, signed wire payloads, and replay bindings across Redis crashes or flushes
- **EVM** (EOA, EIP-7702 type-4, ERC-4337 UserOperations) and **Solana** transaction executors with canonical finality and reorg reconciliation
- **HTTP/OpenAPI 3.1 APIs** (with built-in Scalar UI), Prometheus metrics, and egress-restricted webhooks

<p align="right">(<a href="#readme-top">back to top</a>)</p>

---

## Key Highlights

- **Formally Verified Core Protocols**: **14 TLA+ specifications (122 bounded TLC cases)** covering queue leases, EOA/Solana recovery, nonce allocation, finality, depth checkpoints, durable cancellation, and Redis disaster recovery — plus **5 Kani proofs** over the production Rust fee arithmetic module, all enforced in CI.
- **Zero-Duplicate Crash Recovery**: Persists intent and replay identity in a local SQLite journal *before* broadcast; recovers cleanly from dropped HTTP responses, worker crashes, Redis AOF loss, and stale-backup rollbacks via [`engine-recovery`](docs/design/redis-disaster-recovery.md).
- **Canonical Finality & Reorg Safety**: Treats provisional receipts as non-terminal until canonical finality (or an explicitly configured confirmation depth) is verified; detects shallow vs. catastrophic reorgs and reconciles without double-spending.
- **High-Throughput Queuing & Bounded Backpressure**: Permit-refill worker wakeups (`26.6k jobs/s` local queue peak), bounded per-signer inflight windows, batched Solana `getSignatureStatuses` polling, and outer HTTP mutation concurrency limits.
- **Hardened Security Boundaries**: Constant-time token/HMAC verification, SSRF-checked webhook egress allowlists, RPC error credential redaction, zero-redirect provider clients, and strict local vs. legacy credential isolation.
- **Multi-Arch Containers**: Native `linux/amd64` and `linux/arm64` Docker images built on Debian Trixie Slim (`cargo-chef` cached) and published to GHCR.

<p align="right">(<a href="#readme-top">back to top</a>)</p>

---

## Formal Verification

Engine Core pairs **TLA+/TLC** (for distributed state-machine safety and crash interleavings) with **Kani** (directly proving the production Rust fee-bumping code — no duplicated shadow implementation).

- **14 TLA+ specs · 122 bounded TLC configurations** (positive safety/liveness checks, negative fault-injection counterexamples, and explicit assumption-boundary disproofs)
- **110 source files fingerprinted** in [`formal/source-map.json`](formal/source-map.json) — CI fails if modeled Rust code changes without updating or reviewing its model mapping
- **5 Kani harnesses** compiling the actual production fee module with mandatory source-mutation rejection checks

| Domain | Verified Properties | Specs & Docs |
| --- | --- | --- |
| **Queue Ownership (`twmq`)** | Stale leases cannot commit; aborted `EXEC` never marks success; isolated `WATCH` sessions; safe ID reuse and terminal pruning | [`QueueLease`](formal/queue.md) (13 cases) |
| **EVM EOA Recovery & Nonces** | At most one intent per active nonce; crash retains attempts; absent receipts cannot trigger double execution; consumed-nonce floor prevents rewind | [`EoaRecovery`](formal/eoa.md) (7), [`EoaPreparationFailure`](formal/eoa-preparation-failure.md) (7), [`NonceAllocator`](formal/nonce-allocator.md) (3) |
| **Solana Recovery & Locks** | Persist-before-send; retries reuse exact signed wire; fenced processing locks prevent stale-owner mutation; dead-owner takeover | [`SolanaRecovery`](formal/solana.md) (10), [`SolanaRetainedAttempt`](formal/retained-solana.md) (14), [`SolanaProcessingLease`](docs/design/solana-processing-locks.md) (4) |
| **Redis Disaster Recovery** | Durable attempt before broadcast; immutable replay binding; restart repair & stale-backup rollback halt; offline queue reconstruction | [`DisasterRecovery`](formal/disaster-recovery.md) (10), [`DisasterRecoveryProjection`](formal/disaster-recovery.md) (25), [`QueueRebuild`](docs/design/queue-reconstruction.md) (8) |
| **Finality & Reorgs** | Provisional inclusion, orphaning, and re-inclusion wait for canonical finality; shallow reorgs continue while qualified-boundary contradictions halt | [`Finality`](formal/finality.md) (8), [`DepthCheckpoint`](formal/depth-checkpoint.md) (5) |
| **Admission & Cancellation** | Atomic identity/queue admission; unsigned cancellation shares one authority transaction with broadcast reservation | [`Admission`](formal/admission.md) (5), [`IntentCancellation`](formal/README.md) (3) |
| **Production Fee Arithmetic** | User fee caps, `priority <= max_fee` ordering, non-decreasing replacement bumps, overflow-safe u128 math | [`formal/fees`](formal/fees.md) (5 Kani proofs) |

> **Scope note:** TLC checks bounded finite state spaces and Kani checks single-threaded arithmetic; these models catch protocol and concurrency regressions early, but are not an unbounded whole-service refinement proof. See [`formal/README.md`](formal/README.md) and [`formal/coverage.md`](formal/coverage.md).

<p align="right">(<a href="#readme-top">back to top</a>)</p>

---

## Measured Performance

Queue throughput, local durable capacity, and public-testnet behavior are measured and reported separately so admission speed is never conflated with finalized on-chain throughput. Full raw artifacts and methodology live on the [`load-tests`](https://github.com/alfongj-com/engine-core/tree/load-tests/docs/baselines) branch.

### 1. Queue Engine (`twmq`) — Controlled Local Benchmark
*Apple M4 · Rust 1.98.1 release · Redis 7.4.2 loopback · 100 concurrency · **1,305,000 jobs reconciled across 3 variants with 0 duplicates or dropped effects*** ([report](https://github.com/alfongj-com/engine-core/blob/load-tests/docs/baselines/queue-results.md)):

| Offered Rate | Workload | Upstream Completions/s | Hardened + Permit Refill | p50 Latency | p99 Latency |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1,000 /s | Normal | 995 /s | **995–996 /s** | 8.5–8.7 ms | 17.6–17.9 ms |
| 5,000 /s | Normal | 4,973–4,975 /s | **4,975–4,998 /s** | 8.3–8.4 ms | 17.6–18.1 ms |
| 10,000 /s | Normal | 9,941–9,945 /s | **9,990–9,993 /s** | 7.2–7.9 ms | 17.2–18.1 ms |
| 20,000 /s | Saturation screen | 9,966 /s | **19,973 /s** | 7.2 ms | 13.0 ms |
| 40,000 /s | Saturation screen | 9,992 /s | **26,627 /s (2.67×)** | 1.00 s | 1.50 s |

### 2. Local End-to-End Durable Capacity (Single Signer, Full Finality Drain)
*4-core hosted Linux · release build · SQLite `FULL`/`fullfsync` · Redis AOF `always` · exact receipt & balance reconciliation* ([report](https://github.com/alfongj-com/engine-core/blob/load-tests/docs/baselines/pending-work-2026-11-08/README.md)):

| Local Chain Profile | Qualified Sustained Rate | SQLite Commit (mean) | Notes |
| --- | --- | ---: | --- |
| **EVM (2s OP-mode Anvil)** | **50 TPS** (confirmed 3×) | 0.33 ms | Full admission → broadcast → receipt → finality drain; 100 TPS drains but exceeds backlog-growth gate |
| **Solana (local Agave)** | **25 TPS** (confirmed 3×) | 0.36 ms | 50 TPS single screen passed; 100 TPS saturates the shared serial journal writer with zero safety violations |

### 3. Public Testnet Qualification & Crash Recovery
***332 distinct on-chain transactions** reconciled across **5 public networks** with **0 duplicate effects**, exact sender/recipient/fee accounting, contiguous EVM nonces, and lost-response / process-crash recovery* ([report](https://github.com/alfongj-com/engine-core/blob/load-tests/docs/baselines/public-transactions.md)):

| Network | Reconciled Txs | Burst Rates Verified | Crash / Fault Recovery |
| --- | ---: | --- | --- |
| **Ethereum Sepolia** | 58 | 1 /s, 5 /s, 10 /s | Lost response + Engine/Redis restart — 0 duplicates |
| **Arbitrum Sepolia** | 78 | 1 /s, 5 /s, 20 /s | Lost response + Engine/Redis restart — 0 duplicates |
| **OP Sepolia** | 78 | 1 /s, 5 /s, 20 /s | L1 + L2 fee accounting + AOF reconciliation — 0 duplicates |
| **Base Sepolia** | 78 | 1 /s, 5 /s, 20 /s | Lost response + Engine/Redis restart — 0 duplicates |
| **Solana Devnet** | 40 | 5 /s paced | 24 dropped responses / 36 identical-wire retransmissions across restart — 0 duplicates |

> **Qualification note:** Public-testnet runs verify correctness, fee accounting, and crash recovery on small transfer bursts (10–40 txs) rather than sustained public-chain throughput. Always qualify your own RPC provider, signer, and workload before setting production SLOs; see [`docs/design/throughput-50tps.md`](docs/design/throughput-50tps.md).

<p align="right">(<a href="#readme-top">back to top</a>)</p>

---

## Architecture

```mermaid
flowchart LR
    Client["HTTP Client"] --> API["Axum HTTP API\n(server)"]
    API --> Auth["Auth, Validation &\nConcurrency Gate"]
    Auth --> Journal[("SQLite Recovery Journal\n(Authoritative Ledger)")]
    Auth --> Queue[("twmq (Redis)\nLua + WATCH Leases")]
    Queue --> EOA["EVM EOA / EIP-7702\nExecutor"]
    Queue --> AA["ERC-4337 Bundler\nExecutor"]
    Queue --> SOL["Solana Executor +\nStatus Batcher"]
    Queue --> WH["Webhook Worker\n(Egress Allowlist)"]
    EOA --> Journal
    SOL --> Journal
    EOA --> EVM["EVM RPCs"]
    AA --> Bundler["Bundler / Paymaster"]
    SOL --> SolRPC["Solana RPCs"]
    WH --> Hooks["Allowed HTTPS Endpoints"]
```

### Workspace Crates

| Crate | Role |
| --- | --- |
| [`server`](server/) | `thirdweb-engine` HTTP server, `engine-recovery` offline CLI, OpenAPI/Scalar docs, Prometheus metrics, execution router |
| [`core`](core/) | Chain clients, RPC credential redaction, SQLite recovery journal, finality & reorg policy, EVM/Solana/KMS signers |
| [`executors`](executors/) | EOA nonce/fee/confirm state machine, Solana durable executor & status batcher, ERC-4337/EIP-7702 & webhook workers |
| [`twmq`](twmq/) | Atomic Redis job queue with single-lane & fair multilane Lua scripts, lease fencing, and permit-refill workers |
| [`aa-core`](aa-core/) & [`aa-types`](aa-types/) | ERC-4337 v0.6/v0.7 UserOperation building, packing, and signing |
| [`eip7702-core`](eip7702-core/) | EIP-7702 delegated-account authorization & batch execution helpers |
| [`solana-core`](solana-core/) | Bounded Solana transaction parsing, signing, and verification |
| [`thirdweb-core`](thirdweb-core/) | Thirdweb ABI cache and IAW HTTP client |
| [`integration-tests`](integration-tests/) | Cross-crate integration tests |

<p align="right">(<a href="#readme-top">back to top</a>)</p>

---

## Getting Started

### Prerequisites

- **Rust**: installed via [`rustup`](https://rustup.rs/) (`rust-toolchain.toml` pins `1.98.1` with `rustfmt` and `clippy`)
- **Redis**: `7.4+`
- **Native build deps (Linux)**: `libudev-dev`, `libusb-1.0-0-dev`, `pkg-config`, `libssl-dev`, `clang`, `cmake`
- **Optional**: Docker (multi-arch builds), Foundry `anvil` (local EVM node), Java 11+ & Kani `0.68.0` (formal verification)

### Run with Docker

Prebuilt multi-arch images (`linux/amd64` and `linux/arm64`) are published to GHCR on `main` pushes (`:nightly`) and version tags (`:v*`):

```sh
docker pull ghcr.io/alfongj-com/engine-core/server:nightly
```

Or build locally from source:

```sh
docker build -f server/Dockerfile -t engine-core .
```

Because normal startup refuses a missing recovery journal, mount a persistent volume at `/app/data` and initialize the journal **once** for a fresh deployment:

```sh
# 1. Initialize the SQLite recovery journal once on a fresh namespace/volume
docker run --rm \
  -v engine-data:/app/data \
  -e APP_ENVIRONMENT=production \
  -e APP__REDIS__URL=redis://host.docker.internal:6379 \
  -e APP__SERVER__PORT=8080 \
  -e APP__SERVER__DIAGNOSTIC_ACCESS_PASSWORD="$ENGINE_DIAGNOSTIC_PASSWORD" \
  -e APP__QUEUE__EXECUTION_NAMESPACE=local-dev \
  -e APP__RECOVERY__JOURNAL_PATH=/app/data/recovery.sqlite \
  ghcr.io/alfongj-com/engine-core/server:nightly --initialize-recovery

# 2. Start the server (add ENGINE_PRIVATE_KEY / ENGINE_SIGNING_TOKEN and APP__EVM_RPC__* as needed)
docker run -p 8080:8080 \
  -v engine-data:/app/data \
  -e APP_ENVIRONMENT=production \
  -e APP__REDIS__URL=redis://host.docker.internal:6379 \
  -e APP__SERVER__PORT=8080 \
  -e APP__SERVER__DIAGNOSTIC_ACCESS_PASSWORD="$ENGINE_DIAGNOSTIC_PASSWORD" \
  -e APP__QUEUE__EXECUTION_NAMESPACE=local-dev \
  -e APP__RECOVERY__JOURNAL_PATH=/app/data/recovery.sqlite \
  ghcr.io/alfongj-com/engine-core/server:nightly
```

See [`server/DOCKER.md`](server/DOCKER.md) for full container environment variables, Compose examples, and operational notes.

### Build & Run Locally

1. **Build the server and recovery CLI:**
   ```sh
   cargo build --locked --release -p thirdweb-engine --bins
   ```

2. **Start a local Redis instance and Anvil EVM node** (e.g. Redis on `127.0.0.1:6379` and `anvil` on `127.0.0.1:8545`).

3. **Configure environment variables** (never commit keys or tokens; use a secret manager in production):
   ```sh
   export ENGINE_PRIVATE_KEY="<dedicated-test-private-key>"
   export ENGINE_SIGNING_TOKEN="$(openssl rand -hex 32)"
   export ENGINE_DIAGNOSTIC_PASSWORD="$(openssl rand -hex 24)"

   export APP_ENVIRONMENT=production
   export APP__REDIS__URL=redis://127.0.0.1:6379
   export APP__SERVER__HOST=127.0.0.1
   export APP__SERVER__PORT=8080
   export APP__SERVER__DIAGNOSTIC_ACCESS_PASSWORD="$ENGINE_DIAGNOSTIC_PASSWORD"
   export APP__EVM_RPC__ENDPOINTS__31337__URL=http://127.0.0.1:8545
   export APP__EVM_RPC__ENDPOINTS__31337__FINALITY__MODE=depth
   export APP__EVM_RPC__ENDPOINTS__31337__FINALITY__CONFIRMATIONS=0
   export APP__QUEUE__EXECUTION_NAMESPACE=local-dev
   export APP__RECOVERY__JOURNAL_PATH=data/recovery.sqlite
   ```

4. **Initialize the recovery journal once for a fresh deployment, then start the server** (from `server/`):
   ```sh
   cd server
   cargo run --locked --bin thirdweb-engine -- --initialize-recovery
   cargo run --locked --bin thirdweb-engine
   ```

5. **Inspect the interactive API docs** at `http://127.0.0.1:8080/reference` (or raw OpenAPI JSON at `/api.json`, health at `/health`, Prometheus metrics at `/metrics`).

### Security & Operational Defaults

- **Mandatory Local Recovery Journal**: Normal startup refuses a missing journal. Keep it on a persistent local volume independent of Redis (one active process per journal). Never re-initialize a journal over existing work — see [`docs/design/redis-disaster-recovery.md`](docs/design/redis-disaster-recovery.md).
- **Idempotency Keys**: Always supply a stable `executionOptions.idempotencyKey` per logical transaction and reuse the exact request on retries. `ADMISSION_PENDING` returns the original transaction ID so callers can retry safely.
- **Finality Policies**: `confirmations=0` depth mode is restricted to local chain `31337`; public EVM chains default to `finalized` with no silent downgrade.
- **Signer Authentication**:
  - Local environment signer authenticates via `x-engine-signing-token` (`>= 32` bytes). Private keys are never accepted in request bodies or stored in Redis.
  - Legacy AWS KMS / IAW callers additionally require `x-engine-access-token` (`ENGINE_ACCESS_TOKEN`, `>= 32` bytes); mixing local and legacy headers is rejected.
  - Solana signing uses a configured Ed25519 key file; public cluster endpoints are verified against expected genesis hashes before signing.
- **Batch Limits**: Transaction, contract, message, and typed-data batches accept at most **100 items** per request (polling at most 16 concurrent prep ops while preserving order).
- **Webhooks**: Disabled by default until `ENGINE_WEBHOOK_ALLOWED_ORIGINS` lists exact allowed HTTPS origins (see [`docs/design/webhook-egress.md`](docs/design/webhook-egress.md)).
- **EIP-7702**: Directly signed EOA type-4 transactions are supported; bundled EIP-7702 submission remains disabled until canonical execution witness verification is implemented.

<p align="right">(<a href="#readme-top">back to top</a>)</p>

---

## HTTP API

| Method & Path | Description |
| --- | --- |
| `POST /v1/write/transaction` | Queue EVM transactions (EOA, EIP-7702, ERC-4337) |
| `POST /v1/write/contract` | Encode & queue EVM contract calls |
| `POST /v1/read/contract` | Read EVM contract state (direct parallel or multicall) |
| `POST /v1/encode/contract` | Encode EVM contract calldata |
| `POST /v1/solana/transaction` | Queue Solana transactions |
| `POST /v1/solana/sign/transaction` | Sign a Solana transaction |
| `POST /v1/transactions/{id}/cancel` | Durably cancel an unbroadcast transaction |
| `POST /v1/sign/message` | Sign arbitrary messages (EIP-191) |
| `POST /v1/sign/typed-data` | Sign EIP-712 typed data |
| `GET /health` | Readiness & recovery-gate health check |
| `GET /metrics` | Prometheus metrics |
| `GET /reference` · `GET /api.json` | Interactive Scalar API reference & OpenAPI 3.1 schema |

<p align="right">(<a href="#readme-top">back to top</a>)</p>

---

## Testing & Verification

```sh
# Formatting & workspace unit tests
cargo fmt --all --check
cargo test --locked --workspace -- --test-threads=1

# Explicit Redis & API safety regressions (requires disposable Redis)
export TEST_REDIS_URL=redis://127.0.0.1:6379/
cargo test --locked -p twmq --lib -- --ignored --test-threads=1
cargo test --locked -p engine-core --lib recovery -- --ignored --test-threads=1
cargo test --locked -p engine-executors --lib -- --ignored --test-threads=1
cargo test --locked -p thirdweb-engine --test api_safety -- --ignored

# Formal verification (TLA+/TLC + Kani fee proofs)
python3 -m unittest discover -s formal -p 'test_*.py' -v
python3 formal/check.py
python3 formal/fees/check.py
```

For full local crash-recovery harnesses (Anvil, local Agave Solana validator, Redis AOF loss/rollback, and reorg injection), see [`LOCAL_TESTING.md`](LOCAL_TESTING.md).

<p align="right">(<a href="#readme-top">back to top</a>)</p>

---

## Documentation

| Category | Documents |
| --- | --- |
| **Formal Verification** | [Overview](formal/README.md) · [Coverage Map](formal/coverage.md) · [Queue Model](formal/queue.md) · [EVM Model](formal/eoa.md) · [Solana Model](formal/solana.md) · [Finality](formal/finality.md) · [Disaster Recovery](formal/disaster-recovery.md) · [Kani Fee Proofs](formal/fees.md) |
| **Recovery & Durability** | [Redis Disaster Recovery Runbook](docs/design/redis-disaster-recovery.md) · [Offline Queue Reconstruction](docs/design/queue-reconstruction.md) · [Journal Maintenance](docs/design/journal-maintenance.md) · [Recoverable Projection](docs/design/recoverable-projection.md) · [Retained Solana Recovery](docs/design/retained-solana-recovery.md) |
| **Chains & Throughput** | [Chain Compatibility](docs/design/chain-compatibility.md) · [Finality & Reorg Handling](docs/design/finality-and-recovery.md) · [50 TPS Architecture Review](docs/design/throughput-50tps.md) · [Solana Status Batching](docs/design/solana-status-batching.md) · [EOA State Machine](README_EOA.md) |
| **Security & Operations** | [Security Audit](docs/audit-security.md) · [Queue Audit](docs/audit-queue.md) · [Webhook Egress Policy](docs/design/webhook-egress.md) · [Dependency Security](docs/design/dependency-security.md) · [KMS Protocol Tests](docs/design/kms-protocol-tests.md) · [Docker Setup](server/DOCKER.md) |
| **Testing & Evidence** | [Test & Benchmark Design](docs/design/testing-and-benchmarks.md) · [Local Testing Guide](LOCAL_TESTING.md) · [Queue Benchmarks (`load-tests`)](https://github.com/alfongj-com/engine-core/blob/load-tests/docs/baselines/queue-results.md) · [Public Testnet Results (`load-tests`)](https://github.com/alfongj-com/engine-core/blob/load-tests/docs/baselines/public-transactions.md) |

<p align="right">(<a href="#readme-top">back to top</a>)</p>

---

## Provenance

Forked from [thirdweb-dev/engine-core](https://github.com/thirdweb-dev/engine-core) at commit `b6b7a0b` and hardened for standalone, self-hosted operation without private thirdweb Vault dependencies.

<p align="right">(<a href="#readme-top">back to top</a>)</p>
