# Invariant coverage and remaining work

This is a risk inventory, not a claim to enumerate every possible defect.
**Model** means finite TLA+ exploration of a reviewed abstraction. **Rust proof**
means Kani checks production code. **Test** means implementation evidence only.
Model composition and Rust-to-TLA+ refinement are not machine-checked.

| Invariant / failure | Current coverage | Remaining work |
|---|---|---|
| Both pooled intents retain their bindings, attempts and evidence across journal updates | [Model replay](pools.md#replay-the-journal) uses the public Rust journal API and checks all 2,514 distinct projected changes against SQLite and Redis, then [races 3,156 pairs](pools.md#race-two-writes) | Representative inputs and sampled schedules. Exhaustive concurrent refinement, executor traces and trusted chain observations remain separate. |
| Operator receipt checks cannot reopen execution or rewrite a result | [ReceiptProbe](solana.md#operator-receipt-checks), concurrent HTTP tests with a real journal and Redis | Correct configuration, cryptographic primitives and reliable provider evidence |
| A public pool result uses a consistent acknowledged snapshot | [PoolStatus](pools.md#poolstatus), [64 HTTP replies](pools.md#replay-the-status-api), losing replacement, dropped readback and redaction tests | Trusted intact journal, independent reads can return out of order |
| Pooled EVM work stays on the admitted policy and requires a current network check | [PoolNetwork](pools.md#poolnetwork), HTTP tests, wrong-chain restart and resumption | Trusted RPC identity during the check interval, migration for non-pool admissions |
| Concurrent checkpoint progress stays monotone and halts fence terminal commits | [CheckpointRace and Rust proofs](finality.md#checkpointrace), [1,168 transitions and 865 races](finality.md#replay-checkpoint-races) across restarts | Separate models of receipt qualification and publication, operator intervention after a halt |
| Solana cannot commit conflicting status and receipt reports | [Rust proof](finality.md#production-decisions), HTTP fixtures for wrong slot, missing metadata and conflicting success or error codes | Trust SDK parser, signature binding, commitment semantics and network evidence |
| Blocking SQL work retains its dispatch permit and journal lock across cancellation | [SqlDispatch](group-commit.md#sqldispatch) and a real detached closure | Finite population, individual SQL closure, functioning scheduler and storage |
| Concurrent fee and blockhash reads stay scoped | [SharedRead](shared-reads.md), cancellation tests and HTTP fanout | Actual transport, SDK behavior, provider honesty and rates |
| Draining keys remain available only for prior IDs | [PoolRotation](pools.md#poolrotation), [450 restart decisions](pools.md#replay-signer-rotation), Kani selection and change rules, exhaustive small-roster tests and restart drill | Trusted files and operators, key derivation, adequate balances and permissions |
| In one running owner the live set on a draining member can only shrink | [DrainingOnlyShrinks](pools.md#poolrotation), [activity counts](../core/src/recovery/activity.rs), [replayed HTTP responses](pools.md#replay-the-status-api) | One owner, immutable roster, no outside sender, SQLite snapshot and aggregate semantics |
| One ID stays with its original request and signer | [PoolAssignment and routing proofs](pools.md), restart, growth, retirement and conflicting request tests | Hash and key derivation, configuration authenticity and deployments with independent journals |
| Live records have consistent replay history before startup or recovery | [Phase and history proofs](pools.md#reading-the-journal), foreign key checks and real startup refusal after seven kinds of row damage | Correct result of SQL queries, deserialization and field extraction, complete control data, no undetected rollback or tampering |
| Journal phases accept exactly the permitted actions | [Rust matrix and PooledExecution](pools.md), [108 journal transition tests](pools.md#journal-transition-tests) and Redis races between rejection and broadcast on both families | SQL and field extraction, cryptography, arbitrary populations and proof of composition |
| A Solana recovery cannot create more or faster broadcast credits | [Production policy proofs](pools.md), [retained-attempt model](retained-solana.md) and restart regressions | Clock source, persistent counters, RPC delivery |
| Only a live queue lease commits completion and hooks | Queue model + Redis races | Arbitrary worker populations; Redis failover |
| Single-queue retries consume one valid lease and invalidate other watches | [QueueLease](queue.md#single-queue-retries) and real Redis races, error cases and duplicate completions | Correct types, available memory, trusted hook commands |
| WATCH state belongs to one completion transaction | Queue model + shared-session regression | Redis/client implementation is trusted |
| EXEC conflict is retried; command error is not replayed | Model for conflicts; real Redis partial-error test | Model per-command partial execution and outbox repair |
| Queue indexes and payload agree across delay, cancel, prune and ID reuse | One-ID queue model + real Redis regressions | Multiple lane IDs, fairness, pruning liveness; cancellation remains ID-scoped |
| Different phases or chains share a commit only for disjoint IDs | [JournalPacking](group-commit.md#journalpacking), [JournalPeers](group-commit.md#journalpeers), Kani size limits, first and last member overlap tests | Larger populations, real memory and lock scheduling |
| A committed group is equivalent to serial successful callers with failed callers rolled back | [JournalGroup](group-commit.md), savepoint and all-or-none nonce range tests, four SIGKILL cuts | SQL and fsync correctness, arbitrary group sizes and cross-module refinement |
| A waiting probe can share only a fresh health observation | [HealthSnapshot](group-commit.md#healthsnapshot), late-arrival, cancellation, drain and capacity regressions | Watch and scheduler implementation, availability during an outage |
| An EOA arrival racing a retiring wallet remains scheduled | [EoaWake](group-commit.md#eoawake), real Redis simultaneous retries and expired-owner tests | Success of Redis commands, administrative deletion and eventual worker progress |
| Accepted request has immutable intent; queue is its recoverable projection | Redis Admission model + independent DisasterRecovery model + HTTP/Redis/journal tests | Prove canonicalization and composition; offline recovery does not automatically rebuild queues |
| Identity outlives Redis terminal TTL while the independent ledger is retained | Admission TTL boundary + DisasterRecovery immutable/terminal binding + journal tests | Ledger retention/backup policy; the Redis-only model still permits replay after its own identity expires |
| EVM nonce reservation validates current pending state | [Nonce floor and Rust range, budget and gap proofs](nonce-allocator.md), [EoaClaim and 384 Redis inputs](eoa.md#eoaclaim) | Manual reset, arbitrary corruption and external signer use |
| Old retained receipts cannot rewind below consumed nonce | NonceAllocator model + actual313/250 Redis regression | Reorg/lag policy, recycling and population generalization remain separate |
| Terminal evidence belongs to the same admitted signed attempt | DisasterRecovery terminal-attribution mutation + journal/EOA/AA/Solana identity regressions | Cryptographic wire derivation and model composition are not proved; bundled7702 disabled |
| Any post-dispatch EVM error preserves its nonce and wire | EVM abstraction + real HTTP/Redis/SQLite normal-path rejection/recovery regression + process crash tests | Message parsing is no longer a safety premise; NOOP automatic retry and bounded lifetime/backoff remain availability work |
| A reported unsigned EOA preparation failure cannot execute after Redis TTL/loss | [EoaPreparationFailure](eoa-preparation-failure.md): reconstruction/retry/race cases, original-bug and attempted-work counterexamples, commit-crash recovery and broadcast-winner witnesses | One intent; FULL durability and checkpoint composition are assumed. Historical expired Redis-only failures have no recoverable journal witness |
| A dropped EOA suffix reuses only existing journaled wires | EoaRecovery/DisasterRecovery identity abstraction; real Redis/HTTP/SQLite regression (11 isolated scenarios); strict original-wire Anvil success/revert recovery and seven offline oracle test methods | Mempool eviction, fixed-window cooldown, request pacing and bounded elapsed recovery are not modeled; NOOP gaps can remain parked |
| A reverted EVM execution cannot be reported as success | EVM model + Redis lifecycle + reverting-contract crash test | Contract/application-level success definitions |
| Fee recovery respects caller caps and integer bounds | Rust proofs + signed-wire tests | Whole transaction builder, gas estimate, provider replacement policy; global spending caps |
| Solana attempt updates preserve credits and refuse stale snapshots | [Production counter proof, SolanaAttemptCAS and Redis tests](../docs/design/solana-processing-locks.md#verification) | Encoding, storage and trusted clock assumptions. Two overlapping operations in the model. |
| Solana claims can only restore or reconcile a matching attempt | [Production claim decision](solana.md#resolve-a-claim), SQL and Redis fault tests | Storage bindings and wire validation tested separately |
| Solana attempt is persisted before broadcast; retry bytes stay fixed | Solana model + wire/RPC/crash tests | All serialization and cryptographic code is not formally proved |
| Expired/absent Solana status cannot justify a fresh signature | Solana model, [32 round replays](solana.md#replay-reconciliation-rounds) and actual stale-history fixtures | Durable nonce intentionally unsupported; provider honesty is an assumption |
| Solana send budgets survive crash/resume/restoration | Redis worker model plus retained-attempt model: conditional 20 original grants and independently durable 20 recovery grants; lost return burns credit | Original-counter rollback before mode activation is an explicit negative boundary; repeated restoration resets local read allowance; clocks and lifetime read counts are not proved |
| Ordinary pre-finality reorgs cannot produce a terminal outcome | [Finality model and completed-poll replay](finality.md#replay-finalized-receipts), checkpoint CAS, executor tests and Anvil success/revert cases | One height in replay. Provider qualification, continuous monitoring, independent consensus verification, legacy policy migration, dishonest RPC and finalized rollback remain outside the guarantee. |
| Depth settlement requires stable evidence and retains the qualified checkpoint | [DepthPoll and 73 worker replays](finality.md#replay-depth-receipts) cover short, exact and higher tips for both outcomes | One receipt at height 10 with depth two. Independent RPC observations cannot establish consensus or rule out a later rollback. |
| Shallow reorg above the depth-qualified boundary must not halt settlement | DepthCheckpoint model with old-tip and ignored-conflict mutations; five TLC cases and core/executor regressions passed | Migration and cross-model composition; deeper depth rollback remains a negative boundary |
| Redis loss/rollback cannot authorize a fresh identity when local authority survives | DisasterRecovery model + journal failure-cut/SIGKILL tests + integrated process harness | Real power-loss/fsync assurance, authority loss/rollback, multi-host fencing, projection repair availability; no SQLite/filesystem refinement proof |
| Interrupted journal-to-Redis publication does not authorize a send before acknowledgement | DisasterRecoveryProjection model + SIGKILL at commit/CAS/ack, lost reply, migration, rollback and cancellation regressions | FULL SQLite durability and exclusive owner are assumed; no automatic repair without exact pending witness |
| A missing Solana projection restores only exact retained bytes | SolanaRetainedAttempt positive, mutation and witness cases; immutable admission/wire checks, SET NX and durable recovery-mode/count implementation | One retained authority is assumed; cryptographic/refinement proof and whole-service composition remain open |
| Offline restarted-Redis reattach acknowledges only the exact pending target | Projection model with predecessor/missing/foreign, partial-commit, revived-caller and unrelated-halt faults; schema1/2→3 migration cases | Redis can change after an observation; post-commit and startup checks fence later faults but do not form a cross-store transaction |
| Solana status batches preserve positions and isolate errors | [StatusFanout](shared-reads.md#statusfanout), HTTP tests for duplicates, cancellation, validation, bounds and disabled mode | Ordered provider replies, atomic fanout abstraction, timeouts and overload can exhaust retry budgets |
| A scoped chain cannot enqueue multiple contenders ahead of peers at the journal mutex | [JournalLanes](group-commit.md#journallanes), FIFO flood, cancellation, slot reuse, overflow and task-local scope tests | Operation opportunities only; global admission saturation, continuous overflow, Tokio scheduling and TPS remain separate |
| Adding physical history indexes preserves logical authority and owner fencing | Five real journal migration tests: unchanged rows/export/marker, ordered evidence, failed-DDL rollback, health/owner gates and async cancellation | Physical maintenance stutters in DisasterRecovery; SQLite DDL, filesystem durability and Tokio cancellation are not formally verified |
| Every accepted request eventually terminates | Conditional EVM liveness only | Receipt availability for parked attempts, scheduler/lane fairness, bounded outage policy |
| ERC-4337 preserves the nonce and excludes unsigned decisions after a grant | [UserOpSend](user-operations.md), original-payload retry in DisasterRecovery, stale workers and real crash after unsigned rejection | Actual account deployment, signing, paymaster and bundler behavior |
| An earlier ERC-4337 winner can be recognized after a lost response | [UserOpReceipt](user-operations.md#useropreceipt), Rust proof of full ABI field checks, local success and revert after four replacements | Availability of historical receipts, trusted EntryPoint, stable history, SDK and chain finality |
| EIP-7702 identifiers remain stable | Direct EOA type-4 signed-wire checks. Bundled execution is disabled. | Independent canonical UID attribution before any bundled execution |
| Authentication binds the allowed signer, chain and request | HTTP/crypto/domain fixtures; prior audit | Formal policy model, key rotation and KMS credential-reference protocol |
| Signatures, ABI/wire encoding, hashes and randomness are correct | SDK vectors, signed-wire/cosignature tests | Cryptographic proofs and dependency assurance; primitives are trusted here |
| Webhook events follow durable transitions; retries preserve event identity | Queue fencing model for hook commit; implementation tests | End-to-end outbox proof; delivery is at least once and consumers must deduplicate |
| RPC/webhook URLs cannot reach forbidden networks or expose secrets | Transport/policy/redaction tests and audit | DNS/network-policy threat modeling; not represented by protocol models |
| Shutdown, deadlines and bounded concurrency preserve work | Process/queue tests and deterministic health/drain/cancelled-mutation lock-order regression | Tokio scheduling, wall-clock jumps, resource exhaustion and fairness models |
| Only unsigned backlog with a filled window and no recovery work gets a short EVM poll | [Rust policy and Redis scheduling checks](eoa.md#progress-driven-scheduling-follow-up), [QueueDeadline](queue.md#queuedeadline) | No wall-clock/fairness proof; mixed-progress unknown retries can run sooner; local matched load is measured separately; public-chain capacity remains unqualified |
| EOA broadcast tuning retains identity and result association | [EoaDispatch and Rust layout checks](group-commit.md#eoadispatch), lease takeover and executor identity tests | Default 32, configurable 1–128 per wallet. RPC completion order, real-time rate and higher-setting process performance depend on the provider. |
| Throughput and resource use meet production targets | Local benchmarks + short public bursts; [pruning cost](https://github.com/alfongj-com/engine-core/blob/load-tests/formal/evidence/pruning/README.md) | Bounded 20k page/churn and 10k cleanup-isolation tests, policy-head hint and false-high-count fixtures added; sustained finality-window load, memory/disk/backpressure and chain/provider quotas remain qualification work |
| Dependencies, compiler, Redis and operating system behave correctly | Pinned versions, tests and dependency audit | These components remain in the trusted computing base |

The [2026-09-27 oracle review](https://github.com/alfongj-com/engine-core/blob/load-tests/formal/evidence/capacity-oracle-review/README.md) corrects
test evidence association: one retained signed attempt can have multiple actual
broadcasts. The seven offline test methods include positive witnesses and
adversarial controls; synthetic signatures do not establish cryptographic
correctness. This test-only change leaves model transitions unchanged. Identical
retransmission is a stutter in the identity abstractions, not a proof of the
recovery scheduler's liveness or a new TLC case.

## Next verification work

1. Qualify actual chain/provider finality semantics, model policy migration
   for legacy work, and replay provider reads racing with checkpoint writes.
   Do not treat a provider's returned tag as a consensus proof.
2. Exercise real power-loss/storage failures, specify authoritative-ledger backup
   and multi-host fencing, and improve safe projection repair. An older ledger
   copy cannot replace the current authority; quarantined outcomes may stay unknown.
3. Extend ERC-4337 to account deployment and paymaster behavior. Model
   delegated authorization and key rotation.
4. Extend the journal races to concurrent executors sharing a namespace.
   Check interleavings across real Redis leases, signature collection,
   dispatch and terminal publication.
