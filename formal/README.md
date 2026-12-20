# Formal verification

[TLA+ and TLC](https://docs.tlapl.us/using:tlc:start) explore finite protocol
models under different schedules and failures. [Kani](https://model-checking.github.io/kani/)
checks the Rust rules for stored phases, live history, journal decisions,
group limits, signer routing, recovery credits, nonce ranges, dispatch limits,
queue deadlines, ERC-4337 event fields, finality and fee arithmetic. The
[journal history proof](pools.md#history-invariant) checks that successful
decisions cannot erase prior events or reopen execution. The
[journal matrix tests](pools.md#journal-transition-tests) apply the reference
decisions to actual SQLite and Redis. [Model replay](pools.md#replay-the-journal)
also exercises every distinct durable change in the two-intent pool model
through the Rust journal. [Concurrent replay](pools.md#race-two-writes) checks
3,156 pairs of competing or duplicate writes across a journal restart.
[Checkpoint replay](finality.md#replay-checkpoint-races) checks 1,168
EVM checkpoint transitions and 865 pairs of concurrent writes.
[Rotation replay](pools.md#replay-signer-rotation) compares 225 restart
decisions per family with the file loader and reopened journal.
[HTTP replay](pools.md#replay-the-status-api) checks
all 64 distinct public status replies, including quarantine and hidden IDs,
[256 ordered pages](pools.md#poolstatuspage) and the
[execution to status projection](pools.md#poolviews) with 784 paired reads.
[HTTP retry replay](pools.md#poolretry) checks 244 replies to 37 original submissions.
[Pool restart checks](pools.md#key-requirements-after-execution) cover
another 900 combinations of execution phases, payer assignments and rosters.
[Receipt replay](finality.md#replay-finalized-receipts)
feeds every distinct completed poll from the finalized and
[depth](finality.md#replay-depth-receipts) EVM models through the production
confirmation worker. [Solana replay](solana.md#replay-reconciliation-rounds)
checks the last two reconciliation and broadcast credits, including a second
history query after expiry. Other tests exercise signed transactions, HTTP
and local chains.

## What is checked

| Area | Properties | Evidence and limits |
|---|---|---|
| Concurrent RPC reads | Only overlapping calls share a result. Cancellation, late readers and errors stay scoped to their query. | [SharedRead](shared-reads.md) |
| Solana status batches | Each poll retains its capacity and its response position through cancellation, errors and shutdown. | [StatusFanout](shared-reads.md#statusfanout) and [1,944 HTTP requests](shared-reads.md#replay-response-positions) |
| Signer rotation | Draining pauses new assignments while preserving live signers and archived results | [PoolRotation](pools.md#poolrotation) |
| Pool operator token | Restart revokes the old token and discards pending grants. Accepted work can progress under the new owner. | [PoolAuthority](pools.md#poolauthority) |
| Pool assignment | One ID retains its request and signer across races, growth, crashes and retirement | [PoolAssignment and Rust routing](pools.md#poolassignment) |
| Operator Solana receipt check | Signed scope, preserved budgets, terminal races and conflict halt | [ReceiptProbe](solana.md#operator-receipt-checks) |
| Public transaction status | Consistent reads, pool scoping, acknowledged evidence and the winning receipt after replacement | [PoolStatus](pools.md#poolstatus), [PoolStatusPage](pools.md#poolstatuspage) and [PoolViews](pools.md#poolviews) |
| Pool network | Explicit EVM endpoints, chain-ID checks, policy retention, startup, signed recovery and archived retries | [PoolNetwork](pools.md#poolnetwork) |
| Execution authority | Full journal decision matrix, replay ownership across signers, unsigned rejection, exact dispatch, terminal attribution and conflict halt | [PooledExecution and production Rust](pools.md) |
| Chain scheduling | One contender per chain, safe overflow and slot reuse, conditional progress through the global queue | [JournalLanes](group-commit.md#journallanes) |
| Database scheduling | Submitted closures retain capacity and file ownership until completion. Shutdown drains registered work. | [SqlDispatch](group-commit.md#sqldispatch) |
| Sharing spare journal capacity | A full turn for the current chain, then at most one disjoint peer prefix | [JournalPeers](group-commit.md#journalpeers) |
| Journal groups | Serial staging, atomic range rollback, no early success, fresh health snapshots, durable contradictory terminal halt | [Model and crash cuts](group-commit.md) |
| EVM dispatch | Bounded groups, exact acknowledgements, lease changes and 243 replayed outcomes | [EoaDispatch and Rust proofs](group-commit.md#eoadispatch) |
| Wallet scheduling | Concurrent arrival cannot lose a wakeup, stale completion cannot duplicate a live wallet job | [EoaWake](group-commit.md#eoawake) and [357 Redis admissions](group-commit.md#replay-wallet-admissions) |
| Server restart | A new journal owner can reclaim an earlier execution lease. A stale pop cannot steal a newer lease. | [WorkerGeneration and 60 Redis decisions](queue.md#workergeneration) |
| Lane order | Oldest-first service, bounded batches and the next turn, with 1,134 Redis replays | [LaneOrder](queue.md#laneorder) |
| Worker lifecycle | A lost reply or handler panic preserves recovery. Graceful stop joins active handlers and waits for owned journal work. | [WorkerSlots and ServiceDrain](queue.md#shutdown-correspondence) |
| Queue ownership | Stale leases cannot commit. [Queue completions](queue.md#queue-retries) validate hooks and transition together. Checks cover ID reuse, cancellation and races with legacy sessions. | [Queue model and Redis regressions](queue.md) |
| Delayed retries | Whole and fractional scores share a clock. [55,040 Redis decisions](queue.md#replay-the-delayed-queues) check cancellation and promotion. | [QueueDeadline and Rust rounding proofs](queue.md#queuedeadline) |
| EVM request reads | Missing or inconsistent data leaves reservations in place. All 136 observed pairs run through real Redis. | [EoaHydration](eoa.md#eoahydration) |
| Fee replacements and NOOPs | Durable grants before indexing, bounded history and exact replay after a crash | [Replacement](eoa.md#replacement) |
| Type-4 authorities | Two managed senders can pipeline without an authorization consuming a reserved nonce | [AuthorizationNonce](eoa.md#direct-authorizations) |
| Type-4 send barrier | Older gaps can be filled while later sends wait for release evidence | [Type4Barrier](eoa.md#type-4-send-barrier) |
| EVM batch reservations | Ownership, pending membership and nonce availability are checked together. Retries preserve existing reservations. | [EoaClaim and 384 Redis inputs](eoa.md#eoaclaim) |
| ERC-4337 send | A build failure can close only an unsigned request. A stale worker cannot override a recorded attempt or replace a retained rejection. | [UserOpSend and process tests](user-operations.md) |
| ERC-4337 receipts | A lost send response or accepted replacement cannot change the winning hash or turn a revert into success. | [UserOpReceipt and the Rust event check](user-operations.md#useropreceipt) |
| EVM recovery | One intent per active nonce; crash retains attempts; absent receipts cannot cause a second execution; reverted receipt is failure | [EVM model](eoa.md) |
| EVM allocator cleanup | Old retained receipts cannot rewind allocation below observed consumed count; outstanding reservations stay below the next nonce | [Allocator model](nonce-allocator.md) |
| Solana adaptive pricing | Payer isolation, rounded priority cap, immutable dispatch and bounded feedback | [SolanaLanding, Rust proofs and integer specification](solana-landing.md) |
| Solana leader delivery | Preflight race, owner check, identical bytes, two distinct leaders and receipt-only settlement | [SolanaDelivery and Rust proofs](solana-delivery.md) |
| Solana preparation | Both fresh input forms must fit one packet and use a recent blockhash. Missing keys park unsigned jobs until restoration. | [Preparation model](solana.md#before-signing) |
| Solana recovery | Persist before send; retries keep signed identity; expiry/absence preserves evidence; fenced cleanup; exact journal-wire restoration with cumulative recovery grants | [Solana worker model](solana.md), [retained-attempt model](retained-solana.md) |
| Solana progress | A signed job settles or parks under fair scheduling. A crash on the last read can prevent settlement. | [Assumptions and counterexamples](solana.md#conditional-progress) |
| Solana attempt updates | Exact comparison even after a legacy encoding mismatch, immutable identity and monotone broadcast credits | [SolanaAttemptCAS, Kani and Redis tests](../docs/design/solana-processing-locks.md#updating-the-retained-attempt) |
| Solana processing ownership | Lease fencing, live locks, takeover and [claim decisions in Rust](solana.md#resolve-a-claim) | [Processing-lock design](../docs/design/solana-processing-locks.md); new-format locks, atomic Redis abstraction |
| Durable cancellation | Unsigned cancellation and broadcast reservation share one authority transaction | `IntentCancellation`; caller survival and publication remain executable obligations |
| Redis admission projection | Immutable request per retained Redis ID; atomic identity/queue admission; active identity survives cancellation; finite Redis retention boundary | [Admission model](admission.md); the server's independent journal adds longer-lived identity protection |
| Finality | Provisional inclusion, orphaning and re-inclusion; both success and revert wait for canonical finality evidence | [Finality model](finality.md); honest RPC/stable consensus assumptions, explicit depth and catastrophic boundaries |
| Chain halts | New admissions and late preparation failures are fenced across restarts | [ChainFence](finality.md#chain-halt-fence) |
| Checkpoint races | Concurrent advancement, fork and policy conflicts, restart and the terminal halt fence | [CheckpointRace and Rust proofs](finality.md#checkpointrace) |
| EVM receipt scheduling | A busy wallet can earn one earlier check with a fully reconciled page. A stale worker cannot restore the hint. | [EoaPoll](finality.md#eoapoll), Kani and Redis tests |
| EVM depth observations | Exact and higher heads require stable receipt, checkpoint and tip reads for both execution outcomes | [DepthPoll and worker replay](finality.md#replay-depth-receipts) |
| Depth checkpoint continuity | A shallow tip reorg above the qualified boundary must not halt; a qualified-boundary contradiction must halt | [Depth checkpoint model](depth-checkpoint.md); one checkpoint, explicit rollback boundary |
| Redis disaster recovery | Durable attempt before authorization; immutable global replay binding; durable pending transitions and acknowledgement; exact restart repair/rollback halt; offline quarantine and original-payload retries | [Recovery authority model](disaster-recovery.md); one host/owner, retained local authority, not SQLite/filesystem refinement |
| Fee arithmetic | Supplied caps, priority/total ordering, nondecrease when permitted, overflow-safe computation | [Production Rust proofs](fees.md) |

Every model has negative checks. Fault configurations must fail the **named
property** and produce a counterexample. Syntax errors, timeouts and out-of-memory
failures never count as successful verification. Boundary configurations instead
disprove claims outside each module's assumptions: consensus finality surviving
a catastrophic rollback, truthful evidence from a dishonest RPC, the old
Redis-only projection surviving data loss, that projection deduplicating after
its retention expires, or progress during permanent outages. The new independent
journal addresses Redis loss and replay after Redis TTL expiry **while the
authoritative local ledger is retained**. Rolling back/copying that authority
remains an explicit failure boundary. These separate models are not a
machine-checked proof of their composition.

The [manifest](models.json) defines the required configurations; each report
records its exact case count. Each positive configuration exhausts its declared
finite bounds; each fault or reachability case must produce its named counterexample.
The [unsigned EOA failure model](eoa-preparation-failure.md) includes crash/rebuild
recovery, competing broadcast authority and negative resurrection witnesses.
The [coverage inventory](coverage.md) describes remaining gaps. No model proves
a TPS target or composes automatically into a whole-service proof.

## Run locally

Use Python 3.9+ and Java 11+ for TLC, Kani 0.68.0 for the Rust proofs and
[the Rust toolchain and Redis](../LOCAL_TESTING.md#tools) for model replay.
Install the verifier once with `cargo install --locked kani-verifier --version 0.68.0`
and `cargo kani setup`. From the repository root, run `just verify` for the
standard suite or use the commands below. The [supplementary Solana
integer proof](solana-landing.md#reproduce) uses Z3 separately.

The runner downloads TLC 1.7.4 from its official release. Set `JAVA` or
`TLA_JAR` to use existing installations. Both paths enforce the pinned jar digest.
The [download helper](download.py) puts network work in a child process so one
deadline covers DNS, connections, slow headers, redirects, retries and the body.
On timeout or interruption it kills and reaps the child and removes staging;
only verified bytes replace the destination after successful completion.

```sh
cargo fmt --manifest-path formal/rust/Cargo.toml --check
python3 -m unittest discover -s formal -p 'test_*.py' -v
python3 formal/check.py --timeout 360 --jobs 2
python3 formal/replay.py
cargo test --locked --manifest-path formal/rust/Cargo.toml
python3 formal/rust/check.py --timeout 600 --jobs 2
```

Use `python3 formal/check.py --only EoaRecovery` for one model family.
By default two TLC processes run at a time, each with one search worker,
an isolated working directory and a 2 GiB heap limit. Use `--jobs 1` on
a smaller host or up to `--jobs 4` with enough memory. Cases in the report
retain manifest order regardless of completion order. Results and
counterexample traces go to ignored `formal/results/`. The manifest
[`models.json`](models.json) defines the full required set; an unselected model
is not checked. Single-constant fault and witness rows provide a `fault`
value and the full list of `invariants`. The runner materializes each in
a private directory and saves the exact configuration under
`formal/results/configs/`. Positive and custom configurations remain
under `formal/tla/`. The result includes a digest of the actual input for
both forms. CI runs both formal suites and the real Redis regressions. It needs no RPC service, wallets or paid API key.

Kani uses `--jobs` first for the production harnesses and then for the
independent mutation builds. Each mutation has its own source copy and
target directory, even if the shell sets `CARGO_TARGET_DIR`. The proof
crate has no dependencies to cache. Sharing the compiled crate would
risk checking another mutation's code. Every harness must have a control
that fails a named assertion after a source mutation.

## Keeping models tied to code

1. Each model document maps actions to source and implementation tests.
2. [`source-map.json`](source-map.json) fingerprints the mapped code. Changing it
   fails the model gate until a reviewer updates the model/assumptions/tests and
   records the new hashes. Hashes are a **review tripwire, not a refinement proof**.
3. Rust harnesses compile the production modules directly. Separate assertions
   and the journal decision matrix specify the expected behavior.
4. The [inventory guard](check.py) checks both directions. Each model needs a
   source link, a positive case and a fault case. Each Rust and Lua source in
   the protocol directories, including server binaries and queue scripts,
   needs a review entry apart from the offline journal timing fixture.
   Files outside those trees must also appear in `PROTOCOL_ROOTS`. This
   independent list protects the mapped API, configuration and test files
   against accidental removal. `Fees` names the dedicated Kani arithmetic checks. These
   links include implementation tests and dependencies at the model boundary.
5. Counterexamples that expose current bugs become real Redis/Rust regressions.

When changing a mapped file, explain the affected transition in the PR, update
its model or explain why the abstraction still applies, run the relevant formal
and implementation checks, then update its SHA-256 in `source-map.json` using
`shasum -a 256 path/to/file`. Do not refresh hashes merely to clear a gate.

## Scope of the result

**The checks cover finite models.** TLC explores the explicit populations and
budgets in the manifest. Its logs include collision estimates for the 64-bit
state fingerprints. A positive case must finish with an empty work queue.
For an expected liveness failure, the runner first explores the full graph
and checks safety invariants. It then requires a counterexample that repeats
a state forever or returns to an earlier state. A partial search or a truncated
trace fails the check. A test for a specific invariant violation can stop as
soon as TLC reaches it.

The EVM progress case checks conditional transaction liveness.
[Queue shutdown](queue.md#shutdown-correspondence), [SQL dispatch](group-commit.md#sqldispatch), [journal scheduling](group-commit.md#journallanes)
and [status batching](shared-reads.md#statusfanout) check completion of
their own bounded operations under the stated fairness and availability
assumptions. These do not establish end-to-end liveness. Safety models disable
deadlock reporting because terminal, cancelled, parked and bounded states are
valid endpoints.

Redis Lua and MULTI/EXEC are modeled as successful atomic state transitions where
stated. [Redis command errors do not roll back earlier writes](https://redis.io/docs/latest/develop/using-commands/transactions/).
No model turns that into a rollback guarantee. Retained storage, trustworthy
matching receipts, collision-resistant identities and chain replay rules are
assumptions with explicit failure-boundary checks where feasible. DisasterRecovery
separates atomic SQLite commit from atomic Redis CAS; it deliberately permits a
crash between them. Successful durable filesystem writes and exclusive local
file locking are trusted components, not proved by TLC.

Run the [local restart and settlement exercise](../scripts/local_pool.py) to
check implementation behavior alongside the formal suites.
