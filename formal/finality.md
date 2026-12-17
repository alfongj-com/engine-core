# Finality and chain observations

## Claim

[Finality.tla](tla/Finality.tla) explores one fixed transaction identity across
provisional inclusion, disappearance, re-inclusion, RPC reads and terminal
commit. It checks a finite abstraction of the [shared helper](../core/src/finality.rs),
not a refinement proof of Rust, a blockchain consensus proof, or a guarantee
against dishonest RPCs. The [runtime contract](../docs/design/finality-and-recovery.md)
defines the intended chain-specific meaning.

## Independent state and correspondence

The model keeps ledger state separate from observations. A block named `A`
contains successful execution; `B` contains reverted execution of the same
identity; `empty` contains neither. The chain can change its canonical block up
to three times, including disappearance and re-inclusion. Independent actions
advance actual finality or the explicit probabilistic depth threshold.

Receipt, canonical-block, checkpoint and revalidation reads are separate steps.
Chain changes and crashes can interleave between them. A recorded receipt can
therefore become stale. `Commit` records actual canonicality and finality as
ghost audit facts; they are **not guards** that make the safety assertions true
by construction. Chain changes remain possible after terminal commit in the
boundary configurations.

| Action | Source boundary |
| --- | --- |
| `ReadReceipt` | Executor receipt lookup; a missing receipt is unresolved. |
| `ReadCanonical`, `ReadHead` | `assess_receipt_finality`: compare receipt block hash and read finalized/explicit depth head. |
| `RecheckCanonical`, `RecheckCheckpoint` | Re-read the canonical receipt block and selected checkpoint before accepting the evidence. |
| `Commit` | Consumer of `FinalityAssessment::Finalized`: terminal success or execution failure, with policy/evidence retained. |
| `Crash` | Discard local observations and reconcile the same durable identity. Identity persistence is delegated to the separate recovery models. |

## Multiple blocks in a poll

[ReceiptPage](tla/ReceiptPage.tla) covers two eligible blocks, one competing
advance and a bounded retry. It composes the per-receipt observations above
with the journal compare-and-swap. Controls exercise stale evidence after
an orphan, checkpoint regression, mixed boundaries and a dropped retry.

The [core assessor](../core/src/finality.rs) checks up to eight blocks at
once. First it reads every receipt block by number. It samples one head
and, for depth, its qualified boundary. It then rechecks qualified blocks,
the boundary and any distinct tip. Only proofs with a consistent hash per
height can pass. [The executor](../executors/src/finality.rs) commits the
shared boundary once. Losing a race starts new continuity and canonical
reads, up to three attempts. A lagging head leaves the page pending.

[Redis and journal regressions](../executors/src/finality_tests.rs) include
a mixed page wider than eight, a competing checkpoint and an orphan during
retry. The observation replay below still checks the individual read order.
These checks assume the configured RPC serves a consistent chain.

## Replay finalized receipts

`python3 formal/replay.py` rechecks the positive finalized-policy configuration
with [an observer](FinalityObservations.tla). It extracts every distinct
completed poll across 752 model states. The [13 rows](finality-observations.json)
encode the receipt block, first canonical read, finalized head, second
canonical read, checkpoint recheck and decision. A missing receipt, orphaned
block or lagging head stops the worker early. The projection collapses reads
that would be skipped. A changed or missing row fails the check.

The [executor test](../executors/src/finality_observations.rs) supplies the
observations to a loopback JSON-RPC server. It runs the production EOA
confirmation flow from a submitted intent with a durable nonce and hash.
For both terminal rows it first shows provisional inclusion with the
opposite result, then removes the receipt before re-inclusion. Each poll
checks the RPC sequence, nonce, attempt retention, Redis status and expiry,
SQLite replay binding, checkpoint and exact terminal evidence.

The fixture uses a synthetic attempt, one signer, one height and a fixed
candidate nonce count. It does not exercise signing, prove RPC honesty, or
replay every scheduling or crash interleaving. Catastrophic rollback and
Solana have separate checks.

The model collapses block heights to a checkpoint that either covers the
receipt or does not. It does not model the arithmetic for a configured depth;
the actual Rust tests cover the threshold and overflow. This abstraction missed
the later discovered depth-tip checkpoint availability defect. The separate
[DepthCheckpoint model](depth-checkpoint.md) adds explicit observed tip, qualified
boundary and cross-cycle continuity; all five cases and the corresponding
implementation regressions pass in the [candidate record](https://github.com/alfongj-com/engine-core/blob/load-tests/formal/evidence/capacity-review/README.md). Both block identities
and the weaker depth policy remain explicit.

## Replay depth receipts

The local EVM benchmark uses a two-block depth policy. The
[DepthPoll model](tla/DepthPoll.tla) separates the receipt block, observed
tip and qualified checkpoint in one poll. The receipt, if present, is at
height 10. A tip at 11 is too early. Tips at 12 and 13 qualify checkpoints at
10 and 11 respectively. When the receipt and checkpoint heights coincide,
their hashes must agree even if two checkpoint reads agree with each other.

The [observer](DepthPollObservations.tla) extracts all 73 distinct completed
polls across 98 states. Each [row](depth-observations.json) contains the
receipt outcome, first canonical read, tip, qualified boundary, second
canonical read, boundary recheck, tip recheck, public decision and saved
checkpoint height. A skipped read differs from an RPC returning no block.
A different hash and a wrong block number are separate observations.

`python3 formal/replay.py` compares the full projection with the reviewed
rows. The [executor test](../executors/src/finality_observations.rs)
runs each row through the same confirmation flow as the finalized-policy
replay. A fixed high candidate count only allows polling to start. The four
settling cases cover success and revert at each qualified height. For all
other rows the submitted transaction retains its attempt without an expiry
and the journal records neither terminal evidence nor a checkpoint.

Ten fault cases remove individual reads or checks, allow early settlement,
misclassify a revert, drop a result or save the tip. Two witnesses require
settlement at the exact threshold and a revert beyond it. This model checks
the evidence accepted from the RPC. It assumes a trusted provider and cannot
prevent later rollbacks. [DepthCheckpoint](depth-checkpoint.md) covers
cross-cycle continuity and [CheckpointRace](#checkpointrace) covers
concurrent journal advancement separately.

## Configurations

All cases use one observer, one intent, three block identities and at most three
canonical changes. No fairness, liveness, state constraint or population
generalization is claimed. `CHECK_DEADLOCK FALSE` permits parked and exhausted
states without suppressing invariant checking.

| Config | Expected result |
| --- | --- |
| `Finality.cfg` | Pass: terminal commit was canonical and finalized, including reverted execution; its recorded block remains canonical under the normal finality assumption. |
| `Finality_early_inclusion.cfg` | `TerminalRequiresFinality`: an ordinary receipt cannot substitute for finality. |
| `Finality_missing_hash.cfg` | `CanonicalAtCommit`: a finalized height/checkpoint does not validate an old receipt's block identity. |
| `Finality_revert_early.cfg` | `RevertNeedsFinality`: failure must wait for the same gate as success. |
| `Finality_dishonest_provider.cfg` | `TerminalRequiresFinality`: a provider that invents finalized-head evidence defeats this RPC-trusting approach. |
| `Finality_finalized_rollback.cfg` | `TerminalRemainsCanonical`: a catastrophic rollback after real finality invalidates the ordinary guarantee. |
| `Finality_depth_boundary.cfg` | `TerminalRemainsCanonical`: depth confirmation remains vulnerable to later canonical changes. |
| `Finality_reinclusion_witness.cfg` | `ReinclusionWitnessNotReached`: an expected witness proving the model reaches terminal completion after observing inclusion, loss and re-inclusion. |

On 2026-09-26, the complete pinned-TLC run passed all 52 repository configurations
against the refreshed frozen source map. This family passed its positive case
(752 distinct states) and produced all seven named fault/boundary/witness
counterexamples. The runner checked source fingerprints again after the run;
this records finite model results, not whole-service correctness.

## CheckpointRace

[CheckpointRace.tla](tla/CheckpointRace.tla) explores two reconciliation
workers, three heights, two policies and a competing hash. Each worker can
observe the previous checkpoint, wait behind a peer, then submit a qualified
candidate. Successful candidates can wait again before their individual
terminal commits. A restart discards volatile observations and leaves
durable checkpoints, terminal records and halts intact.

| Step | Production decision |
| --- | --- |
| Read | [The executor](../executors/src/finality.rs) checks the prior checkpoint against the current network and policy. |
| Compare | [The journal](../core/src/recovery/chain_checkpoint.rs) compares the whole observed record under its write lock. A stale comparison must retry. Matching heights can share evidence only for the same policy and checkpoint hash. Lower candidates wait. The journal persists a policy or equal-height hash conflict. |
| Settle | [Terminal reconciliation](../core/src/recovery/terminal.rs) rechecks the chain halt through `attempt_identity_matches` inside the transaction. Another worker can fence the chain between authorization and settlement. |
| Detect, Restart | Contradictory canonical history stops settlement. The [race regression](../core/src/recovery/tests.rs) reopens the database, requires the affected chain to remain halted and checks another chain is still usable. |

Several workers may share a journal turn. The planner classifies a candidate
from the **prior the worker actually checked**. It reserves a separate
serial turn for a possible halt, even when the proposal will turn out to be
stale. Inside each SQLite savepoint the complete durable prior must match.
On mismatch the only result is a retry. On a match, classification from the
prior is identical to classification from the current record.

This gives an ordered sequence of `Compare` steps with no intervening
point of visibility inside a group. [JournalGroup](group-commit.md#journalgroup)
models the common durability barrier. The [group tests](../core/src/recovery/group_tests.rs)
hold the owner before acknowledgement, disconnect a caller, reopen the
journal and check both chains. A fork test also queues a broadcast behind a
conflicting checkpoint. These checks cover different parts of the protocol.
There is no machine-checked composition of the two models.

Fault cases omit the comparison, accept a rollback, ignore a policy or fork,
settle without evidence or after a halt, or clear a halt on restart.
Reachability cases require a successful retry after a lost race, sharing a
checkpoint, advancing through three heights and halting with an outstanding
receipt. The model assumes independently qualified candidates. It does not
implement an RPC client, a consensus proof or the multi-store commit protocol.

## Replay checkpoint races

Run `python3 formal/replay.py` with a local Redis binary. The
[observer](CheckpointObservations.tla) collects transitions from the
positive CheckpointRace configuration. The 3,884 states reduce to 364
views. Each view retains the chain checkpoint, halt bit and both workers'
checked priors, pending proofs or terminal evidence. Only history flags
that never enable an action are omitted. All candidate values that match
a step are retained, including those that produce the same retry or halt.

The [runner](checkpoints.py) checks a digest of the labeled graph. It
builds a path from the initial view for **every one of the 1,168 edges**.
The [Rust test](../core/tests/checkpoint_replay.rs) initializes two EOA
admissions and their attempts, then reaches each source through normal
journal calls. It checks the API result, SQLite checkpoint, chain halt,
replay keys, outcomes, evidence and acknowledged Redis marker after each
step. A read, stale comparison, reuse or restart must leave the durable
checkpoint counter unchanged.

The test also starts two tasks at a barrier for every pair of writes
from different actors in one view. Both replies and the recovered state
must jointly match one allowed order. The runner treats a waiting write
after a chain halt as blocked. A second explicit report of an existing
halt is acknowledged and leaves the same halt in place. Independent
changes can share a commit. A chain halt commits alone.

| Concurrent calls | Pairs |
|---|---:|
| Checkpoint and explicit halt | 450 |
| Two checkpoints | 150 |
| Checkpoint and terminal write | 150 |
| Explicit halt and terminal write | 100 |
| Two terminal writes | 15 |

Each of the 865 pairs gets a new journal, an isolated Redis namespace and
a restart. The test samples one schedule per pair. It uses representative
hashes and already qualified receipt evidence. It does not verify provider
behavior, arbitrary schedules or a formal refinement between Rust and TLA+.

## Production decisions

Kani imports [the EVM decisions](../core/src/finality/decision.rs) and
[Solana receipt checks](../executors/src/solana_executor/finality.rs).
The [proofs](rust/src/lib.rs) check receipt coverage over all 64-bit heights
and depths using a wider sum. They check checkpoint decisions with arbitrary
heights, policies, hash agreement and comparison results, including the rule
that a plan eligible for grouping can never halt a chain. The Solana check
ranges over both slots, context, commitment, metadata presence, signature
match, and independent errors from every status and receipt field. Optional
error codes represent equality classes. The proof assumes correct parsing,
SDK commitment semantics and error conversion. Six mutations must expose
the specified broken decisions.

## EoaPoll

A busy sender can reach the per-wallet limit of 1,024 receipt reads every
five seconds before the node runs out of capacity. After it fully settles
a page of at least 512 attempts, the next continuity and candidate checks
can start after one second. All times are measured from the **start** of
the previous check. The ordinary five-second delay applies otherwise.

The [worker](../executors/src/eoa/worker/confirm.rs) consumes the scheduling
hint and advances the timestamp in one [ownership-checked write](../executors/src/eoa/store/atomic.rs)
before starting the finality reads. The optional write at the end can
earn another early check. A persisted hint changes only when the next
check is due. Nonce observations, fee replacement and existing wire recovery
run on their own schedules. Every page still requires the same receipt,
canonicality, policy, journal and cleanup checks.

- [EoaPoll](tla/EoaPoll.tla) explores two wallets, a clock capped at five
  elapsed seconds and interleavings of completed polls, interrupted calls,
  replacement owners and late writes. Settled reverts count toward the
  threshold. Small, empty, incomplete and disputed pages return to the
  ordinary schedule. A lost final write leaves the hint cleared. A lost
  response to a successful write has the committed effect.
- The positive run covers 5,184 distinct states. Fault cases allow early
  reads, use another wallet's hint, reuse a consumed hint, count a
  disqualified page, disregard reverts or let a late owner write. Two
  witnesses reach an early check and a stale return during a newer read.
- [Kani](rust/src/lib.rs) checks the [production predicates](../executors/src/eoa/worker/dispatch.rs)
  over full-width timestamps, counts and consistency flags. A clock rewind
  cannot start a read. Wrapping completion counts cannot earn an early check.
- The same Rust proof checks the bound on concurrent terminal decisions.
  A current page of 512 through 1,024 requests has room for 96 decisions.
  Smaller or out-of-range pages have room for 32. This changes neither
  the number of receipt RPC slots nor the number of SQLite writers.
- [HTTP and Redis tests](../executors/src/receipt_poll_tests.rs) cover the
  threshold with successes and reverts, one fewer attempt, one missing
  receipt despite enough settled rows, legacy JSON, clock rollback,
  cancellation during the policy nonce read and a stale lock owner.
- [The observer](EoaPollObservations.tla) records the decision at every
  reachable state where a wallet is free to poll. [Replay](replay.py)
  compares all 48 distinct combinations of age, hint, second wallet hint
  and late owner against the worker, Redis and HTTP. The provider returns
  an unknown receipt, retaining the attempt. Each case checks the number
  of requests, the persisted timestamp and both wallets’ hints. Half the
  cases force a lock takeover and try to write with the old owner.

The model assumes exclusive progress by one storage owner at a time and
atomic fenced writes. Restart while preserving Redis retains the saved
schedule. A restored or reinitialized projection can change the cadence.
The model abstracts a receipt page as its reported result. It does not
prove the cleanup implementation, scheduler latency, provider capacity,
clock accuracy, storage durability or the composition of receipt models.

## Assumptions and gaps

- The normal chain never changes a finalized canonical block. RPC block reads
  describe a coherent canonical chain, although observations can become stale
  between calls. The dishonest-provider and rollback cases remove these
  assumptions deliberately; no number of same-provider checks proves honesty.
- Each terminal commit is atomic and ownership-fenced. Queue fencing, Redis
  partial-command errors and journal durability are separate models/tests;
  their composition is not machine-checked here.
- One transaction identity is fixed throughout. Signature creation, fee
  replacements, nonce allocation and idempotency are not re-proved. Re-inclusion
  can change the outcome because execution state can change across branches.
- Cross-cycle checkpoint selection is now represented separately by
  [DepthCheckpoint](depth-checkpoint.md) and [CheckpointRace](#checkpointrace).
  [PoolNetwork](pools.md#poolnetwork) models the EVM pool policy pinned at
  admission, even before the first checkpoint. Older non-pool admissions
  follow operator policy until the first chain checkpoint. A policy conflict
  with that checkpoint fences settlement. There is no automatic policy
  migration. Provider honesty, chain qualification, shared polling caches
  and reorg notification delivery remain outside this finite gate model.
- Solana's finalized floor follows the same provisional/terminal distinction,
  but this module's block-hash read sequence represents EVM RPC. Solana signature
  commitment and attempt recovery have their own model and real worker tests.

## Frozen-source review

On 2026-09-26, after the coordinated runtime freeze and formatting pass,
[`source-map.json`](source-map.json) was refreshed for the shared helper/tests,
chain/configuration wiring, EOA/7702/external-bundler confirmation paths, executor
checkpoint adapter/tests and the real Anvil reorg harness. The core fixtures test
receipt/block identity, unavailable/lagging heads, revalidation, depth arithmetic
and checkpoint continuity. Executor regressions cover provisional success/revert,
active polling with no new receipt, a changed policy, and terminal projection
recovery. The journal regression checks the atomic chain-halt/terminal-write fence.

Active polling continuity and durable terminal/checkpoint guards are additional
source/test obligations, not states secretly added to this small one-observer
gate model. Solana's worker remains mapped to its separate commitment/recovery
model. Source hashes identify reviewed bytes and force reconsideration after a
change; they do not prove model composition or implementation refinement.

The later throughput/security review keeps this one-observer model unchanged.
EOA now reuses block evidence within a bounded cycle with 32 receipt calls and 8
block assessments in flight, while retaining per-receipt expected-hash, status
and durable replay-key checks. Checkpoint no-ops still validate CAS and chain
health. These are source/test obligations; this model does not prove concurrent
block-cache composition or batch throughput. Bundled7702 is disabled rather than
claiming its outer receipt independently attributes the admitted UID.

Candidate selection now uses the signer count at the policy head. This only
restricts when `ReadReceipt` is attempted; it does not weaken `Commit` or replace
any canonical/finality read. A high-count RPC fixture still produces Pending for
a provisional receipt; stale-low/unsupported counts can stall availability. No
scheduling liveness guarantee is claimed by this model.

## Chain halt fence

[ChainFence](tla/ChainFence.tla) models two chains, one unsigned intent on
each and a crash that discards in-flight reads. A contradictory observation
fences new admission and new unsigned failure decisions on that chain,
including a failure whose remote read started before the halt. The check and
write share the SQLite transaction. Existing evidence stays readable.

The controls admit work through a halt, commit a late rejection or forget the
halt on restart. Two witnesses require the unaffected chain to make progress
and an earlier rejection to remain projectable. [JournalGroup](group-commit.md)
checks which writes can share a commit when a contradiction arises inside it.
