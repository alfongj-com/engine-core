# EVM nonce and receipt model

## Contract

For one `(chain, sender)`, reserve a nonce and persist the signed attempt before
sending it. A lost reply retains that identity. A fee replacement keeps the same
intent and nonce. A missing receipt, including a read after the account nonce
advanced, never authorizes repeating the intent at a new nonce. A mined revert
consumes its nonce and is terminal failure **after the configured finality gate**.
This older nonce/receipt model collapses receipt observation and settlement;
the separate [Finality model](finality.md) adds provisional inclusion, orphaning,
and checkpoint reads. Their composition is not mechanically proved.

`EoaRecovery` checks two intents, two independent preparation contexts, two
nonces and two fee versions. The chain ledger, possibly accepted broadcasts,
Redis attempt records and RPC observations are distinct state variables. The
chain can execute a broadcast after a process crash; reads can lag or return
absence after an earlier positive read. Both success and revert are explored.

## Correspondence to code

| Model action | Implementation / real boundary regression |
|---|---|
| `Prepare`, `Reserve`, `Discard` | [`pending.rs`](../executors/src/eoa/store/pending.rs), `AtomicEoaExecutorStore::claim` and the [batch claim checks](#eoaclaim) |
| `Broadcast`, `Crash`, `Restart` | [`send.rs`](../executors/src/eoa/worker/send.rs), persist-before-send; [`error.rs`](../executors/src/eoa/worker/error.rs), all post-dispatch errors become `Uncertain` and preserve the borrowed signed attempt; actual crash harness [`local_eoa_recovery.py`](../scripts/local_eoa_recovery.py) |
| `Bump` | [`confirm.rs`](../executors/src/eoa/worker/confirm.rs), `attempt_gas_bump_for_stalled_nonce` → [`transaction.rs`](../executors/src/eoa/worker/transaction.rs), `apply_gas_bump_to_typed_transaction`; numeric caps are separately checked by [Kani](fees.md) |
| `ReadReceipt`, `MissingReceipt`, `ObserveNonce` | [`confirm.rs`](../executors/src/eoa/worker/confirm.rs), `fetch_confirmed_transaction_receipts`; [`receipt_tests.rs`](../executors/src/eoa/worker/receipt_tests.rs) exercises null, RPC error and wrong hash through HTTP |
| `Confirm` | [`submitted.rs`](../executors/src/eoa/store/submitted.rs), `CleanSubmittedTransactions`; store regressions `reverted_receipt_fails_once_without_retrying_or_recycling_nonce`, `successful_receipt_still_confirms_once_and_retains_history` |

Atomic reservation abstracts a successful Redis script with validated key
types and retained writes. Queue ownership and WATCH connection isolation
are explored separately in [QueueLease](queue.md). This is a manually reviewed
mapping, **not an automatically proved refinement of Rust or Redis**.

## EoaHydration

Pending, borrowed and submitted entries identify a request by ID. The full
request lives under a separate key shared across wallets in the namespace.
[Reading it](../executors/src/eoa/store/hydrate.rs) must validate the ID,
chain and sender. A borrowed entry also needs the right Redis field name and
a cached hash matching its signed transaction. Even [nonce cleanup](../executors/src/eoa/store/submitted.rs)
checks this binding before using a reservation. Later authorization still
checks the payload, signature, actual wire digest and journal ownership.

[EoaHydration](tla/EoaHydration.tla) covers pairs of ordinary entries in each
queue. Either request can be exact, missing, malformed, or carry a different
ID, wallet or chain. Borrowed entries can also have a conflicting field or
hash. Only a completely valid pair can pass. Failure preserves membership
and exposes no partial result. An external repair can restore the original
evidence and allow a retry. Faults include deleting missing entries,
accepting each mismatch and returning half the pair.

The [observer](EoaHydrationObservations.tla) captures all 136 input pairs.
[Replay](replay.py) checks the table and runs [the production readers on real
Redis](../executors/src/eoa/store/hydration_observations.rs). It compares key
dumps before and after each read. The three valid pairs must pass. All 133
refusals must then recover after the fixture restores the exact evidence,
for 269 reads in total. The model treats the read results as inputs and
assumes valid queue encodings, apart from the listed faults. It does not
grant send authority, implement online repair or cover synthetic NOOPs.

## EoaClaim

After preparation the worker checks its owner token, pending membership,
absence of a previous borrowed record and the nonce source in one Redis
script. New work on a different ID can arrive before or after this step
without invalidating the batch. The fresh path compares the current cursor
as a string and publishes the validated exclusive end. The recycled path
checks each required nonce and score and consumes just those gaps. A lost
reply cannot authorize dispatch. Recovery must first inspect the retained
records and obtain journal authorization.

[EoaClaim](tla/EoaClaim.tla) starts at the Redis turn with two distinct,
already prepared requests. The 384 input combinations cover a current or
stale owner, four pending masks, four masks of prior borrowed records, and
either three possible cursor states or nine combinations of valid, absent
and mis-scored gaps. An unrelated arrival can interleave with either claim
or the loss of the first reply. The model requires all-or-nothing movement,
preservation of that arrival, exactly one grant for an eligible batch and
no grant for an ineligible one. Eleven fault cases remove guards, lose work
or misapply a reservation. Three witnesses exercise retries after reply loss.

[Redis tests](../executors/src/eoa/store/tests.rs) exercise the same 384
preconditions with a third request arriving before the claim, between
attempts or never. All 1,152 cases include a retry. They compare key dumps
on rejection and retry, and check the signed records, remaining IDs and
nonce source on success. Other tests cover reordered batches, duplicate
IDs, duplicate nonces, removal after preparation and the last exact cursor.
[Kani](nonce-allocator.md#production-arithmetic-and-legacy-gaps) checks the
range decision assuming distinct inputs. The model assumes trusted script
inputs, immutable requests and a healthy Redis primary with command access
and sufficient memory. Redis cannot roll back a runtime error midway through
a script. Queue loss, restart and durable replay are separate
[recovery concerns](disaster-recovery.md).

## Counterexamples required by the runner

- `stale_reservation`: skipping commit-time validation lets two intents own the
  same nonce (`OneIntentPerNonce`).
- `missing_receipt`: retrying after nonce progress with no receipt lets the same
  intent execute successfully at two nonces (`AtMostOneEffect`).
- `reverted_success`: treating status-zero as success violates
  `TerminalMatchesExecution`.
- `reorg_boundary`: removing the included block invalidates the terminal result
  in this inclusion-only abstraction. The new Finality model checks the actual
  pre-finality gate separately and retains a catastrophic finalized-rollback
  boundary. This older counterexample no longer describes immediate completion
  on any receipt in the current runtime.
- `unfair_boundary`: a scheduler/RPC that never makes progress defeats eventual
  completion. Safety does not imply availability.

## Progress and limits

The optional `LiveSpec` adds strong fairness for useful progress on each intent
and weak fairness for restart. `Progress` includes a prepare/commit macro step
and a successful receipt-read/terminal-commit macro step. It assumes repeated
opportunities eventually complete those sequences. The check proves eventual
terminal inclusion under this stronger environment, **not production liveness
under arbitrary outages**. No symmetry reduction or state constraint cuts off
the search. Finite domains bound the model, not a claimed production capacity.

Not modeled: pre-dispatch rejection/nonce recycling, imported conflicting
attempts, external writers using the same key, manual resets, nonce exhaustion,
pending/preconfirmation ahead of canonical state, contract execution, gas
estimation, multiple chains/accounts, webhooks, Redis command-level partial
failure, storage loss or malicious receipts. The fee-version abstraction does
not establish economic replacement rules. A matching receipt is assumed truthful
and remains included unless the explicit reorg boundary is enabled. Runtime
`Confirm` now consumes evidence from the separate finality layer. The independent
[recovery authority](disaster-recovery.md) additionally fences replay keys after
Redis loss; this model's retained-Redis assumption is still explicit.

## Throughput review correspondence (September 26)

The separate [NonceAllocator model](nonce-allocator.md) adds the consumed-count
floor missing from this model's allocator abstraction. Bounded rank pages,
cycle-local block reuse and receipt concurrency change scheduling, not the
`Confirm` premise: exact receipt identity, durable sender/nonce/attempt membership
and finality evidence are still required. The 20k page/churn and 10k isolated-cleanup
Redis tests and 32-slot real HTTP test check those implementation boundaries.
Engine consumes at most 256 new reservations per allocation cycle.
Preparation and ordered broadcast concurrency are set independently.
Up to ten preparation refill passes can visit 2,560 rejected pending jobs. Borrowed and recycled recovery have separate
set-sized work. The inflight window is separately configured. These bounds do not
prove polling fairness, elapsed-time latency, or sustained terminal throughput.

## Post-dispatch uncertainty review

`Broadcast` records possible network delivery independently from observer state.
For initial/recovered ordinary EOA sends, every RPC error after dispatch now
preserves the original borrowed ID, nonce and signed wire. Error text (including nonce-high, insufficient funds, invalid
signature or oversized) cannot prove that a previous dispatch was never accepted.
An exact included receipt moves borrowed state into the submitted projection
without a send-success webhook; it still needs the independent finality gate.
Absent/error/wrong-hash receipt reads retry only the original bytes. A matching
send acknowledgment may emit the send-attempt webhook, not a terminal event.
Fee-bump errors retain their submitted attempt and original intent/nonce.

The real Redis + HTTP + SQLite regression
[`rpc_rejection_keeps_original_nonce_wire_and_unknown_webhook_state`](../executors/src/eoa/worker/send_tests.rs)
uses the normal preparation/reservation/send path and later borrowed recovery. It
checks eight rejection texts, two independently bound nonces, unchanged wire,
no uncertain webhook, included-receipt reconciliation, and rejected NOOP retention.
The model collapses repeated delivery of the same identity and does not parse
RPC messages or model webhooks. That collapse preserves the safety premise;
the implementation regression, rather than a new TLC theorem, verifies this mapping.

NOOP now records its submitted hash and removes the recycled nonce before RPC,
after the independent journal commits its wire. No reply/error can make that
nonce available to another intent. A rejected or indefinitely absent NOOP has
no borrowed-wire retry slot. Bounded gap replay reads its original journal
wire. Permanent rejection can still require offline reconciliation.
The model leaves NOOP availability open. Normal uncertain borrowed retries occur once per worker cycle,
with a configurable broadcast-task ceiling (1–128, default 32) and at most 32
receipt reads. Unknown-only cycles retain their one-second deadline. A mixed
cycle can retry unknown attempts sooner if it makes progress on other work.
A recovery cycle still
visits every borrowed attempt (potentially the configured 4,096 inflight window); high RTT or an outage can therefore delay
receipt/send work and consume substantial RPC budget. The 256 new-reservation
cap does not bound this recovery work. Retry lifetime, provider quotas and
elapsed-time guarantees are not modeled.

## Progress-driven scheduling follow-up

[`into_job_result`](../executors/src/eoa/worker/mod.rs) releases the queue
lease after each bounded cycle. Every continuation goes to the tail.
The [dispatch policy](../executors/src/eoa/worker/dispatch.rs) checks for a
filled nonce window before it takes the usual progress path.

For new reservations the window never exceeds the operator setting.
Chain 1628 caps it at 20. A positive or unavailable EIP-7702 delegation
lookup caps it at one. Kani checks that the largest window respecting
all three limits is chosen for every input. This uses the observed
delegation state. It cannot prove cache freshness (up to five minutes)
or revoke outstanding transactions when the cap falls.

| Completed cycle, in priority order | Scheduling decision |
| --- | --- |
| No pending, submitted, borrowed or recycled work | Finish, with the atomic admission [wakeup check](group-commit.md#eoawake) |
| Delegated | Two-second deadline |
| Known nondelegated, pending and submitted, fresh budget exhausted and no borrowed or recycled work | Recheck in 300 ms |
| Known nondelegated, pending and at least one acknowledged send or recovery | Immediate |
| Other successful cycles, including unknown delegation | One-second deadline |

A new admission can [interrupt an ordinary receipt wait](group-commit.md#eoawake)
when no unsigned, borrowed or recycled work remained at the end of the cycle.
A duplicate cannot do so. A new observation must still enforce the window.

The worker sees an exhausted budget if the available fresh count was zero
or all available slots were used by acknowledged sends. The observation is
a scheduling hint. It cannot authorize another transaction. A provisional
nonce observation still needs the checked allocation rules and the claim.
Workflow errors retain their own backoff. Unknown attempts never count as
acknowledged progress.

The [Rust proofs](rust/src/lib.rs) check all combinations of the decision
inputs. The [queue clock model](queue.md#queuedeadline) covers the deadline
comparison. A [Redis regression](../executors/src/eoa/worker/scheduling_tests.rs)
checks the resulting scores, tail placement, immediate progress even with a
one-hour queue timer and release of the old lease. These checks do not bound
scheduler delays, RPC volume or chain throughput.

## Broadcast concurrency correspondence

`queue.eoa_broadcast_concurrency` limits concurrent sends for new, recycled
and recovered work. It accepts 1–128 with default 32. The [ordered
producer](group-commit.md#eoadispatch) requests grants for up to 64 wires
on first send and 32 on recovery.
Recovery probes one group at a time before authorization. Previously
authorized sends can overlap this read. Responses stay associated with
the original signed identity and reserved nonce.

`queue.eoa_preparation_concurrency` controls gas checks, transaction
building and signing separately. It also accepts 1–128 with default 32.
[The Rust checks](rust/src/lib.rs) cover the exact limit over arbitrary
settings. [A blocked gas test](../executors/src/eoa/worker/send_dispatch_tests.rs)
holds seven simultaneous estimates, withholds an eighth and checks no
attempt exists before release, all with a one-slot send limit.
NOOPs run one at a time. An uncertain result stops higher sends that cycle.
Gap replay and fee bumps remain sequential. The [configuration tests](../server/src/config.rs)
exercise the actual defaults and bounds with integer and string input.

The dispatch model permits overlapping sends of authorized identities.
The Rust proofs check limits and rounding. Already authorized work can
overlap lease loss or a halt. Global provider rate limits, scheduling,
Tokio behavior, task progress and measured process throughput remain
outside these proofs.

## Replacement

[Replacement](tla/Replacement.tla) explores an original wire, two replacement
slots and a fourth identity for the overflow control. The NOOP branch limits
the replay key to its original wire. Each crash loses the in-flight phase.
An owner can then reread the newest grant and restore its hash before a
send. A replay cannot increase the index cardinality. Fault controls omit
ordering, deduplication, capacity, the elapsed-time gate, ownership, the
NOOP identity restriction or the stop after a lost response. Witnesses
reach repair after a cut and replay at capacity.

The clock is a readiness bit. Kani verifies the production cooldown
calculation across all attempt counts. Redis tests exercise the timing
claim, index, lock token and history bound. The [worker tests](../executors/src/eoa/worker/gap_replay_tests.rs)
cut publication, inject a halt after a fee read and lose a NOOP send
response. The model abstracts the byte limit as slot capacity and assumes
truthful receipt observations. It establishes neither provider acceptance
nor a time to finality.

## Exact-wire gap recovery correspondence

The [gap recovery helper](../executors/src/eoa/worker/gap_replay.rs) and its
[implementation regression](../executors/src/eoa/worker/gap_replay_tests.rs)
address a dropped submitted suffix after nonce rollback or a long stall. The
[journal getter](../core/src/recovery.rs) only reads an already authorized EOA
attempt. The caller decodes/re-encodes its wire, checks sender/chain/nonce/hash
membership and executes the existing broadcast fence again. It never creates a
new signature or changes a replay key. Terminal/quarantined/halted records and
lost queue ownership prevent subsequent dispatches.

A repeated broadcast of the same durable identity collapses to stuttering in
this model: `sent` records possible future delivery, not a count of HTTP sends
or an evictable node mempool. The model therefore **does not prove recovery after
mempool eviction**, the five-second schedule, the 32-call bound, a recovery-time
limit, or fairness between send/confirmation phases. The runtime's fixed window
and cooldown are implementation-test obligations. The existing conditional
liveness check must not be presented as qualification of this new path.

Retaining the cached consumed-count high-water supports the separate allocator
floor. NonceAllocator assumes monotonic chain consumption and does not model a
lower RPC count after reorg; the actual confirmation-flow regression checks that
integration. The independent journal continues to bind IDs/nonces even when
Redis observations lag. No composition or source-level refinement is implied.

The 256 scheduling setting remains a measured candidate. The 100/s local sample
did not demonstrate sustainable capacity or isolate an improvement over 128;
model safety results imply neither throughput nor latency improvement.

## Overlapped authorization and dispatch review

The [new/recycled send paths](../executors/src/eoa/worker/send.rs) still reserve
all prepared wires in Redis borrowed state before any dispatch. The producer
then authorizes each wire in input order through `before_eoa`: validate immutable
admission and signed intent, commit its independent journal attempt, and mirror
the authority checkpoint. Redis worker ownership is checked immediately before
and after that awaited authorization. A successfully authorized send can overlap
the next authorization; result delivery remains in input order.

The first authorization error stops the producer. A shared failure flag suppresses
buffered work before its first dispatch poll; already-started RPC calls drain
before the error returns. No partial success is committed to Redis on that path:
the entire borrowed batch remains for exact-wire recovery. RPC errors remain
`Uncertain` values and do not become authorization errors, nonce recycling, or
terminal failure. External cancellation can interrupt draining; it likewise
leaves the borrowed reservations and already-committed journal evidence intact.
An interrupted SQL/mirror step retains the recovery authority's existing halt
boundary rather than granting fresh send permission.

`EoaRecovery.Broadcast` already permits delivery of any retained identity,
independently of later reservations and replies. `DisasterRecovery.AttemptCommit`,
`Mirror`, `Send` and `Crash` separately cover durable authorization and possible
late execution. Removing the whole-batch authorization barrier adds no new
identity or durability invariant. Suppressing an authorized but not-yet-started
send is a permitted non-delivery in these safety abstractions. Their composition
is still not proved, and neither model represents the barrier, first-poll flag,
ordered futures, cancellation/draining mechanics, worker concurrency, recycled
nonce preparation, elapsed-time fairness or throughput.

Six [real Redis/SQLite/HTTP regressions](../executors/src/eoa/worker/send_dispatch_tests.rs)
exercise overlap while authorization is held; out-of-order replies and uncertain
results; a failed authorization with a draining accepted prefix; owner loss on
both sides of journal work; cancellation and exact-wire recovery; and the
immediately-ready failure before the first network poll. The actual new and
recycled entry points are also exercised: two recycled holes sit below a real,
durably authorized higher nonce, and the receiver independently checks journal
identity and borrowed wire before accepting each request. These are executable
implementation checks, not additional TLC theorems. Validation and negative
controls are recorded separately; a source hash alone does not establish them.

## Direct authorizations

[AuthorizationNonce](tla/AuthorizationNonce.tla) models two outstanding
slots each for a fixed sender and a pool sender. The outer transaction
consumes its own nonce before the authorization can consume another nonce
on the recovered authority. The test assumes a matching authorization
nonce, which permits the extra increment. Self and cross-sender fault
controls each strand a reservation. Another control permits a type-4 pool
request. A witness executes both senders' slots with a third-party authority.

The [request gate](../server/src/execution_router/mod.rs), worker, signer
and retained-wire validator check recovered authorities. Signed regression
tests distinguish the delegate address from the authority, cover chain-zero
signatures and protect installed keys even while draining. The model assumes
correct recovery, exclusive control of both managed accounts and no external
delegation change. It does not enumerate unrelated remote custodians.

## Type-4 send barrier

[Type4Barrier](tla/Type4Barrier.tla) starts with a borrowed type-4 wire, one
lower gap and a queued transfer. While the reservation is live, only a NOOP
can fill that gap. A worker restart or a lost request field must leave the
barrier intact. Once the submission is cleaned up, a fresh `latest` count
must exceed the reserved nonce. A previous high count can survive a reorg.
An explicit return to the allocator by rollback or recycling needs no RPC.

Five fault cases drop the reservation on metadata loss or restart, trust
the cached count, accept equality, or put the queued transfer into the gap.
Two witnesses reach release after recovery and after recycling. These show
possible progress under the modeled inputs. A stalled endpoint can still
block the wallet.

[Kani](rust/src/lib.rs) checks the [production release rule](../executors/src/eoa/nonce.rs)
over all `u64` nonces, cursors, optional observations and occupancy flags.
The [Redis test](../executors/src/eoa/worker/send_tests.rs) also removes the
request field, regresses the RPC count, then advances it beyond the cursor
and checks the signed follow-up. The model assumes one fenced writer, a
consistent reservation index and truthful release evidence. It abstracts
the store operations and does not prove recovery from arbitrary data loss.
