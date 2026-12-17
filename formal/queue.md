# Queue leases and Redis ownership

## Claim and scope

[QueueLease.tla](tla/QueueLease.tla) checks **finite safety properties of a hand-written
abstraction**, not the Rust program, Redis, or external transaction delivery.
The checked actions follow the single-queue implementation; a single Multilane
lane uses the same lease and completion contract. The separate [LaneOrder](#laneorder) model checks service order across
a fixed set of lanes.

The model has one reusable job ID, up to two admissions, two lease issuances,
two concurrent completion callers, two physical Redis sessions, and two
completion invocations. Callers can finish an old borrowed job or duplicate a
completion. Current queues use one Redis script per completion. The
model also keeps the earlier watched-session path to check interleavings
with legacy workers and retain counterexamples to the previous design.
Expiry, competing completions, retries, cancellation and pruning can
interleave with those earlier commands. Current scripts have no session
state between calls.

There is **no lease-renewal operation in current twmq**. Expiry and reborrow
create a fresh lease key; this model makes no claim about a future renewal API.

## LaneOrder

A caller can borrow one job at a time or request a larger batch.
For three continuously ready lanes in order A, B, C, a batch of four
takes A, B, C, A. The next borrower starts at B. If B has no ready
jobs, other lanes can fill the batch. A poll with no free slots
performs housekeeping without changing service order.

The [multilane pop](../twmq/src/multilane.rs) used whole-second
timestamps as ranks. Busy lanes could tie and the first ID in Redis
would repeatedly win short batches. The script now uses an increasing
integer for each successful borrow. It writes only the last rank for
each served lane, and tracks visits separately for each poll. Existing
scores sort normally on upgrade. Near a trillion turns it renumbers
the current sorted lanes before assigning new ranks.

[LaneOrder](tla/LaneOrder.tla) expands one atomic script into a private
sequence of choices and checks the result against independent rounds of
oldest-first jobs. It checks the exact batch prefix, capacity, conservation
of jobs, who gets the next turn and the first opportunity for each ready
lane. Six mutants model reversing the list, exceeding the budget, breaking
on an empty lane, repeating a lane, tying ranks or retaining the first rank
of a lane that served twice. A witness crosses a partial final round.

The [observer](LaneOrderObservations.tla) exports all six initial orders,
zero through two ready jobs per lane and zero through six slots.
[Redis replay](../twmq/tests/redis/multilane_batch_pop.rs) uses public
push and pop methods, checks the borrowed jobs and reads back the next
sorted order. [The runner](replay.py) compares all 1,134 projections.
Cases cover tied timestamps, rank compaction and lanes kept alive by
future work. Larger examples check FIFO and sparse workloads.

The model starts after housekeeping and keeps all three lanes indexed.
It abstracts the linked-list implementation and numerical ranks, lease
expiry, delayed promotion and removal of unused lanes. It does not give
a waiting-time bound with changing membership, explicit front insertion
or competing work. The server uses ordinary queues for EVM and Solana.

## WorkerGeneration

A worker can receive a 600-second queue lease just before Engine dies.
Waiting the full ten minutes can cost a Solana transaction its blockhash
validity window. The server can prove that a previous process stopped
when it obtains the exclusive local journal lock. It uses that fact for
the EOA and Solana execution queues.

[Server startup](../server/src/main.rs) validates the journal and keys
and binds the listener. Before sharing the queues with workers, it requests
[one session](../core/src/recovery/worker_session.rs) under that lock.
The journal advances a checkpoint through the ordinary
[commit, publication and acknowledgement](../docs/design/recoverable-projection.md)
sequence. A successful recheck releases the new generation to the queues.
The queues also hold the exclusive lock. A second caller on the same
journal gets the same generation. Repair of an interrupted startup
consumes the checkpoint and the next process allocates a new one.

The [lease value](../twmq/src/generation.rs) carries a version, deployment,
recovery epoch and startup checkpoint. The queue still creates a separate
randomized lease key per borrow. During [atomic pop](../twmq/src/lib.rs),
a missing key takes the ordinary expiry path. For an existing key, the
only new case is a well-formed expiring tag from the same deployment and
epoch with a strictly earlier checkpoint. The script deletes that key
and applies the existing timeout, cancellation and borrow rules in the
same Redis turn. This invalidates prior completion watches. A delayed
pop from an earlier process cannot release a newer lease. The fixed-width
hex digits avoid conversion through a Lua number. Legacy lease values,
unknown formats and untagged queues retain the usual expiry behavior.

[WorkerGeneration](tla/WorkerGeneration.tla) explores three possible
starts, interruptions before and after acknowledgement, delayed Redis
commands and completion of one job. Faults test early release, reuse of
a generation, stealing a lease, retaining a dead lease and stale hooks.
One further control accepts any unrecognized lease class. The positive
model and the Redis replay still check each invalid format separately.
Witnesses require a job to finish after replacement, including a late
command from a previous process. Ordinary reborrows within a generation
and queue cancellation are checked separately in QueueLease.

The [observer](WorkerGenerationObservations.tla) covers 15 classes of
lease evidence and four queue owners. The [Redis test](../twmq/src/generation_tests.rs)
replays all 60 decisions, including adjacent numbers above 2^53, a carry
between hex digits and values near the journal limit. Seven permit a
claim. It checks metadata and actual lease keys. A second test races
32 claims, then runs a late pop and a stale completion and checks the
hook count.
The journal tests kill a process at four publication cuts.

This argument assumes exclusive file locking, intact monotonic journal
history, an isolated Redis namespace, cooperative workers and fresh
per-borrow tokens. Copying a journal to start another owner breaks the
argument. Queue recovery cannot cancel a network send that already
started. Existing signed-attempt, receipt and nonce checks still apply.
There is no bound on time to restart, run a worker or reach finality.

## Queue retries

On a retry, the worker runs the Rust hook once per completion call. The
[retry script](../twmq/src/requeue.rs) checks the per-borrow lease key,
active membership, the current token and the lane ID when applicable.
It validates the destination and
diagnostic types before consuming the lease, removing the active entry,
trimming the diagnostic list and selecting one destination. A missing lease
leaves the job alone, including when another worker has borrowed it again.

With no hook writes the worker sends just the retry arguments. With hook
writes, [the completion adapter](../twmq/src/transaction.rs) submits a
parameterized [Lua script](../twmq/src/transaction.lua). The first pass
checks the lease key, token, active entry, lane, deduplication, destination
types and command shapes. The second pass applies the staged hook writes
and the transition in that same Redis turn. A missing response permits
either a committed result or no effect. Repeating a consumed lease is a
no-op. A missed cache lookup loads the same fixed script.

[HookCommit](tla/HookCommit.tla) models validation failures at either
end of a hook and transition pair, expiry, repairs and two submissions
of the same completion. It checks that neither side commits alone and
that one lease can commit only once. The model treats validation as a
predicate. The [Redis regression](../twmq/src/lease_tests.rs) exercises
bad source and destination key types, lease metadata and owner checks,
followed by repair and two retries.

Hook authors should use `queue_job` for admission. The raw hook API
accepts single-key `HSET`, `HDEL`, `LPUSH`, `RPUSH`, `LTRIM`, `SREM`,
`SADD`, `SET`, `DEL` and `EXPIRE` with one field, member or value where
applicable. Expiry requires a positive integer in seconds in Lua's exact
range.
`INCR`, `INCRBY` and `HINCRBY` require one counter operation per key and
exact Lua integers. Only the fixed queue, admission and lock scripts
are recognized. Unsupported commands are refused before writing.
Keep application keys disjoint from queue internals and overlapping
conditional operations. Only the queued Redis writes are fenced.

[Redis tests](../twmq/src/requeue_tests.rs)
cover order, fractional and whole-second delays, duplicate calls, expired
and changed owners, diagnostic retention, a competing watched write and
malformed keys. They compare Redis values before and after rejected direct
calls. [Lane tests](../twmq/src/multilane_lease_tests.rs) also check both
destinations against eight invalid ownership or key states.
The model assumes a trusted Redis primary and a private queue
namespace. An out-of-memory error or a hook that corrupts queue keys can
still leave partial writes. See [assumptions](#assumptions-and-reductions).

## QueueDeadline

The [executor clock](../executors/src/clock.rs) records Unix milliseconds
in EVM state. Webhook events use whole seconds. A pre-epoch reading maps
to zero. Kani checks that the conversion from a nonnegative Rust duration
to milliseconds truncates submillisecond fractions and saturates at the
largest `u64`. Fault cases wrap at the limit or discard the fractional
second. Clock accuracy and monotonicity remain external assumptions.

New delayed pushes, hook admissions and retries in both queue types share a
[deadline calculation](../twmq/src/deadline.rs). It samples the producer's
clock while preparing the command. The wait starts at that sample. Network
or queue latency can consume part of it before the write becomes visible.
A retry still needs a fresh lease. No timestamp grants broadcast permission.
An [idle EVM receipt timer](group-commit.md#eoawake) may be explicitly made
due by newly admitted work. The clock model takes a fixed deadline as input.

[QueueDeadline](tla/QueueDeadline.tla) explores every starting phase of
one second, with eight ticks per second and two ticks per score quantum.
New waits span zero to 17 ticks, including whole seconds, fractions and
a carry through a second boundary. The model also includes existing integer
deadlines at one and two seconds. Either an integer-clock legacy reader
or a new reader can poll on each tick through the third second.

- A writer adds the **full** wait to its sample and rounds up once. The
  consumer rounds down. The first eligible poll promotes the job unless
  a pending cancellation removes it.
- Six negative cases round the deadline down, truncate both operands,
  round the reader up, change units, ignore old scores or promote despite
  cancellation. Witnesses reach a subsecond wake, a legacy reader processing
  a fractional score and a new reader processing an integer score.

[Kani](rust/src/lib.rs) checks that every pair of Rust durations produces
the first whole millisecond at or after their sum without wrapping. Redis
scores remain decimal Unix seconds. Below 2^43 seconds adjacent binary64
numbers are less than a millisecond apart. The caller rejects deadlines at
or beyond that boundary before queue mutation. Kani checks the integer
range decision. [Redis tests](../twmq/src/multilane_lease_tests.rs)
exercise both readers immediately before and at mixed deadlines. They also
reject extreme delays without consuming the current lease. [Hook tests](../twmq/src/lease_tests.rs)
verify a repeated admission cannot shorten its original delay.

Previously stored scores stay as written. Old rounded scores cannot recover
discarded fractions. Job timestamps and Redis leases still use integer
seconds. Floating-point parsing, clock skew, backwards jumps, network
stalls and time to the next poll remain outside the proofs.

### Replay the delayed queues

The [observer](QueueDeadlineObservations.tla) records all **13,760** distinct
polls. It records the starting tick, delay, writer generation, poll tick,
reader generation, cancellation flag, stored deadline and resulting phase.
It omits the previous reader, which cannot affect the current poll.
The [runner](replay.py) checks the complete sorted table and its digest.

The [Redis test](../twmq/src/deadline_observations.rs) maps the four model
boundaries in each second to milliseconds 0, 1, 501 and 999. Each intervening
tick falls half a millisecond before the next boundary. This preserves order,
whole seconds and rounding direction. A new wait is the difference between
the mapped target and start. The test uses the real score calculation.
Old scores and old clock readings use whole seconds.

It seeds delayed IDs, then executes both production pop scripts with zero
available slots. Each ID must appear exactly once in the modeled location,
either delayed, ready or cancelled. It repeats the table near the current
epoch and just below the precision cutoff. That gives **55,040** decisions.
The test isolates promotion and cancellation. Admission, lease acquisition
and cancellation hooks have separate checks.

## Admission, reset and deferred cancellation

A producer's lease protects the commands in its completion pipeline.
The [hook](../twmq/src/hooks.rs) now also respects **the destination's**
deduplication policy. It uses the same [admission script](../twmq/src/enqueue.rs)
as a direct or lane push. The same admission code is embedded in the
completion script. A duplicate does nothing, even if the caller
supplies different data, a different lane or a new delay. The return value of
the Rust push methods still echoes the submission. Use `get_job` to read
the payload that won. This internal queue policy is distinct from the
client-facing durable intent check.

Pending and delayed cancellations release active-only deduplication in
the same script that captures the original job for its failure hook.
Permanent IDs follow normal failed-history retention. An earlier hook
never reloads a replacement payload. A sweep consumes one worker slot
per cancellation. With no free slot it can reap expired leases and promote
due work, and leaves pending cancellations for a later borrow. Hooks are
best effort if the process or the Redis reply is lost after cancellation.

A cancelled borrow can still finish before the next poll. There are three
possible outcomes.

1. On a retry or timeout the old job is runnable again. The poll removes it
   before another borrow, preserving older history under the same ID.
2. If the owner already completed or permanently failed, the poll drops the
   leftover request. It cannot rewrite a terminal result or run a second
   cancellation hook for that completion.
3. A new admission can win before the poll if deduplication has been
   released. The push clears the old request, timestamps and retry position
   in the same Lua call. Duplicates and retries preserve the original request.

The [admin endpoint](../server/src/http/routes/admin/queue.rs) still refuses
resets of recovery-protected transaction queues. Other bulk resets require
an empty pending list, delayed set and active hash. A targeted release in
the queue library checks the same three indexes for that ID. The check and
removal execute together. A concurrent push either follows a release or
prevents it.

## Source correspondence

| Model action | Implementation and atomic boundary |
| --- | --- |
| `Push` | [Shared Lua admission](../twmq/src/enqueue.rs) checks the target ID before any write. A duplicate stutters. |
| `ResetDedup` | [Administrative release](../twmq/src/enqueue.rs) requires no live work for this ID. The model projects a queue-wide reset onto one ID. |
| `Poll` | [Single queue](../twmq/src/lib.rs) and [lane queue](../twmq/src/multilane.rs) reap leases, settle cancellations, promote due delays and borrow in one Lua turn. |
| `Expire` | Redis TTL expiration removes the lease key and invalidates sessions watching it. No wall-clock duration is modeled. |
| `Cancel` | [cancel_job](../twmq/src/lib.rs), [Multilane cancellation](../twmq/src/multilane.rs): immediate pending/delayed removal or an ID-keyed deferred cancellation. |
| `DirectCommit` | [Fenced completion](../twmq/src/transaction.rs) and [fast retry](../twmq/src/requeue.rs) check and consume the lease in a single script. |
| `Begin`, `Watch`, `Read`, `ExecCommit`, `ExecAbort`, `DropConnection` | Earlier watched clients. Retained as additional interleavings and negative controls. |
| `Prune` | [Single queue](../twmq/src/lib.rs) and [lane queue](../twmq/src/multilane.rs) trim one terminal list and remove records only if no live or retained reference remains. Final deletion clears deferred cancellation. |

The model uses ghost admission numbers in `generation`, `cancelOwner`
and terminal histories. Redis stores a cancellation set keyed by ID. The
only cancellation information used by a transition guard is membership
in that set. Housekeeping runs once per lane visit in each pop, even
when two polls have the same timestamp. A successful producer hook maps
to a push on the target. The
model checks the two queue projections separately and abstracts the payload.

## Shutdown correspondence

### WorkerSlots

Each item in a reply is a normal lease, a malformed lease requiring an
error hook or a swept cancellation. All three use the same slot and drain
rules. The loan recovery invariant applies to actual leases. A cancellation
has already transitioned to failed when its notification is scheduled.

Both queue types use the same [scheduler](../twmq/src/worker.rs). One
scheduler may have one outstanding batch request. The number of slots it
requests is the limit minus its unjoined handlers. A handler owns a slot
through completion. Its exit can wake the scheduler even if it unwound
before it could notify anyone. The idle tick still discovers external work
and drives delay and lease housekeeping.

[WorkerSlots](tla/WorkerSlots.tla) explores one scheduler, one or two
slots and three distinct loan generations. It separates the Redis operation
from observing its reply. A tick or an exit can cause a poll. Exits can
arrive during that poll. Later dispatch consumes the whole observed batch
without a suspension point. A shutdown after this choice drains that batch.
If stop and a pending reply are both ready at selection, stop wins.

- An unapplied pop makes no loan. An applied pop whose reply is lost maps
  to `Poll` in [QueueLease](tla/QueueLease.tla). Its lease can expire for a
  later poll. A racing command applied after cancellation has the same loan
  projection as a lost reply.
- An exited task can leave its lease behind. Only an applied completion
  consumes it here. A task error alone says nothing about whether the Redis
  commit or an external effect happened. QueueLease covers lease loss,
  reassignment, stale completions and hook races separately.
- Once stop is observed, no additional handler starts. The worker joins
  all started tasks, including those still completing. Shutdown can finish
  with leases left to recover. The `lease` counterexample demonstrates this.

The safety case checks slot capacity, conservation, acknowledgement
authority, the stop boundary and joining. The fair case checks eventual
join **if** runnable shutdown steps are scheduled and active handlers and
completions eventually exit. It needs no reply to a stuck pop. Negative
cases overborrow, discard a loan, acknowledge a panic, start after stop,
detach tasks or wait indefinitely on a pop. Without handler progress, the
`stalled` case shows why shutdown has no fixed deadline.

[Redis regressions](../twmq/src/shutdown_tests.rs) withhold real replies
for both queue types and reclaim after explicit expiry. They also hold an
active handler during shutdown, force a panic with another job ready and
reject an unrepresentable expiry before removing work from a queue.

### ServiceDrain

[ServiceDrain](tla/ServiceDrain.tla) checks the [server's ordering](../server/src/main.rs)
with two representative workers, a listener and up to two outstanding
journal operations. Its preflight bit represents the result of [validating
the worker settings](../server/src/config.rs) before opening storage.
Signals and unexpected task exits trigger the same drain. Join the HTTP
task, signal and join all worker loops, then close journal admission and
wait for its owned work before releasing the lock. An error does not skip
the remaining joins. Unexpected exits return a failure status.

The fault cases admit invalid settings, keep the listener open, abandon a
peer, release the journal early, mask a failure or miss the exit signal.
Eventual shutdown assumes fair scheduling, termination of the supervised
tasks during drain and completion of owned storage operations. The model
does not require immediate detection of a failure. A task that is alive
but making no progress can still prevent shutdown. After abrupt task loss,
detached requests or effects may need the same recovery as a process crash.
Neither model proves Tokio internals, an HTTP connection drain after a
listener panic, process supervision outside Engine or network availability.

[CLI tests](../server/tests/pool_cli.rs) cover startup rejection and
redaction. [HTTP tests](../server/src/http/server_tests.rs) interrupt the
listener. The worker tests above cancel a supervision wait and verify a
surviving peer drains after another worker exits.

## Diagnostic retention correspondence

The [diagnostic helper](../twmq/src/diagnostics.rs) keeps the newest 100 records
and bounds each newly serialized record to 16 KiB. All six single/multilane
completion sites append and trim under the same lease check as the queue update.
Attempt metadata, retry/backoff inputs, queue operations and expiry are unchanged;
no protocol decision reads the diagnostic list length. Oversized records retain
key presence through an explicit omission envelope, including for the Solana
admission orphan check.

Diagnostic values and their size are outside this model's state. These writes
project to the same completion action; they add no protocol transition or new
TLC case. The successful-command assumption below still applies: Redis does not
roll back prior writes after a command error. Byte limits, serialization, TTL,
legacy turnover and inspection compatibility require implementation evidence.
[The retention review](https://github.com/alfongj-com/engine-core/blob/load-tests/formal/evidence/capacity-diagnostic-review/README.md) records that
evidence and the unchanged 61-case rerun. No global memory, fairness or throughput
bound follows from this per-job diagnostic cap.

## Properties

- `FencedEffects`: every committed completion used the current, still-live lease.
  The check is a ghost event recorded at commit; **it is not a transition guard**.
- `AtMostOncePerLease`: a lease issuance commits at most one completion/hook
  pipeline. This is not exactly-once external job execution.
- `NoFalseCommit`: nil `EXEC` never reports a committed transaction.
- `SessionIsolation`, `SessionCleanOnReturn`: completion calls cannot share a
  checked-out physical connection, and idle sessions carry no `WATCH` state.
- `LiveRecordIntegrity`, `ExclusiveLiveIndex`: runnable/active work retains its
  data, metadata and dedup entry, and occupies at most one live index.
- `RetainedHistoryIntegrity`: shared data and metadata remain while either
  terminal list retains a reference to the ID. This does not promise a separate
  payload/result snapshot for each historical admission.
- `CancellationNoReborrow` requires settlement of a deferred request
  to suppress borrowing and delayed reentry in the same poll.
- `CancellationScoped` requires outstanding requests to reference a retained
  record in their own admission.
- `CancellationOnce` forbids a deferred request from creating a second terminal
  outcome after the job stopped being runnable. This property covers the
  Redis state transition. Hook delivery has separate failure boundaries.

`successes`/`failures` contain ghost admission generations, separate from live
indexes. Thus two physical terminal-list entries with the same job ID remain
distinct elements in the model. These are not mutually exclusive current job
statuses: ID reuse can leave old success entries while new work is live or failed.
Pruning removes the selected historical reference first, then checks the union
of the remaining success/failure references. Runtime checks `LPOS` in both
trimmed lists; it neither stores nor compares the ghost generations.

## Configurations and counterexamples

All constants are explicit in each config; no fairness premise or liveness
claim is made. `CHECK_DEADLOCK FALSE` permits exhausting the finite admission,
lease, and call budgets. This does not suppress invariant checking.

| Config (`formal/tla/`) | Expected result |
| --- | --- |
| `QueueLease.cfg` | All twelve type and safety checks pass for one admission with concurrent callers. |
| `QueueLease_reuse.cfg` | Two admissions, one caller, cancellation, active ID release and pruning. |
| `QueueLease_sticky.cfg`, `QueueLease_sweep.cfg` | Both must violate `ActiveRelease` if cancellation leaves a stale deduplication entry. |
| `QueueLease_combined.cfg` | Pass with reuse, cancellation, pruning, guarded resets and concurrent callers. |
| `QueueLease_permanent.cfg` | Pass; dedup persists until pruning, then ID reuse is permitted. |
| `QueueLease_direct_success.cfg` | Witness a direct acknowledgement by the current queue protocol. |
| `QueueLease_retry_race.cfg` | Witness a direct retry invalidating a competing watch. |
| `QueueLease_retry_delay.cfg` | Witness delayed reentry through the direct path. |
| `QueueLease_retry_expiry.cfg` | A direct retry ignores expiry and violates `FencedEffects`. |
| `QueueLease_retry_watch.cfg` | Skipping invalidation lets an old watched write violate `FencedEffects`. |
| `QueueLease_retry_both.cfg` | A retry enters two indexes and violates `ExclusiveLiveIndex`. |
| `QueueLease_stale_owner_bug.cfg` | `FencedEffects` fails: omit WATCH → read live lease → expire → stale EXEC writes. |
| `QueueLease_shared_session_bug.cfg` | `FencedEffects` fails: another caller clears connection-scoped WATCH before stale EXEC. The config checks the resulting stale effect, not just the intentionally violated ownership rule. |
| `QueueLease_exec_abort_bug.cfg` | `NoFalseCommit` fails: expiry after EXISTS → nil EXEC treated as committed. |
| `QueueLease_id_reuse_bug.cfg` | `FencedEffects` fails: reuse one physical lease-key identity across logical issuances; a cached old job completes the new incarnation. |
| `QueueLease_prune_live_bug.cfg` | `LiveRecordIntegrity` fails: historical completion pruning deletes a reused live ID's records. |
| `QueueLease_delayed_prune_bug.cfg` | `LiveRecordIntegrity` fails: pruning ignores delayed membership. |
| `QueueLease_historical_cancel_bug.cfg` | `CancellationNoReborrow` fails: old success → reuse → cancel new active job → expiry → historical success defeats cancellation. |
| `QueueLease_retained_history_bug.cfg` | `RetainedHistoryIntegrity` fails: a pruned terminal reference deletes shared records still referenced by retained history. |
| `QueueLease_orphan_cancel_bug.cfg` | `CancellationScoped` catches a final prune that discards data but keeps its cancellation. |
| `QueueLease_admin.cfg` | Permanent deduplication with guarded manual release passes. |
| `QueueLease_reset_reuse.cfg` | A witness reaches a second active admission after manual release with pruning disabled. |
| `QueueLease_inherited_cancel.cfg` | `CancellationScoped` catches a request surviving the transition to another admission. |
| `QueueLease_hook_duplicate.cfg` | `ExclusiveLiveIndex` catches a producer overwriting an active destination. |
| `QueueLease_late_cancel.cfg` | `CancellationOnce` catches a poll treating a completed failure as newly cancelled. |
| `QueueLease_live_reset.cfg` | `LiveRecordIntegrity` catches administrative removal of a live ID. |

Each mutant changes one implementation assumption. The corresponding
Redis regressions check both queue implementations where applicable.
The Multilane `false ~= nil` pruning leak is **test-only** because
this model checks retention safety, not eventual storage reclamation.

Run with the repository's pinned TLC runner, or directly from `formal/tla`:

```sh
java -XX:+UseParallelGC -Xmx2g -cp "$TLA2TOOLS_JAR" tlc2.TLC \
  -workers 1 -cleanup -metadir /tmp/queue-lease-tlc \
  -config QueueLease.cfg QueueLease.tla
```

A mutant is valid evidence only when TLC reports the named invariant violation;
a syntax error, timeout, or arbitrary nonzero exit is not an expected failure.

## Assumptions and reductions

1. **Redis execution and data types.** The model assumes a trusted primary
   with the required permissions, memory and compatible data layouts.
   Expected wrong types and malformed operations are rejected before the
   write pass. An unexpected runtime error during writes, an ACL change or
   a resource failure can still leave partial effects. Redis has no rollback
   for such a script error. The implementation does not retry ambiguous
   transport failures. A competing legacy client is modeled only for
   well-formed commands.
2. **Storage continuity.** No eviction, flushed keys, restore to older data,
   failed persistence, replication rollback, or out-of-band key edits.
   Expiry of the lease itself is included. Safety under Redis data loss is not
   established by this model or the process-crash tests.
3. **Unique lease identities.** Normal borrowing creates a fresh key. Random-ID
   collision probability and the UUID/nanoid implementation are not verified;
   `FaultReuseLease` tests the necessity of that assumption.
4. **Projection.** Queue ordering, payload
   serialization, timestamps, batching throughput, and other job IDs are omitted.
   Pruning eligibility is nondeterministic: unrelated completions can fill the
   retention list. `Poll` may leave this ID unborrowed because another ID could
   fill the batch. Finite checking is not a parameterized proof for every bound.
   Historical generations distinguish duplicate physical ID entries but do not
   represent their list order. Batch pruning is projected into one reference
   removal at a time; allowing interleavings between removals overapproximates
   its atomicity for these safety checks. Numeric retention limits and eventual
   reclamation are covered by Redis tests, not a model liveness property.
5. **Cancellation scope.** A deferred request already recorded in Redis
   belongs to that admission. An API cancellation received after reuse still
   refers to the current ID. A live owner may finish before the next poll.
   Cancellation hooks run after Lua. Their delivery, timing and behavior
   across another reuse or a crash are outside the safety claim.
6. **Effects and retries.** The committed hook pipeline is represented by one
   audit event. Arbitrary handler code, direct side effects inside hooks, outgoing
   HTTP/blockchain effects, lost replies, serializer behavior, and queue-error
   deserialization hooks are not verified. After a successful commit, repeating
   the same completion is modeled and fenced. No termination claim follows.

## Implementation evidence

[Single-queue tests](../twmq/src/lease_tests.rs) race 32 producer
completions with direct admission, expire a producer lease and check
both deduplication modes. They exercise each malformed destination key,
targeted and bulk release, and reset races. [Lane tests](../twmq/src/multilane_lease_tests.rs)
cover a malformed lane index and an ID moving to another lane after a
cancelled borrow. [HTTP coverage](../server/tests/api_safety.rs) checks
that even an authenticated reset fails with live jobs and succeeds on
the drained test queue.

Earlier deterministic Redis regressions cover success **and** failed terminal history, delayed reuse,
actual eligible record deletion, active ownership, expired-lease recovery,
delayed nacks, cancellation, and late acknowledgements:

- [Queue pruning](../twmq/src/lease_tests.rs#L161) and [Multilane pruning](../twmq/src/multilane_lease_tests.rs#L26).
- [Queue cancellation after reuse](../twmq/src/lease_tests.rs#L232) and [Multilane cancellation after reuse](../twmq/src/multilane_lease_tests.rs#L99).
- [Queue same-kind history](../twmq/src/lease_tests.rs#L726) and [cross-kind history](../twmq/src/lease_tests.rs#L733), plus [Multilane same-kind](../twmq/src/multilane_lease_tests.rs#L515) and [cross-kind](../twmq/src/multilane_lease_tests.rs#L522), preserve the newest shared record until the final terminal reference disappears.
- [Queue zero retention](../twmq/src/lease_tests.rs#L740) and [Multilane zero retention](../twmq/src/multilane_lease_tests.rs#L529) remove the index and records; `LTRIM 0 -1` would incorrectly keep the whole list.
- [Queue final-prune cancellation](../twmq/src/lease_tests.rs#L782) and [Multilane final-prune cancellation](../twmq/src/multilane_lease_tests.rs#L571) check that pruning cannot leave a cancellation that recreates an orphan record or persists forever.

Existing regressions check [stale completion](../twmq/src/lease_tests.rs#L321),
[competing acknowledgements](../twmq/src/lease_tests.rs#L364),
[cancellation after expiry](../twmq/src/lease_tests.rs#L295), and
[lease generation reuse](../twmq/src/multilane_lease_tests.rs#L189).

```sh
TEST_REDIS_URL=redis://127.0.0.1:6385/ \
  cargo test --locked -p twmq --tests -- --include-ignored --test-threads=1
```

[Batch-pop checks](../twmq/tests/redis/multilane_batch_pop.rs) verify
FIFO within each lane, including ten consecutive rounds, and exact delivery
across 100,000 lanes. A normal push appends on the right and a borrow
removes from the left. This also makes the first and last retry positions
consistent with a single queue. QueueLease omits order within an index.

The [two-worker pruning tests](../twmq/tests/redis/prune.rs) coordinate
an exact overlap. A worker holds a reused ID while a second worker
finishes a different job, trimming the old success. Assertions cover
the lease, retry counter, data and committed effects. Another run submits
100 random IDs and checks the exact retained records, including errors,
against the three remaining successes. Both cases run against Redis in CI.
Use `python3 scripts/local_redis_tests.py --suite redis` for a private
Redis child that is stopped automatically.

## Pruning cost

The retained-history guard adds up to two `LPOS` scans per pruned entry: worst-case
additional work is `O(pruned_entries × (retained_success + retained_failure))`
inside Redis's atomic script. Existing pending-list scans add their own cost.
Defaults retain 1,000 successes and 10,000 failures; large configured histories
can therefore delay other Redis commands. This change favors correct retention
and does not introduce a reference-counting schema. The queue baseline harness
retains the entire measured workload, so its previous throughput figures do not
qualify this pruning-heavy case.

A [focused benchmark](https://github.com/alfongj-com/engine-core/blob/load-tests/formal/evidence/pruning/README.md) compares the actual old and new
single-queue Lua scripts. At default retention, median Redis service time across
four rounds rises from about 6–7 µs to 123–127 µs per single-entry prune. At
10,000 successes / 100,000 failures it reaches about 1.2 ms. These fixtures have
unique IDs, full terminal-list scan misses and no live backlog; they measure
pruning cost, not queue or transaction throughput. The old implementation's
faster timing does not provide the corrected retention guarantee for reused IDs.

Before increasing retention or targeting high completion rates, replace repeated
history scans with a durable reference index, specify its migration and atomic
update rules, and extend the model and Redis regressions before benchmarking it.

## Cancellation and broadcast authority

`IntentCancellation` models one admitted ERC-4337 intent, a worker already
building it, and a competing cancellation request. The fixed cancellation and
broadcast reservation share the journal's serialized FULL transaction boundary.
Cancellation wins by moving the admission to the existing quarantined state;
broadcast wins by retaining its replay binding and refusing cancellation.
Queue removal follows the durable revocation and cannot restore permission.

The cached-read fault reproduces the old API race. The positive case exhausts
the interleavings; a required witness proves cancellation is actually reachable.
Real Redis tests force both FULL-commit orders, restart the journal, and cancel
a caller while publication is blocked. HTTP tests check queue removal, retained
broadcast tracking, and rejection of a stale worker and repeated admission.

This is a finite protocol check, not a Rust/Redis refinement proof. It assumes
the existing journal durability, exclusive ownership and checkpoint gates.
