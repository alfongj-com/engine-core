# Queue leases and Redis ownership

## Claim and scope

[QueueLease.tla](tla/QueueLease.tla) checks **finite safety properties of a hand-written
abstraction**, not the Rust program, Redis, or external transaction delivery.
The checked actions follow the single-queue implementation; a single Multilane
lane uses the same lease and completion contract. Lane fairness and the lane
scheduler are outside the model.

The model has one reusable job ID, up to two admissions, two lease issuances,
two concurrent completion callers, two physical Redis sessions, and two
completion invocations. Callers can finish an old borrowed job or duplicate a
completion. For watched completions the client pipelines `WATCH` and `EXISTS` in one round trip, on one
exclusive connection. It requires both replies before issuing `MULTI/EXEC`.
The model retains distinct commands. Expiry, competing completion or connection
abandonment may interleave between them. Success,
permanent failure, immediate nack, delayed nack, cancellation, and pruning are
available transitions. A caller can abandon its connection at every completion
step.

There is **no lease-renewal operation in current twmq**. Expiry and reborrow
create a fresh lease key; this model makes no claim about a future renewal API.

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

## Single-queue retries

On a retry, the worker runs the Rust hook once per completion call. The
[retry script](../twmq/src/requeue.rs) checks the per-borrow lease key,
active membership and the current token. It validates the destination and
diagnostic types before consuming the lease, removing the active entry,
trimming the diagnostic list and selecting one destination. A missing lease
leaves the job alone, including when another worker has borrowed it again.

- With no queued hook commands, `DirectRetry` covers a single script call.
  The deletion invalidates competing watches. A missing reply permits both
  outcomes in the model, a committed transition or no transition.
- With hook writes, `ExecCommit` covers the commands and an inline `EVAL`
  in one watched transaction. A script-cache flush cannot turn that command
  into a cache miss after the hook has run. Multilane queues keep the watched
  pipeline for all completions. Only Redis commands queued by the hook are
  fenced. External hook effects have no such guarantee.

The execution timer includes direct calls. Their lack of a separate
connection checkout and `WATCH` is expected. [Redis tests](../twmq/src/requeue_tests.rs)
cover order, fractional and whole-second delays, duplicate calls, expired
and changed owners, diagnostic retention, a competing watched write and
malformed keys. They compare Redis values before and after rejected direct
calls. The model assumes a trusted Redis primary and a private queue
namespace. An out-of-memory error or a hook that corrupts queue keys can
still leave partial writes. See [assumptions](#assumptions-and-reductions).

## QueueDeadline

For a single queue, a delayed negative acknowledgement (NACK) releases the
current lease. A worker can borrow the job again only after the delay expires
and it acquires a fresh lease. A delay grants no authority to broadcast.

[QueueDeadline](tla/QueueDeadline.tla) checks the `due` decision abstracted by
`QueueLease`. Each run starts with one committed delay. A second has eight
ticks. A new reader observes pairs of ticks and a legacy reader observes
whole seconds. They may alternate at any poll. Time advances through two
seconds, including the longest modeled delay. Every start phase and every
positive delay up to one second is included.

* A short delay rounds up to a score quantum. A new reader rounds its clock
  down. Either reader promotes on its first eligible poll, never before the
  stored deadline. A pending cancellation wins even on that poll.
* Five counterexamples cover rounding the score down, rounding the clock
  up, mixing units, ignoring whole-second jobs and promoting before
  cancellation. Witnesses reach a subsecond wake, a legacy reader processing
  a fractional score and a new reader processing an integer score.

The [Rust implementation](../twmq/src/deadline.rs) uses one millisecond
per quantum and writes decimal Unix **seconds** to the existing Redis sorted
set. [Kani](rust/src/lib.rs) checks that every delay strictly between zero
and one second maps to the first whole millisecond at or after the sampled
instant plus the delay. Other NACKs keep the existing sum of integer second
parts, with a wider accumulator to prevent wrap. Initial pushes, hooks and
multilane scheduling retain their existing clocks. Timestamp fields and the
Redis lease TTL still use whole seconds.

[Redis regressions](../twmq/src/lease_tests.rs) check mixed scores at the
millisecond boundary, cancellation, integer metadata and stale completion.
The proofs assume comparable clocks and exact ordering of millisecond scores.
Redis's floating-point parsing, clock skew, stalls, poll frequency and
end-to-end latency remain outside the proofs.

## Source correspondence

| Model action | Implementation and atomic boundary |
| --- | --- |
| `Push` | [Queue::push](../twmq/src/lib.rs#L653), [push_to_lane](../twmq/src/multilane.rs#L621): Lua dedup check, data/meta writes, index insertion. A duplicate admission stutters. |
| `Poll` | [pop_batch_jobs](../twmq/src/lib.rs#L940): one Lua step for lease cleanup → cancellation → due delays → borrow. The model preserves this order without allowing an intervening action. [Multilane](../twmq/src/multilane.rs#L954) cleans the relevant lane before settling cancellation. |
| `Expire` | Redis TTL expiration removes the lease key and invalidates sessions watching it. No wall-clock duration is modeled. |
| `Cancel` | [cancel_job](../twmq/src/lib.rs#L760), [Multilane cancellation](../twmq/src/multilane.rs#L773): immediate pending/delayed removal or an ID-keyed deferred cancellation. |
| `Begin`, `Watch`, `Read` | [TransactionConnections](../twmq/src/transaction.rs#L20): exclusive checkout, then `WATCH lease_key`, then `EXISTS`. Missing lease triggers `UNWATCH` and clean return. |
| `ExecCommit`, `ExecAbort` | [commit_if_leased](../twmq/src/transaction.rs#L75): `Some` commits the hook+queue pipeline; nil executes no commands and retries. Ack/fail/nack writes come from [completion](../twmq/src/lib.rs#L1302). |
| `DirectRetry` | [commit_retry](../twmq/src/requeue.rs) checks and consumes the lease and routes the job in one script. |
| `DropConnection` | The checked-out connection is dropped on error/cancelled future instead of returning abandoned `WATCH` state to the pool. |
| `Prune` | [success](../twmq/src/lib.rs#L1233) and [failure](../twmq/src/lib.rs#L1290) Lua pruning: trim the selected terminal list, then delete records only if the ID is absent from live indexes and both retained terminal lists. Final record deletion also clears deferred cancellation. |

The model's `generation` and logical lease issuance numbers are **ghost state**
for checking histories. Redis stores no generation number for cancellation or
terminal-list entries. `Poll` uses the actual corrected guard: a success-list ID
wins over deferred cancellation only when no recovered pending or delayed work
exists. It does not assume that the list entry belongs to the current admission.

## Shutdown correspondence

Workers stop waiting for a Redis pop or error backoff when shutdown arrives.
An unapplied pop makes no model transition. An applied pop whose reply is lost
maps to `Poll` followed by stuttering: its lease remains active until `Expire`
and a later `Poll` reclaims the job. Shutdown neither acknowledges that job nor
starts its handler. Already-running handlers and their lease-fenced completions
still drain before worker shutdown returns.

[Shutdown regressions](../twmq/src/shutdown_tests.rs) withhold real Redis pop
replies for both queue types, then reclaim and complete the original job after
explicit lease expiry. Another test holds an active handler through shutdown.
These are implementation checks. The finite model does not prove a shutdown
deadline, Tokio cancellation behavior, or network availability; no model action
or configuration changes for this scheduling fix.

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
- `CancellationNoReborrow`: after deferred cancellation settles without a
  success of the current admission, recovered pending work cannot remain
  runnable. Delayed cancellation is checked by the corresponding real Redis
  regression as well as the model's live-index transitions.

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
| `QueueLease.cfg` | All ten safety/type invariants pass; one admission, concurrent callers. |
| `QueueLease_reuse.cfg` | Pass; two admissions, one caller/session, cancellation and pruning. |
| `QueueLease_combined.cfg` | Pass; reuse, cancellation and pruning with concurrent callers/sessions. |
| `QueueLease_permanent.cfg` | Pass; dedup persists until pruning, then ID reuse is permitted. |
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
| `QueueLease_orphan_cancel_bug.cfg` | `RetainedHistoryIntegrity` fails: active cancellation → successful completion → final prune leaves cancellation behind → housekeeping recreates failed history without job data. |

Each mutant changes one implementation assumption. The last four were discovered
while constructing this model and reproduced against real Redis before fixing
the Rust-embedded Lua. The Multilane `false ~= nil` pruning leak is **test-only**:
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

1. **Redis execution and data types.** Each Lua call and successful EXEC is
   indivisible relative to other clients. All queued commands have valid key
   types and complete successfully. Redis does **not** roll back earlier commands
   on a Lua runtime error or an EXEC command error; that behavior is excluded
   from the atomic successful-transition model. The actual error path returns
   without replaying a partially executed pipeline. Its separate regression is
   [completion_error_does_not_replay_partially_executed_commands](../twmq/src/lease_tests.rs#L412).
2. **Storage continuity.** No eviction, flushed keys, restore to older data,
   failed persistence, replication rollback, or administrative dedup removal.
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
5. **Cancellation scope.** Cancellation is keyed by job ID, not admission
   generation. A deferred request can overlap fresh admission under the same ID;
   no generation-specific cancellation guarantee is claimed. A live owner may
   finish successfully before cancellation settles. Cancellation hooks execute
   after the Lua transition and are not verified as atomic or exactly once.
6. **Effects and retries.** The committed hook pipeline is represented by one
   audit event. Arbitrary handler code, direct side effects inside hooks, outgoing
   HTTP/blockchain effects, lost replies, serializer behavior, and queue-error
   deserialization hooks are not verified. After a successful commit, repeating
   the same completion is modeled and fenced. Rust's ten-conflict retry bound
   affects termination, which is not claimed here.

## Implementation evidence

Twelve new deterministic Redis regressions failed before the fixes and passed
afterwards, covering success **and** failed terminal history, delayed reuse,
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
