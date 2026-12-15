# Journal groups and EVM wallet wakeups

One Engine process owns the SQLite authority. Concurrency comes from independent
preparation, RPCs, signers, and grouping simultaneous storage requests. The
checkpoint counts committed **groups**, so use admission, attempt and terminal
counts for transaction throughput. The on-disk format remains schema 3.

## JournalGroup

[JournalGroup.tla](tla/JournalGroup.tla) explores one serial turn with four
callers. One submits two wires together. A competitor wants the same nonce as
the second wire. Two other callers submit the same intent. The initial database
can be empty or already contain either singleton. Staging order, disconnects,
storage failure, contradictory evidence, Redis divergence, process death and
restart are nondeterministic. Every positive configuration is checked with
`python3 formal/check.py --only JournalGroup`.

| Model transition | Implementation and regression |
|---|---|
| Stage | [Group::take and execute](../core/src/recovery/group.rs) detach bounded FIFO prefixes before checking continuity. SQLite savepoints see earlier accepted operations. Conflicts roll back only the submitting caller, including its full nonce range. A storage error rolls back the outer transaction and latches the gate. |
| Bind | [Broadcast::bind](../core/src/recovery/broadcast.rs) checks kind, exact canonical admission, replay ownership, chain halt and persisted attempt. Solana permits only the original wire. EVM replacements still share one nonce. [Executor validation](../executors/src/recovery.rs) checks the signed payload before the journal grant. |
| Commit, publish, observe, acknowledge and recheck | Changed groups produce one pending update through the [existing checkpoint protocol](disaster-recovery.md). The reply senders stay with the owner until completion. An exact retry can skip writes only after a fresh health check. |
| TerminalConflict | [Receipt attribution](../core/src/recovery/terminal.rs) checks replay key and hash in the authority transaction. An unrelated EOA receipt remains submitted. Contradictory matching evidence commits a durable halt, preserving both witnesses and suppressing all grants in the group. |
| Disconnect and restart | Owned work retains its admission permit and drain registration. [Tests](../core/src/recovery/group_tests.rs) cancel the caller, force an SQL abort and kill the process at the authority commit, Redis publish, acknowledgement and recheck boundaries. |

The FIFO prefixes determine membership. Within a frozen group the owner
applies terminal observations first, preserving their order. Other phases of
those IDs cannot be in the group. A contradiction keeps the terminal
witnesses, latches the halt and leaves unrelated admission and broadcast
rows unchanged. The model projects those rows in `NoUnrelatedGrant`. The
`unrelated` fault restores the previous behavior. The mixed-batch regression
queues an admission and a broadcast ahead of a contradictory receipt.

The fault configurations break staging visibility, isolation, rollback, the
halt fence, attribution, reply ordering, cancellation or continuity. Two witness
configurations require shared success and repair to be reachable.

## JournalPacking

[JournalPacking.tla](tla/JournalPacking.tla) explores arbitrary arrival orders
of six operations, including two same-phase retries, a two-ID range and
conflicts at each end of the range. It checks a FIFO prefix, a nonempty turn
for a waiting caller, isolation between phases, a bounded row count and a
frozen membership. Faults omit the tail of a range, ignore an overlap, skip
the blocked head, stall, enlarge a frozen group or exceed its budget. Two
witnesses require distinct phases to share a checkpoint and a partially
overlapping range to defer the rest of the queue.

[Group::take](../core/src/recovery/group.rs) applies those rules to admissions,
preflight, authorization, preparation failures, final observations and
[non-conflicting checkpoint proposals](finality.md#checkpointrace). A
later settlement can never revoke a grant **within the same commit**.
The model uses four slots. The [production limit](../core/src/recovery/policy.rs)
is 128 rows per turn, 64 rows per caller, with a 4 MiB packing target. A
single larger legal request runs alone. Kani checks the actual integer limits.
The [mixed-phase test](../core/src/recovery/group_tests.rs) holds the owner
at acknowledgement and inspects the two groups and their individual replies.

## JournalPeers

A journal turn first takes the longest eligible FIFO prefix of the
permit holder's queue. If space remains, it can include a prefix of the
next waiting chain in sorted order, wrapping at the end. Unscoped calls
stay separate. It never waits to fill a group. No other chain can displace
the first chain's work. A chain retains its own queue and lane whether or
not a peer can serve it.

[JournalPeers](tla/JournalPeers.tla) starts with arbitrary permutations and
prefixes of seven calls across three explicit chains and one unscoped queue.
It checks FIFO membership, the leader's full turn, at most one eligible
neighbor, use of remaining capacity, the row bound and ID isolation across
chains even in the same phase. The model checks four slots. The normal byte
limit and oversized singleton behavior are covered by the Rust size proof.
Two witnesses reach wraparound and sharing next to a blocked range.

[The implementation tests](../core/src/recovery/group_tests.rs) force a
shared multi-chain commit, disconnect a caller before acknowledgement and
check that the other reply and both admissions survive. Scope is for
scheduling only. SQL still checks authoritative intent, replay ownership
and evidence. The [lane model](#journallanes) covers who obtains a turn,
and [JournalGroup](#journalgroup) covers its durability.

## EoaDispatch

[The EVM worker](../executors/src/eoa/worker/send.rs) reserves the entire
signed batch in Redis. Initial sends and [crash recovery](../executors/src/eoa/worker/mod.rs)
use the same ordered producer. A free slot can process up to 64 wires on an
initial send. Recovery probes receipts for **one group at a time** with
at most 32 wires per group. Earlier sends can
finish during the read. A matching transaction hash, block number and block
hash permit a return to polling without a new send or submission event.
This includes a mined revert. Uncertain observations require the original
signed bytes. A terminal journal record restores its recorded winner separately.

The worker checks wallet ownership on both sides of each ordered journal
grant, after any receipt reads. Only then may the group send or return
receipt hits for projection. A known refusal suppresses buffered work that
has yet to start. Outstanding RPCs drain. Cancellation or a failed grant
leaves the batch reserved. Losing ownership after the last check cannot
retract a network call. Applying results still requires a fenced Redis write.

[Three Kani proofs](rust/src/lib.rs) import [the production decisions](../executors/src/eoa/worker/dispatch.rs).

- Gas estimation and signing can use the full preparation limit independently
  of the broadcast limit. Out-of-range settings are rejected. Legacy NOOPs
  run in nonce order and stop at the first error. The NOOP loop is tested
  with a lost response and exact replay in the real worker.
  [A blocked gas lookup](eoa.md#broadcast-concurrency-correspondence) tests
  the connection to the async worker.
- For each RPC limit from 1 to 128 the producer uses the minimum number of
  group slots. First sends need one or two slots of up to 64 wires. Recovery
  needs one to four slots of up to 32. The proof checks the actual journal
  bound for one caller and the separate receipt cap.
  Rounding leaves fewer unused RPC slots than groups. Rounding up the group
  width instead must produce a counterexample.
- An acknowledgement requires equality of all 32 bytes of the local and
  returned transaction hashes. An RPC error must propagate unchanged.
  Mutations compare only one byte or accept a missing response. The digest
  computation and JSON decoder are outside this proof.

[EoaDispatch.tla](tla/EoaDispatch.tla) uses two slots, two pairs of wires and
a final singleton. Each probe can identify any subset as already included.
Each actual send can receive its own hash, a foreign hash or no valid reply.
The model checks durable grants, ownership, bounded work, suppression, full
result collection, skipping included wires and the exact set of submission
events eligible for publication. Faults also try using a pre-probe lease,
announcing a receipt as a send and accepting another transaction's hash.
Witnesses exercise a lost lease during a read, overlapping work, draining a
failed batch, mixed receipt hits and mixed RPC replies. The transport,
post-dispatch Redis transaction and eventual delivery are separate concerns.

[Real dispatch tests](../executors/src/eoa/worker/send_dispatch_tests.rs)
hold HTTP replies across Redis owner changes, exchange two valid hashes,
verify the exact bytes on retry, inject partial or foreign receipts and
check webhook counts. A 65-wire recovery starting before the first grant
must create exactly three durable checkpoints for groups of 32, 32 and 1.
At 128 send slots a fresh 129-wire batch grants 64, 64 and 1. HTTP failures
on either side of the first boundary and on the last wire must stay in
the original positions. A takeover while the first 64 calls are held with
a send limit of 64 blocks the final wire without recycling any nonce.

The [observer](EoaDispatchObservations.tla) projects each completed batch to
four sets of input positions. Receipt hits and matching RPC responses are
the inputs. Outgoing wires and eligible acknowledgements are the outputs.
[Replay](replay.py) checks all 243 combinations over five transactions.
The [Rust receiver test](../executors/src/eoa/worker/dispatch_observations.rs)
runs them twice on recovery, using RPC errors and foreign valid hashes for
uncertain outcomes. Both variants also run the 32 cases with no prior
receipt on the initial path. Those 550 executions make 2,430 receipt reads
and 1,940 signed submissions to a loopback receiver. The test verifies each
wire against SQLite and Redis, compares all five results in order and stops
before applying them. It reuses the reservations to exercise repeated
authorization. This projection checks completed results, using groups of
2, 2 and 1 with one slot. It omits timing, overlap and cancelled schedules.

## HealthSnapshot

[HealthSnapshot.tla](tla/HealthSnapshot.tla) covers three probes, overlapping
arrivals, loss of Redis, disconnection, and shutdown. A positive reply belongs
to a successful check that **started after the probe arrived**. [The owner](../core/src/recovery/health.rs)
swaps out the subscription channel before reading either store. A standalone
probe, reader or writer can own that fresh observation. A new writer can
also serve a second generation of probes by freezing them before the SQL
acknowledgement revalidates control, halt and pending state. The result waits
for both the FULL commit and the following Redis primary/run/marker check.
A pending repair retains its original single generation. Callers that
arrive during repair cannot subscribe to the old result. There is no TTL. Lane,
capacity and owned-operation guards retain their original ordering. A waiter
can leave before registration. The owner must finish repair even if its client
disconnects. Tests in [projection_tests.rs](../core/src/recovery/projection_tests.rs)
park a real pending repair at acknowledgement, delete the marker after that
read, and check both generations. The model abstracts scheduling and storage
operations. It does not verify Tokio, the watch implementation or Redis itself.

## EoaWake

[EoaWake.tla](tla/EoaWake.tla) covers three immutable IDs on one wallet. It
explores both orders of admission and completion, retries, worker reuse,
lease expiry and a late acknowledgement. In [admission.rs](../executors/src/eoa/store/admission.rs)
one Redis script checks types and scheduling state, inserts the request if new,
registers its queue, and schedules at most one wallet job. In
[COMPLETE_DRAIN](../twmq/src/lib.rs), inside the lease-watched EXEC, a worker
that observed an empty queue checks it again before retiring the Active ID.
An arrival before EXEC keeps deduplication and requeues at the tail. An arrival
after EXEC creates a fresh job. This guarantees scheduling, subject to an intact
projection and a functioning worker. It makes no claim about time to inclusion.

A successful worker can also have **only submitted work** left. In that
case an ordinary one-second receipt wait is interruptible. [The scheduling
rule](../executors/src/eoa/worker/dispatch.rs) excludes unsigned or recovering
work, delegated two-second polls and all other delay lengths. The handler
opts in only for a successful cycle with work remaining. RPC errors, funding
failures and other backoff paths cannot opt in.

The [retry script](../twmq/src/requeue.rs) checks the pending sorted set
before releasing the lease. A racing arrival already present makes the
timer due now. Otherwise the script marks this delay as interruptible.
The first fresh admission makes the existing timer eligible with `ZADD XX`
and clears the mark. An exact request retry cannot do that. Normal promotion
still checks cancellation, rejoins at the tail and needs a new lease. Earlier
eligibility never bypasses a nonce, network or signed-attempt check.

The model treats idle and backoff choices as inputs. The Rust proof checks
the idle predicate. Four fault cases miss work before or after the retry
commit, shorten a backoff or allow a duplicate to shorten the wait. The
advance witness exercises a successful interruption. The queue clock model
checks the unchanged deadline between authorized adjustments.

[Redis tests](../executors/src/eoa/store/tests.rs) pause at the last empty read,
race 16 retries, and exercise a fresh generation. They force an hour-long
test timer on both sides of the retry commit and check that protected waits
keep their exact deadline. [Lease tests](../twmq/src/lease_tests.rs)
expire a worker and replay stale and duplicate completions. Faults in the model
drop a wakeup, duplicate a job, skip lease protection, forget deduplication,
publish a partial registry, or revive completed work. Witnesses require both
reawakening and reuse. Redis command errors, administrative mutation, eviction
and out-of-memory behavior lie outside the successful atomic script abstraction.
The admission script checks key types before the first write. The independent
journal and offline queue rebuild remain necessary for projection loss.

### Replay wallet admissions

The [observer](EoaWakeObservations.tla) evaluates all three IDs at each
reachable state. Repeated requests matter even when the transition leaves
the state unchanged. The [table](wake-observations.json) encodes the sets
of seen and pending IDs as three-bit masks. Each row lists the two masks
and the wallet state, the ID presented, and the three resulting fields.
The model has **605 states**, **86 distinct admission inputs** before
choosing the ID, and **258 decisions**.

The [Redis replay](../executors/src/eoa/store/wake_observations.rs) exercises
the admission script for all 258 decisions. A ready wallet can already be
queued or have a timer due for promotion. An elapsed interruptible timer
is possible while the pending set is empty. Testing those representations
gives **357 executions**. Each checks request contents, status, registry,
pending IDs, job ownership and timer changes. The fixture sets up the
keys read by admission. Separate worker tests exercise leases and the
transitions that create those inputs.

## SqlDispatch

[SqlDispatch.tla](tla/SqlDispatch.tla) models two registered operations and
one independent reader, two dispatch permits and one SQL connection. It
distinguishes waiting for a permit, submission to the blocking executor,
entering SQLite, cancellation and completion. A closing owner rejects new
mutations. Shutdown waits for registered work. A read outside that barrier
can finish later while retaining the file lock.

[The journal](../core/src/recovery.rs) places an eight-permit semaphore
before `spawn_blocking`. A permit limits submitted or executing database
closures, including closures queued at the SQL mutex. It does not authorize
a write or increase SQLite write concurrency. Ownership of the permit and
a reference to the file lock move into the closure. An abandoned synchronous
read can finish without freeing either prematurely. The
[detached-query regression](../core/src/recovery/cancellation_tests.rs)
holds seven slots, abandons the eighth caller while its closure is blocked
and checks that a ninth call waits for the closure to exit.

For this finite population, weak fairness of each enabled step and drain
imply eventual completion or cancellation, including after detach. This
assumes SQL and its executor can make progress. The stuck-query fault
violates that condition. Other faults release a permit or file lock early,
exceed the limit, enter SQL concurrently, discard an owned operation, accept
a late registration or finish draining early. Witnesses require saturation,
detached work, a reader outside the barrier and an owned operation finishing
after caller loss. The model abstracts a single closure per operation. Thread
scheduling, non-returning I/O, file-lock semantics and the production permit
count are outside its bounds.

## JournalLanes

The [scheduler](../core/src/recovery/fairness.rs) lets a chain hold at most
one place at the journal mutex, including the current owner. A flooded chain
can accumulate local waiters. Once a peer reaches the global queue, a new
turn from that chain must wait behind the peer. A turn can serve multiple
callers. This limits turns, with no guarantee of equal transaction rates.

[JournalLanes](tla/JournalLanes.tla) runs four reusable callers. Two share
one EVM chain. A second EVM chain competes for one dedicated slot, scaled
down from 32. The fourth caller uses an independent Solana lane. A live lane
reference includes pending acquires. An overflow chain keeps sharing the
fallback until all overflow references leave, even if a dedicated slot
becomes idle in the meantime.

The model checks that every caller stays accounted for, live slots cannot
be evicted, one chain cannot split across lanes or have two contenders,
and no EVM chain starts two turns while Solana waits in the global queue.
A non-owner may withdraw, for example after a peer services its request.
Completion of each call assumes FIFO primitives, weakly fair progress for
each caller and eventual release by each owner. The witnesses reach a full
backlog, idle-slot reuse, overflow waiters pinned despite a free slot, and
two distinct EVM turns before Solana.

The model abstracts scheduling between lookup and enqueue, reference
counting, the unscoped health lane, the number of operations per turn and
wall-clock time. Rust tests also exercise actual Tokio cancellation, task-local
scope transfer, the 32-slot limit and separate unscoped health capacity.
