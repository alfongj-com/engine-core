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
| Stage | [Group::take and execute](../core/src/recovery/group.rs) detach a same-chain FIFO prefix before checking continuity. SQLite savepoints see earlier accepted operations. Conflicts roll back only the submitting caller, including its full nonce range. A storage error rolls back the outer transaction and latches the gate. |
| Bind | [Broadcast::bind](../core/src/recovery/broadcast.rs) checks kind, exact canonical admission, replay ownership, chain halt and persisted attempt. Solana permits only the original wire. EVM replacements still share one nonce. [Executor validation](../executors/src/recovery.rs) checks the signed payload before the journal grant. |
| Commit, publish, observe, acknowledge and recheck | Changed groups produce one pending update through the [existing checkpoint protocol](disaster-recovery.md). The reply senders stay with the owner until completion. An exact retry can skip writes only after a fresh health check. |
| TerminalConflict | [Receipt attribution](../core/src/recovery/terminal.rs) checks replay key and hash in the authority transaction. An unrelated EOA receipt remains submitted. Contradictory matching evidence commits a durable halt, preserving both witnesses and suppressing all grants in the group. |
| Disconnect and restart | Owned work retains its admission permit and drain registration. [Tests](../core/src/recovery/group_tests.rs) cancel the caller, force an SQL abort and kill the process at the authority commit, Redis publish, acknowledgement and recheck boundaries. |

The fault configurations break staging visibility, isolation, rollback, the
halt fence, attribution, reply ordering, cancellation or continuity. Two witness
configurations require shared success and repair to be reachable. Separate
queues prevent a terminal decision from revoking a grant in its own group.
The production packing targets are 64 rows and 4 MiB. A single larger legal
request runs alone. The EVM producer authorizes at most 32 contiguous borrowed
transactions per range. It checks wallet ownership before and after the range
and at every later dispatch slot. A transport loss retains the entire signed
reservation. No assumption is made that every authorized wire reached a node.

## HealthSnapshot

[HealthSnapshot.tla](tla/HealthSnapshot.tla) covers three probes, overlapping
arrivals, loss of Redis, disconnection, and shutdown. A positive reply belongs
to a successful check that **started after the probe arrived**. [The owner](../core/src/recovery/health.rs)
swaps out the subscription channel before reading either store. A standalone
probe, reader or writer can own that fresh observation. Callers that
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

[Redis tests](../executors/src/eoa/store/tests.rs) pause at the last empty read,
race 16 retries, and exercise a fresh generation. [Lease tests](../twmq/src/lease_tests.rs)
expire a worker and replay stale and duplicate completions. Faults in the model
drop a wakeup, duplicate a job, skip lease protection, forget deduplication,
publish a partial registry, or revive completed work. Witnesses require both
reawakening and reuse. Redis command errors, administrative mutation, eviction
and out-of-memory behavior lie outside the successful atomic script abstraction.
The admission script checks key types before the first write. The independent
journal and offline queue rebuild remain necessary for projection loss.
