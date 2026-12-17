# How an EVM sender runs

One queue job drains work for a particular sender and chain. A pool adds
independent sender jobs. An EOA still has a single nonce sequence on each
network. Keep all writes from that sender under the same journal owner.

1. **Reserve intent.** The journal compares the ID and canonical payload,
   including the public signer reference. A duplicate cannot overwrite it.
   [Admission](../../formal/admission.md) projects pending work and schedules
   the wallet atomically in Redis. If a new item arrives while the worker
   retires, [the completion check](../../formal/group-commit.md#eoawake)
   leaves the wallet scheduled.
2. **Reconcile.** Each turn checks a configured provider's [network identity](../../formal/pools.md#poolnetwork),
   verifies wallet ownership and recovers borrowed work. A missing or
   mismatched [request record](../../formal/eoa.md#eoahydration) leaves
   the reservation in place. The operator must reconcile that wallet.
   For each retained group, Engine checks receipts before requesting a
   fresh journal grant. A matching mined receipt resumes polling without
   another broadcast or submission event. Other observations permit only
   an authorized retry of the exact signed bytes.
   Engine compares the chain count with its observed high-water mark.
   A missing receipt or a temporarily lower count does not release that nonce.
   [Gap recovery](eoa-gap-recovery.md) uses the retained signed bytes.
3. **Prepare.** The worker computes the [remaining nonce budget](../../formal/nonce-allocator.md)
   and prepares independent requests concurrently. A signing or gas estimation
   failure can become a durable [unsigned failure](../../formal/eoa-preparation-failure.md)
   only before any broadcast attempt. A transient error preserves the unsigned
   suffix for another turn.
4. **Reserve nonces and authorize sends.** A [Redis script](../../formal/eoa.md#eoaclaim)
   checks ownership, membership and the cursor or recycled nonces, then moves
   prepared jobs to borrowed state.
   Each [ordered dispatch group](../../formal/group-commit.md#eoadispatch)
   validates its signatures and replay keys in the journal. Permission follows
   the durable checkpoint acknowledgement and fresh ownership check. Network
   replies may arrive in a different order. Only the exact local transaction
   hash counts as a submission acknowledgement. A different hash or a lost
   reply leaves the signed attempt available for reconciliation.
5. **Track attempts.** Submitted hashes remain associated with their nonce.
   Replacements must retain the original intent and obey the [fee rules](eoa-fee-recovery.md).
   The chain can choose an earlier attempt as the winner.
6. **Settle.** The worker checks receipt identity, explicit execution status
   and [canonical finality](finality-and-recovery.md). Within a poll it can
   share evidence for the same block number and hash. Each transaction still
   needs its own matching receipt, replay key and recorded attempt. A
   [mined revert](eoa-execution-status.md) consumes a nonce just like success.
   Final evidence precedes queue cleanup. Contradictory terminal evidence
   stops the authority for investigation.

## Capacity per sender and chain

| Limit | What it controls |
| --- | --- |
| 25,000 waiting requests | Intake rejects more unsigned work when the pending queue is full. |
| In-flight nonce window, default 50 | Allocations pause when too many nonces are ahead of the observed chain count. Match this to the RPC's per-sender queue. |
| Preparation concurrency | Bounds concurrent gas checks, builds and signatures. Defaults to 32 per worker. |
| Broadcast concurrency | Caps simultaneous send calls per wallet across all groups. Each grant covers up to 64 calls on first send and 32 on recovery. |
| 100,000 retained attempts | New allocation stops at this budget if inclusion continues while finality stalls. Borrowed work and replacement hashes consume space too. |

The [store limits](../../executors/src/eoa/store/mod.rs) protect live
execution. They do not bound the size of the durable journal. Measure
signed attempts, physical inclusion and terminal results separately using
[the local benchmark](../performance.md).
