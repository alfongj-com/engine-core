# Solana processing-lock recovery

## Problem

Solana jobs have a fixed queue lease and a separate 120-second processing
lock. After Engine dies, the queue can reassign a job before that lock expires.
A signed transaction can expire while its replacement worker waits. A local
three-chain crash run reproduced this delay and parked an unknown outcome.

## Ownership rule

New processing locks store a random lock token and the queue metadata key,
lease key and lease token. A queue owner is live only when **both** the metadata
token matches and its expiring lease key exists.

One Redis Lua operation checks the claimant and prior owner before replacing a
lock. It refuses a dead claimant and a live prior owner. It can replace a known
owner record immediately after the prior queue lease is lost. Concurrent
claimants compete in that same operation. Only one wins. On a successful
queue claim the same script reads the attempt and removes its legacy TTL.
The job ID must equal the transaction ID. The Rust storage methods reject
locks belonging to any other transaction or namespace.

After the claim, Engine checks journal continuity and reads the admission
once. It compares the full payload, quarantine state and signature binding
before choosing an action or obtaining an RPC client. A missing or changed
admission parks the job without spending a reconciliation check. The earlier
claim can only protect a retained attempt from expiry and acquire a temporary
processing lock. [The decision table](../../formal/solana.md#resolve-a-claim)
distinguishes an empty projection from missing authority.

Attempt reads, writes and the final pre-RPC ownership check require the exact
processing-lock value and a live queue lease. A stale worker cannot update the
replacement's attempt or remove its lock. Release remains compare-and-delete.
The journal controls broadcast permission and retains the exact signed wire.
The first projection charges its first broadcast with the insert. Losing
the reply can burn credit. Only explicit restoration can rebuild a missing
retained attempt. The last ownership check follows the journal permission
and precedes the RPC. Expiry after that check cannot retract an in-flight send.

## Updating the retained attempt

The [worker](../../executors/src/solana_executor/worker.rs) keeps the snapshot
from its claim. [Storage](../../executors/src/solana_executor/storage.rs)
validates the proposed change in Rust. Redis checks both ownership and the
**exact old bytes** in the same script that writes the new record. A stale
writer cannot overwrite a peer that already spent a credit, even if the two
writers share a lock. A lost reply never counts as a new dispatch grant.

- Identity fields stay fixed, including the wire, signature, blockhash,
  validity height, first submission time, attempt number and restoration mode.
- A reconciliation update keeps both broadcast fields and advances the
  check count by at most one. Only explicit resume can reset checks.
- A send keeps the check count, advances the broadcast count and records
  the send time. A clock going backward or a missing timestamp on a
  previously charged record prevents dispatch. The minimum gap is two
  seconds. Original sends advance one at a time. Restored attempts can
  catch up to a later cumulative journal grant when a previous write was
  lost. Both counters have a limit of 20 broadcast rounds in their respective modes.
  [Direct copies](../solana-delivery.md) share the round and require another
  ownership check after preflight.

The ordinary update takes one Redis call. On a known comparison miss, Rust
can recognize an equivalent legacy record with omitted defaults or a
different field order. It retries once using the observed raw bytes, with
the same ownership and version checks. Malformed records, unknown fields
or changed values fail closed. Retain the matching reader and drain before
downgrading. A newer record can require a newer reader.

## Compatibility and limits

Queue payloads, job IDs and journal schema do not change. Opaque, unknown-version
and legacy UUID locks carry no usable ownership evidence, so early takeover is
refused. Legacy locks retain their existing release/expiry behavior. Drain old
workers gracefully before upgrading where possible; a crash of an old worker
can still impose the old TTL. Never delete ambiguous locks to force progress or
sign a replacement for an expired transaction with an unknown outcome.

After a server restart, [worker generations](../../formal/queue.md#workergeneration)
allow the first new queue poll to retire a tagged lease from the same
deployment and recovery epoch. That invalidates the old queue token.
The processing lock can then be reclaimed by the usual ownership check.
Legacy queue leases still have to expire. An old worker that lost its
lease in a running process receives no special authority.

The queue sets the lease TTL on pop and does not renew it. Keep
`queue.lease_duration_seconds` above the worker's 90-second processing deadline
with time for journal writes and fenced completion; the server default is 600
seconds. A shorter lease can expire while the original worker is alive. Its
stale writes/completion are refused, and only a live replacement can reconcile
the retained attempt; this prevents stale ownership but may delay progress.

A long queue lease, Redis outage or slow restart can still exceed Solana's
blockhash validity window. This is no deadline guarantee. Redis is the existing
single-instance queue authority; this does not add Redis Cluster or multi-host
journal support.

## Verification

[SolanaAttemptCAS](../../formal/tla/SolanaAttemptCAS.tla) explores two
operations with one owner, two encodings, loss of ownership and projection
deletion. It checks the first and fallback compares. The fault runs skip
the initial compare, weaken legacy equality, omit the second compare,
ignore lease loss or recreate missing data. Witnesses reach a successful
normalization and a losing retry after a competing write.

[Kani](../../formal/rust/src/lib.rs) checks the [production counter rule](../../executors/src/solana_executor/counters.rs)
for every pair of 32-bit counts and 64-bit timestamps, both modes and
explicit resume. The proof uses wider arithmetic for the reference.
The model treats encoding and time abstractly. [Redis tests](../../executors/src/solana_executor/projection_tests.rs)
cover neighboring integers above the Lua exact range, illegal edits, a
lost response, overlapping updates, changed versions and legacy decoding.

Real-Redis regressions cover immediate takeover after lease expiry, mismatched
metadata, stale attempt writes, concurrent claimants, stale release and legacy
lock refusal. Tests also exercise unrelated owners, the combined read,
corrupt attempt types, immutable bytes, deletion and counter regression.
[SolanaProcessingLease](../../formal/tla/SolanaProcessingLease.tla) models two
claimants, one record, an unrelated target, projection loss and a small debit
counter. Faults exercise stale mutation, live-owner theft, wrong-ID access,
wire substitution, credit refund, accidental resurrection and missing
pre-dispatch verification. Witnesses require takeover and sending to be
reachable. The finite model abstracts Redis's atomic scripts and does
not prove Lua parsing, timing, RPC behavior or whole-service correctness. Those
remain regression and process-test obligations.
