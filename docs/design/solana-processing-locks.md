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
the reply can burn credit. Subsequent updates refuse missing attempts,
changed wire, signature, blockhash or restoration mode, and decreasing
broadcast counts. Only explicit restoration can rebuild a missing retained
attempt. The last ownership check follows the journal permission and
precedes the RPC. Expiry after that check cannot retract an in-flight send.

## Compatibility and limits

Queue payloads, job IDs and journal schema do not change. Opaque, unknown-version
and legacy UUID locks carry no usable ownership evidence, so early takeover is
refused. Legacy locks retain their existing release/expiry behavior. Drain old
workers gracefully before upgrading where possible; a crash of an old worker
can still impose the old TTL. Never delete ambiguous locks to force progress or
sign a replacement for an expired transaction with an unknown outcome.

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
