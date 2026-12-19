# Solana recovery model

[Adaptive landing](solana-landing.md) covers pre-signing quotes, the cap on
signed budgets and feedback after inclusion. The recovery rules below apply
to every fee policy.

## Before signing

[SolanaPreparation](tla/SolanaPreparation.tla) covers two input forms, the packet
and durable nonce checks, key loss and restoration, a crash before the first
durable decision and projection while RPC is offline. It abstracts a matching
key and a valid recent blockhash as booleans. The runtime checks the compiled
transaction including every signature slot, the memo and compute budget.
Fresh packets are limited to 1,232 bytes. Previously retained bytes keep the
16 KiB decoder limit and can never be replaced by a fresh signature.

A missing or changed pinned payer parks unsigned work. Restore the original
key file before restarting with active fixed-payer admissions. Delivery count
alone cannot turn an outage into a durable refusal. The serialized blockhash
visibility retry limit still applies. After a durable refusal, projecting the
decision requires no cluster call.

## Signed identity

The [finite model](tla/SolanaRecovery.tla) checks signed identity, ownership,
receipt evidence and [conditional progress](#conditional-progress). It is
a hand-written abstraction. The [source map](source-map.json) records the
reviewed implementation files. Earlier evidence applies to the revisions
it names. The checks need no paid RPCs or public-chain transactions.

## Contract

For one admitted intent, persist its signed transaction before dispatch, retain it while the outcome is unknown, and retransmit only that identity. A missing history response—even after blockhash expiry—is insufficient evidence to sign again. A terminal queue commit needs the current queue lease and finalized execution evidence. The runtime now enforces that floor even for an existing request that selected confirmed.

[`SolanaRecovery.tla`](tla/SolanaRecovery.tla) checks that contract for the **finalized** commitment. Each identity represents the entire immutable signed wire message, signature, and associated blockhash. Two identities deliberately permit the model to discover two executions of the same business intent.

## State and implementation mapping

The ledger and Engine's knowledge are separate. `Execute` and `Finalize` change `chain` without consulting worker observations. `Observe` can return absent history or an error even after execution/finality, or a visible status below the requested commitment. This includes stale history after a previously visible transaction. `effects` records successfully executed identities, not HTTP acknowledgments or queue completions.

| Model actions | Current implementation |
| --- | --- |
| `Claim`, `ExpireQueueLease`, `CommitTerminal` | [TWMQ queue claims/completion](../twmq/src/lib.rs), [isolated WATCH/EXEC lease check](../twmq/src/transaction.rs) |
| `Lock`, `LoadAttempt`, `Persist`, `ExpireStorageLease` | [Storage token checks, SET NX, persistent attempts](../executors/src/solana_executor/storage.rs) |
| `PrepareSend`, `Send` | [`broadcast_attempt`](../executors/src/solana_executor/worker.rs): durable broadcast counter, signature/blockhash/wire verification, `maxRetries=0` |
| `BeginCheck`, `Observe`, `Decide`, `Validity` | [Worker](../executors/src/solana_executor/worker.rs) functions `reconcile_existing_attempt` and `reconcile_status`, with [Rust proofs](finality.md#production-decisions) for history, commitment, receipt matching, expiry, second history read |
| `ReleaseForCommit`, `CommitTerminal` | Worker `process`, `on_success`, `on_fail`: storage release before fenced queue completion; cleanup and terminal admission update in that commit |
| `Park`, `Cancel`, `Resume` | Retain unknown attempts and active admission protection; explicit lock-protected `resume_reconciliation` resets read allowance without changing wire identity or lifetime send allowance |

Queue and storage leases are distinct. A worker can lose its queue lease while still holding storage ownership; its terminal commit must fail. The model also permits lease loss **after** the last send check and **before** HTTP dispatch. Redis fencing cannot undo an external request already in flight; identical signed bytes provide the relevant chain-side protection.

Successful send acknowledgments and lost/error responses are collapsed into the same unknown execution state because all those paths require later reconciliation. The network may never execute a dispatched transaction, or may execute it later, including after Engine crashes. `Crash` removes volatile worker state while preserving Redis and chain state.

## Scheduling a confirmed transaction

The [worker](../executors/src/solana_executor/worker.rs) keeps the configured
base interval after an accepted send and on a processed status. Only a
provisional `confirmed` status with a count can delay the next check. The
[scheduling rule](../executors/src/solana_executor/finality.rs) estimates the
remaining time using a target of 34 confirmations and 500 ms per confirmation.
It preserves half seconds, caps the hint at 16 seconds and takes the larger
of the hint and the configured interval. These numbers tune RPC demand.
They have no role in deciding success, failure, expiry or finality.

A stale report can delay a subsequent observation, including discovery that
an earlier inclusion disappeared. An absent signature still takes the usual
recovery path. Only finalized status and a matching receipt can settle.
The accounting for one poll, the retained wire and the send budget stay
the same. The model allows arbitrary gaps between observations.

[Kani](rust/src/lib.rs) checks the production function for every optional
count and valid base duration, including subsecond values and overflow
boundaries. Negative controls change the cap, ignore the floor or shift
the progress estimate. A [Redis and RPC test](../executors/src/solana_executor/recovery_tests.rs)
checks five provisional reports followed by a finalized receipt. The
scheduled delay is a request to the queue. Actual wake time and provider
behavior remain outside the proof.

## Operator receipt checks

[ReceiptProbe](tla/ReceiptProbe.tla) explores one request to check a pooled
Solana receipt, a concurrent terminal write and loss of continuity. It
distinguishes an exhausted polling allowance from a quarantined admission.
Only a live, bound Solana intent in the named pool is eligible for an RPC.
The request must name its exact signature. An already settled request
returns its original status.

The [handler](../server/src/http/routes/pools.rs) authenticates the operator
and checks the [public status](pools.md#poolstatus). The [executor](../executors/src/solana_executor/receipt_check.rs)
checks the captured ID, payer and binding. It loads the retained wire via a
[non-authorizing journal read](../core/src/recovery/solana_projection.rs),
uses the restoration path's signature and message checks and calls the
ordinary worker's receipt verifier. Only the existing terminal transition
can write an outcome. The request does not invoke the send path or change
queue counters. Only the queue owner can clean up its projection.

The model checks eligibility, continuity, no new sends or credit resets,
preservation of the first witness and a durable halt on contradiction. The
fault configurations weaken each obligation. Three witnesses require a
spent attempt to settle, a racing revert to survive a conflicting result
and matching observations to coexist.

The [HTTP test](../server/tests/receipt_probe/mod.rs) exercises those races
with a real journal, Redis and a loopback RPC. It uses locally signed
transactions, checks the RPC method, identity and commitment, and inspects
an exhausted Redis attempt after each observation. It holds four provider
responses, disconnects a client, checks that a fifth request fails fast
and releases the responses to verify that the abandoned check completes.
Timeout and cancellation behavior are integration test obligations. The [status replay](pools.md#replay-the-status-api)
also checks eligibility for each projected public reply. The model abstracts
authentication, signature verification, parsing and the journal protocol.
It assumes trustworthy finality evidence and permits a worker to settle
between checks. It makes no guarantee of eventual receipt availability.

## Resolve a claim

The worker checks the queue ID, then acquires the processing lock and
captures the Redis attempt together. A fresh journal check after takeover
can see a binding made by an earlier owner. Before the first RPC, the
server requires a matching, non-quarantined admission. An absent row or a
changed request grants no action.

| Journal | Redis | Action |
| --- | --- | --- |
| Live, unbound | Empty | Prepare an initial attempt |
| Terminal, unbound | Empty | Return the durable preparation refusal |
| Live or terminal, unbound | Present | Park and retain the conflicting record |
| Live or terminal, bound | Empty | Restore and validate the journal wire |
| Live or terminal, bound | Same network and signature | Reconcile the captured attempt |
| Live or terminal, bound | Different identity | Park and retain the conflicting record |

The [Rust proof](rust/src/lib.rs) imports the production [decision](../executors/src/solana_executor/claim.rs).
It checks which cases permit preparation, when a conflict must park, and
which exact key, attempt, owner and terminal bit each action carries.
Symbolic labels stand for these identities. The proof assumes correct
serialization and key extraction. It separately checks embedded operation
without an installed journal. The server always installs its journal.

[Worker tests](../executors/src/solana_executor/recovery_tests.rs) use SQLite
and Redis to check missing and changed admissions, substitutions and recovery.
The selected action grants no network permission. The worker still needs
the journal's broadcast decision and a live lock for each dispatch.

## Invariants

| Invariant | Property checked |
| --- | --- |
| `EverySendDurable` | Each dispatch had persisted that exact identity previously. Historical evidence is recorded at dispatch; later cleanup cannot hide an unsafe send. |
| `EverySendReserved` | Dispatch count never exceeds reservations recorded before I/O. |
| `LifetimeSendLimit` | Total reservations and dispatches stay within the intent's lifetime broadcast allowance, including crashes and explicit resume. |
| `ImmutableSignedIdentity` | One intent never dispatches multiple signed identities. |
| `AtMostOneEffect` | At most one identity executes the business effect, regardless of observer knowledge. |
| `TerminalCommitOwned` | Every terminal commit held the current queue token at its linearization point. |
| `UnresolvedEvidenceRetained` | Once dispatched, an active/unknown admission retains its signed attempt, including cancellation and parking. |
| `TerminalHasChainProof` | Terminal success/failure agrees with the separately modeled finalized ledger outcome. |
| `TerminalCleanupAtomic` | Redis terminal admission, queue result, and attempt removal move together. The separate authoritative terminal proof is committed before this Redis transition, and can survive an interrupted cleanup. |

`TypeOK` also checks bounded counters and state domains. Permanent RPC
failure, absent history, exhausted allowance or cancellation can prevent
terminal settlement indefinitely.

## Configurations and expected outcomes

The main configuration uses two workers, two possible signed identities, three lease generations, two broadcasts, two reconciliation rounds, and four possible dispatches. The budget configuration uses four lease generations and one broadcast and one reconciliation round so parking, explicit resume, and retained send limits fit within the finite search. A separate configuration checks the **actual 20-broadcast limit**, with one stable worker/identity, 22 lease generations, 21 reconciliation rounds, and room for 21 dispatches. Its reachability witness must reach the twentieth dispatch; the safety run must still forbid a twenty-first reservation. That targeted limit check disables crashes, lease expiry, cancellation and operator resume (`ExploreInterruptions=FALSE`); the smaller models exhaustively explore those interruptions. The production read limit of 500 remains abstracted. These finite checks do not prove arbitrary worker counts or unbounded executions.

| Configuration | Expected result |
| --- | --- |
| [`SolanaRecovery.cfg`](tla/SolanaRecovery.cfg) | All invariants pass |
| [`SolanaRecoveryBudget.cfg`](tla/SolanaRecoveryBudget.cfg) | All invariants pass with smaller allowances and more lease generations |
| [`SolanaRecoveryRounds.cfg`](tla/SolanaRecoveryRounds.cfg) | Stable owner, two reconciliation rounds and two sends, plus an exhausted claim for the worker replay |
| [`SolanaRecoveryLimit20.cfg`](tla/SolanaRecoveryLimit20.cfg) | All invariants pass at the production broadcast limit |
| [`SolanaRecoveryLimit20Witness.cfg`](tla/SolanaRecoveryLimit20Witness.cfg) | `BroadcastLimitWitnessNotReached` fails, proving the twentieth dispatch is reachable; this is a coverage witness, not a safety defect |
| [`SolanaRecoveryRefreshFault.cfg`](tla/SolanaRecoveryRefreshFault.cfg) | `AtMostOneEffect` fails: old identity executes, expires, history is absent, refreshed identity executes again |
| [`SolanaRecoveryPersistFault.cfg`](tla/SolanaRecoveryPersistFault.cfg) | `EverySendDurable` fails at the first unpersisted dispatch |
| [`SolanaRecoveryLeaseFault.cfg`](tla/SolanaRecoveryLeaseFault.cfg) | `TerminalCommitOwned` fails after lease expiry and stale completion |
| [`SolanaRecoveryProviderBoundary.cfg`](tla/SolanaRecoveryProviderBoundary.cfg) | `TerminalHasChainProof` fails when a provider invents terminal evidence |
| [`SolanaRecoveryRedisBoundary.cfg`](tla/SolanaRecoveryRedisBoundary.cfg) | `UnresolvedEvidenceRetained` fails when Redis loses a submitted attempt |
| [`SolanaRecoveryReorgBoundary.cfg`](tla/SolanaRecoveryReorgBoundary.cfg) | `TerminalHasChainProof` fails if assumed-final state can be reversed |

See `formal/results/report.json` after a run for state counts with the
current model. Each round spends its check before the first history request.
The send-limit case explores a stable worker. The smaller, separate cases
include interruptions.

The three fault configurations intentionally select the named invariant: the refresh mutant is allowed to progress beyond identity change so TLC demonstrates a **second actual effect**, rather than stopping at the earlier signature change. Expected-negative boundary configurations document assumptions, not newly discovered implementation failures. A parser error, timeout, arbitrary invariant failure, or incomplete state search is not an expected pass.

Run from `formal/tla` using the repository's pinned TLC jar and Java runtime:

```sh
java -XX:+UseParallelGC -Xmx2g -cp "$TLA_JAR" tlc2.TLC \
  -workers 1 -cleanup -metadir /tmp/solana-model-states \
  -config SolanaRecovery.cfg SolanaRecovery.tla
```

Substitute each configuration above; negative runs must identify its exact expected invariant. `CHECK_DEADLOCK FALSE` is deliberate: finite resource exhaustion and terminal/parked states are allowed, and the specification includes stuttering. It does not disable invariant checking.

## Conditional progress

A parked transaction still has an unknown outcome. It retains its original
signature. The model checks two separate questions about a **signed** job.

- **Will the worker reach a decision about the next step?** The
  [disposition check](tla/SolanaRecovery_progress_disposition.cfg) allows
  every status read to fail and the chain to stay silent forever. With
  weak fairness for worker steps, the job eventually reaches either a
  terminal result or a park decision. Parking represents deferral for
  investigation or a later check. It does not assert that all retries end.
- **Will available proof produce a terminal result?** The
  [settlement check](tla/SolanaRecovery_progress_final.cfg) additionally
  requires the RPC to supply complete final evidence when it exists.
  If the transaction is final while a budgeted check is still pending,
  during the first poll or during the second poll after expiry, the
  worker eventually records the outcome. Both success and failure count.

These runs use two workers, one job, two possible signed identities, up
to two sends and two read rounds. Four claims allow initial preparation,
both rounds and an extra claim to notice exhaustion. The
[restart check](tla/SolanaRecovery_progress_restart.cfg) adds one claim
and permits a single interruption on the first claim after signing.
The old queue and storage leases must eventually clear. TLC still finds
eventual disposition. This abstracts the [lease protocol](queue.md#workergeneration)
and assumes working storage, timeouts that return control, continued
scheduling and no cancellation or operator reset. It gives no time bound.

The counterexamples explain each limitation. A [starved worker](tla/SolanaRecovery_progress_starved.cfg)
can stall even at the park step. [Too few claims](tla/SolanaRecovery_progress_claims.cfg)
leave a pending job with no worker. An RPC can [hide a final execution](tla/SolanaRecovery_progress_lost.cfg).
Even with reliable evidence, [a crash during the last poll](tla/SolanaRecovery_progress_last.cfg)
can spend the last read before the worker receives the response. The next
worker parks without another lookup. A pool operator can request
[a fresh check of the same signature](#operator-receipt-checks).
Witnesses reach [finality on the last expiry read](tla/SolanaRecovery_progress_expire.cfg)
and [exhaustion with a valid blockhash](tla/SolanaRecovery_progress_park.cfg).

In a local process test, a proxy held a real finalized Agave reply after
the worker consumed its last round. Killing Engine at that point left
the signature unresolved on restart. The [operator check](../docs/signer-pools.md#check-a-parked-solana-signature)
then recovered the original receipt. The test seeded the counter at 499
with Engine stopped. It exercised the interruption and recovery at the
boundary, without running the first 499 rounds.

## Replay reconciliation rounds

Run `python3 formal/replay.py` from the repository root. TLC checks the
[stable-owner configuration](tla/SolanaRecoveryRounds.cfg) and a
[transition observer](SolanaObservations.tla) records completed rounds.
From 683 reachable states, there are 32 distinct combinations of starting
counters, ordered observations, next phase and ending counters. The runner
compares the full set to [the reviewed cases](solana-observations.json).
The model can see a transaction finalize, fail, remain provisional, or
disappear from history between polls.

The [Rust test](../executors/src/solana_executor/observations.rs) replays
each row with a signed wire, a real Redis attempt, the production
reconciliation code and a loopback JSON-RPC server. It maps the last two
modeled credits to the last two production credits in each budget. The
server inspects Redis before replying to every request, so saving a
reservation only after the network response would fail the test. The
replay checks the history flag, signature, slot and successful or failed
outcome, finalized validity reads, exact retransmitted bytes, remaining
credits and retention until queue completion.

A missing signature followed by finalized expiry needs a second history
read. That read belongs to the same round. Even the final check can
corroborate a late success or failure. Two missing replies leave the
attempt parked. A later claim with an exhausted budget makes no RPC.

This replay starts with a retained, nonterminal attempt. It isolates
reconciliation under a stable lock, with no competing workers, elapsed
send-spacing restriction or journal. [Journal replay](pools.md#replay-the-journal),
[restoration checks](retained-solana.md) and [lease tests](queue.md) cover
separate boundaries. The observer does not prove their composition,
arbitrary provider behavior or validator consensus.

## Assumptions and exclusions

- One admitted intent within its retention window. Admission fingerprint correctness, multiple intents/wallets, tombstone expiry and resubmission after retention are not modeled. Redis tombstones alone are not permanent idempotency guarantees; the current server's independent journal retains identity beyond those TTLs.
- Redis linearizes the fenced storage operations and atomic terminal transaction, and acknowledged recovery data survives. Partial Redis command errors, failover rollback, disk durability and replication are outside the positive model. The data-loss configuration demonstrates why that matters.
- A canonical ledger executes a signed identity at most once and does not execute it for the first time after expiry. The model verifies Engine does not create a second identity; it does not prove validator consensus or cryptography. Transaction failures may charge fees but do not count as successful business effects here.
- Honest terminal evidence and stable finality. History absence and stale below-commitment observations are already allowed; fabricated success/failure and reversal of finalized history are separate negative boundaries. The current durable executor cannot opt down to processed/confirmed terminal completion.
- Blockhash validity is a Boolean abstraction of `height > lastValidBlockHeight`; numerical off-by-one behavior remains covered by Rust tests. Serialization, signatures, malformed RPC responses, matching receipt fields and legacy records are validated by implementation tests, not expanded byte-for-byte in this state space. Durable nonce transactions are outside this model.
- Timeouts, two-second send spacing, lease durations, transport limits and performance are abstracted. Lease generations are unique within the finite run. Operator resume includes acquiring/releasing an available storage lock as one atomic action; it does not claim an exposed recovery API exists.

## Tests that connect the model to Rust

The existing [Redis/RPC recovery tests](../executors/src/solana_executor/recovery_tests.rs) provide implementation evidence for the modeled transitions:

- `persisted_before_send_crash_recovers_identical_bytes_without_signing`, `lost_response_and_already_processed_reconcile_one_signature`, and `response_timeout_retains_the_exact_attempt_for_recovery`.
- `landing_between_first_status_and_finalized_expiry_never_rebuilds`, `expiry_boundary_rebroadcasts_then_parks_without_re_signing`, `previously_visible_then_stale_absence_never_re_signs_or_erases_evidence`, and `visible_unfinalized_status_and_history_errors_cannot_trigger_replacement`.
- `reconciliation_budget_parks_without_rpc_and_explicit_resume_preserves_identity`, `lost_storage_lock_cannot_replace_or_resume_attempt`, and `terminal_cleanup_waits_for_commit_and_cancellation_retains_unknown_attempt`.
- `confirmed_revert_then_reorg_cannot_terminate_or_resign_a_legacy_confirmed_job`, `finalized_error_requires_matching_receipt_and_nonstale_context`, and `terminal_journal_resumes_cleanup_and_missing_projection_never_signs` connect the stronger completion floor and authoritative journal to recovery. The [DisasterRecovery model](disaster-recovery.md) separately models that authority; composition with this Redis protocol is not mechanically proved.

[Admission tests](../server/src/solana_admission_tests.rs) cover cancellation/pruning, fingerprint fences and aborted terminal commits. [The local validator harness](../scripts/local_solana_recovery.py) and [public Devnet crash report](https://github.com/alfongj-com/engine-core/blob/load-tests/docs/baselines/testnet-solana-crash.json) exercise actual signed-byte recovery. Those tests supplement the abstraction; they do not establish a machine-checked refinement from Rust to TLA+.

## Primary references

Accessed September 26, 2026:

- Solana [`sendTransaction`](https://solana.com/docs/rpc/http/sendtransaction): RPC acceptance does not establish execution; clients supply signed bytes.
- Solana [`getSignatureStatuses`](https://solana.com/docs/rpc/http/getsignaturestatuses): history lookup and per-signature confirmation status.
- Solana [confirmation and expiry](https://solana.com/developers/cookbook/transactions/confirmation), [`getLatestBlockhash`](https://solana.com/docs/rpc/http/getlatestblockhash): signed-message blockhash lifetime and returned validity height. Treating stale absence as insufficient replacement evidence is this implementation's conservative policy.
- TLA+ Toolbox [model checking and counterexample traces](https://tla.msr-inria.inria.fr/tlatoolbox/doc/model/executing-tlc.html).

## Independent reservation before the Redis projection

The throughput/security revision calls the independent journal before storing a
new Redis attempt, and again before transmission with an identical wire identity
(poll/send counters are excluded from that identity). A crash after SQL commit
but before Redis storage retains the signature binding. Missing Redis state can
now be restored from that exact retained wire; substituted state remains fenced. The test
`sql_attempt_precedes_redis_and_unbound_substitution_never_broadcasts` exercises
that actual cut. Terminal signature/chain membership is rechecked inside the
journal transaction. These strengthen the runtime; the older Redis-only model
continues to assume its persisted identity is authentic. The DisasterRecovery
model separates authority and projection but does not mechanically compose the
wire-validation, lease and journal models.

Schema3 adds an irreversible durable recovery mode and a separate cumulative
20-grant recovery pool. The combined 20 original plus 20 recovered bound assumes
the original Redis counter survives until recovery mode; only the recovery pool
is independently durable. The [retained-attempt model](retained-solana.md) covers that
extension and its named mutations. The Redis-only loss boundary above remains
intentional; it does not represent the independent authority.
