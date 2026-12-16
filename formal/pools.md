# Signer pools and execution authority

## Private file publication

[PrivatePublication](tla/PrivatePublication.tla) interleaves two creators
targeting one filename. A writer can stop between stages. A visible name
must refer to synced and verified bytes, the first link wins, and funding
addresses can only be printed after directory sync. The model assumes
local Unix hard-link and sync semantics and a trusted private parent.
The Rust tests exercise a mismatched read-back, a full-device write failure,
directory permissions, symlinks and four concurrent publishers.

## What the Rust checks cover

[The proof crate](rust/src/lib.rs) imports the production rules by path.
It uses symbolic integer, boolean and enum inputs, including invalid indexes,
empty pools, full counters and clock reversal. Reproduce with
`python3 formal/rust/check.py`. Its negative controls must fail at specified
assertions in temporary source trees.

| Decision | Production code | Independent check |
|---|---|---|
| Choose a signer | [routing.rs](../core/src/pools/routing.rs) | A fresh ID uses only eligible buckets. All 64-bit hash values are covered. Live retries require the original key in the installed roster. Closed rows retain the public pin. |
| Decode the stored phase | [Row and history decisions](../core/src/recovery/policy.rs) | Each stored state tag and binding bit selects the intended one of six nonempty phases. Every action has the reference result on that phase. |
| Admit a live history on startup | [History check](../core/src/recovery/inventory.rs) | Across all 64-bit counts, unbound work has zero attempts, bound work has at least one, Solana has at most one and no live work has another replay key or terminal evidence. |
| Authorize an action | [policy.rs](../core/src/recovery/policy.rs) | [The reference matrix](rust/src/state_table.rs) lists all 7 phases × 13 action variants including flag combinations. Check each result and independently exclude sending after unsigned failure, cancellation or quarantine. |
| Bound group size | [fits](../core/src/recovery/policy.rs) | No wrapped sum, no caller above 64 rows, no group above 128 rows, and no multi-request group above 4 MiB. A single large legal item can run alone. |
| Budget a status page | [charge_status](../core/src/recovery/policy.rs) | Subtract stored request, attempt and evidence lengths for each position. All 32-bit lengths and remaining budgets agree with a wider sum and split exactly on overflow. |
| Spend a Solana recovery grant | [recovery_credit](../core/src/recovery/policy.rs) | Monotone consumption up to 20, no second credit inside two seconds, no replenishment on clock rollback and no grant for malformed counters or times. |
| Allocate nonces | [nonce.rs](../executors/src/eoa/nonce.rs) | [Cursor bounds, remaining window and cleanup floor](nonce-allocator.md) against wider arithmetic. |
| Allocate concurrent sends | [dispatch.rs](../executors/src/eoa/worker/dispatch.rs) | [Group sizes and concurrency](group-commit.md#eoadispatch) for every supported setting. |
| Adjust replacement fees | [fee_math.rs](../executors/src/eoa/worker/fee_math.rs) | [Arithmetic specification](fees.md) including caps, priority and overflow. |

SQL derives the phase while holding authority. A positive policy result is
necessary but insufficient. Matching the original payload, signed bytes,
replay key, receipt and chain, checking ownership, persisting the change and
validating continuity remain separate obligations. The matrix checks the
**decision function**, including invalid combinations. It cannot prove SQL
always supplies the right inputs, or that no caller bypasses the function.

### Reading the journal

The phase proof imports the production mapping and decision function.
The isolated proof crate supplies the three enum names in place of the
serializable type. It treats the stored tag and the presence of the replay
key as inputs. It does not verify parsing or the database engine.

Before normal startup acknowledges a pending transition, before reattaching
Redis and before changing recovery epochs, Engine checks foreign keys and
compares each live admission to its attempts and terminal witnesses. It also
checks the Solana recovery digest reference. The check adds no queries on
the submission path.

[Restart tests](../core/src/recovery/history_index_tests.rs) damage seven
relationships in databases that still pass SQLite `quick_check`. All three
operations must refuse the database and preserve the control record and
Redis marker. This is a consistency test. Missing history in a coherent
older snapshot, incorrect payloads, forgery and undetected disk failures
remain outside its guarantee.

### History invariant

A separate [Kani proof](rust/src/lib.rs) checks the inductive step for
committed decisions. The base case is a missing ID with an empty history.
Each phase encodes which events have happened at least once. A successful
decision must preserve all those events and add exactly its own event,
including on retries. Preparation and send permission require an active
intent. Recovery sends and signed settlement require a recorded attempt.
An unsigned refusal or cancellation excludes any attempt.

The step holds for every phase and action, so it composes over arbitrary
sequences of the **policy function** with the same identity. Denials and
halts add no successful event. The quarantined starting phase is checked
too. The offline transition into it, persistence, authority fencing and
the interpretation of a decision by callers remain separate obligations.
Mutations erase the binding at settlement or allow preparation after
settlement. Both must break the history property.

## Journal transition tests

The [journal test](../core/src/recovery/transition_tests.rs) uses the
[independent reference table](rust/src/state_table.rs) from the Rust proof
as its oracle. It starts a fresh journal for each case, reaches the starting
phase using ordinary admissions, broadcast grants, cancellations, failures,
settlements and offline recovery, then calls the actual journal API. It
checks the decision and reads the persisted state, replay binding, payload,
retained attempts, evidence, halt bit and pending checkpoint directly.

There are 108 applicable cases across all seven phases. EOA and ERC-4337
each contribute 34 cases and Solana contributes 40. ERC-4337 supports
unsigned cancellation. EOA and Solana support the unsigned failure witness.
Only Solana uses recovery broadcast credits. Kani also checks input
combinations that cannot occur with intact storage. The database test uses
representative identities and one tested action per starting state and
case. It does not explore all schedules, SQL implementations or cryptographic
inputs. The disabled bundled EIP-7702 path is excluded.

Run these checks with `python3 scripts/local_redis_tests.py --suite redis`.

## PoolAssignment

[PoolAssignment.tla](tla/PoolAssignment.tla) follows one global identifier,
three competing request fingerprints and two keys. Membership can change on
restart. One caller can win between another's read and commit. Publication,
loss of the projection, retries and a terminal decision all interleave.

* [Pool handlers](../server/src/http/routes/pools.rs) load the original
  assignment before selecting. [Routing](../core/src/pools.rs) orders keys
  by public address. For fresh work it hashes the framed pool, chain and ID.
  The journal compares the full canonical job, including the public credential.
* The [HTTP guard](../server/src/http/server.rs) retains the mutation pressure
  limit on both registered POST routes. Their first side effect must remain
  the journal reservation. They validate locally, read the previous pin and
  can read queue counts. A fresh EVM request can also read `eth_chainId`
  from the configured provider without sending the intent or keys.
  The reservation performs the fresh health check,
  including on exact archived retries. The [local test](../scripts/local_pool.py)
  removes a real marker and requires both routes to reject fresh and archived
  IDs without changing the record count. A handler that signs, writes or
  sends data elsewhere before reservation would need its own earlier guard.
* [Startup inventory](../core/src/recovery/inventory.rs) checks unresolved
  assignments before workers run. Changing indexes cannot change a pin.
  After terminal settlement, an exact retry can return the archived public
  identity without requiring the retired private key.
* The model's queue bit denotes live work eligible for execution. Stale Redis
  objects have no independent send authority. [Journal groups](group-commit.md)
  and the [checkpoint protocol](disaster-recovery.md) cover the storage steps.

Six fault cases exercise overwrites, missing pins, changed assignment, premature
publication, skipped comparison and amnesia. Five witnesses require a changed
hash bucket after growth, recovery, collision rejection, retirement and archived
retry to be reachable.

### Signer distribution

For `n` eligible keys, the Kani proof checks that a hash `h` selects
index `i` exactly where `i × 2⁶⁴ ≤ h × n < (i + 1) × 2⁶⁴`. The
[reference test](rust/src/lib.rs) computes the interval boundaries with
ceiling division. It checks both ends of all 2,829,056 intervals across
all installed and eligible counts through 256. Each interval contains
either ⌊2⁶⁴ / n⌋ hashes or one more. Exactly `2⁶⁴ mod n` intervals get
the extra hash. This bounds rounding bias. It does not guarantee equal
loads for any particular set of IDs or an even cost per transaction.

## PoolRetry

[PoolRetry](tla/PoolRetry.tla) relates the [public row graph](#poolstatus)
to the [roster rules](#poolrotation) for one existing ID. A handler first
retrieves the public pin. The authoritative check may see a newer state.
An EVM replacement can land, a preparation can fail, or a checkpoint can
lose continuity. A reply can arrive after another state change.

- A different pool or family cannot take over the ID. A changed body must
  fail the exact intent check. A draining key remains valid for live work.
- A retry can acknowledge an archived success, revert or preparation
  failure without recreating work. A quarantined row returns a recovery
  error, even after retirement. [The Rust rule](../core/src/recovery/policy.rs)
  for requiring a key is checked against each stored phase with Kani.
- With a [full EVM queue](../server/src/recovery.rs) and no retained Redis
  entry, Engine reads only the journal metadata it needs. A continuity
  check **after** that read waits for publication. A matching live intent
  reports admission pending. Checking before the read could let a newer
  SQL change arrive between the check and the reply.

The positive model reached 7,954 states. Eleven faults include a
health check before the snapshot, reusing the initial pin lookup as a
decision, requiring a private key for quarantined work and requeuing an
archived ID. Five witnesses include a pending snapshot that finishes
publication, an older winning attempt and a quarantine after retirement.

[The observer](PoolRetryObservations.tla) reduces histories to
[244 decisions](retry-observations.json). [The runner](replay.py) also
reconstructs that set from PoolStatus and PoolRotation. The
[HTTP test](../server/tests/pool_retries/mod.rs) posts 37 assignments
through an initial owner, starts another process with a changed roster
and an empty Redis, and recovers the SQLite journal. It checks the
returned pins, response types, actual queue entries and unchanged
checkpoint, both with and without EVM queue pressure. The test uses
representative signed-attempt fields and an identity-only RPC. It runs
no send workers. [A separate test](../core/src/recovery/cancellation_tests.rs)
holds the publication open, then lets it succeed or removes the marker.

This replay checks the decisions at their authoritative read. It does
not enumerate every network or thread interleaving. The model assumes
the original ID exists and validates as a pool request. Fresh requests
and races between first proposals are covered by PoolAssignment.

## PoolRotation

[PoolRotation](tla/PoolRotation.tla) models the installed roster and a
proposed file independently. The model has one family, two keys, two
transaction IDs and one in-flight proposal. An offline edit may pause,
resume, remove or restore members while the active owner continues with
the original file. Switching files requires a restart. A lost proposal
cannot cross that boundary and reserve an address under a new roster.

The model checks that new assignments use eligible keys. Live IDs can
resolve their original signer during a drain. Activation requires all
live pins to be installed, even when a different member could sign.
An archived ID remains resolvable after retirement. The fault cases break
each guard. Witnesses cover two independent live keys, a draining retry,
a paused settlement and an archived retry. The model abstracts the hash
choice as any eligible key and assumes a valid file, correct key derivation
and one active owner. It does not grant safety to lost or stolen keys.

The temporal property `DrainingOnlyShrinks` checks the set of live IDs on
each draining signer before and after every transition inside one running
owner. Once that set is empty it stays empty until restart. `NoPendingDrain`
also rules out a fresh proposal waiting to pin that key. The corresponding
fault permits a fresh proposal on a draining key and must fail before admission.

The [file loader](../core/src/pools/file.rs) validates the full roster and
the exact, duplicate-free draining subset. A new [assignment](../core/src/pools.rs)
indexes a sorted eligible vector. A retry checks the installed map and
returns the original public key. [Kani](rust/src/lib.rs) checks the whole
hash range, all member counts and indexes, the distinct upper boundaries
of the two rosters and the three permitted member changes. This covers
the index rule, not JSON parsing, addresses or the SHA-256 implementation.

The [configuration test](../core/src/pools/tests.rs) loads all 729
combinations of three keys per family, each eligible, draining or absent.
It rejects the empty pool and checks every pin and 16 fresh IDs per family
in every other configuration. The [CLI tests](../server/tests/pool_cli.rs)
exercise multiple pools, mixed-family edits, invalid changes and preservation
of the original files. The [process drill](../LOCAL_TESTING.md#restart-and-rebuild-checks)
checks activation against real journal rows. Manual replacement files may
omit a retired key directly. Only the CLI requires the prior draining step.
The independent startup check protects live pins in either case.

### Replay signer rotation

The [observer](PoolRotationObservations.tla) asks whether the real
`Start` action is enabled before each offline edit. This includes rosters
that cannot start. Each ID has five possibilities (unused, live on either
key or archived on either key). Each proposed key can be absent, draining
or eligible. That gives [225 distinct decisions](rotation-observations.json)
across the 37,062 states of the positive model. Of these decisions,
173 allow startup and 52 require the original signer to be restored.

[Replay](replay.py) regenerates those decisions. The [Rust test](../core/src/recovery/rotation_observations.rs)
creates each two-ID history for each family, reopens its SQLite journal
against a disposable Redis and loads nine private candidate files.
An absent key is installed under another pool name. An unrelated signer
of the other family keeps both pools valid. The test compares every
startup check to TLC, compares the [activity report](../core/src/recovery/activity.rs)
with the live IDs on each member and verifies both admission records stay unchanged.
An archived ID is represented by a permanent preparation failure. The
replay covers configuration checks only. See the [restart drill](../LOCAL_TESTING.md#restart-and-rebuild-checks)
for process restarts with signed transfers.

## PoolAuthority

[PoolAuthority](tla/PoolAuthority.tla) separates three moments in a token
rotation. The operator stages a replacement, the new server takes over, and
the client updates its credentials. They need not happen together. One
request may be waiting to reach a handler, executing under a grant or
returning a reply as the owner changes.

Only the current owner's single, matching token can reach the handler.
A restart discards an in-process grant. A pin cannot authorize a request.
Conversely, changing credentials cannot invalidate the admitted intent.
The worker remains able to sign or settle without seeing either client token.
These are safety and enablement properties. They give no time bound.

The model checks reads, submissions and operator receipt checks against one
ID under two distinct valid secrets. Witnesses exercise revocation, retry,
recovery and receipt checks across rotation. A [boundary case](models.json)
delivers an earlier response after rotation. Replacing credentials cannot
recall information or a transaction already sent.

[Startup](../server/src/main.rs) requires a configured signing token.
Every [pool handler](../server/src/http/routes/pools.rs) takes the
[authentication extractor](../server/src/http/extractors.rs). The
[header enumeration and restart drill](#replay-the-status-api) test those
bindings. The model assumes token equality, an immutable environment per
process, an exclusive owner and the journal protocol. It does not establish
per-tenant permissions, key confidentiality, HTTP parsing, cryptographic
security or authorization for other signing backends.

## PoolNetwork

[PoolNetwork.tla](tla/PoolNetwork.tla) follows one pooled EVM intent with
two possible policies and an optional prior checkpoint. The model allows
restart, verification expiry, wrong networks, unavailable RPCs and a worker
resuming signed work without any further admission. It abstracts individual
wallet operations as a cycle and leaves checkpoint advancement to
[CheckpointRace](finality.md#checkpointrace).

| Decision | Implementation |
| --- | --- |
| Probe on fresh admission and before a wallet cycle | The [chain service](../server/src/chains.rs) shares successful checks for 60 seconds per configured chain within one process. [Workers](../executors/src/eoa/worker/mod.rs) requeue on failure. |
| Pin before execution | The [journal](../core/src/recovery.rs) checks for a halt or incompatible checkpoint in the same transaction as the reservation. |
| Change configuration | [Startup and offline rebuild](../core/src/recovery/inventory.rs) require the original signer, a configured endpoint and the admitted policy for all active pool assignments. |
| Settle or retry | The [terminal writer](../core/src/recovery/terminal.rs) checks the policy. A terminal retry uses the archived credential and performs no new execution. |

Ten fault cases cover accepting a wrong or failed check, stale verification,
skipping the worker check, missing configuration, policy drift, conflicting
checkpoints, wrong proofs and archived replay. Two witnesses require recovery
after failed verification and a retry after a policy change. The switch
boundary demonstrates that a provider changing networks during a successful
verification interval can evade the check. A matching ID cannot establish
provider honesty, chain uniqueness or consensus. The [local process
test](../scripts/local_pool.py) covers restart with a wrong network and
resumption on the correct RPC after offline repair.

## PooledExecution

[PooledExecution.tla](tla/PooledExecution.tla) starts after two immutable
admissions. The payers can be identical or distinct on one EVM or Solana
network. Each intent has two possible wire labels. On EVM a nonce is scoped
to its sender. On Solana a signature is scoped to its network. Equal nonce
numbers on independent EOAs can settle concurrently. An EVM replacement
retains the same replay key. A Solana retry retains the exact signed wire.

[Broadcast](../core/src/recovery/broadcast.rs), [unsigned failure](../core/src/recovery/preparation_failure.rs)
and [terminal settlement](../core/src/recovery/terminal.rs) compete for
journal authority. Either an unsigned failure wins or the attempt is retained.
Rebuilding queues cannot issue a new authorization for settled, failed or
quarantined work. Bytes already dispatched can still land. Inclusion can
change until finality. Settlement requires the winning authorized wire, and
contradictory proof halts the authority while preserving the first witness.

Twelve faults violate replay ownership, wire identity, negative outcomes,
finality or the halt. Four witnesses require independent EVM settlement,
Solana settlement, a replacement win and a late landing after quarantine.

## Replay the journal

Run `python3 formal/replay.py` with the [local tools](../LOCAL_TESTING.md#tools).
The runner starts a private Redis instance. It needs no chain, RPC endpoint
or real keys. A successful run writes `formal/results/replay.json`.

1. The [observer](JournalEdges.tla) adds an action property to the positive
   PooledExecution configuration. TLC still evaluates the original specification
   and invariants. It prints each transition that changes the journal view.
   This view retains the network family, payer relationship, halt bit and both
   intents' phases, replay keys, signed attempt sets and winning proof labels.
2. The [runner](replay.py) collapses identical observations. The 37,040 model
   states project to **1,576 journal states** connected by **2,514 distinct
   changes**. It checks a reviewed digest of the edge set as well as the counts.
   It finds a shortest projected path to each source, appends each outgoing
   edge and removes redundant prefixes. The resulting 1,616 paths cover the
   full projected edge set in 6,970 steps.
3. The [Rust test](../core/tests/journal_replay.rs) creates a fresh journal
   and Redis namespace per path. Starting with two admissions, it exercises
   broadcast authorization, replacement, rejection, settlement, conflict
   and offline quarantine. Repeating an authorized wire or an identical
   final receipt must leave the checkpoint unchanged. It probes forbidden
   actions such as taking a
   sibling's replay key, replacing a Solana wire or sending after settlement.
4. At the start and after each step, the test reads both admissions, attempts
   and terminal witnesses from SQLite. It checks the expected epoch,
   checkpoint, halt and pending state, then reads the checkpoint independently
   from Redis. A write on one intent cannot silently change the other.

The projection omits queue eligibility and chain observations. A projected
path can join steps reached under different external histories. The test uses
representative wire labels and supplies the trusted receipt at the journal
boundary. When either settled intent could trigger the same halt, it chooses
the first. This establishes coverage of the modeled journal changes for these
inputs. It leaves cryptography, the choice of canonical chain and exhaustive
implementation refinement to separate work.

### Check intervening journal writes

The [pool benchmark](../scripts/pool_benchmark.py) tracks three facts per
scheduled ID while transfers are running. It records whether it has seen
an admission, an attempt and terminal evidence. Every poll reads one
SQLite snapshot and visits newly appended rows in that order. A second
attempt for an EVM ID can represent a replacement. A second persisted
attempt for a Solana ID, an attempt after observed terminal evidence or
a second evidence row invalidates the audit. An unsigned failure can have
evidence without any attempt. It still fails the successful transfer check.

[The replay runner](replay.py) projects the initial admissions and the
6,970 subsequent steps from all 1,616 model traces through the same
reader. It checks each ID's flags and the distinct totals at all 8,586
positions. It derives the allowed inputs from these paths, then checks
all 48 combinations of family, three prior bits and incoming table.
Nine combinations allow a new row. [SQLite tests](../scripts/test_pool_benchmark.py)
include a case with three invalid writes and correct final counts.

This check applies to the append-only journals in disposable benchmarks.
Writes to different tables between polls can appear together. Their exact
interleaving is invisible. A quarantine keeps the three bits unchanged.
A conflict that halts the journal cannot qualify as a healthy run. An
EVM replacement retains the attempt bit, so this projection alone cannot
limit the number of replacements or verify their contents. The final
[settlement audit](../scripts/pool_fixture.py) checks identities, signed
wires and on-chain outcomes separately.

The final load sample waits for any in-progress periodic balance read to
finish. Each sample takes its SQLite snapshot before it calls the node.
Ordering by RPC response time alone could therefore place an older
journal snapshot after a newer one. The [slow-read regression test](../scripts/test_pool_benchmark.py)
forces that overlap. Serializing this boundary leaves `JournalProgress`,
the per-ID transitions and the final settlement audit unchanged. The
replay checks journal events, not RPC response timing.

The benchmark accepts up to 256 addresses per family, matching the
[routing limit](../core/src/pools/routing.rs). Increasing the former
64-address CLI limit changes which rosters the fixture can provision.
The per-ID reader and allowed transitions are unchanged. The
[index checks](#signer-distribution) cover all installed and eligible
counts through 256. The two-intent replay does not explore all concurrent
executions of a full roster.

### Race two writes

The runner also finds every pair of distinct online writes enabled from
the same projected state. It labels each by intent and action, preserving
the nonce or signature and wire for authorization and the winner for
settlement. For each possible ordering it checks the graph again after the
first write. If the second write is then disabled, only the first may
succeed. If both succeed, the graph must prescribe the same final state
for the same pair of replies.

There are **1,668 pairs of distinct writes**. In 712 cases only one can
win. In 684 both succeed in either order. In 272 cases an EVM replacement
can be authorized just before the original settles, but must be refused
if settlement wins first. In addition, the runner races **1,488 exact
duplicates**, one per online write. The model omits repeated transitions
that leave the state unchanged. The duplicate test separately requires
two successful replies with a single durable change.

Each race runs from a fresh prefix. Two Tokio tasks wait at a barrier,
then use the production journal. Both replies must match a legal ordering.
After closing and reopening SQLite, the test checks both records, attempts,
receipts, control and Redis marker against that same ordering. Two changes
may share a checkpoint or publish separately. A denied or duplicate write
cannot advance the checkpoint.

The projection has 566 starting states with online writes. Quarantine
requires exclusive offline ownership. Contradictory winners are checked by
the separate halt paths above. The tests sample actual schedules with
concurrent callers. They do not force every low-level interleaving, prove
liveness or simulate simultaneous processes owning one file.

## PoolStatus

The [status route](../server/src/http/routes/pools/status.rs) reads a
[snapshot](../core/src/recovery/inventory.rs) of the admission, the last
authorized EVM hash and the first terminal witness under the same connection
lock. It checks continuity **after** taking that snapshot. A result waiting
for publication cannot escape on the strength of an earlier health check.

[PoolStatus](tla/PoolStatus.tla) explores one authenticated read racing
admission, one signed attempt, an optional EVM replacement, unsigned
rejection, success, revert, quarantine and loss of continuity. An ID owned
by another pool stays hidden. Only a winning receipt can produce an
execution outcome. Its hash takes precedence over a later authorized
replacement. A caller that captures a pending change can receive it after
a successful repair. A different transaction can also commit between the
health check and delivery. The response still describes the earlier snapshot.

Ten faults violate visibility, pool scope, phase, outcome or wire attribution.
Witnesses require the first wire to win after replacement, a repaired
Solana revert and an attempted response overtaken by a terminal write.
The [publication regression](../core/src/recovery/projection_tests.rs)
pauses the terminal write before its acknowledgement. It checks the earlier
winning hash and repeats with the Redis marker removed, when both writer
and reader must fail. The model assumes a valid journal and the separate
[health protocol](group-commit.md#healthsnapshot). It omits authentication,
JSON parsing, redaction and ordering across independent HTTP requests.

### Replay the status API

The [observer](PoolStatusObservations.tla) extracts every completed reply
from the 3,832-state positive configuration. Write timings that lead to
the same captured input and answer collapse to one of
[64 cases](pool-status-observations.json). Each case includes the family,
captured row, underlying execution outcome, pool ownership and expected
public state, outcome and wire.

The [HTTP regression](../server/src/http/routes/pools/status_observations.rs)
constructs each row using the production journal. It performs offline
recovery into a new Redis namespace for quarantined requests. Then it sends
authenticated requests through the Axum handler and compares the entire JSON
body and HTTP status. A different pool must get the same 404 as a missing
transaction. The test also checks four rejected credential combinations on
every case and verifies that an authenticated read of a settled transaction
fails after checkpoint loss.

The same fixture loads two private rosters and drains one payer. It aggregates
the modeled replies by the owning pool, even when a particular request queried
a different pool name. It checks the complete JSON of both authenticated
[activity reports](../docs/signer-pools.md#check-for-unfinished-work),
including zero counts, replaced attempts and quarantined IDs. A lost
checkpoint must prevent the activity read too.

An independent [extractor test](../server/src/http/extractors.rs) enumerates
the 1,024 subsets of ten conflicting credential headers under eleven token
cases. Only one combination should pass. This finite input check covers the
listed headers and representative values. HTTP normalization by proxies and
the cryptographic implementation remain trusted.

The [mixed restart test](../LOCAL_TESTING.md#restart-and-rebuild-checks)
also rotates the operator token while signed work is outstanding. It checks
for the authentication error on all six pool routes with the old token,
including an archived receipt with a valid signature. The new operator can
still retrieve the original assignments. This is a process test of revocation
at restart. It does not model cancellation of previously admitted work.

Run `python3 formal/replay.py` to regenerate the projection in a temporary
directory, compare it with the reviewed cases and require the Rust test to
report the same count. The test uses representative transaction hashes,
signatures and receipt data. It covers readback after writes. Write races and
publication are separate checks. It does not prove HTTP transport, provider
truthfulness or cryptography.

## PoolViews

[PoolViews](tla/PoolViews.tla) checks a link between four finite models.
It imports the initial states and **every step** of [PooledExecution](tla/PooledExecution.tla).
For each step, the visible row for each ID must stay the same or take
an edge of [PoolStatus](tla/PoolStatus.tla). The two phase codes together
must form a legal update in [PoolStatusPage](tla/PoolStatusPage.tla).
A namespace loss can quarantine both rows at once.

The execution model labels signed wires with two arbitrary numbers. The
read model calls them first and replacement. Recording the first authorized
label per ID lets TLC check the mapping for either order. It also checks
that a terminal wire was sent, reached finality and matches the original
evidence. It checks phase, attempt count and exposure of quarantined rows.

- The positive run covers 87,312 distinct states. Faults sign twice on
  Solana, reject a bound transaction, report a different wire, report
  the latest attempt regardless of which one won, or present a quarantine
  as live. Another reports a provisional inclusion as terminal, violating
  the page transition rule when that inclusion disappears.
- Witnesses reach two different winners with opposite attempt labels, a
  Solana quarantine beside a rejection, and two quarantines after different
  numbers of attempts.
- [The observer](PoolViewsObservations.tla) projects every reachable pair
  of rows. The [replay runner](replay.py) compares this set with the
  Cartesian products of nonmissing rows in the single-ID model. There
  are 81 pairs on EVM and 25 on Solana.
- [HTTP replay](../server/src/http/routes/pools/page_observations.rs)
  tries both receipt outcomes on each side. That makes 424 same-family
  pairs and 360 further cross-family pairs. Each request includes a
  repeated first ID. The entire JSON reply must match the two single-ID
  predictions, including the original hash if it beat a replacement.

This checks a projection of durable rows. It starts after admission.
The checks for read ordering, publication and token scope use separate
models. HTTP replay uses representative stored records. The projection
does not verify a Rust implementation against the entire TLA+ execution
relation or prove finality on a public network.

### Key requirements after execution

Before a new owner can start, each **admitted** or **attempted** row must
still have its original signer in the right pool. Queue loss changes
nothing about that requirement. A settled, permanently rejected or
quarantined row no longer needs a key for automatic execution. An
unresolved quarantine remains visible, including after key retirement.

For each execution state, [PoolViews](tla/PoolViews.tla) translates both
visible phases into the live assignments used by [PoolRotation](#poolrotation).
It checks the exact set of IDs assigned to each key and the startup decision
for every proposed two-key roster against the underlying execution phases.
The translation uses the rotation model's closed set only for this key
check. It grants no retry, replacement or settlement. The injected faults
release keys on queue loss, omit attempted rows, or keep quarantined rows
active. Witnesses cover absent queue projections and a quarantine beside
live work with the same or a different signer.

The projection has [100 histories](custody-observations.json) across both
families, shared and separate payers, and five phases for each of two IDs.
The [replay runner](replay.py) compares all nine proposed rosters per
history with the stopped-owner decisions from PoolRotation.
[The Rust tests](../core/src/recovery/rotation_observations.rs) persist
each history, using a real namespace recovery to obtain quarantines, and
reopen the journal. They try all nine roster files. Each missing signer
is installed in a different pool. They compare startup, per-address
activity, retired quarantines and unchanged admissions for **900 cases**.
An invalid roster must fail both startup and the activity read.

## PoolStatusPage

[The two-position model](tla/PoolStatusPage.tla) checks one snapshot,
one publication check and one all-or-nothing reply. Two visible IDs
can advance together or independently. Each can be admitted, attempted,
terminal or quarantined. An unsigned failure goes straight to terminal.
An authorized replacement can keep the same phase. Another ID belongs to a different pool and a fourth has no row. The
model tries every ordered pair, including duplicates. A repeated large
row exceeds the modeled budget. A hidden row has no public value or
charge. A write can overtake the reply after capture. A pending write at
the health check must be acknowledged before the check can succeed.

Faults bypass the halt or pending fence, ignore the byte bound, expose a
prefix after overflow, leak a foreign row, reverse the reply, drop a
repetition or read the second position at a later time. Witnesses cover
a late delivery, repetition, hidden rows, quarantine and oversized requests.

[The observer](PoolStatusPageObservations.tla) extracts all
[256 ordered cases](page-observations.json) from 15,616 distinct states.
[HTTP replay](../server/src/http/routes/pools/page_observations.rs)
uses both families and staged payloads on either side of the budget.
The original 64 single-ID cases also run as pages with an unknown ID
and a repeated position. The publication regression checks both readers
while an acknowledgement is pending and after losing the checkpoint.

[Kani](rust/src/lib.rs) compares the production subtraction rule with
a wider sum for all three row lengths and any remaining budget. The
HTTP limit of 32 positions and the eight concurrent permits have
executable boundary tests. [StatusReaders](tla/StatusReaders.tla) models
the shared GET and page budget with three readers competing for two slots.
A disconnect leaves the permit with the database task. Both routes check
pool membership before deserializing an admission in Rust. The byte budget applies to the stored fields
loaded for matching positions. It does not bound SQLite's internal work,
the decoded Rust heap size or latency. Each request is independent.

## Check the boundary

```sh
python3 formal/check.py --only PoolAssignment
python3 formal/check.py --only PooledExecution
cargo test --locked --manifest-path formal/rust/Cargo.toml
python3 scripts/local_pool.py --chain both --check-restart
```

The [local exercise](../scripts/local_pool.py) uses real Redis, SQLite, Anvil
and a Solana test validator. It races same-ID requests, tries conflicting
payloads, kills the server with active assignments, removes keys, doubles
membership and retires the old keys after finality. The mixed restart case
also submits two amounts on each chain twice for one new ID. It requires
one winning payload, identical replies to its two callers, six conflicts,
one durable outcome and the balance delta on just the winning chain. It compares retained
signed bytes against each winning chain transaction and checks the intended
recipient, amount, fees and balances. On Solana it also decodes the signed
instructions and ID memo independently of the engine. The test checks
responses, retained assignments and fixture secrets.

The same [settlement audit](../scripts/pool_fixture.py) serves the demo
and the load driver. It reads a consistent snapshot, checks the winning
wire for each ID and compares every payer and recipient balance. The load
driver can rotate through independent Solana recipients. These choices
change the fixture workload and resource cost of the audit. They leave
the authority and replay rules in the models unchanged.

The [chain tuner](../docs/tuning.md) uses the same checks. Its EVM
fixture uses the selected chain ID for the node, request, assignment hash,
signed transaction check and replay key. Solana always executes against
the local genesis. Optional RPC calibration only reads public chain data.
Only the Engine connection goes through the delay and rate meter.

The [bounded selection check](test_tuning.py) executes the Python policy
for all 4,096 outcome assignments over two configurations and three
offers. Each pair can miss its screen, repeat or hold, or pass all three.
It checks that every recommendation uses three distinct passing trials
for the same pair. Every preferable pair needs an observed miss at the
same or a lower offer. Stopping at any reachable measurement boundary
must propagate the abort. Another check covers all 16 outcomes of
trying two concurrency limits at 200/s with the same 256 EVM senders
and nonce window. Two further grids exclude combinations using
nonce windows, block gas and signer coverage. These checks assume
accurate trial verdicts. [Separate tests](../scripts/test_tune.py)
exercise pruning, auditing, measurement errors and interrupted writes.

The models assume collision-resistant identities, exclusive signers, one
journal owner, trusted chain evidence and retained durable storage. They
abstract cryptography, RPC parsing, OS file permissions, SQLite, Redis command
failures, real network scheduling and arbitrary pool populations. They prove
no load distribution or throughput claim. A client choosing IDs deliberately
can direct work to a single member. See the [coverage inventory](coverage.md).
