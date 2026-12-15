# Nonce cleanup with retained finality history

## Defect and contract

The load review found an allocator deadlock: older submitted receipts remained
while newer finalized records were removed. `CleanAndGetRecycledNonces` used the
highest remaining reservation and considered the observed chain count only when
no reservation existed. With consumed count 313, optimistic count 313 and an old
retained nonce 250, cleanup rewound allocation to 251. The independent journal
correctly rejected that already-bound replay key, stopping progress.

The cleanup floor is now the maximum of the highest borrowed nonce, highest
submitted nonce and **observed count minus one**, with explicit nonce-zero
handling. An unavailable observed count requires synchronization. This does not
permit sending an uncertain intent again or clearing retained attempts.

## Model and implementation

[`NonceAllocator.tla`](tla/NonceAllocator.tla) keeps chain consumption, observed
count, borrowed reservations, retained receipt records and the next allocation
separate. `Settle` can remove any consumed retained record; it need not remove the
oldest first. `Clean` runs independently. `everReserved` abstracts the journal's
permanent replay binding: an allocator rewind cannot bypass that guard, but
still violates the allocator floor and can block progress.

| Action/property | Runtime and regression |
|---|---|
| `Reserve`, `Submit` | EOA pending/borrowed transitions; existing stale-reservation and duplicate-intent Redis tests |
| `Observe` | `update_cached_transaction_count`: observed count and optimistic lower bound |
| `Settle` | Finality-qualified `CleanSubmittedTransactions` removes a proven nonce group |
| `Clean` / `ObservedNonceFloor` | [`submitted.rs`](../executors/src/eoa/store/submitted.rs), `CleanAndGetRecycledNonces::validation`; `retained_old_receipts_never_rewind_below_observed_chain_count` |
| `OutstandingNonceFloor` | Remaining borrowed and submitted evidence stays below the next allocation; existing crash/reservation cleanup tests |

The four-nonce model permits a finalized receipt to arrive ahead of the
count RPC. The receipt raises the observed floor in the same transition
that removes the record. The positive case exhausts 645 states. Omitting
the receipt update violates `SettledFloor`, and ignoring the observed count
violates `ObservedNonceFloor`. A witness still reaches an older retained
receipt after newer nonces settle.

The Redis and SQLite integration test in
[gap replay](../executors/src/eoa/worker/gap_replay_tests.rs) signs 40
transactions and settles only nonce 39 while latest reports 39. It repeats
with and without a pending-count hint. The worker retains the other 39
reservations and the next allocation stays at 40.

## Production arithmetic and legacy gaps

The [nonce policy](../executors/src/eoa/nonce.rs) reserves nonempty half-open
ranges. Redis sorted-set scores and the offline Lua cursor share the integer
limit 9,007,199,254,740,991. The **exclusive end** must fit. Worker preparation,
the [atomic claim](eoa.md#eoaclaim), and offline reconstruction apply
this same boundary. For a batch of distinct nonces, Kani checks that the
minimum, maximum and count describe a complete interval in any order.
The claim publishes the checked end from validation.
A partial final batch can use the remaining representable range.

The budget is the minimum of three quantities, each floored at zero:

1. Window minus the difference between the optimistic and consumed counts.
2. Retention ceiling minus the number of submitted and borrowed attempts.
3. Remaining representable cursor space.

A cursor behind the consumed count or beyond the representable range cannot
authorize new work. Watched cleanup recomputes the exact floor and corrects
a stale cursor upward. Reclaiming a trailing suffix requires an explicit
recycled entry for each released nonce. An empty set alone cannot lower
the cursor. A manual reset cannot lower a recorded consumed count.
Cleanup removes consumed and released entries from the legacy recycled set. Before returning the remaining holes it
checks member/score agreement and rejects overlap with live borrowed or
submitted positions. The Redis regressions in [store tests](../executors/src/eoa/store/tests.rs)
cover the final representable allocation, stale cursor, consumed entries,
holes, bad scores, live collisions and preservation on rejection.

Three [Kani harnesses](rust/src/lib.rs) compare range, budget, floor and hole
eligibility to independent widened arithmetic across all `u64` inputs.
Negative controls extend the cursor by one, remove the retention ceiling or
reuse a consumed nonce. These checks cover the numeric rules. The finite
model covers interleaved reservations and out-of-order settlement.

## Limits

The observed count is coherent and nondecreasing in this small model. Reorgs,
malicious/stale RPC, finalized checkpoint continuity and retained signed identity
are covered separately by the finality/recovery models and runtime tests. This
model does not prove arbitrary Redis corruption, manual reset, external
signer use, receipt-pagination fairness or throughput. Four nonce values do not
establish a general population theorem. The separate models' composition is not
machine-checked.


## Gap-recovery high-water review

The later confirmation integration keeps the cached consumed-count high-water
when `latest` reports a lower value, and replays only original journaled wires.
This supports `ObservedNonceFloor`; it does not add a modeled rollback action.
The positive model assumes monotonic `consumed` and `observed <= consumed`, so it
does not establish availability or all allocator behavior across an actual chain
rollback. The real confirmation-flow regression preserves cached40 after
observing latest0, while journal membership and immutable replay keys remain the
independent safety fence. Cooldown state, ascending replay and mempool eviction
are implementation obligations, not a new proof from unchanged model states.
