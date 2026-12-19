# Solana priority fee verification

Engine can change an estimate while a job is unsigned. A successful journal
reservation fixes the payer and the whole signed attempt. Later fee samples,
missed targets, lost responses and restarts cannot authorize a replacement.
[User guide](../docs/solana-landing.md) · [Measured results](../docs/benchmarks/solana-landing.md)

## Competing workers and shards

[SolanaLanding](tla/SolanaLanding.tla) starts with one admitted ID pinned to
either of two payers, two worker slots and two changing account markets. Each
worker can prepare a different quote. Either reservation can win. Redis and
the in-memory observation can disappear. The model remembers the first
winner independently of Redis, including when a crash precedes the
first send. An observation can expire while Redis retains the attempt.
A send may have no visible status
and later finalize as success or failure.

The [positive configuration](tla/SolanaLanding.cfg) explores 94,080 distinct
states. It checks these properties at every reachable state.

| Invariant | Required property | Deliberate faults that must break it |
| --- | --- | --- |
| `MarketIsolation` | A worker consults the selected market | Always read the first shard |
| `PinnedPayer` | Both proposals and the reservation keep the admission's payer | Change payer after routing |
| `Capped` | Each proposed, reserved, projected and sent price fits after rounding up | Round the price ceiling up |
| `OneWire` | The reservation, Redis and every send agree with the first winner | Replace the winner, reprice a retry or edit a missing signature's price |
| `LearnOnce` | At most one finalized success trains the retained observation | Learn before success or train twice |

The [case manifest](models.json) requires all eight named violations. A
separate `NoFeedback` counterexample witnesses a reachable successful update.
A provisional miss can change the market for a future quote. It cannot
finalize this request or train the finalized rank. The model takes proposed
market values as arbitrary inputs. It does not model the pool cache.
Executable tests check shared evidence on matching workloads and isolation
by payer, pool, recipient, cap and compute class.

The model varies caps over 0, 1 and 2 lamports, observed prices over
0, 3, 5 and 9 micro-lamports per CU, and limits over 200,000 and 300,000 CU.
One abstract compute unit is 100,000 CU. The [Rust correspondence test](../executors/src/solana_executor/landing_tests.rs)
recreates all quote choices and checks both payer identities and every price
from 0 to 9 against the actual compiled message guard. This is an exhaustive
check of **those inputs**. The model abstracts a wire to its payer, limit
and price. The existing [admission and assignment](pools.md),
[recovery](solana.md) and [dispatch credit](retained-solana.md) checks cover
related steps separately.

## Production arithmetic

[Kani harnesses](rust/src/lib.rs) import the [actual pricing rules](../executors/src/solana_executor/landing_policy.rs).
Fifteen harnesses for this feature and twenty-six [mutation controls](rust/check.py)
cover the following decisions.

- The wire guard accepts only 1–1,400,000 units, an exact explicit limit
  when provided, and `units × price ≤ 1,000,000 × cap`. This is equivalent
  to `ceil(units × price / 1,000,000) ≤ cap`. Both products fit in `u128`.
  Kani checks every `u32` limit and `u64` price and cap. Since units are
  positive, dividing the inequality by units and taking the integer floor
  gives the greatest permitted price. Taking the minimum with the desired
  bid preserves that ceiling and fits in `u64`.
- Two quote harnesses replace only the division result with an arbitrary
  `u128`. They check the scaled operands, valid divisor, minimum, conversion
  and final guard. Even a bad quotient cannot return a price above the
  requested bid or cap. A separate harness uses the real integer division
  for every legal CU limit at the three model caps. It checks that the
  quotient fits and one more micro-lamport per CU would exceed the cap.
- A native Rust test exercises the whole quote with the largest requested
  price for all 1,400,000 CU limits at eight caps, including both benchmark
  caps, the recovery cap and `u64::MAX`. These 11.2 million cases supplement
  the symbolic safety proof. Optimal clipping for every possible cap and
  limit pair remains outside the native division proof.
- Additional harnesses cover simulation margins, the loaded account data
  bound and explicit overrides, sample freshness, percentile selection,
  feedback direction and duplicate or out-of-order updates. They check
  the lifetime and scope of missing-status hints, recent payer bid memory
  and the four-sample rule for a discount. The checks include the lifetime
  of a stalled zero bid, freshness of both peer prices, the smaller-price
  rule and the fourfold bound for stepping up a positive bid. A pool
  alert may enable a lookup, and a sibling with no verified higher price
  keeps its initial estimate. The RPC adapter enforces unique slots and
  sorts samples before applying these rules.

### Exact cap arithmetic for all inputs

The [integer specification](solana-quote.smt2) checks the division identity
independently of Rust. It ranges over every legal limit and all unsigned
64-bit caps, desired prices and alternative prices. For a positive divisor
and a nonnegative numerator, SMT integer division has the same floor
semantics as the unsigned division in `unit_ceiling`.

Z3 checks that the intermediate values fit, the wire inequality is
equivalent to rounding the charge up to whole lamports, the quotient is
the floor and the clipped price fits. No larger affordable price can be
at or below the desired bid. At 1,400,000 CU and a cap of one lamport,
for example, the highest affordable price is zero.

This is a theorem about clipping **a given bid**. The choice of bid can
still be too high or too low for the market. The SMT file defines its own
formula. Kani checks the production operands, clipping and signed cap guard.
The link between the two assumes Rust's unsigned division semantics and
manual correspondence of the one-line division with the formula.

## Concrete evidence and limits

The [worker](../executors/src/solana_executor/worker.rs) validates the actual
signed bytes before reserving a new attempt and before rebroadcast. The
[message check](../executors/src/solana_executor/landing.rs) decodes the
budget, applies the independent guard and recompiles all instructions with
the admitted payer, memo and stored blockhash. A mismatch cannot be sent.
Tests cover extra budget instructions, a substituted payer, changed fields,
packet boundaries, cache separation and failed RPC reads. The
[optional evidence adapter](../executors/src/solana_executor/landing_samples.rs)
has signed fixtures covering status, slot, success, distinct signatures,
message integrity, account membership, Engine memo exclusion, fee coverage,
caching and cancellation. These adapter checks are executable tests.

The [recovery drill](../scripts/local_solana_recovery.py) presents a maximum
`u64` price to a real local validator workload with a cap of 713 lamports.
It drops every successful send response and kills Engine. The test checks
the same signed bytes, one transfer effect per ID, the exact charged fee
and no new pricing or simulation after restart. The [pool drill](../scripts/local_pool.py)
mixes legacy and adaptive requests through roster growth and reconstruction.

These checks assume the [Solana fee rule](https://solana.com/developers/docs/core/fees/fee-structure),
honest finalized evidence, correct signature verification and durable journal
storage. SDK encoding, RPC caching and cancellation, actual program cost and
validator scheduling have executable tests or external dependencies. There
is no whole-program refinement proof, fee-optimality guarantee or bound on
time to inclusion. A program may consume different resources after simulation.

## Reproduce

With the [verification tools](README.md) installed, run `just verify`
for the complete model, replay and Kani suites. For focused checks run

```sh
python3 formal/check.py --only SolanaLanding
cargo test --locked --manifest-path formal/rust/Cargo.toml every_solana_limit
cargo test --locked -p engine-executors --lib solana_executor::landing::tests
cargo test --locked -p thirdweb-engine --lib http::routes::pools::tests
```

The supplementary integer check runs separately with Z3 (tested with
4.13.4 and 5.5.0). From the repository root run

```sh
z3 -T:30 formal/solana-quote.smt2
```

Expect five named `unsat` results followed by four `sat` results. The
latter include two boundary witnesses and counterexamples to rounding
the ceiling up and lowering the price by one. Treat any other result,
timeout or solver error as a failure.

For live loopback checks, use the [fault scenarios](../LOCAL_TESTING.md#fault-scenarios)
and the [congestion benchmark](../docs/benchmarks/solana-landing.md).
