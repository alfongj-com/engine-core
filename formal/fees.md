# Production fee arithmetic proofs

## Scope and code connection

[Transaction construction](../executors/src/eoa/worker/transaction.rs)
and [signed-wire validation](../executors/src/recovery.rs) use the same
[fee rules](../executors/src/eoa/worker/fee_math.rs). The [Kani harness](rust/src/lib.rs)
imports that production file directly. Five proofs check arithmetic and
one checks the decision on the signed fields.

## Signed transaction checks

The signed transaction must carry the exact gas limit when supplied. A
legacy gas price ceiling requires legacy pricing. Either dynamic fee ceiling
requires a dynamic transaction and limits its corresponding fee. With no
price limits, both forms are possible. In every mode a dynamic priority fee
must fit under the signed total fee.

Kani checks acceptance and rejection for every `u64` gas limit and every
`u128` price and tip, including absent fields. The proof also checks the
mapping from the fee policy to the two ceilings used by replacements.
Separate mutations loosen the gas, price, priority, pricing mode and
ordering guards. Every one must trigger its designated assertion.

[Signed cases](../executors/src/recovery_tests.rs) exercise the adapter from
the request and Alloy transaction to those fields. A [recovery regression](../executors/src/eoa/worker/send_dispatch_tests.rs)
presents a correctly signed but overpriced transaction with a matching
receipt. The whole grant must fail without recording attempts, sending
another wire or queuing a notification. Signature recovery, fee estimation,
the transaction decoder and the adapter are outside the arithmetic proof.

## Replacement arithmetic

The specification is `min(cap, 2^128−1, floor(value × multiplier / 100))`, with multiplication over natural numbers and absent caps interpreted as `2^128−1`. Dynamic priority fees are additionally limited to the resulting total fee. The current stalled-recovery caller uses multiplier **120**.

| Property | Symbolic domain / assumptions |
| --- | --- |
| Both caps hold; priority ≤ total | Every `u128` fee/priority/cap, present or absent caps, every `u32` multiplier; no assumptions |
| Scalar fees do not decrease | Every `u128` value/cap and `u32` multiplier, assuming multiplier > 100 and cap ≥ old value |
| Both dynamic fees do not decrease | Multiplier 120; old priority ≤ old total and each cap ≥ its corresponding old value |
| Exact floor, saturation and cap | Multiplier 120; every `u128` input and optional cap, through the two compositional proofs below |

The six proof harnesses include all automatically generated arithmetic safety checks. They contain no loops requiring a chosen application unwind bound and no stubs or unchecked proof contracts.

## Exact arithmetic argument

1. **Division:** verify the production `division_parts(value)` returns `q,r` with `r < 100` and `100q + r = value`, without overflow, for every `u128` input.
2. **Saturation:** verify the production `capped_increase_parts` for every `u128 q`, optional cap, and `r < 100`. Set `f = floor(120r/100)`. The mathematical result exceeds `M = 2^128−1` exactly when `q > floor(M/120)`, or `q = floor(M/120)` and `f > M mod 120`. The reference uses this pre-multiplication threshold and ordinary checked arithmetic, without saturating operations.

**Composition (reviewed source):** the production `capped_increase` consists of calling `division_parts(value)` and passing its outputs, the multiplier, and the cap to `capped_increase_parts`. This transparent adapter is manually reviewed, not a separately machine-checked refinement proof.

Euclidean division gives `floor(120 × value / 100) = 120q + f`; the verified pieces therefore cover every original input. Splitting the proof avoids expensive monolithic wide-product equivalence queries. Those exploratory queries timed out and are not counted as evidence. A separate unit test compares selected boundary cases with a 192-bit multiply-then-divide reference; that test is not the symbolic proof.

## Reproduce and detect regressions

[Kani 0.68.0](https://github.com/model-checking/kani/releases/tag/kani-0.68.0) supports Linux x86-64 and both Intel and Apple Silicon macOS. Installation follows its [official guide](https://model-checking.github.io/kani/install-guide.html):

```sh
cargo install --locked kani-verifier --version 0.68.0
cargo kani setup
python3 formal/rust/check.py --output-dir formal/rust/results
```

The [runner](rust/check.py) pins the verifier and checks the full harness
inventory, including all six fee proofs. It records source hashes, commands,
checks and timings. It defaults to three parallel harnesses with a 300-second
timeout per harness. Generated logs, results and build products are ignored.

Two arithmetic controls remove a cap and replace saturating multiplication
with wrapping multiplication. They must fail the cap and nondecrease
assertions respectively. Like the six signed-field controls, these run on
temporary copies. Compilation errors, timeouts, missing results and unrelated
failures cannot satisfy the runner.

## Limits and tool choice

This establishes arithmetic properties, not correctness of fee estimation, request parsing, transaction field mapping, signing, provider behavior, nonce recovery, total transaction cost, or the rule that unchanged replacements are skipped. Existing signed-wire and Redis regression tests cover several of those boundaries. Explicit fees can deliberately lower a previously invalid value; nondecrease therefore requires the stated assumptions. Estimated fees still have no spending ceiling, and L2 data fees are outside these per-gas limits.

Kani is the useful first tool here: it verifies the Rust implementation and its finite-width overflow behavior directly. A Lean proof could express a broader mathematical specification and machine-check its derivation, but a separate Lean model would also require a maintained connection to this Rust implementation. That is additional work, not an automatic extension of these results. See [Kani's arithmetic checks](https://model-checking.github.io/kani/tutorial-kinds-of-failure.html) and the [Lean language reference](https://lean-lang.org/doc/reference/latest/Introduction/).
