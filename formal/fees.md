# Production fee arithmetic proofs

This page covers EVM fees. See [Solana pricing and caps](solana-landing.md)
for adaptive priority fees.

## Scope and code connection

[Transaction construction](../executors/src/eoa/worker/transaction.rs)
and [signed-wire validation](../executors/src/recovery.rs) use the same
[fee rules](../executors/src/eoa/worker/fee_math.rs). The [Kani harness](rust/src/lib.rs)
imports that production file directly. Five proofs check arithmetic, one
checks the decision on the signed fields and two check how the functions
pass arguments and results. Another proof checks completion of partial
EIP-1559 quotes over all optional caller fields and all 128-bit quotes.

With an explicit total, estimated priority is clamped to that total. With
explicit priority, estimated total is raised if necessary. Two explicit
fields must already be ordered. An inverted pair from the provider alone
is a retryable chain-service error. Two negative controls independently
remove the clamp and the total adjustment.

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
| Both dynamic fees do not decrease | Every `u32` multiplier above 100, old priority ≤ old total and each cap ≥ its corresponding old value |
| Exact floor, saturation and cap | Every `u32` multiplier, `u128` input and optional cap, using the arithmetic and adapter checks below |
| Correct arguments and return values | All inputs and arbitrary return values at each helper boundary |

These proofs include automatically generated arithmetic safety checks.
The arithmetic and signed-field checks run the actual functions without
substitution. The two adapter checks below use Kani stubs only for the
functions called by the adapter being checked.

## Exact arithmetic argument

1. The division proof checks that `division_parts(value)` returns a
   quotient and remainder satisfying `r < 100` and `100q + r = value`
   without overflow for every `u128`.
2. The saturation proof checks `capped_increase_parts` for every `u128 q`,
   optional cap, `u32` multiplier `m` and `r < 100`. The product `rm` fits in
   39 bits. Let `f = floor(rm/100)`. The reference observes the overflow bit
   of `qm` and the carry from adding `f`. Either bit selects the maximum
   representable value before applying the caller's cap.
3. The scalar adapter proof runs the production `capped_increase` function.
   It checks that the input reaches division, both resulting parts reach
   the bump calculation with the original multiplier and cap, and the
   function returns the calculation's result unchanged.
4. The dynamic adapter proof runs `capped_dynamic_fees`. It checks the
   two independent inputs and their respective ceilings, the common
   multiplier and the returned pair `(new_total, min(new_tip, new_total))`.

For steps 3 and 4, the called functions record their arguments and return
arbitrary values. The harness checks each call and result, even when
the helper returns a value impossible in the real arithmetic. Each check
makes one sequential call. Kani models the thread-local observation slots
as static variables. No concurrency property depends on these slots.

Euclidean division gives `floor(m × value / 100) = mq + f`. The arithmetic
checks cover the real helpers for all multipliers. The adapter checks cover
their composition. The exact arithmetic claim combines these results and
this identity. A separate
unit test compares selected boundary cases with a 192-bit multiply-then-divide
reference.

## Reproduce and detect regressions

[Kani 0.68.0](https://github.com/model-checking/kani/releases/tag/kani-0.68.0) supports Linux x86-64 and both Intel and Apple Silicon macOS. Installation follows its [official guide](https://model-checking.github.io/kani/install-guide.html):

```sh
cargo install --locked kani-verifier --version 0.68.0
cargo kani setup
python3 formal/rust/check.py --output-dir formal/rust/results
```

The [runner](rust/check.py) pins the verifier and checks the full harness
inventory, including EVM and Solana fee proofs. It records source hashes,
commands, checks and timings. It defaults to two parallel harnesses with a 300-second
timeout per harness. Generated logs, results and build products are ignored.

Two arithmetic controls remove a cap and replace saturating multiplication
with wrapping multiplication. They must fail the cap and nondecrease
assertions respectively. Eight adapter controls change the input, drop
the remainder, fix the factor, clamp the result, substitute the total
or its ceiling for the tip or its ceiling, remove the tip, or allow a tip
above the total. Additional controls change the fractional denominator,
lose the division remainder, shrink the dynamic tip and violate each
partial-quote rule. These run on temporary copies. Compilation errors, timeouts, missing results and unrelated
failures cannot satisfy the runner.

## Limits and tool choice

This establishes arithmetic properties, not correctness of fee estimation, request parsing, transaction field mapping, signing, provider behavior, nonce recovery, total transaction cost, or the rule that unchanged replacements are skipped. Existing signed-wire and Redis regression tests cover several of those boundaries. Explicit fees can deliberately lower a previously invalid value; nondecrease therefore requires the stated assumptions. Estimated fees still have no spending ceiling, and L2 data fees are outside these per-gas limits.

Kani is the useful first tool here: it verifies the Rust implementation and its finite-width overflow behavior directly. A Lean proof could express a broader mathematical specification and machine-check its derivation, but a separate Lean model would also require a maintained connection to this Rust implementation. That is additional work, not an automatic extension of these results. See [Kani's arithmetic checks](https://model-checking.github.io/kani/tutorial-kinds-of-failure.html) and the [Lean language reference](https://lean-lang.org/doc/reference/latest/Introduction/).
