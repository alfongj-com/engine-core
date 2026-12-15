# EOA fee limits and stalled recovery

## Contract

Caller-supplied `gasPrice`, `maxFeePerGas`, and `maxPriorityFeePerGas` are hard per-gas ceilings, including recovery replacements. A supplied priority cap alone does not cap the total gas price. Missing fields remain estimated; estimated fees have no operator-configured spending ceiling today.

Recovery applies its existing 20% fee increase only within those ceilings, clamps the priority fee to the total fee, and uses saturating arithmetic. If neither fee changes, it skips signing and broadcasting a replacement. Fully specified fees normally already equal their ceilings, so such transactions cannot automatically increase their price.

If EIP-1559 estimation is unsupported, a request containing either explicit dynamic-fee field fails closed instead of falling back to legacy pricing and dropping that limit. Requests with no explicit fee values retain automatic legacy fallback. This intentionally changes prior behavior.

Engine rechecks the [signed gas limit and fee fields](../../formal/fees.md#signed-transaction-checks)
before authorizing a send, including replay and replacement. A supplied
gas limit must match exactly. A fee cap cannot change pricing modes. The
request format has no access lists or blob fields, so a signed attempt
introducing them fails validation. Offline reconstruction uses this same
check. Preserve conflicting evidence and investigate the stored request
and wire before restarting that signer.

A partial fee request keeps the supplied component. Estimated priority
cannot exceed a supplied total. An estimated total cannot fall below a
supplied priority. If both fields come from the RPC and priority exceeds
the total, Engine retries the quote.

## Replacement schedule

After a minute without progress, the worker also checks the age of the
latest submission. It waits 1, 2, 4, 8 and then 16 minutes between attempts,
capped at 16 minutes. Claiming a check consumes that interval even if the
quote stays unchanged. A replacement must improve at least one price without
reducing another. The journal authorizes its bytes before Redis records the
hash. Each intent can retain 64 signed identities including the original,
subject also to a 32 MiB combined payload and wire history limit. At either
bound, existing hashes stay eligible for replay and settlement.

## Recovery and operator consequences

A failed stalled-transaction rebuild or replacement preserves the submitted intent and recovery evidence. Missing original request data also leaves the nonce unresolved. Neither case triggers the former fallback self-transfer or automatic nonce reset. A deliberately recycled gap can use a NOOP. An uncertain NOOP stops further
sends that cycle and remains eligible for [exact replay](eoa-gap-recovery.md).

A capped or unrecoverable transaction can therefore hold later transactions behind its nonce. Operators must reconcile the original hash, nonce, and stored request before intervening; submitting the business intent under a new ID is not a safe recovery procedure. This change does not add a fee-edit or cancellation API.

These limits do not constitute a total-debit budget. Gas limits, value, L2 data charges, and other chain-specific costs also matter. Automatic estimates and deliberate recycled-nonce no-ops still require a separate operational spending policy.

## Verification

Run against a disposable local Redis:

```sh
cargo test --locked -p engine-executors --lib fee_tests
TEST_REDIS_URL=redis://127.0.0.1:PORT cargo test --locked -p engine-executors --lib fee_tests -- --include-ignored
```

All four regressions passed on 2026-09-17, including the normally ignored Redis case on its own disposable server. They cover legacy/EIP-1559/EIP-7702 ceilings, signed-wire fee and intent preservation with partial caps, overflow-safe arithmetic, and the real confirmation flow with Redis plus an HTTP RPC stub. The latter checks capped, unbuildable, missing-request, and unsupported partial-fee cases: no replacement broadcast, no fallback gas-price lookup or self-transfer, no reset, and unchanged submitted state. They do not contact a public chain or spend funds.

## Canonical progress and finality waits

Use `latest` for the nonce-stall clock and replacement target. An explicitly
enabled preconfirmation endpoint may free sending capacity, but its `pending`
count is not canonical progress, including after a failed gas estimate.

After the stall threshold, indexed Redis counts distinguish unsigned/borrowed
work, current-nonce attempts and future nonce gaps. Only an existing current-nonce
attempt can trigger a fee bump; its independent receipt and retained-wire gates
still apply. Mined attempts awaiting finality and idle signers do not emit stuck
alerts. Finality/continuity polling continues even when no nonce work remains.

## Temporary preparation failures

HTTP 408 and 429 keep an unsigned intent pending, as do server and transport
failures. Other HTTP client/authentication errors remain permanent preparation
failures. This classification does not change uncertainty after dispatch: a send
error cannot release a retained nonce or authorize a different wire.

Each worker cycle consumes at most one existing preparation retry budget when a
transient failure persists. It sends a valid prepared prefix, then yields the
unsigned suffix to a later cycle. Recycled-nonce work also yields before NOOP
refill. Deterministic rejections can still refill the batch within the cycle.
