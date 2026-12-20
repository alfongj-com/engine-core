# Solana landing and priority fees

A small transfer and a busy program can need very different bids. Start with
**automatic sizing and zero priority spend** for simple transfers. Compare
a capped bid on the same workload if too many transactions arrive late.
[Local measurements under congestion](benchmarks/solana-landing.md) ·
[Compare caps on your machine](tuning.md#tune-a-solana-priority-budget)

When the RPC accepts transactions but forwards them late, try
[direct delivery to scheduled validators](solana-delivery.md). This can
use the same signed bid with any payer or pool.

## Send through a pool

After [starting a funded pool](signer-pools.md#solana), send this body to
`POST /v1/pools/payments/solana` with the signing token. Replace
`RECIPIENT` with a funded local account outside the pool.

```json
{
  "chainId": "solana:local",
  "idempotencyKey": "invoice-1045",
  "transfer": { "to": "RECIPIENT", "lamports": 1000 },
  "priorityFee": { "type": "adaptive", "targetSlots": 2, "maxLamports": 5000 }
}
```

Engine chooses a payer, estimates the compute needed and bids up to **5,000
priority lamports** for this transaction. Set `maxLamports` to `0` for sizing
alone. There is no extra pool setup. Use the same `priorityFee` with
[custom instructions and `$payer`](signer-pools.md#solana).

- `targetSlots` is an integer from 1 through 32. It guides the bid from
  quote to inclusion. Queue time comes before this interval. Finalization
  comes after it. There is no guaranteed deadline.
- `maxLamports` is a required unsigned integer. It limits the priority
  charge on this one transaction. Budget separately for signature fees,
  transfers, account creation, rent and program actions. Failed execution
  can still incur fees. The cap applies independently to each ID across
  all payers.
- Omit `computeUnitLimit` for simulation. If you already know a safe
  limit, set a number from 1 through 1,400,000 alongside `priorityFee`
  to skip simulation and keep the network's account data limit.
- A `202` acknowledges admission. [Poll for the result](signer-pools.md#read-the-result).
  On a lost response, retry the identical request with the same ID. Changing
  the target, cap, limit or operation under that ID is a conflict.

### Use a specific payer

For `POST /v1/solana/transaction`, place the same settings in
`executionOptions`. Supply the actual signer public key in both positions.
This example transfers 1,000 lamports with a known CU limit.

```json
{
  "idempotencyKey": "invoice-1046",
  "instructions": [{
    "programId": "11111111111111111111111111111111",
    "accounts": [
      { "pubkey": "PAYER", "isSigner": true, "isWritable": true },
      { "pubkey": "RECIPIENT", "isSigner": false, "isWritable": true }
    ],
    "encoding": "hex",
    "data": "02000000e803000000000000"
  }],
  "executionOptions": {
    "chainId": "solana:local",
    "signerAddress": "PAYER",
    "computeUnitLimit": 20000,
    "priorityFee": { "type": "adaptive", "targetSlots": 2, "maxLamports": 5000 }
  }
}
```

Adaptive pricing requires instructions with a single signer, a recent
blockhash and no caller-supplied Compute Budget instructions. Engine checks
the 1,232-byte packet limit including the signature, budget instructions and
the public `ec:<id>` memo. Keep secrets out of IDs. Serialized transactions
must already contain their budget and cannot use overrides.

### Other fee choices

| Request | Effect |
| --- | --- |
| Omit both price fields | Keep existing behavior. Engine adds no CU price. |
| `"microLamportsPerUnit": 250000` | Pool shorthand for a fixed price. |
| `"priorityFee": {"type":"manual","microLamportsPerUnit":250000}` | Same price on either route. |
| `"priorityFee": {"type":"auto"}` | Legacy 75th percentile estimator, uncapped. |
| `"priorityFee": {"type":"percentile","percentile":90}` | Legacy estimator with a rank from 0 through 100, uncapped. |

Choose one price field. Only `adaptive` accepts a cap or target and
automatically sizes the transaction. Extra keys inside `priorityFee` and
percentiles above 100 now fail validation. Existing valid fee choices keep
their original memo and pricing. Rust callers matching `SolanaPriorityFee`
exhaustively need to handle the new variant. Upgrade all processes that
read queued work before submitting adaptive requests. An older binary
cannot decode the new variant.

## How a bid is chosen

1. Engine compiles the request for the assigned payer. When sizing is enabled
   it [simulates](https://solana.com/docs/rpc/http/simulatetransaction) an unsigned
   transaction at finalized commitment with a zero price, a 1.4 million CU
   limit and a 64 MiB account data allowance. It requests 110% of observed
   compute, rounded up within the [network limit](https://solana.com/developers/docs/core/fees/compute-budget).
   It allows twice the loaded account data, bounded to 1–64 MiB, or 64 MiB
   if the RPC omits the size or returns zero. Both quantities affect
   [Agave's scheduling cost](https://github.com/anza-xyz/agave/blob/v4.2.2/cost-model/src/cost_model.rs).
   Program state can change between simulation and execution. Use an explicit
   limit if the simulation understates work or the program depends on the budget.
2. In parallel, a positive cap requests [recent fees](https://solana.com/developers/docs/rpc/http/getrecentprioritizationfees)
   for the compiled writable accounts including the payer. Engine samples the
   processed slot and keeps the last 20 slots, including zeroes. The initial
   rank is p95 for one slot, p90 for two, p75 for three or four and p50 for
   longer targets. [Agave's per-slot floors](https://github.com/anza-xyz/agave/blob/v4.2.2/runtime/src/prioritization_fee_cache.rs#L399-L417)
   can miss a rapid price surge.
3. Successful finalized receipts adjust the rank for future requests. A
   late slot adds nine percentile points, an early one removes three.
   The total shift stays within 24 points of the initial rank, clipped to
   1–100. The worst result for a single quote slot wins. Observations from
   earlier quote slots cannot undo newer feedback.
4. To avoid bidding against its own premium, Engine can check the other
   writable accounts without the payer. When the four newest readings in
   the last eight slots all support a lower price, it can lower the estimate
   to their peak. This optional read has an 80 ms timeout.
5. A status still missing at the target through four slots later can affect
   **future** bids. For a positive bid and a positive market, Engine tries
   twice the stalled price if that exceeds the estimate. If two recent
   transactions cleared at a higher price than the stalled bid, it uses
   their lower price instead, up to four times the stalled price and never
   below the estimate. The hint expires ten slots after the target.
   A stalled **zero** bid can trigger a lookup for 12 slots, only with
   a zero reading from the last eight slots. A zero estimate stays zero
   unless both transactions paid a positive price. Empty or stale history
   alone cannot raise a bid.
6. Engine clips the resulting micro-lamports per CU to
   `floor(maxLamports × 1,000,000 / requestedCU)`. The
   [priority fee](https://solana.com/developers/docs/core/fees/fee-structure)
   rounds **up** on requested units. At 20,000 CU a cap of 5,000 permits
   250,000 micro-lamports per CU. At 100,000 CU the same cap permits 50,000.
   The signed bytes must independently match the request and pass the cap
   check before dispatch, including on recovery.

### How the optional price check works

The RPC can report a zero minimum even when most zero bids miss their
deadline. During a stall, Engine can request [16 recent signatures](https://solana.com/developers/docs/rpc/http/getsignaturesforaddress)
for the first non-payer writable account in sorted order, then fetch two
[confirmed transactions](https://solana.com/developers/docs/rpc/http/gettransaction)
in parallel. Both must be distinct, successful and less than four slots old.
Engine checks the signed transactions, account writability, explicit CU limits
and prices, receipt slots and fee coverage. It ignores Engine memos. A peer
price is an estimate, and two signatures can come from the same payer.

The entire check has a 120 ms timeout. At most four checks run concurrently
per executor. Payers share results, including misses, for 350 ms per chain
and account. Missing, stale or unsupported evidence leaves the ordinary
estimate in effect. Confirmed peer data never settles a transaction.

### When to skip bidding

A quoted price can include Engine’s own recent bids. Even a second lookup
without the payer can still see transactions writing the same recipient.
In the [separate-recipient control](benchmarks/solana-landing.md), bidding
added 2,246 lamports per simple transfer without improving inclusion. Use
`maxLamports: 0` when sizing alone already meets your target. For more
expensive instructions, compare the same program and account set under
load before choosing a cap. Recheck when your rate changes. Tripling the
simple transfer offer from 16 to 48 requests per slot reduced on-time
inclusion with zero priority spend from 100% to 17.30% in this test.

## Shards, retries and monitoring

Each payer keeps its own feedback by chain, pool, full writable account
set, target, cap and compute size class. A stall can prompt **other pool
members** to check confirmed prices when all those settings and the
non-payer writable accounts match. A sibling only raises its estimate with
verified higher prices. On a positive estimate it can step up to four
times that estimate. The per-transaction cap always applies.

Payers writing to the same account still compete for that account.
Increasing the pool size cannot remove that contention. This policy uses
the configured Solana RPC endpoint.
It does not change the delivery path or add a relay tip.

Concurrent requests can share fee history for 350 ms and processed slots
for 80 ms. A canonical native transfer can reuse sizing for 30 seconds
only with the same chain, payer, recipient, transfer data and ASCII ID
length. Other programs simulate individually. Allow for these calls in
your RPC quota. A zero cap skips the fee and slot lookups altogether.

A failed simulation or unavailable required RPC read retries before signing
within the existing unsigned-job budget. This includes deterministic program
errors during simulation. Check the instructions, balances and RPC support
if jobs repeatedly report `AdaptiveQuoteUnavailable`. Normal preflight
still runs on send. Once Engine records a signed attempt, it can resend
only those bytes. A missing reply, expired blockhash, price spike or restart
never authorizes another signature.
[Recovery procedure](design/rpc-and-solana-recovery.md)

For positive caps, inspect `/metrics` for
`tw_engine_executor_solana_adaptive_landing_slots` (quote to inclusion)
and `tw_engine_executor_solana_adaptive_fee_lamports_total` (including
signature fees). Group by `chain_id` and `outcome` (`on_target`, `late`,
`reverted`). These are diagnostics. Restart, eviction or a delay beyond
120 seconds can discard observations. Use finalized receipts for accounting.
The [benchmark](benchmarks/solana-landing.md) independently times from
before HTTP submission and includes queueing.

[Model, Rust proofs and limits](../formal/solana-landing.md) ·
[Implementation](../executors/src/solana_executor/landing.rs)
