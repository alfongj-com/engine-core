# Deliver Solana transactions directly to leaders

A priority fee helps a validator choose which transactions to process.
The validator still has to receive the transaction. A successful
[`sendTransaction` response](https://solana.com/docs/rpc/http/sendtransaction)
only means the RPC accepted the submission.

Leader routing gives the same signed transaction another path. Engine keeps
the regular RPC send and can also send the bytes directly to the validators
scheduled to produce blocks. Use it when slow or missing RPC forwards cost
you deadlines. [Compare the local results and overhead](benchmarks/solana-delivery.md).

## Enable one network

Routing defaults to `false`. Set the flag for the network you already use
and restart the workers. Keep the existing RPC, signers and request bodies.

```sh
export APP__SOLANA__DEVNET__LEADER_ROUTING=true
```

Use `LOCAL` for a loopback validator or `MAINNET` for production in place of
`DEVNET`. The flag covers all fixed payers and pools on that network.
There is no new service key to provision. The transport generates an
ephemeral identity separate from the payers. No stake or preferred
validator access comes with it.

Before you enable it, check the following.

- Your trusted RPC supports [`getSlot`](https://solana.com/docs/rpc/http/getslot),
  [`getSlotLeaders`](https://solana.com/docs/rpc/http/getslotleaders),
  [`getClusterNodes`](https://solana.com/docs/rpc/http/getclusternodes)
  and [signed simulation](https://solana.com/docs/rpc/http/simulatetransaction).
  Allow for extra requests during traffic. The RPC is still needed for
  preflight, status and receipts.
- The worker can send UDP to the advertised TPU QUIC addresses. Public
  profiles use IPv4 with a [reserved address filter](../executors/src/solana_executor/leader_policy.rs).
  Local accepts only `127.0.0.1`. All require a port above 1023.
- Your policy permits sharing signed transactions with the selected
  validators directly. A leader sees the worker's source IP. **Keep
  routing off if all transactions must pass through a private relay or
  provider-side screening before publication.** A signed simulation can
  finish while the original send is still pending.

Try the [local comparison](benchmarks/solana-delivery.md#reproduce) first.
On an existing service, compare receipt inclusion, fees, provider usage
and settled transfers per second at comparable load. To turn it off, set
the same flag to `false` and restart. Pending attempts keep their original
signatures. Already submitted copies may still land.

## What happens on a send

1. **Find the current and next distinct leader.** Workers share one
   discovery task per enabled network in the process. It reads the
   processed slot, looks up 32 scheduled slots and considers the first
   eight. It uses only the advertised `tpuQuic` address for each selected
   identity. The QUIC peer must prove possession of that validator key.
   This still depends on honest RPC data.
2. **Send through RPC.** Engine records the signed bytes and debits the
   existing attempt budget before sending with preflight enabled and
   `maxRetries: 0`. A matching acknowledgement permits the direct copies.
3. **Handle a slow RPC.** After 50 ms without a reply, a worker with
   a ready route may also simulate the exact signed transaction with
   `sigVerify: true`, the original blockhash and the same commitment.
   A successful simulation permits direct delivery while the send is
   outstanding. A rejection or different signature observed before the
   write vetoes it. The unsigned simulation for [fee sizing](solana-landing.md)
   never authorizes publication.
4. **Check ownership again.** The worker rechecks its Redis lease and
   the age of the routes before handing bytes to QUIC. A missing route,
   failed check or busy stream can skip a direct copy. The regular RPC
   outcome still drives retries.
5. **Wait for finality.** Either copy can land first. A later RPC error
   can arrive after the direct send. Keep the same ID and check its status.
   Engine needs finalized status and a matching receipt for the signed
   transaction before reporting success or a revert.

Shards share connection setup. They keep their own selected payer, bid,
signature and recovery history. A direct copy never signs again, adds a tip
or changes the fee. A transaction can still execute and pay a fee even if
the RPC reports an error.

## Bounds and diagnostics

A broadcast round allows one RPC send and up to two direct submissions.
The [retained attempt limits](../formal/retained-solana.md) allow 20
ordinary rounds and, after projection loss, at most 20 recovery rounds.
**If the original Redis counter survives until recovery mode activates,**
this permits at most 40 RPC sends and 80 direct stream submissions for
the identity. Rolling that counter back can break the combined bound.
The journal independently enforces the recovery budget. Transport
packets and read-only calls have separate costs.

Discovery waits 300 ms between refreshes, backs off for two seconds on a
failed lookup and stops polling after demand subsides. Contacts are cached
for 60 seconds. Slot observations expire after 1.2 seconds. A repeated
slot cannot renew a stale view. Each cluster allows 32 concurrent signed
probes. The worker can wait up to 450 ms for a route while the send is
pending and gives the probe up to 500 ms. A reply cancels the outstanding
probe. Each extra ownership read has a 125 ms timeout. A probe checks
ownership before simulation and the worker checks again before writing.
Only the final check can add time after the RPC reply.

Use `tw_engine_executor_solana_leader_routing_total` with `chain_id` and
`outcome`. These counters track events. A transfer may cause several.

| Outcome | Meaning |
| --- | --- |
| `connected`, `connect_failed` | Validator handshake and peer check succeeded or failed. Check the UDP policy if failures persist. |
| `discovery_failed`, `no_contact`, `no_route` | A refresh failed, no selected leader had a usable address, or no fresh peer was ready at dispatch. Cold starts can miss the first send. |
| `probe`, `probe_busy`, `probe_unavailable` | A signed simulation started, the concurrency limit was reached, or the check could not authorize delivery. |
| `acknowledged`, `overtook_rpc` | The worker attempted direct delivery after a matching acknowledgement or ahead of the RPC reply. |
| `unacknowledged`, `withheld` | Missing or mismatched acknowledgement, or a final gate prevented the write. |
| `lease_timeout`, `lease_error`, `lease_lost` | An ownership read exceeded 125 ms, Redis returned an error, or the worker no longer owned the attempt. Check disk and Redis latency before adding workers. |
| `stream_finished`, `stream_busy` | The local QUIC stack accepted the whole stream or could not finish it immediately. Only receipts establish inclusion. |

[Failure model and proofs](../formal/solana-delivery.md) ·
[Operating Engine Core](operations.md)
