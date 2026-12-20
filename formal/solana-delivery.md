# Solana leader delivery

A send can reach a validator while the RPC is silent, reports a failure,
or returns a different signature. The safety question is whether this
can change the payment, spend a second send credit without authorization,
or give the caller a false terminal result.

## Model

[SolanaDelivery.tla](tla/SolanaDelivery.tla) follows one arbitrary request
assigned to either of two payers. A reserved wire represents the complete
signed transaction, including its payer, instructions, blockhash and bid.
The model allows two debits, loss of ownership, interruption before or
after a send, a signed simulation racing the RPC, and a restart. Delivery
can fail forever. The [retained attempt model](retained-solana.md)
checks the original and recovery counters, including production limits.
The combined bound assumes the original Redis counter survives until
recovery mode activates.
The [pricing model](solana-landing.md) covers the bid before reservation.

| Invariant | Condition at the modeled boundary |
| --- | --- |
| `Identical` | All submitted copies equal the one reserved wire. |
| `Debited` | Every RPC submission uses a debit. At most two direct copies per submission. |
| `Unique` | One direct fanout per debit. Repeated leader slots earn one copy. |
| `Fenced` | The worker observes ownership immediately before direct dispatch. |
| `Checked` | Matching RPC acknowledgement, or a successful signed simulation while the RPC is pending. A known rejection or mismatch vetoes the latter. |
| `Scoped` | Only the current and next distinct eligible producers in the view can receive a copy. Disabled, expired, foreign and wrong-identity views have none. |
| `FinalOnly` | Only a matching, finalized receipt can resolve the transaction as successful or reverted. |

TLC visited **4,800 distinct states** in the [positive configuration](tla/SolanaDelivery.cfg).
The [nine negative controls](models.json) exercise a premature write, a
substitute wire, lost ownership, absent preflight, an ignored reply, a
wrong peer, duplicate targets, a second fanout and premature success.
Each has to fail its designated invariant. Two witness searches require
reachable traces for a direct send followed by a lost reply and finalized
success, and for a replay with four direct copies and a finalized revert.

## Rust checks

Kani compiles the [production decisions](../executors/src/solana_executor/leader_policy.rs)
directly in the [proof crate](rust/src/lib.rs).

- Check every combination of RPC acknowledgement, signed preflight,
  ownership and route freshness.
- For arbitrary 64-bit slots and times, reject rollback and preserve
  the observation time when a slot repeats.
- For schedules of length zero through nine, compare the first two
  distinct leaders within eight slots with an independent reverse scan.
  The decision uses equality only. The ninth element checks the boundary.
- Compare the local and public address filters against an independent
  integer range specification over all IPv4 addresses and ports.

The [runner](rust/check.py) also requires five targeted mutations to fail.
[QUIC integration tests](../executors/src/solana_executor/leaders/tests.rs)
exercise peer identity, rotation, shared discovery and malformed contacts.
[Worker tests](../executors/src/solana_executor/delivery_tests.rs) use Redis,
HTTP and real QUIC streams to compare bytes, exercise the race and check
the last ownership fence. The [validator trials](../docs/benchmarks/solana-delivery.md)
compare finalized receipts with the relay's record of every RPC forward.

## Limits

The model treats ownership observation and stream submission as one action.
Redis and transport are separate systems. The implementation checks the
lease after preflight and performs no further asynchronous wait before
submitting the copies. Ownership can still change immediately afterwards.
A packet already handed to a transport cannot be withdrawn on a restart.

RPC truth, the mapping from the cluster schedule to validator identities,
TLS, cryptography, byte encoding, operating-system routing, network delivery
and validator scheduling are outside these proofs. Eligibility, preflight
and finalized receipt verification are abstract inputs. The checks do
not prove a refinement of the entire asynchronous worker, a landing
deadline, or progress through a provider outage.

## Reproduce

```sh
python3 formal/check.py --only SolanaDelivery
python3 formal/rust/check.py --timeout 600 --jobs 2
python3 scripts/local_redis_tests.py
```

[Prerequisites and full verification](README.md#run-locally) ·
[Enable routing and interpret metrics](../docs/solana-delivery.md)
