# Sharing an in-flight RPC read

[SharedRead.tla](tla/SharedRead.tla) models four readers and two independent
queries. Three readers can overlap on one query. A query identifies the endpoint,
cluster, method and parameters. The first reader creates a call. Later readers
can join only while the transport is pending. Completion can return a value or
an error. Cancellation and delivery are independent for each reader. An old
reader can delay taking its answer until the next call is already in flight.

## Implementation correspondence

- [SharedRead](../executors/src/shared_read.rs) holds a weak reference behind
  a mutex. `Read` models checking that the shared future still exists and
  has no answer, or replacing it. The request itself runs outside the mutex.
- `Finish` makes an immutable answer available. Each reader polls its own
  strong handle in `Deliver`. A newer lookup can replace the weak reference
  without changing those handles. `Cancel` drops one reader. Dropping the
  last one releases the transport without starting a background task.
- [EVM fee reads](../executors/src/eoa/worker/fee_reads.rs) have separate slots
  per preparation batch for legacy and dynamic quotes. Caller caps and signing
  remain separate. A batch belongs to a single wallet and provider.
- [Solana reads](../executors/src/solana_executor/status_batcher.rs) share only
  the exact finalized `getLatestBlockhash` query in a single cached client.
  Extra options and different commitments bypass the slot. The hash and
  last valid block height form one answer. This optimization applies only to
  building new instructions. Retained attempts keep their original bytes.

The model checks query separation, a single outstanding call per query, no
cached answers, no unowned work, independence from peer cancellation and
correct answer generation and value. Each property has a fault configuration.
Reachability cases require concurrent different queries, an old answer delivered
during a newer call, shared errors and success after the first reader leaves.

## Limits

This finite model assumes atomic slot inspection and correct weak-reference
and future behavior. It abstracts network retries, hash lifetime, fee market
movement, provider honesty and wall-clock deadlines. It grants no permission
to sign, send, replace or settle. Rust tests exercise dropped futures and a
real HTTP boundary, including 100 overlapping SDK calls, malformed data,
cluster separation and disabled coalescing. The other [protocol models](README.md)
cover authority, recovery and settlement separately.
