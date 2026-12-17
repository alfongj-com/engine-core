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

## StatusFanout

A call to `getSignatureStatuses` returns one value per input position.
Two workers looking up the same signature still have separate positions.
[StatusFanout](tla/StatusFanout.tla) models one endpoint and four one-shot
callers, two for a duplicate signature. Up to three logical polls can hold
capacity. Up to two requests of two polls each may be in flight and reply in
either order. The [Rust coordinator](../executors/src/solana_executor/status_batcher.rs)
uses 256 permits, four requests, 32 positions per request and a configurable
collection window. The default is 5 ms. [Kani](rust/src/lib.rs) checks
that only integers from 1 to 25 are accepted by [the constructor](../executors/src/solana_executor/finality.rs)
and that all convert exactly to milliseconds. The model permits arbitrary
time before dispatch.

- Admission takes a permit. Cancelling a waiter leaves the permit with its
  poll until pruning, reply or shutdown. Dispatch takes a FIFO prefix after
  pruning closed receivers. It fixes the positions of the remaining callers.
- A failed transport or malformed envelope fails the whole request. A bad
  item fails only its position. In-flight cancellation cannot shift a
  neighbor's result. An absent status stays absent and a provisional status
  stays provisional. A reply grants no permission to settle.
- The invariants account for every admitted poll and check capacity, distinct
  membership and delivery. The completion property assumes weakly fair service
  of this finite set, including an eventual response or timeout. Shutdown
  resolves outstanding polls. Witnesses require full capacity with overlapping
  requests, duplicate positions and a successful reply after peer cancellation.

The model treats response fanout as one step. It omits the channel internals,
timer and runtime scheduling, individual permit releases within the loop and
the SDK parser. A deliberately reordered provider response breaks position
correctness. An honest, ordered endpoint remains an assumption. See the
[HTTP and cancellation tests](../executors/src/solana_executor/status_batcher_tests.rs)
and [runtime behavior](../docs/design/solana-status-batching.md).

### Replay response positions

[`formal/replay.py`](replay.py) extracts every distinct request and reply
from the positive model. [The observer](StatusFanoutObservations.tla)
records the two caller IDs, the damaged position or envelope, and each
receiver's fate. A missing second position is different from a cancelled
call, an error and a valid absent status. The [216 reviewed rows](fanout-observations.json)
include each order of the two callers that share a signature.

A [Rust test](../executors/src/solana_executor/fanout_observations.rs)
enqueues each row on the running coordinator and waits for the outbound
HTTP request before cancelling the specified listeners. It compares every
live reply, verifies that held capacity returns and checks the request count.
Each row runs alone, at the outer edges of a 32-signature request and in
the middle of another full request. The three layouts exercise a short reply,
an RPC rejection and a missing context for envelope errors. Item errors use
a malformed entry, a slot beyond the context and conflicting outcome fields.
Every layout runs at the minimum (1 ms), default (5 ms) and maximum
(25 ms) collection times. Across the three windows, that covers
1,944 HTTP requests and 42,696 positions, including ordinary
neighboring polls. This projection starts after dispatch. Overlapping
requests and cancellation before dispatch have separate tests.
