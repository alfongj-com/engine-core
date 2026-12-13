# ERC-4337 user operations

## UserOpSend

The send worker can observe a new request, start building and lose its lease.
While it is waiting, another worker may record a signed operation with the
same nonce. An error from the first builder must leave the second operation
eligible for confirmation.

[UserOpSend](tla/UserOpSend.tla) explores this schedule for one request and
two workers. The workers can claim the same payload, propose distinct hashes,
fail, lose a race to cancellation or finish after a competing operation
settles. One crash can remove both workers and the queue projection, including
between a durable write and acknowledgment.

| Decision | Required evidence |
| --- | --- |
| Claim | Same queue ID, admitted payload and generated nonce |
| Send | Acknowledged signed attempt on the admitted replay key |
| Publish a preparation failure | First acknowledged rejection, no signed attempt and no cancellation |
| Replay after a crash | Same retained rejection for the exact intent |
| Settle | One of the authorized operations won. An earlier grant may still reach the network. |

The model checks both winners. Positive witnesses require a stale claim,
recovery of lost failure reporting and settlement by the earlier hash.
Mutations allow a stale read to decide the failure, replace the witness,
skip acknowledgment, substitute the ID or nonce, authorize after closure
or attribute settlement to an unknown hash. Each must violate its named
invariant.

Run only these cases with `python3 formal/check.py --only UserOpSend`.
For the Rust and Redis tests, see the [verification guide](README.md).

## Implementation

[The send worker](../executors/src/external_bundler/send_recovery.rs) checks
the signed operation's own sender and nonce before deriving its hash.
[The journal](../core/src/recovery/preparation_failure.rs) checks the exact
payload, current phase and absence of attempts under the same guard as
broadcast. The original error type survives recovery. A later worker cannot
reuse the old deployment token or replace that error with a new one.
[The process test](../executors/src/external_bundler/send_security_tests.rs)
exits after journal rejection, skips the Redis hook, reopens both stores and
tries both the original payload and a changed nonce. It also tests the reverse
order with broadcast winning.

The model represents one admission as an input. It abstracts the journal
checkpoint protocol, leases, hashes, bundler behavior, actual chain execution
and finality. It does not guarantee termination, delivery of a webhook or
a correct account implementation. See [journal publication](group-commit.md),
[implementation coverage](coverage.md) and
[confirmation identity](../docs/design/confirmation-identity.md).

## UserOpReceipt

[UserOpReceipt](tla/UserOpReceipt.tla) takes a stable history of three signed
hashes at the same replay key. A send response may be missing, or the newest
candidate may have reached confirmation while an older one actually won.
A poll can query the queued hash, the newest recorded hash and one rotating
older hash. Two complete negative polls cover this finite history.

A matching receipt can move a lost response to the confirmation stage. Only
a unique matching event in a canonical, settled transaction can justify the
terminal decision. A chain halt between that check and the journal write
must still prevent publication. The model distinguishes execution of the
outer transaction from the outcome of the user operation.

Fault cases skip an older candidate, substitute a hash, trust a receipt alone,
ignore event or placement conflicts, accept provisional evidence, bypass a
halt, report the last candidate or mistake outer success for inner success.
Witnesses require a recovered send, a winner reached by rotation and an
earlier reverted operation. Run the full family with
`python3 formal/check.py --only UserOp`.

### Rust and process checks

- [History lookup](../core/src/recovery/userop_history.rs) decodes at most
  two records from SQLite and checks their replay key and nested fields.
  [Receipt search](../executors/src/external_bundler/history.rs) recomputes
  each hash and requires the bundled operation to match that specific query.
- [Event validation](../executors/src/external_bundler/event.rs) compares
  the two indexed address words and four data words. The Kani harness checks
  arbitrary 192-byte inputs against an independent encoding and rejects short
  bodies. The reference test changes each byte for both outcomes, truncates
  the data at every length and appends an extra byte. RPC tests cover log
  selection, removed or duplicate logs and inconsistent transaction locations.
- [Worker tests](../executors/src/external_bundler/history_tests.rs) reopen
  a journal with five attempts. Only the oldest has a receipt. They exercise
  the read-only send recovery path, reject substitutions and absent chain
  evidence, then check both success and revert against the retained winner.

The model abstracts queries by their hash and evidence predicates. Its
coverage claim assumes complete negative polls and a fixed history. Dropped
jobs, partial polls, new attempts or persistent backend failures can delay or
prevent progress. There is no fairness or latency guarantee. A trusted
EntryPoint and independent chain RPC, correct deserialization and correct hash
functions are still required. Deployment locks, paymaster decisions and account
policy are outside these models.
