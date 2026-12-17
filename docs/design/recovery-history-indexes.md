# Recovery history indexes

Engine retains attempts and terminal evidence. A journal can grow far beyond
the current backlog. The [journal schema](../../core/src/recovery.rs) adds
four nonunique indexes to keep routine lookups independent of unrelated
settled work.

| Index | What it helps Engine find |
| --- | --- |
| `terminal_evidence_id_sequence` on `(id, sequence)` | The first committed proof, while retaining contradictory evidence |
| `attempts_id_sequence` on `(id, sequence)` | The newest wire or all attempts for one ID in sequence order |
| `live_admission_ids` on `id` where `state='admitted'` | A page of active work during repair and the live assignments in a pool |
| `quarantined_admission_ids` on `id` where `state='quarantined'` | Unresolved assignments held out of automatic execution |

The [activity query](../../core/src/recovery/activity.rs) reads the last two
indexes in a single SQLite snapshot. It counts assignments using public
credentials, skipping terminal IDs. One query runs at a time per journal,
including after a client disconnect. Its cost can still grow with the live
and quarantined population. Use this query to [check a draining member](../signer-pools.md#check-for-unfinished-work)
and avoid aggressive polling.

The indexes occupy disk and add write work. They preserve row contents,
attempt ordering, replay bindings, application checkpoints and Redis tokens.
They do not change retention or the journal schema version.

## Startup and failure behavior

Fresh initialization creates all four indexes. For an existing ledger,
writable `RecoveryJournal::open` acquires the owner lock, checks the
schema, integrity, namespace and Redis continuity, and creates any missing
indexes in one `BEGIN IMMEDIATE` transaction. A DDL error rolls back the
batch and prevents startup. A second health check follows the index build.

The blocking SQLite task retains the owner across cancellation and runtime
shutdown. Crash recovery depends on [SQLite transactions](https://www.sqlite.org/lang_transaction.html)
and [WAL with FULL sync](https://www.sqlite.org/pragma.html#pragma_synchronous).
Read-only status and export, quarantine, reattachment and offline recovery
leave index migration to the next writable open.

## Rollout

Stop the old owner. Preserve the journal, WAL and Redis projection. Allow
enough disk and startup time for the first build over retained history.
Rehearse large upgrades on a private copy. Start the new binary against
the same journal and namespace. If interrupted, restart and allow SQLite
to recover. Investigate storage or schema errors before continuing.
Never replace the ledger or discard attempts to bypass a migration failure.

These physical indexes can stay in place across compatible binary changes.
Check the [journal rollback constraints](redis-disaster-recovery.md#schema-upgrade-and-rollback)
before changing versions.

## Verification

```sh
python3 scripts/local_redis_tests.py
```

The [migration tests](../../core/src/recovery/history_index_tests.rs) check a
populated pre-index journal, query plans, exact export and token preservation,
repeated and contradictory evidence, read-only access, exclusive ownership,
an unhealthy projection, a partial DDL failure and cancelled startup with
another writer holding the database. The [activity tests](../../core/src/recovery/activity.rs)
compare results and SQLite virtual machine steps before and after adding
100,000 settled rows, and hold a cancelled reader at the SQL lock.

The [September 2026 measurements](https://github.com/alfongj-com/engine-core/blob/load-tests/docs/baselines/capacity-2026-09-26/README.md)
describe the earlier history lookup indexes. The current [local benchmarks](../performance.md)
measure the full release build.
