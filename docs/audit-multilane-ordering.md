# Multilane queue order

The queue library now borrows the oldest pending job in a lane.
Ordinary admissions and `RequeuePosition::Last` append on the right.
A borrow removes from the left, where expired leases and
`RequeuePosition::First` enter. A delayed retry joins the chosen end
when it becomes eligible.

Previously, a lane borrowed from the right. A stream of new jobs or
repeated `Last` retries could keep older jobs waiting indefinitely.
The [diagnostics regression](../twmq/src/multilane_diagnostic_tests.rs)
found this after 107 retry cycles. Given a Redis list of `[tail, target]`,
the lane now leases `tail` before `target`. Diagnostic retention is
unchanged.

[Batch-pop tests](../twmq/tests/redis/multilane_batch_pop.rs) exercise
ten rounds of ten lanes and two layouts with 100,000 lanes. The
[retry regression](../twmq/src/multilane_lease_tests.rs) checks each end
of the list for both immediate and delayed reentry with competing jobs.
The tests check borrowing order. Concurrent handlers can finish out of
order and an unlimited stream of explicit `First` retries can still delay
other work.

A second issue affected different lanes across short batches. Two
borrowers in the same second could leave identical scheduling scores.
Redis then selected by name again. The queue now ranks lanes by their
last successful borrow. [LaneOrder](../formal/queue.md#laneorder)
checks the next caller's order as well as the jobs returned now.

The [server](../server/src/queue/manager.rs) uses ordinary queues. The
multilane tests cover users of the standalone library. This change
contributes no speedup to the server benchmarks.
