------------------------------- MODULE EoaWake -------------------------------
EXTENDS Naturals, FiniteSets

CONSTANT Fault
VARIABLE s
vars == <<s>>

\* One wallet. Queued includes scheduled timers. An ordinary backoff cannot
\* be interrupted by admission. A timer marked armed may only move forward
\* for fresh pending work. Eligible still requires a normal poll and lease.
\* Each admission or retry is one projection script. A worker may
\* find the wallet empty before the corresponding success EXEC. New work can
\* race either side of that EXEC, or the expiry of its watched lease.
Ids == {1,2,3}
Init ==
    s = [seen |-> {}, pending |-> {}, done |-> {}, registry |-> {},
         queued |-> 0, active |-> FALSE, dedup |-> FALSE, observedEmpty |-> FALSE,
         stale |-> FALSE, wait |-> "ready", badWake |-> FALSE, advanced |-> FALSE, reawakened |-> FALSE, reused |-> FALSE]

Admit ==
    \E i \in Ids :
        LET fresh == i \notin s.seen
            advance == (s.wait = "armed" /\ Fault # "miss" /\ (fresh \/ Fault = "retry"))
                       \/ (s.wait = "backoff" /\ Fault = "backoff")
            schedule == ~s.dedup \/ Fault = "duplicate"
        IN s' = [s EXCEPT !.seen = @ \cup {i},
              !.pending = IF fresh \/ Fault = "revive" THEN @ \cup {i} ELSE @,
              !.registry = IF Fault = "partial" THEN @ ELSE @ \cup {i},
              !.queued = IF schedule THEN @ + 1 ELSE @, !.dedup = TRUE,
              !.badWake = @ \/ (advance /\ (~fresh \/ s.wait # "armed")),
              !.advanced = @ \/ advance,
              !.wait = IF advance THEN "ready" ELSE @,
              !.reused = @ \/ (fresh /\ schedule /\ s.done # {})]

Pop ==
    /\ s.queued > 0 /\ ~s.active /\ s.wait = "ready"
    /\ s' = [s EXCEPT !.queued = @ - 1, !.active = TRUE]

Drain ==
    /\ s.active /\ ~s.observedEmpty
    /\ s' = [s EXCEPT !.done = @ \cup s.pending, !.pending = {}, !.observedEmpty = TRUE]

Expire ==
    /\ s.active
    /\ s' = [s EXCEPT !.active = FALSE, !.queued = @ + 1, !.observedEmpty = FALSE, !.stale = TRUE]

\* An expired owner has no effect, even after a replacement has started.
StaleAck ==
    /\ s.stale /\ s.active
    /\ s' = [s EXCEPT !.stale = FALSE, !.queued = IF Fault = "lease" THEN @ + 1 ELSE @]

Complete ==
    /\ s.active /\ s.observedEmpty
    /\ LET again == s.pending # {} /\ Fault # "lost"
       IN s' = [s EXCEPT !.dedup = again /\ Fault # "forget", !.active = FALSE,
                 !.observedEmpty = FALSE, !.queued = IF again THEN 1 ELSE 0,
                 !.reawakened = @ \/ again]

\* NACK after an empty read. The trigger is an ordinary receipt timer or
\* a non-interruptible backoff. A racing arrival may already be pending.
Defer ==
    /\ s.active /\ s.observedEmpty
    /\ \E idle \in BOOLEAN :
        LET due == idle /\ s.pending # {} /\ Fault # "during"
        IN s' = [s EXCEPT !.queued = 1, !.active = FALSE, !.observedEmpty = FALSE,
                          !.wait = IF ~idle THEN "backoff" ELSE IF due THEN "ready" ELSE "armed"]
Timer ==
    /\ s.wait # "ready" /\ s' = [s EXCEPT !.wait = "ready"]

Next == Admit \/ Defer \/ Timer \/ Pop \/ Drain \/ Complete \/ Expire \/ StaleAck
Spec == Init /\ [][Next]_vars
TypeOK ==
    /\ s.seen \subseteq Ids /\ s.pending \subseteq Ids /\ s.done \subseteq Ids
    /\ s.registry \subseteq Ids /\ s.queued \in 0..2
    /\ s.wait \in {"ready","backoff","armed"}
    /\ (s.wait # "ready" => s.queued > 0)
    /\ {s.badWake, s.advanced, s.active, s.dedup, s.observedEmpty, s.stale, s.reused, s.reawakened} \subseteq BOOLEAN
HasWork == s.pending # {} => (s.queued > 0 \/ s.active)
NoDuplicate == s.queued + (IF s.active THEN 1 ELSE 0) <= 1
OwnsId == s.dedup = (s.queued > 0 \/ s.active)
Atomic == s.seen = s.registry /\ s.seen = (s.pending \cup s.done)
Immutable == s.pending \cap s.done = {}
FreshEligible == s.wait = "armed" => s.pending = {}
OnlyFresh == ~s.badWake
NoAdvance == ~s.advanced
NoReawakening == ~s.reawakened
NoReuse == ~s.reused
=============================================================================
