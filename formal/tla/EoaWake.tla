------------------------------- MODULE EoaWake -------------------------------
EXTENDS Naturals, FiniteSets

CONSTANT Fault
VARIABLE s
vars == <<s>>

\* One wallet. Each admission or retry is one projection script. A worker may
\* find the wallet empty before the corresponding success EXEC. New work can
\* race either side of that EXEC, or the expiry of its watched lease.
Ids == {1,2,3}
Init ==
    s = [seen |-> {}, pending |-> {}, done |-> {}, registry |-> {},
         queued |-> 0, active |-> FALSE, dedup |-> FALSE, observedEmpty |-> FALSE,
         stale |-> FALSE, reawakened |-> FALSE, reused |-> FALSE]

Admit ==
    \E i \in Ids :
        LET fresh == i \notin s.seen
            schedule == ~s.dedup \/ Fault = "duplicate"
        IN s' = [s EXCEPT !.seen = @ \cup {i},
              !.pending = IF fresh \/ Fault = "revive" THEN @ \cup {i} ELSE @,
              !.registry = IF Fault = "partial" THEN @ ELSE @ \cup {i},
              !.queued = IF schedule THEN @ + 1 ELSE @, !.dedup = TRUE,
              !.reused = @ \/ (fresh /\ schedule /\ s.done # {})]

Pop ==
    /\ s.queued > 0 /\ ~s.active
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

Next == Admit \/ Pop \/ Drain \/ Complete \/ Expire \/ StaleAck
Spec == Init /\ [][Next]_vars
TypeOK ==
    /\ s.seen \subseteq Ids /\ s.pending \subseteq Ids /\ s.done \subseteq Ids
    /\ s.registry \subseteq Ids /\ s.queued \in 0..2
    /\ {s.active, s.dedup, s.observedEmpty, s.stale, s.reused, s.reawakened} \subseteq BOOLEAN
HasWork == s.pending # {} => (s.queued > 0 \/ s.active)
NoDuplicate == s.queued + (IF s.active THEN 1 ELSE 0) <= 1
OwnsId == s.dedup = (s.queued > 0 \/ s.active)
Atomic == s.seen = s.registry /\ s.seen = (s.pending \cup s.done)
Immutable == s.pending \cap s.done = {}
NoReawakening == ~s.reawakened
NoReuse == ~s.reused
=============================================================================
