-------------------------- MODULE PendingRemoval --------------------------
EXTENDS Naturals
CONSTANT Fault
VARIABLE s
vars == <<s>>

\* Preparation and journal authority have already been established. The
\* target set contains one failure and one scheduler-only terminal cleanup.
\* Another worker may have taken the lease or reserved a member in the gap.
Init == \E own, complete, reserved, writable, arrival \in BOOLEAN:
    s = [owner |-> own, present |-> complete, borrowed |-> reserved,
         valid |-> writable, arrived |-> arrival, unrelated |-> arrival,
         attempts |-> 0, removed |-> FALSE, failed |-> FALSE, hooks |-> 0]

Eligible == s.owner /\ s.present /\ ~s.borrowed
Ready == Eligible /\ s.valid
Guard == (s.owner \/ Fault = "owner")
         /\ (s.present \/ Fault = "missing")
         /\ (~s.borrowed \/ Fault = "borrowed")
         /\ (~s.removed \/ Fault = "duplicate")
         /\ (~s.arrived \/ Fault # "watch")
Turn ==
    /\ s.attempts < 2
    /\ s' = [s EXCEPT !.attempts = @ + 1,
        !.removed = @ \/ (Guard /\ (s.valid \/ Fault = "partial")),
        !.failed = @ \/ (Guard /\ s.valid),
        !.hooks = IF Guard /\ s.valid THEN @ + 1 ELSE @,
        !.unrelated = @ /\ ~(Guard /\ s.valid /\ Fault = "clear")]

Spec == Init /\ [][Turn]_vars
Fenced == s.removed => Eligible
AllOrNothing == (s.removed = s.failed) /\ (s.failed = (s.hooks > 0))
RetainArrivals == s.unrelated = s.arrived
ReadyProgress == (s.attempts > 0 /\ Ready) => s.removed
AtMostOnce == s.hooks <= 1
NoCommitAfterArrival == ~(s.arrived /\ s.attempts = 2 /\ s.hooks = 1)
============================================================================
