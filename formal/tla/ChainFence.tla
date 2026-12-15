--------------------------- MODULE ChainFence ---------------------------
EXTENDS Naturals
CONSTANT Fault
VARIABLE s
vars == <<s>>
Chains == 1..2
\* One unsigned intent per chain. A worker may start a remote read
\* before another worker detects a fork. Only the journal decision counts.
Init ==
    s = [accepted |-> {}, reading |-> {}, rejected |-> {}, halted |-> {},
         detected |-> {}, late |-> FALSE, projected |-> {}, other |-> FALSE]

Reserve(i) ==
    /\ i \notin s.accepted /\ (i \notin s.halted \/ Fault = "admit")
    /\ s' = [s EXCEPT !.accepted = @ \cup {i}, !.late = @ \/ i \in s.halted]
Prepare(i) ==
    /\ i \in s.accepted \ (s.halted \cup s.rejected \cup s.reading)
    /\ s' = [s EXCEPT !.reading = @ \cup {i}]
Reject(i) ==
    /\ i \in s.reading /\ (i \notin s.halted \/ Fault = "reject")
    /\ s' = [s EXCEPT !.rejected = @ \cup {i}, !.reading = @ \ {i},
             !.late = @ \/ i \in s.halted, !.other = @ \/ (s.halted \ {i} # {})]
Project(i) ==
    /\ i \in s.rejected \cap s.halted
    /\ s' = [s EXCEPT !.projected = @ \cup {i}]
Fork(i) ==
    /\ i \notin s.halted
    /\ s' = [s EXCEPT !.halted = @ \cup {i}, !.detected = @ \cup {i}]
Restart ==
    s' = [s EXCEPT !.reading = {}, !.halted = IF Fault = "restart" THEN {} ELSE @]
Next == Restart \/ (\E i \in Chains: Reserve(i) \/ Prepare(i) \/ Reject(i) \/ Project(i) \/ Fork(i))
Spec == Init /\ [][Next]_vars
Consistent == /\ s.rejected \subseteq s.accepted /\ s.accepted \subseteq Chains
              /\ s.projected \subseteq s.rejected /\ s.reading \cap s.rejected = {}
Durable == s.detected = s.halted
NoNewDecision == ~s.late
NoIndependentRejection == ~s.other
NoReplay == s.projected = {}
=========================================================================
