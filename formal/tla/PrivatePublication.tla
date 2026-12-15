---------------------- MODULE PrivatePublication --------------------------
EXTENDS Naturals
CONSTANT Fault
VARIABLE s
vars == <<s>>
\* Two concurrent creators. File sync and directory sync are distinct.
Writers == {1,2}
Init ==
    s = [stage |-> [i \in Writers |-> 0], name |-> 0, first |-> 0,
         durable |-> FALSE, printed |-> 0, synced |-> {}, valid |-> {}]
Step(i) ==
    \/ /\ s.stage[i] = 0
       /\ s' = [s EXCEPT !.stage[i] = 1,
                !.name = IF Fault = "partial" THEN i ELSE @]
    \/ /\ s.stage[i] = 1
       /\ s' = [s EXCEPT !.stage[i] = 2, !.synced = @ \cup {i}]
    \/ /\ s.stage[i] = 2
       /\ s' = [s EXCEPT !.stage[i] = 3, !.valid = @ \cup {i}]
    \/ /\ s.stage[i] = 3 \/ (s.stage[i] = 2 /\ Fault = "skip")
       /\ s.name = 0 \/ Fault = "clobber"
       /\ s' = [s EXCEPT !.name = i, !.stage[i] = 4,
                !.first = IF @ = 0 THEN i ELSE @]
    \/ /\ s.stage[i] = 4
       /\ s' = [s EXCEPT !.durable = TRUE, !.stage[i] = 5]
    \/ /\ s.stage[i] = 5 \/ (s.stage[i] = 4 /\ Fault = "dir")
       /\ s' = [s EXCEPT !.printed = i, !.stage[i] = 6]
    \/ /\ s.stage[i] < 6
       /\ s' = [s EXCEPT !.stage[i] = 6]
Next == \E i \in Writers : Step(i)
Spec == Init /\ [][Next]_vars
Complete == s.name = 0 \/ s.name \in s.synced
Verified == s.name = 0 \/ s.name \in s.valid
Stable == s.printed # 0 => s.durable /\ s.printed = s.name
NoOverwrite == s.name = 0 \/ s.name = s.first
NoComplete == s.printed = 0
=========================================================================
