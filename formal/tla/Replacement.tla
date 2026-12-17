--------------------------- MODULE Replacement ---------------------------
EXTENDS Naturals, FiniteSets
CONSTANT Fault
VARIABLE s
vars == <<s>>
\* One durable replay key. Integers are distinct signed wire identities.
\* A smaller bound lets the model reach saturation, crashes and recovery.
Limit == 3
Wires == 1..(Limit + 1)
Init ==
    \E filler \in BOOLEAN :
    s = [noop |-> filler, db |-> 1, index |-> {1}, entries |-> 1,
         stage |-> "idle", owner |-> TRUE, ready |-> FALSE, early |-> FALSE,
         stale |-> FALSE, sent |-> {}, cut |-> FALSE, repaired |-> FALSE,
         blocked |-> FALSE, crossed |-> FALSE, full |-> FALSE]

Tick ==
    /\ s.stage = "idle"
    /\ s' = [s EXCEPT !.ready = TRUE]
Prepare ==
    /\ s.stage = "idle" /\ s.owner /\ (s.ready \/ Fault = "rapid")
    /\ (~s.noop \/ Fault = "noop")
    /\ s.db < Limit + 1 /\ (s.db < Limit \/ Fault = "cap")
    /\ s' = [s EXCEPT !.stage = "signed", !.ready = FALSE,
             !.early = @ \/ ~s.ready]
Grant ==
    /\ s.stage = "signed" /\ s.owner
    /\ s' = [s EXCEPT !.db = @ + 1, !.stage = "granted"]
Refuse ==
    /\ s.stage = "signed"
    /\ s' = [s EXCEPT !.stage = "idle"]
Replay ==
    /\ s.stage = "idle" /\ s.owner
    /\ s' = [s EXCEPT !.stage = "granted",
             !.full = @ \/ (s.db = Limit /\ s.db \in s.index)]
Publish ==
    /\ s.stage = "granted" \/ (s.stage = "signed" /\ Fault = "order")
    /\ s.owner \/ Fault = "stale"
    /\ s.entries <= Limit + 1
    /\ LET w == IF s.stage = "signed" THEN s.db + 1 ELSE s.db
       IN s' = [s EXCEPT !.index = @ \cup {w}, !.stage = "visible",
                !.entries = IF w \in s.index /\ Fault # "duplicates" THEN @ ELSE @ + 1,
                !.stale = @ \/ ~s.owner]
Send ==
    /\ s.stage = "visible" /\ s.owner
    /\ \E lost \in BOOLEAN :
        s' = [s EXCEPT !.stage = "idle", !.sent = @ \cup {s.db},
              !.repaired = @ \/ (s.cut /\ s.db > 1),
              !.blocked = s.noop /\ lost]
Continue ==
    /\ s.stage = "idle" /\ s.owner /\ s.noop
    /\ ~s.blocked \/ Fault = "gap"
    /\ s' = [s EXCEPT !.crossed = @ \/ s.blocked]
Lose ==
    /\ s.owner
    /\ s' = [s EXCEPT !.owner = FALSE]
Restart ==
    s' = [s EXCEPT !.owner = TRUE, !.stage = "idle", !.blocked = FALSE,
          !.cut = @ \/ (s.stage = "granted" /\ s.db \notin s.index)]
Next == Tick \/ Prepare \/ Grant \/ Refuse \/ Replay \/ Publish \/ Send
        \/ Continue \/ Lose \/ Restart
Spec == Init /\ [][Next]_vars
TypeOK == /\ s.db \in Wires /\ s.index \subseteq Wires /\ s.sent \subseteq s.index
          /\ s.stage \in {"idle","signed","granted","visible"}
JournalFirst == s.index \subseteq 1..s.db
NoDuplicates == s.entries = Cardinality(s.index)
Rebuildable == s.db <= Limit
NoEarlyBump == ~s.early
NoStaleProjection == ~s.stale
NoNoopReplacement == s.noop => s.db = 1
StopsAtGap == ~s.crossed
NoRepairedSend == ~s.repaired
NoFullReplay == ~s.full
=========================================================================
