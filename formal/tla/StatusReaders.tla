------------------------ MODULE StatusReaders ----------------------------
EXTENDS Naturals, FiniteSets
CONSTANT Fault
VARIABLE s
vars == <<s>>
\* Limit two instead of eight. Both single-ID and page reads may detach
\* after acquisition and retain work across the publication check.
Readers == 1..3
Init == s = [busy |-> {}, held |-> {}, detached |-> {}, single |-> {}, leak |-> FALSE]
Take(i,get) ==
    /\ i \notin s.busy
    /\ Cardinality(s.held) < 2 \/ (get /\ Fault = "get")
    /\ s' = [s EXCEPT !.busy = @ \cup {i}, !.held = @ \cup {i},
              !.single = IF get THEN @ \cup {i} ELSE @]
Disconnect(i) ==
    /\ i \in s.busy \ s.detached
    /\ s' = [s EXCEPT !.detached = @ \cup {i},
              !.held = IF Fault = "cancel" THEN @ \ {i} ELSE @]
Read(i,matches) ==
    /\ i \in s.busy
    /\ LET decode == matches \/ (i \in s.single /\ Fault = "foreign")
       IN s' = [s EXCEPT !.leak = @ \/ (decode /\ ~matches)]
Finish(i) ==
    /\ i \in s.busy
    /\ s' = [s EXCEPT !.busy = @ \ {i}, !.held = @ \ {i},
              !.single = @ \ {i}, !.detached = @ \ {i}]
Next == \E i \in Readers :
    \/ \E b \in BOOLEAN : Take(i,b) \/ Read(i,b)
    \/ Disconnect(i)
    \/ Finish(i)
Spec == Init /\ [][Next]_vars
Bound == Cardinality(s.busy) <= 2
CapacityHeld == s.held = s.busy
Scoped == ~s.leak
NoMix == ~(s.busy = s.detached /\ Cardinality(s.single) = 1 /\ Cardinality(s.busy) = 2)
=========================================================================
