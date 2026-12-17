---------------------------- MODULE EoaHydration ----------------------------
EXTENDS Naturals, FiniteSets

CONSTANT Fault
VARIABLE s
vars == <<s>>
Ids == {1,2}
Kinds == {"pending", "borrowed", "submitted"}
Data == {"ok", "missing", "malformed", "id", "chain", "wallet"}
Choices(lane) == IF lane = "borrowed" THEN Data \cup {"field", "hash"} ELSE Data
Healthy == [i \in Ids |-> "ok"]

\* Two observed scheduling entries and the results of looking up each
\* request by ID. A lookup can fail or yield another wallet's data.
\* There is no assumption that both reads occurred in one Redis turn.
Init ==
    \E k \in Kinds, input \in [Ids -> Data \cup {"field", "hash"}] :
        /\ input \in [Ids -> Choices(k)]
        /\ s = [kind |-> k, input |-> input, slots |-> Ids, step |-> "lookup",
                repaired |-> FALSE, returned |-> {}]

Load ==
    /\ s.step = "lookup"
    /\ LET accepted == {i \in s.slots : s.input[i] \in {"ok",Fault}}
           all == accepted = Ids
           missing == {i \in Ids : s.input[i] = "missing"}
       IN s' = [s EXCEPT
           !.step = IF all THEN "ready" ELSE "blocked",
           !.returned = IF all \/ Fault = "partial" THEN accepted ELSE {},
           !.slots = IF Fault = "delete" THEN @ \ missing ELSE @]

\* Outside the worker, restore exact evidence and retry the lookup.
\* Repair cannot recreate a slot deleted by an earlier stale reader.
Restore ==
    /\ s.step = "blocked" /\ ~s.repaired
    /\ s' = [s EXCEPT !.input = Healthy, !.step = "lookup", !.repaired = TRUE]

Spec == Init /\ [][Load \/ Restore]_vars

TypeOK ==
    /\ s.kind \in Kinds /\ s.input \in [Ids -> Choices(s.kind)]
    /\ s.slots \subseteq Ids /\ s.returned \subseteq Ids
    /\ s.step \in {"lookup","ready","blocked"} /\ s.repaired \in BOOLEAN
ReadOnly == s.slots = Ids
ExactScope == s.step = "ready" => s.input = Healthy
Complete == s.step = "ready" => s.returned = Ids
NoPartial == s.step # "ready" => s.returned = {}
Available == s.step = "blocked" => s.input # Healthy
NoRetry == ~(s.step = "ready" /\ s.repaired)
NoMixed == ~(s.step = "blocked" /\ s.input[1] = "ok" /\ s.input[2] # "ok")
============================================================================
