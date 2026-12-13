---------------------------- MODULE SqlDispatch -----------------------------
EXTENDS Naturals, FiniteSets

CONSTANT Fault
VARIABLES pc, detached, permits, held, closing, closed
vars == <<pc, detached, permits, held, closing, closed>>
Clients == 1..3
Owned == 1..2
Limit == 2
Phases == {"idle","waiting","submitted","sql","done","cancelled"}
Active == {i \in Clients : pc[i] \in {"waiting","submitted","sql"}}
Blocking == {i \in Clients : pc[i] \in {"submitted","sql"}}
InSQL == {i \in Clients : pc[i] = "sql"}

Init ==
    /\ pc = [i \in Clients |-> "idle"]
    /\ detached = {} /\ permits = {} /\ held = {}
    /\ closing = FALSE /\ closed = FALSE

\* Owned tasks register before spawn, including tasks not yet polled.
\* Nonmutating reads can wait outside the mutation shutdown barrier.
Begin(i) ==
    /\ pc[i] = "idle"
    /\ (i \notin Owned \/ ~closing \/ Fault = "late")
    /\ pc' = [pc EXCEPT ![i] = "waiting"]
    /\ UNCHANGED <<detached, permits, held, closing, closed>>
Submit(i) ==
    /\ pc[i] = "waiting"
    /\ (Cardinality(permits) < Limit \/ Fault = "overflow")
    /\ pc' = [pc EXCEPT ![i] = "submitted"]
    /\ permits' = permits \cup {i}
    /\ held' = held \cup {i}
    /\ UNCHANGED <<detached, closing, closed>>
Run(i) ==
    /\ pc[i] = "submitted"
    /\ (InSQL = {} \/ Fault = "parallel")
    /\ pc' = [pc EXCEPT ![i] = "sql"]
    /\ UNCHANGED <<detached, permits, held, closing, closed>>
Finish(i) ==
    /\ pc[i] = "sql"
    /\ (Fault # "stuck" \/ i \notin detached)
    /\ pc' = [pc EXCEPT ![i] = "done"]
    /\ permits' = permits \ {i} /\ held' = held \ {i}
    /\ UNCHANGED <<detached, closing, closed>>

\* Caller cancellation cannot unschedule an owned mutation or a submitted
\* blocking query. Slot and file ownership live inside the closure.
Detach(i) ==
    /\ i \in Active \ detached
    /\ detached' = detached \cup {i}
    /\ pc' = IF pc[i] = "waiting" /\ (i \notin Owned \/ Fault = "abandon")
             THEN [pc EXCEPT ![i] = "cancelled"] ELSE pc
    /\ permits' = IF Fault = "early" THEN permits \ {i} ELSE permits
    /\ held' = IF Fault = "unlock" THEN held \ {i} ELSE held
    /\ UNCHANGED <<closing, closed>>
Close ==
    /\ ~closing /\ closing' = TRUE
    /\ UNCHANGED <<pc, detached, permits, held, closed>>
Drain ==
    /\ closing /\ ~closed /\ (Active \cap Owned = {} \/ Fault = "drain")
    /\ closed' = TRUE
    /\ UNCHANGED <<pc, detached, permits, held, closing>>

Progress(i) == Submit(i) \/ Run(i) \/ Finish(i)
Next == Close \/ Drain \/ (\E i \in Clients : Begin(i) \/ Detach(i) \/ Progress(i))
Spec == Init /\ [][Next]_vars /\ WF_vars(Drain)
        /\ (\A i \in Clients : WF_vars(Progress(i)))

TypeOK == pc \in [Clients -> Phases] /\ {detached,permits,held} \subseteq SUBSET Clients
          /\ {closing,closed} \subseteq BOOLEAN
Bounded == Cardinality(Blocking) <= Limit
Exclusive == Cardinality(InSQL) <= 1
PermitLifetime == permits = Blocking
OwnerLifetime == held = Blocking
Registered == \A i \in Owned : pc[i] # "cancelled"
Drained == closed => Active \cap Owned = {}
Completion == (closing ~> closed) /\ (\A i \in Clients : (i \in Active) ~> (i \notin Active))
NoDetachedWork == detached \cap Blocking = {}
NoClosedRead == ~(closed /\ 3 \in Blocking)
NoOwnedFinish == ~(1 \in detached /\ pc[1] = "done" /\ closed)
NoContention == ~(Cardinality(Blocking) = Limit /\ Active = Clients)
============================================================================
