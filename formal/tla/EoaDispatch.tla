---------------------------- MODULE EoaDispatch ----------------------------
EXTENDS Naturals, FiniteSets

CONSTANT Fault
VARIABLE s
vars == <<s>>
Groups == 1..3
Wires(g) == IF g = 3 THEN {5} ELSE {2*g-1,2*g}
Issued(set) == UNION {Wires(g) : g \in set}
Slots == 2

\* The immutable borrowed batch already exists. Groups have two wires
\* except for a final short group. One producer seeks grants while prior
\* RPCs drain. Each group's authorization and post-grant wallet check must
\* finish before dispatch. The lease may expire immediately after a check.
Init ==
    s = [next |-> 1, head |-> 1, stage |-> "idle", owner |-> TRUE,
         journal |-> {}, ready |-> {}, running |-> {}, returned |-> {},
         sent |-> {}, staleGrant |-> FALSE, stopped |-> FALSE,
         startedLate |-> FALSE, released |-> FALSE, lost |-> FALSE]

Begin ==
    /\ s.stage = "idle" /\ ~s.stopped /\ s.next \in Groups /\ s.owner
    /\ (s.next - s.head < Slots \/ Fault = "oversubscribe")
    /\ s' = [s EXCEPT !.stage = "pending"]
Commit ==
    /\ s.stage = "pending"
    /\ s' = [s EXCEPT !.stage = "check",
                 !.journal = IF Fault = "skip" THEN @ ELSE @ \cup {s.next}]
Check ==
    /\ s.stage = "check" /\ (s.owner \/ Fault = "stale")
    /\ s' = [s EXCEPT !.stage = "idle", !.next = @ + 1,
                 !.ready = @ \cup {s.next}, !.staleGrant = @ \/ ~s.owner]
Fail ==
    /\ ~s.stopped /\ s.next \in Groups
    /\ (s.stage # "idle" \/ ~s.owner)
    /\ s' = [s EXCEPT !.stopped = TRUE, !.stage = "idle",
         !.ready = IF Fault = "late" THEN @ ELSE {},
         !.released = Fault = "partial"]
Start(g) ==
    /\ g \in s.ready /\ (~s.stopped \/ Fault = "late")
    /\ s' = [s EXCEPT !.ready = @ \ {g}, !.startedLate = @ \/ s.stopped,
                 !.running = @ \cup Wires(g), !.sent = @ \cup Wires(g)]
Reply(w) ==
    /\ w \in s.running
    /\ s' = [s EXCEPT !.running = @ \ {w}, !.returned = @ \cup {w}]
Advance ==
    /\ s.head \in Groups /\ Wires(s.head) \subseteq s.returned
    /\ s' = [s EXCEPT !.head = @ + 1]
LoseOwner == s.owner /\ s' = [s EXCEPT !.owner = FALSE]
LoseClient ==
    /\ ~s.released
    /\ s' = [s EXCEPT !.lost = TRUE, !.released = Fault = "forget"]
Finish ==
    /\ s.head = 4 /\ s.owner /\ ~s.stopped /\ ~s.released
    /\ s' = [s EXCEPT !.released = TRUE]

\* Release models eligibility for fenced Redis result processing, not
\* on-chain success. An uncertain result cannot recycle a nonce. EoaRecovery
\* covers the per-transaction projection after the batch has returned.
Next ==
    /\ ~s.lost /\ ~s.released
    /\ \/ Begin \/ Commit \/ Check \/ Fail \/ Advance \/ LoseOwner \/ LoseClient \/ Finish
       \/ \E g \in Groups : Start(g)
       \/ \E w \in 1..5 : Reply(w)
Spec == Init /\ [][Next]_vars
TypeOK ==
    /\ {s.next,s.head} \subseteq 1..4 /\ s.head <= s.next
    /\ s.stage \in {"idle","pending","check"}
    /\ s.journal \subseteq Groups /\ s.ready \subseteq Groups
    /\ {s.sent,s.returned,s.running} \subseteq SUBSET (1..5)
    /\ {s.staleGrant,s.startedLate,s.stopped,s.owner,s.released,s.lost} \subseteq BOOLEAN
Durable == s.sent \subseteq Issued(s.journal)
Owned == ~s.staleGrant
Bound == /\ s.next - s.head <= Slots /\ Cardinality(s.running) <= 4
Stopped == ~s.startedLate
AllResults == s.released => ~s.lost /\ ~s.stopped /\ s.returned = 1..5
NoDrain == ~(s.stopped /\ s.sent # {} /\ s.sent = s.returned)
NoPipeline == ~(s.stage = "check" /\ s.running # {})
NoFinish == ~s.released
============================================================================
