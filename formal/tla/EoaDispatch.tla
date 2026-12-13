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
         included |-> {}, matched |-> {}, ack |-> {}, sent |-> {},
         staleGrant |-> FALSE, stopped |-> FALSE,
         startedLate |-> FALSE, released |-> FALSE, lost |-> FALSE]

\* A retained wire may need a receipt probe. Other groups can finish
\* while it waits. Ownership at the start of a probe cannot grant a send.
Room == s.next - s.head < Slots \/ Fault = "oversubscribe"
Probe ==
    /\ s.stage = "idle" /\ ~s.stopped /\ s.next \in Groups /\ Room
    /\ s' = [s EXCEPT !.stage = "read"]
Begin(hits) ==
    /\ s.stage \in {"idle","read"} /\ ~s.stopped /\ s.next \in Groups /\ Room
    /\ hits \subseteq Wires(s.next)
    /\ s.stage = "read" \/ hits = {}
    /\ s.owner \/ (Fault = "cached" /\ s.stage = "read")
    /\ s' = [s EXCEPT !.stage = "pending", !.included = @ \cup hits,
                 !.staleGrant = @ \/ ~s.owner]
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
    /\ LET hits == Wires(g) \cap s.included
           dispatch == IF Fault = "resend" THEN Wires(g) ELSE Wires(g) \ hits
       IN s' = [s EXCEPT !.ready = @ \ {g}, !.startedLate = @ \/ s.stopped,
                         !.running = @ \cup dispatch, !.sent = @ \cup dispatch,
                         !.returned = @ \cup hits,
                         !.ack = IF Fault = "included" THEN @ \cup hits ELSE @]
\* Hashes label distinct authorized wires. A matching receipt on a
\* recovery probe skips sending and must not announce a new submission.
Reply(w, observation) ==
    /\ w \in s.running
    /\ LET exact == observation = "same"
           accept == exact \/ (observation = Fault)
       IN s' = [s EXCEPT !.running = @ \ {w}, !.returned = @ \cup {w},
                         !.matched = IF exact THEN @ \cup {w} ELSE @,
                         !.ack = IF accept THEN @ \cup {w} ELSE @]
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
    /\ \/ Probe \/ Commit \/ Check \/ Fail \/ Advance \/ LoseOwner \/ LoseClient \/ Finish
       \/ \E hits \in SUBSET Wires(s.next) : Begin(hits)
       \/ \E g \in Groups : Start(g)
       \/ \E w \in 1..5, outcome \in {"same","foreign","missing"} :
            Reply(w, outcome)
Spec == Init /\ [][Next]_vars
TypeOK ==
    /\ {s.next,s.head} \subseteq 1..4 /\ s.head <= s.next
    /\ s.stage \in {"idle","read","pending","check"}
    /\ s.journal \subseteq Groups /\ s.ready \subseteq Groups
    /\ s.matched \subseteq s.returned /\ s.ack \subseteq s.returned
    /\ {s.sent,s.returned,s.running,s.included} \subseteq SUBSET (1..5)
    /\ {s.staleGrant,s.startedLate,s.stopped,s.owner,s.released,s.lost} \subseteq BOOLEAN
Durable == (s.sent \cup s.returned) \subseteq Issued(s.journal)
SkipIncluded == s.sent \cap s.included = {}
Owned == ~s.staleGrant
Bound == /\ s.next - s.head <= Slots /\ Cardinality(s.running) <= 4
Stopped == ~s.startedLate
AllResults == s.released => ~s.lost /\ ~s.stopped /\ s.returned = 1..5
ExactReplies == s.released => s.ack = s.matched
NoSplitReply == ~(s.released /\ s.ack # {} /\ s.ack # s.returned)
NoProbeLoss == ~(s.stage = "read" /\ ~s.owner)
NoRecovery == ~(s.released /\ s.included # {} /\ s.sent # {} /\ s.ack = s.sent)
NoDrain == ~(s.stopped /\ s.sent # {} /\ s.sent \subseteq s.returned)
NoPipeline == ~(s.stage = "check" /\ s.running # {})
NoFinish == ~s.released
============================================================================
