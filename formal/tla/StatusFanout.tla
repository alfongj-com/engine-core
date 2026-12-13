-------------------------- MODULE StatusFanout ------------------------------
EXTENDS Naturals, Sequences, FiniteSets
CONSTANT Fault
VARIABLE s
vars == <<s>>

\* One endpoint with four one-shot logical polls. 1 and 2 are distinct
\* waiters for the same signature. Scale the actor bounds down to expose
\* saturation, cancellation, concurrent flights and out-of-order replies.
Ids == 1..4
Capacity == 3
Width == 2
Flights == 2
Members(b) == {b[j] : j \in DOMAIN b}
Flying == UNION {Members(b) : b \in s.flight}
Active == Members(s.queue) \cup Flying
Value(i) == CASE i \in {1,2} -> "provisional"
              [] i = 3 -> "absent"
              [] OTHER -> "finalized"

Init ==
    s = [accepted |-> {}, held |-> {}, cancelled |-> {}, done |-> {},
         queue |-> <<>>, flight |-> {}, closed |-> FALSE,
         shifted |-> FALSE, survivor |-> FALSE]

Accept(i) ==
    /\ ~s.closed /\ i \notin s.accepted
    /\ Cardinality(s.held) < Capacity \/ Fault = "overflow"
    /\ s' = [s EXCEPT !.accepted = @ \cup {i}, !.held = @ \cup {i},
                     !.queue = Append(@, i)]

Cancel(i) ==
    /\ i \in Active \ s.cancelled
    /\ s' = [s EXCEPT !.cancelled = @ \cup {i},
             !.held = IF Fault = "early" THEN @ \ {i} ELSE @]

\* The actor may prune a closed receiver before constructing the HTTP
\* request. It must never prune that position out of an in-flight request.
Prune(i) ==
    /\ i \in Members(s.queue) \cap s.cancelled
    /\ s' = [s EXCEPT !.queue = SelectSeq(@, LAMBDA j : j # i),
             !.held = @ \ {i}, !.cancelled = @ \ {i}, !.done = @ \cup {i}]

Dispatch(n) ==
    /\ n <= Len(s.queue)
    /\ Cardinality(s.flight) < Flights \/ Fault = "inflight"
    /\ LET b == SubSeq(s.queue, 1, n)
           merge == Fault = "dedup" /\ {1,2} \subseteq Members(b)
       IN /\ Members(b) \cap s.cancelled = {}
          /\ s' = [s EXCEPT !.queue = SubSeq(@, n+1, Len(s.queue)),
                    !.flight = @ \cup {IF merge THEN <<b[1]>> ELSE b}]

\* damage = 0 denotes a malformed envelope, wrong length or transport
\* error. A single bad entry is local to its own position. Len(b)+1
\* denotes a fully valid response. The provider normally preserves order.
Expected(b,damage,j) ==
    IF damage = 0 \/ damage = j THEN "error" ELSE Value(b[j])

Delivered(b,damage,j) ==
    LET earlier == {k \in 1..(j-1) : b[k] \in s.cancelled}
        pos == CASE Fault = "compact" -> j - Cardinality(earlier)
                 [] Fault = "provider" -> Len(b)+1-j
                 [] OTHER -> j
        raw == Value(b[pos])
    IN IF damage = 0 THEN (IF Fault = "envelope" THEN "absent" ELSE "error")
       ELSE IF Fault = "poison" /\ damage <= Len(b) THEN "error"
       ELSE IF Fault = "abort" /\ Members(b) \cap s.cancelled # {} THEN "error"
       ELSE IF damage = pos THEN (IF Fault = "null" THEN "absent" ELSE "error")
       ELSE IF Fault = "promote" /\ raw = "provisional" THEN "finalized"
       ELSE raw

Reply(b,damage) ==
    /\ Fault # "stuck"
    /\ LET ids == Members(b)
           open == {j \in DOMAIN b : b[j] \notin s.cancelled}
           wrong == \E j \in open : Delivered(b,damage,j) # Expected(b,damage,j)
       IN s' = [s EXCEPT !.held = @ \ ids, !.done = @ \cup ids,
                !.cancelled = @ \ ids, !.flight = @ \ {b},
                !.shifted = @ \/ wrong,
                !.survivor = @ \/ (2 \in open /\ b[1] \in s.cancelled
                                    /\ damage = 3 /\ ~wrong)]

\* Dropping the actor resolves pending and dispatched polls with an error.
Shutdown ==
    /\ ~s.closed
    /\ s' = [s EXCEPT !.closed = TRUE, !.queue = <<>>, !.flight = {},
             !.held = {}, !.cancelled = {},
             !.done = IF Fault = "detach" THEN @ ELSE s.accepted]

Service == (\E i \in Ids : Prune(i)) \/ (\E n \in 1..Width : Dispatch(n)) \/
           (\E b \in s.flight : \E damage \in 0..(Len(b)+1) : Reply(b,damage))
Next == Service \/ Shutdown \/ (\E i \in Ids : Accept(i) \/ Cancel(i))
Spec == Init /\ [][Next]_vars /\ WF_vars(Service)

TypeOK ==
    /\ s.accepted \subseteq Ids /\ s.held \subseteq Ids
    /\ s.cancelled \subseteq Active /\ s.done \subseteq s.accepted
    /\ s.queue \in Seq(Ids) /\ (\A b \in s.flight : b \in Seq(Ids))
    /\ {s.closed,s.survivor,s.shifted} \subseteq BOOLEAN
CapacityHeld == s.held = Active
Bounded == Cardinality(s.held) <= Capacity /\ Cardinality(s.flight) <= Flights
           /\ (\A b \in s.flight : Len(b) \in 1..Width)
Accounted ==
    /\ s.accepted = Active \cup s.done /\ Active \cap s.done = {}
    /\ Len(s.queue) = Cardinality(Members(s.queue)) /\ Members(s.queue) \cap Flying = {}
    /\ \A b \in s.flight : Len(b) = Cardinality(Members(b))
    /\ \A a,b \in s.flight : a # b => Members(a) \cap Members(b) = {}
Position == ~s.shifted
Completion == \A i \in Ids : (i \in s.accepted) ~> (i \in s.done)
NoOverlap == ~(Cardinality(s.held) = Capacity /\ Cardinality(s.flight) = Flights)
NoDuplicates == ~(\E b \in s.flight : {1,2} \subseteq Members(b))
NoSurvivor == ~s.survivor
============================================================================
