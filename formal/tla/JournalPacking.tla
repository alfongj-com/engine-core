--------------------------- MODULE JournalPacking ---------------------------
EXTENDS Naturals, FiniteSets, Sequences

CONSTANT Fault
VARIABLE s
vars == <<s>>

\* One chain turn. Operations may arrive in any order. A broadcast range
\* occupies two slots. Both A retries can coexist and must be compared
\* against staged predecessors. Only the second wire conflicts with settle.
Calls == {"a", "retry", "pair", "settle", "prepare", "fail"}
Ids(c) == CASE c = "pair" -> {1,2}
             [] c = "settle" -> {2}
             [] c \in {"a","retry"} -> {3}
             [] c = "fail" -> {1}
             [] OTHER -> {4}
Kind(c) == IF c = "retry" THEN "a" ELSE c
Budget == 4
Members(q) == {q[i] : i \in 1..Len(q)}
Cost(q) == Len(q) + (IF "pair" \in Members(q) THEN 1 ELSE 0)
Compatible(a,b) == Ids(a) \cap Ids(b) = {} \/ Kind(a) = Kind(b)
Fits(q,c) == Cost(Append(q,c)) <= Budget /\ \A b \in Members(q) : Compatible(b,c)

\* The sequence is a prefix of an arbitrary permutation. "done" freezes
\* the live cohort, with any blocked caller left at the head of the queue.
Init ==
    s = [arrived |-> <<>>, staged |-> <<>>, waiting |-> <<>>,
         frozen |-> <<>>, done |-> FALSE]

Arrive ==
    /\ ~s.done /\ Len(s.arrived) < Cardinality(Calls)
    /\ \E c \in Calls \ Members(s.arrived) :
        LET q == s.staged
            seen == IF Fault = "tail" /\ c = "pair" THEN {1} ELSE Ids(c)
            mayJoin == /\ (s.waiting = <<>> \/ Fault = "skip")
                       /\ (Cost(Append(q,c)) <= Budget \/ Fault = "budget")
                       /\ \A b \in Members(q) : seen \cap Ids(b) = {}
                              \/ Kind(b) = Kind(c) \/ Fault = "ignore"
            keep == mayJoin /\ ~(Fault = "stall" /\ q = <<>>)
        IN s' = [s EXCEPT !.arrived = Append(@,c),
               !.staged = IF keep THEN Append(@,c) ELSE @,
               !.waiting = IF keep THEN @ ELSE Append(@,c)]
Freeze ==
    /\ ~s.done /\ s.arrived # <<>>
    /\ s' = [s EXCEPT !.done = TRUE, !.frozen = s.staged]
Late ==
    /\ s.done /\ Len(s.arrived) < Cardinality(Calls)
    /\ \E c \in Calls \ Members(s.arrived) :
       LET join == Fault = "late" /\ s.waiting = <<>> /\ Fits(s.staged,c)
       IN s' = [s EXCEPT !.arrived = Append(@,c),
                  !.staged = IF join THEN Append(@,c) ELSE @,
                  !.waiting = IF join THEN @ ELSE Append(@,c)]
Next == Arrive \/ Freeze \/ Late
Spec == Init /\ [][Next]_vars
TypeOK ==
    /\ {s.arrived,s.staged,s.waiting,s.frozen} \subseteq Seq(Calls)
    /\ s.done \in BOOLEAN /\ Len(s.arrived) = Cardinality(Members(s.arrived))
FIFO == s.arrived = s.staged \o s.waiting
Bound == Cost(s.staged) <= Budget
Disjoint == \A a,b \in Members(s.staged) : Compatible(a,b)
Progress == s.arrived # <<>> => s.staged # <<>>
Cut == s.done => s.staged = s.frozen
NoSharedTurn == ~(s.done /\ Members(s.frozen) = {"pair","a","prepare"})
NoConflictCut == ~(s.frozen = <<"a","retry","settle">> /\ s.waiting = <<"pair","prepare">>)
============================================================================
