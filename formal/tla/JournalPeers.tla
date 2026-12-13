-------------------------- MODULE JournalPeers -----------------------------
EXTENDS Naturals, Sequences, FiniteSets, TLC
CONSTANT Fault
VARIABLE s
vars == <<s>>

\* Three scoped peers around a ring and one unscoped queue (4). A and B
\* can compete for one ID in the same phase. B can also conflict with
\* the final ID of a range from A. All queue permutations are possible.
Scopes == 1..4
Calls == <<"unscoped","pair","a","check","b","settle","other">>
Keys == [i \in Scopes |-> CASE i=4 -> <<1>> [] i=1 -> <<2,3,4>>
                                  [] i=2 -> <<5,6>> [] i=3 -> <<7>>]
Members(q) == {q[i] : i \in DOMAIN q}
Scope(c) == CHOOSE i \in Scopes : c \in Members(Keys[i])
Ids(c) == CASE c=2 -> {1,2} [] c=6 -> {2} [] c \in {3,5} -> {3} [] OTHER -> {c+3}
Phase(c) == IF c=5 THEN 3 ELSE c
Orders(q) == {[i \in 1..n |-> q[p[i]]] : p \in Permutations(DOMAIN q), n \in 0..Len(q)}
Queues == Orders(Keys[1]) \X Orders(Keys[2]) \X Orders(Keys[3]) \X Orders(Keys[4])
Cost(q) == Len(q) + (IF 2 \in Members(q) THEN 1 ELSE 0)
Budget == 4
Compatible(a,b) == Ids(a) \cap Ids(b) = {}
                    \/ (Scope(a) = Scope(b) /\ Phase(a) = Phase(b))
Fits(q,c) == Cost(Append(q,c)) <= Budget /\ \A b \in Members(q) : Compatible(b,c)
After(i) == (i % 3) + 1
Peer(q,i) ==
    IF i = 4 THEN 0
    ELSE IF q[After(i)] # <<>> THEN After(i)
    ELSE IF q[After(After(i))] # <<>> THEN After(After(i))
    ELSE 0
Init ==
    \E q \in Queues, i \in Scopes :
        /\ q[i] # <<>>
        /\ s = [start |-> q, leader |-> i, lane |-> i,
                rest |-> q, staged |-> <<>>, done |-> FALSE]

MayStage(q,c) ==
    LET ids == IF Fault = "tail" /\ c=2 THEN {1} ELSE Ids(c)
    IN /\ Cost(Append(q,c)) <= Budget \/ Fault = "size"
       /\ \A b \in Members(q) :
            ids \cap Ids(b) = {} \/ (Phase(b) = Phase(c) /\ (Scope(b) = Scope(c) \/ Fault = "merge"))
Stage ==
    /\ ~s.done /\ s.rest[s.lane] # <<>>
    /\ LET c == Head(s.rest[s.lane])
       IN /\ MayStage(s.staged,c)
          /\ s' = [s EXCEPT !.rest[s.lane] = Tail(@), !.staged = Append(@,c)]
Advance ==
    /\ ~s.done
    /\ (IF s.rest[s.lane] = <<>> THEN TRUE
        ELSE ~MayStage(s.staged,Head(s.rest[s.lane])) \/ Fault = "early")
    /\ LET peer == Peer(s.start,s.leader)
           pick == IF Fault = "unknown" /\ s.leader # 4 THEN 4 ELSE peer
           next == s.lane = s.leader /\ pick # 0 /\ Fault # "skip"
       IN s' = [s EXCEPT !.done = ~next, !.lane = IF next THEN pick ELSE @]

Next == Stage \/ Advance
Spec == Init /\ [][Next]_vars
Prefix(i) == SelectSeq(s.staged,LAMBDA x : Scope(x) = i)
Chosen == Peer(s.start,s.leader)
TypeOK == s.leader \in Scopes /\ s.lane \in Scopes /\ s.done \in BOOLEAN
          /\ s.staged \in Seq(DOMAIN Calls) /\ \A i \in Scopes : s.rest[i] \in Seq(DOMAIN Calls)
FIFO == \A i \in Scopes : s.start[i] = Prefix(i) \o s.rest[i]
Allowed == \A c \in Members(s.staged) : Scope(c) \in {s.leader,Chosen}
Priority ==
    /\ Prefix(s.leader) = SubSeq(s.staged,1,Len(Prefix(s.leader)))
    /\ (s.done \/ s.lane # s.leader) =>
        (s.rest[s.leader] = <<>> \/ ~Fits(Prefix(s.leader),Head(s.rest[s.leader])))
Maximal == (s.done /\ Chosen # 0) =>
    (s.rest[Chosen] = <<>> \/ ~Fits(s.staged,Head(s.rest[Chosen])))
Capacity == Cost(s.staged) <= Budget
Isolation == \A a,b \in Members(s.staged) : Compatible(a,b)
NoWrap == ~(s.done /\ s.leader = 3 /\ 1 \in {Scope(c) : c \in Members(s.staged)})
NoRange == ~(s.done /\ {2,5} \subseteq Members(s.staged) /\ s.rest[2] = <<6>>)
============================================================================
