------------------------- MODULE JournalLanes ------------------------------
EXTENDS Naturals, Sequences, FiniteSets
CONSTANT Fault
VARIABLE s
vars == <<s>>

\* Two callers share EVM chain 1. Chain 2 competes for the one dedicated
\* slot. The fourth caller uses an independent Solana lane. Calls repeat.
Clients == 1..4
Sol == 4
Evm == 1..2
Scope(i) == CASE i \in {1,2} -> 1 [] i = 3 -> 2 [] OTHER -> 3
Dedicated == 1
Overflow == 2
Independent == 3
Lanes == 1..3
Members(q) == {q[j] : j \in DOMAIN q}
Busy == {i \in Clients : s.route[i] # 0}
Contenders == Members(s.global) \cup ({s.owner} \ {0})
Using(lane) == {i \in Busy : s.route[i] = lane}

Init ==
    s = [slot |-> 0, route |-> [i \in Clients |-> 0],
         wait |-> [lane \in Lanes |-> <<>>],
         global |-> <<>>, owner |-> 0, seen |-> {}, skipped |-> FALSE,
         reused |-> FALSE]

\* A live reference includes queued and not-yet-resumed acquires. An
\* existing slot remains usable during overflow. No lookup may evict a
\* referenced slot or promote a live overflow chain.
Lane(i) ==
    IF i = Sol THEN Independent
    ELSE IF s.slot = Scope(i) THEN Dedicated
    ELSE IF Using(Overflow) # {} /\ Fault # "promote" THEN Overflow
    ELSE IF Using(Dedicated) # {} /\ Fault # "evict" THEN Overflow
    ELSE Dedicated
Call(i) ==
    /\ i \notin Busy
    /\ LET lane == Lane(i)
       IN s' = [s EXCEPT !.route[i] = lane, !.wait[lane] = Append(@,i),
                 !.slot = IF lane = Dedicated THEN Scope(i) ELSE @,
                 !.reused = @ \/ (lane = Dedicated /\ s.slot # 0 /\ s.slot # Scope(i))]

\* Only a lane head can compete on the global FIFO. The permit spans the
\* complete mutex turn. Work served by another task can retire a waiter.
Enter(i) ==
    /\ i \in Busy
    /\ LET lane == s.route[i]
           held == Contenders \cap Using(lane)
       IN /\ s.wait[lane] # <<>> /\ Head(s.wait[lane]) = i
          /\ held = {} \/ Fault = "parallel"
             \/ (Fault = "early" /\ held = {s.owner})
          /\ s' = [s EXCEPT !.wait[lane] = Tail(@),
                    !.global = IF Fault = "jump" THEN <<i>> \o @ ELSE Append(@,i)]

Begin(i) ==
    /\ s.owner = 0 /\ s.global # <<>> /\ Head(s.global) = i
    /\ LET peer == i # Sol /\ Sol \in Members(s.global)
       IN s' = [s EXCEPT !.owner = i, !.global = Tail(@),
                  !.skipped = @ \/ (peer /\ Scope(i) \in s.seen),
                  !.seen = IF peer THEN @ \cup {Scope(i)} ELSE {}]
Finish(i) ==
    /\ s.owner = i /\ Fault # "stuck"
    /\ s' = [s EXCEPT !.owner = 0, !.route[i] = 0]
Withdraw(i) ==
    /\ i \in Busy /\ s.owner # i
    /\ s' = [s EXCEPT !.route[i] = 0,
             !.wait[s.route[i]] = SelectSeq(@, LAMBDA x : x # i),
             !.global = IF Fault = "leak" THEN @ ELSE SelectSeq(@, LAMBDA x : x # i),
             !.seen = IF i = Sol THEN {} ELSE @]

Advance(i) == Enter(i) \/ Begin(i) \/ Finish(i)
Next == \E i \in Clients : Call(i) \/ Withdraw(i) \/ Advance(i)
Spec == Init /\ [][Next]_vars /\ (\A i \in Clients : WF_vars(Advance(i)))

TypeOK ==
    /\ s.slot \in 0..2 /\ s.route \in [Clients -> 0..3]
    /\ s.owner \in 0..4 /\ s.global \in Seq(Clients)
    /\ \A l \in Lanes : s.wait[l] \in Seq(Clients)
    /\ s.seen \subseteq Evm /\ {s.skipped,s.reused} \subseteq BOOLEAN
Accounted ==
    /\ Contenders \subseteq Busy /\ s.owner \notin Members(s.global)
    /\ Len(s.global) = Cardinality(Members(s.global))
    /\ \A l \in Lanes : /\ Members(s.wait[l]) = Using(l) \ Contenders
                         /\ Len(s.wait[l]) = Cardinality(Members(s.wait[l]))
Stable == \A i \in Using(Dedicated) : s.slot = Scope(i)
OneLane == \A i,j \in Busy : Scope(i) = Scope(j) => s.route[i] = s.route[j]
OneTurn == \A i,j \in Contenders : i # j => Scope(i) # Scope(j)
NoRepeat == ~s.skipped
Completion == \A i \in Clients : (i \in Busy) ~> (i \notin Busy)
NoReuse == ~s.reused
NoBacklog == ~(Cardinality(Contenders) = 3 /\ Cardinality(Busy) = 4)
NoPinnedWait == ~(Using(Dedicated) = {} /\ Using(Overflow) = {1,2})
NoPeers == ~(s.seen = Evm /\ Sol \in Members(s.global))
============================================================================
