---------------------------- MODULE SharedRead ----------------------------
EXTENDS Naturals, FiniteSets

\* Calls are named by their first reader. A reader has only one request,
\* so its call number is unique even when the first reader disappears.
CONSTANT Fault
VARIABLE s
vars == <<s>>
Readers == {1,2,3,4}
Queries == {1,2}
Query(i) == IF i = 4 THEN 2 ELSE 1
Result == {"ok", "error"}
Waiting(k) == {i \in Readers : s.reader[i] = "waiting" /\ s.call[i] = k}
Running(q) == {k \in Readers : Query(k) = q /\ s.state[k] = "pending"}

Init ==
    s = [reader |-> [i \in Readers |-> "new"], call |-> [i \in Readers |-> 0],
         state |-> [i \in Readers |-> "unused"], slot |-> [q \in Queries |-> 0],
         got |-> [i \in Readers |-> 0], stale |-> FALSE]

\* The slot lock covers upgrade, peek and replacement. The weak handle can
\* still name an old call. It cannot keep a cancelled or completed call open.
Read(i) ==
    /\ s.reader[i] = "new"
    /\ LET q == IF Fault = "cross" THEN 1 ELSE Query(i)
           prev == s.slot[q]
           join == prev # 0 /\ Fault # "split"
                   /\ (s.state[prev] = "pending" \/ Fault = "cache")
           k == IF join THEN prev ELSE i
       IN s' = [s EXCEPT !.reader[i] = "waiting", !.call[i] = k, !.slot[q] = k,
                         !.state[k] = IF join THEN @ ELSE "pending",
                         !.stale = @ \/ (join /\ s.state[k] # "pending")]

Cancel(i) ==
    /\ s.reader[i] = "waiting"
    /\ LET k == s.call[i]
           abort == s.state[k] = "pending" /\ Fault # "retain"
                    /\ (Waiting(k) = {i} \/ Fault = "cancelPeers")
       IN s' = [s EXCEPT !.reader[i] = "dropped",
                         !.state[k] = IF abort THEN "cancelled" ELSE @]

Finish(k) ==
    /\ s.state[k] = "pending"
    /\ \E answer \in Result : s' = [s EXCEPT !.state[k] = answer]

\* Readers poll their own handles, even after a later read replaces the slot.
Deliver(i) ==
    /\ s.reader[i] = "waiting"
    /\ LET k == IF Fault = "latest" THEN s.slot[Query(i)] ELSE s.call[i]
       IN /\ s.state[k] \in Result
          /\ s' = [s EXCEPT !.reader[i] = IF Fault = "success" THEN "ok" ELSE s.state[k],
                             !.got[i] = k]

Next == \E i \in Readers : Read(i) \/ Cancel(i) \/ Finish(i) \/ Deliver(i)
Spec == Init /\ [][Next]_vars
TypeOK ==
    /\ s.reader \in [Readers -> ({"new", "waiting", "dropped"} \cup Result)]
    /\ s.call \in [Readers -> 0..4]
    /\ s.state \in [Readers -> ({"unused", "pending", "cancelled"} \cup Result)]
    /\ s.slot \in [Queries -> 0..4]
    /\ s.got \in [Readers -> 0..4]
    /\ s.stale \in BOOLEAN
Scoped == \A i \in Readers : s.call[i] # 0 => Query(i) = Query(s.call[i])
SingleRead == \A q \in Queries : Cardinality(Running(q)) <= 1
NoCache == ~s.stale
NoOrphan == \A k \in Readers : s.state[k] = "pending" => Waiting(k) # {}
KeepPeers == \A k \in Readers : Waiting(k) # {} => s.state[k] # "cancelled"
OwnGeneration == \A i \in Readers : s.got[i] # 0 => s.got[i] = s.call[i]
HonestResult == \A i \in Readers : s.reader[i] \in Result => s.reader[i] = s.state[s.call[i]]

NoConcurrentReads == ~ (Running(1) # {} /\ Running(2) # {})
NoLateDelivery == ~ (\E i \in Readers : s.got[i] # 0 /\ s.got[i] # s.slot[Query(i)]
                                      /\ s.state[s.slot[Query(i)]] = "pending")
NoSharedError == ~ (\E i,j \in Readers : i # j /\ s.got[i] = s.got[j]
                                          /\ s.reader[i] = "error" /\ s.reader[j] = "error")
NoLeaderLoss == ~ (\E i \in Readers : s.reader[i] = "ok" /\ s.reader[s.call[i]] = "dropped")
=============================================================================
