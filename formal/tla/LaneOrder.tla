---------------------------- MODULE LaneOrder -------------------------------
EXTENDS Naturals, Sequences, FiniteSets, TLC
CONSTANT Fault
(***************************************************************************
 One atomic multilane pop, expanded into private steps. Three persistent
 lanes can each have zero, one or two ordinary jobs ready after housekeeping.
 An empty lane can have delayed work, and borrowed jobs keep a lane indexed.
 Input ranks are order-isomorphic to the sorted Redis scores, with ties broken
 by lane ID. The public observation is the sequence of jobs and the sorted
 order for the next call. Neither rank magnitude nor lease expiry is modeled.
 ***************************************************************************)
Lanes == 1..3
Job(l, i) == 10 * l + i
Rank(order, lane) == CHOOSE i \in DOMAIN order : order[i] = lane
Sorted(ranks) ==
    CHOOSE p \in Permutations(Lanes) :
        \A i,j \in Lanes : i < j =>
              \/ ranks[p[i]] < ranks[p[j]]
              \/ ranks[p[i]] = ranks[p[j]] /\ p[i] < p[j]

VARIABLES origin, ready, limit, ring, left, loan, ranks, done
vars == <<origin, ready, limit, ring, left, loan, ranks, done>>

Init ==
    /\ origin \in Permutations(Lanes)
    /\ ready \in [Lanes -> 0..2]
    /\ limit \in 0..6
    /\ ring = origin /\ left = ready /\ loan = <<>>
    /\ ranks = [l \in Lanes |-> Rank(origin,l)] /\ done = FALSE

(* This ring represents the linked indexes inside one Redis script.
   Unavailable lanes leave the ring for this call. Each successful loan
   moves to the back and overwrites that lane's tentative final rank. *)
More == /\ ~done /\ ring # <<>>
        /\ Len(loan) < limit + (IF Fault = "extra" THEN 1 ELSE 0)
Step ==
    /\ More
    /\ LET l == Head(ring)
           i == IF Fault = "lifo" THEN left[l] ELSE ready[l] - left[l] + 1
           tail == Tail(ring)
           turn == CASE Fault = "tie" -> 4
                     [] Fault = "first" /\ ranks[l] > 3 -> ranks[l]
                     [] OTHER -> 4 + Len(loan)
       IN IF left[l] = 0 THEN
             /\ ring' = IF Fault = "stop" THEN <<>> ELSE tail
             /\ UNCHANGED <<left,loan,ranks>>
          ELSE
             /\ left' = [left EXCEPT ![l] = @ - 1]
             /\ loan' = Append(loan, Job(l,i))
             /\ ring' = IF Fault = "repeat" THEN ring ELSE Append(tail,l)
             /\ ranks' = [ranks EXCEPT ![l] = turn]
    /\ UNCHANGED <<origin,ready,limit,done>>
Finish ==
    /\ ~done /\ ~More /\ done' = TRUE
    /\ UNCHANGED <<origin,ready,limit,ring,left,loan,ranks>>
Spec == Init /\ [][Step \/ Finish]_vars

(* Independent specification: one complete wave of oldest jobs followed
   by the wave of second jobs. An invocation takes exactly a prefix. *)
Slot(l,i) == IF ready[l] >= i THEN <<Job(l,i)>> ELSE <<>>
Wave(i) == Slot(origin[1],i) \o Slot(origin[2],i) \o Slot(origin[3],i)
Plan == Wave(1) \o Wave(2)
Count == IF limit > Len(Plan) THEN Len(Plan) ELSE limit
Visits(l) == {i \in DOMAIN loan : loan[i] \div 10 = l}
Last(l) == IF Visits(l) = {} THEN Rank(origin,l)
           ELSE 3 + (CHOOSE i \in Visits(l) : \A j \in Visits(l) : i >= j)

TypeOK == /\ origin \in Permutations(Lanes) /\ limit \in 0..6
          /\ ready \in [Lanes -> 0..2] /\ left \in [Lanes -> 0..2]
          /\ Len(ring) <= 3 /\ \A i \in DOMAIN ring : ring[i] \in Lanes
          /\ ranks \in [Lanes -> 1..9] /\ done \in BOOLEAN
WithinBudget == Len(loan) <= limit
FairPrefix == loan = SubSeq(Plan, 1, Len(loan))
Conservation == \A l \in Lanes : left[l] + Cardinality(Visits(l)) = ready[l]
WorkConserving == done => Len(loan) = Count
NextTurn == done => Sorted(ranks) = Sorted([l \in Lanes |-> Last(l)])
NoSkippedLane == done /\ limit >= 3 =>
                 \A l \in Lanes : ready[l] > 0 => \E i \in Visits(l) : i <= 3
NoPartialRound == ~(done /\ ready = <<2,2,2>> /\ limit = 4 /\
                     origin = <<3,1,2>> /\ Sorted(ranks) = <<1,2,3>>)
=============================================================================
