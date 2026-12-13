----------------------------- MODULE PoolRotation --------------------------
EXTENDS Naturals
CONSTANT Fault
VARIABLE s
vars == <<s>>

\* One named pool, one family. Two request IDs can share a member.
\* The proposed file has no authority until a successful restart.
Keys == 1..2
Ids == 1..2
Modes == {"eligible","draining","absent"}
Rosters == [Keys -> Modes]
Fresh(r) == {k \in Keys : r[k] = "eligible"}
Installed(r) == {k \in Keys : r[k] # "absent"}
None == <<0,0>>
Proposals == {<<i,k>> : i \in Ids, k \in Keys} \cup {None}
Live == {i \in Ids : s.pin[i] # 0 /\ i \notin s.done}
Required == {s.pin[i] : i \in Live}
Assigned(k) == {i \in Live : s.pin[i] = k}
Valid(r) == Required \subseteq Installed(r)
CanUse(i,k) ==
    IF s.pin[i] = 0 THEN
        k \in (IF Fault = "new" THEN Installed(s.active) ELSE Fresh(s.active))
    ELSE
        \/ /\ k = s.pin[i]
           /\ (IF i \in s.done THEN Fault # "forget" \/ k \in Installed(s.active)
               ELSE k \in (IF Fault = "freeze" THEN Fresh(s.active) ELSE Installed(s.active)))
        \/ /\ Fault = "fallback" /\ k \in Fresh(s.active)

Init ==
    LET r == [k \in Keys |-> "eligible"]
    IN s = [active |-> r, proposed |-> r, owner |-> r, running |-> TRUE,
        pin |-> <<0,0>>, pending |-> None, done |-> {}, moved |-> FALSE,
        badAssign |-> FALSE, early |-> FALSE, lateRetry |-> FALSE,
        drainedRetry |-> FALSE, completedDrain |-> FALSE]

\* A sequence of single-key edits covers all candidate rosters.
\* Restoring a backed-up file can reintroduce an absent identity.
Edit ==
    \E k \in Keys, m \in Modes :
        /\ m # s.proposed[k]
        /\ (m # "absent" \/ s.proposed[k] = "draining" \/ Fault = "early")
        /\ LET r == [s.proposed EXCEPT ![k] = m]
           IN s' = [s EXCEPT !.proposed = r,
                       !.early = @ \/ (m = "absent" /\ s.proposed[k] # "draining"),
                       !.active = IF Fault = "hotEdit" THEN r ELSE @]
Stop ==
    /\ s.running
    /\ s' = [s EXCEPT !.running = FALSE,
                        !.pending = IF Fault = "stale" THEN @ ELSE None]
Start ==
    /\ ~s.running
    /\ (Valid(s.proposed) \/ Fault = "missing")
    /\ s' = [s EXCEPT !.active = s.proposed, !.owner = s.proposed, !.running = TRUE]

Resolve ==
    /\ s.running /\ s.pending = None
    /\ \E i \in Ids, k \in Keys :
        /\ CanUse(i,k)
        /\ s' = [s EXCEPT !.pending = <<i,k>>]
Admit ==
    /\ s.running /\ s.pending # None
    /\ LET i == s.pending[1]
           k == s.pending[2]
        IN s' = [s EXCEPT !.pending = None, !.pin[i] = k,
            !.moved = @ \/ s.pin[i] \notin {0,k},
            !.badAssign = @ \/ (s.pin[i] = 0 /\ k \notin Fresh(s.active)),
            !.lateRetry = @ \/ (i \in s.done /\ k \notin Installed(s.active)),
            !.drainedRetry = @ \/ (i \in Live /\ s.active[k] = "draining")]
Settle ==
    /\ s.running
    /\ \E i \in Live :
        /\ s.pin[i] \in Installed(s.active)
        /\ s' = [s EXCEPT !.done = @ \cup {i},
                 !.completedDrain = @ \/ (s.active[s.pin[i]] = "draining" /\ Fresh(s.active) = {})]

Next == Edit \/ Stop \/ Start \/ Resolve \/ Admit \/ Settle
Spec == Init /\ [][Next]_vars

TypeOK == {s.active,s.proposed,s.owner} \subseteq Rosters
    /\ s.pin \in [Ids -> 0..2] /\ s.pending \in Proposals /\ s.done \subseteq Ids
    /\ {s.moved,s.badAssign,s.early,s.lateRetry,s.drainedRetry,
        s.completedDrain,s.running} \subseteq BOOLEAN
StableFile == s.running => s.active = s.owner
LiveKeys == s.running => Valid(s.active)
NoEarlyRetirement == ~s.early
FreshOnly == ~s.badAssign
SameKey == ~s.moved
\* While this roster is in use, a drained key's active set can only
\* shrink. A report of zero remains zero until the next owner starts.
DrainStep == \A k \in Keys :
    (s.running /\ s'.running /\ s.active[k] = "draining")
        => (Assigned(k))' \subseteq Assigned(k)
DrainingOnlyShrinks == [][DrainStep]_vars
NoPendingDrain == IF s.running /\ s.pending # None
                  THEN s.active[s.pending[2]] = "draining" => s.pin[s.pending[1]] # 0
                  ELSE TRUE
StillUsable == s.running => \A i \in Live : CanUse(i,s.pin[i])
Archived == s.running => \A i \in s.done : CanUse(i,s.pin[i])
NoLateRetry == ~s.lateRetry
NoDrainedRetry == ~s.drainedRetry
NoPausedSettlement == ~(s.completedDrain /\ s.running /\ Fresh(s.active) = {})
NoSplit == ~(s.pin = <<1,2>> /\ s.active[1] = "draining" /\ s.active[2] = "eligible" /\ Live = Ids)
============================================================================
