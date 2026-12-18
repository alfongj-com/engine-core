-------------------------- MODULE Type4Barrier ---------------------------
EXTENDS Naturals
CONSTANT Fault
VARIABLE s
vars == <<s>>

\* One durable type-4 barrier above a recycled gap. The following user
\* request is already queued. Only the current wallet owner can write.
Live == s.phase \in {"borrowed", "submitted"}
Init ==
    s = [phase |-> "borrowed", gap |-> TRUE, request |-> TRUE, lost |-> FALSE,
         cachedHigh |-> FALSE, restarted |-> FALSE, lagged |-> FALSE,
         wrongFill |-> FALSE, released |-> FALSE, freshHigh |-> FALSE]

Fill ==
    /\ s.gap
    /\ s' = [s EXCEPT !.gap = FALSE, !.wrongFill = Fault = "userGap"]
Promote ==
    /\ s.phase = "borrowed"
    /\ s' = [s EXCEPT !.phase = "submitted"]
Reject ==
    /\ s.phase = "borrowed"
    /\ \E p \in {"rollback", "recycled"} : s' = [s EXCEPT !.phase = p]
LoseRequest ==
    /\ s.phase = "submitted"
    /\ s' = [s EXCEPT !.request = FALSE, !.lost = TRUE]
RestoreRequest ==
    /\ ~s.request
    /\ s' = [s EXCEPT !.request = TRUE]
Include ==
    /\ s.phase = "submitted" /\ ~s.gap
    /\ s' = [s EXCEPT !.cachedHigh = TRUE]
Cleanup ==
    /\ s.phase = "submitted" /\ s.cachedHigh /\ s.request
    /\ s' = [s EXCEPT !.phase = "clean"]
Restart ==
    s' = [s EXCEPT !.restarted = TRUE, !.released = Fault = "restart"]

\* A missing request does not erase a submitted score. Latest is sampled
\* for this decision only and may lag the durable allocator floor.
Reconcile ==
    LET occupied == Live /\ ~(s.phase = "submitted" /\ ~s.request /\ Fault = "metadata")
        returned == s.phase \in {"rollback", "recycled"}
    IN /\ ~occupied
       /\ \E latest \in {"unknown", "equal", "higher"} :
           LET advanced == latest = "higher"
               release == returned \/ advanced
                          \/ (Fault = "cache" /\ s.cachedHigh)
                          \/ (Fault = "equal" /\ latest = "equal")
           IN s' = [s EXCEPT !.released = release, !.freshHigh = advanced /\ ~returned,
                    !.lagged = @ \/ (s.phase = "clean" /\ ~advanced)]

Next == ~s.released /\
    (Fill \/ Promote \/ Reject \/ LoseRequest \/ RestoreRequest \/
     Include \/ Cleanup \/ Restart \/ Reconcile)
Spec == Init /\ [][Next]_vars

OccupiedBlocks == Live => ~s.released
FreshAfterCleanup == s.phase = "clean" /\ s.released => s.freshHigh
GapUsesNoop == ~s.wrongFill
NoRecovery == ~(s.released /\ s.phase = "clean" /\ s.lagged /\ s.restarted /\ s.lost)
NoReturn == ~(s.released /\ s.phase = "recycled" /\ ~s.freshHigh)
=========================================================================
