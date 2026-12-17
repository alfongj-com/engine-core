---------------------------- MODULE UserOpSend ------------------------------
EXTENDS Naturals

\* One admission fixes the queue ID, the complete payload (including a
\* generated nonce) and the sender/EntryPoint replay scope. Two workers may
\* race with distinct candidate operations at that same nonce. An acknowledged
\* SQLite write is abstracted by Ack. The actual publication protocol and
\* conflicting terminal evidence have separate models.
CONSTANT Fault
VARIABLE s
vars == <<s>>
Workers == 1..2
Inputs == {"valid","otherId","otherNonce"}
Open == {"ready","bound"}
Init == s = [
    phase |-> "ready", signed |-> {}, emitted |-> {}, won |-> 0,
    worker |-> [w \in Workers |-> "idle"], clean |-> {},
    failure |-> 0, cancelled |-> FALSE, published |-> 0,
    pending |-> FALSE, crash |-> FALSE, recovered |-> FALSE,
    stale |-> FALSE, substituted |-> FALSE, early |-> FALSE,
    retired |-> FALSE, acknowledged |-> {}]

\* Workers can retain an obsolete view that the operation has not yet been
\* attempted. The only authoritative check for rejection is at the write.
Claim(w, input) ==
    /\ s.worker[w] = "idle" /\ ~s.pending /\ s.phase \in Open
    /\ input = "valid" \/ (input = "otherId" /\ Fault = "id")
                        \/ (input = "otherNonce" /\ Fault = "nonce")
    /\ s' = [s EXCEPT !.worker[w] = "building",
         !.substituted = @ \/ input # "valid",
         !.clean = IF s.signed = {} THEN @ \cup {w} ELSE @]

Reject(w) ==
    /\ s.worker[w] = "building" /\ ~s.pending
    /\ IF s.phase = "ready" \/ (Fault = "bound" /\ s.phase = "bound")
       THEN s' = [s EXCEPT !.phase = "rejected", !.failure = w,
                           !.worker[w] = "project", !.pending = TRUE]
       ELSE IF Fault = "cached" /\ w \in s.clean /\ s.signed # {}
       THEN s' = [s EXCEPT !.worker[w] = "done", !.published = w, !.stale = TRUE]
       ELSE IF s.phase = "rejected"
       THEN s' = [s EXCEPT !.worker[w] = "project"]
       ELSE s' = [s EXCEPT !.worker[w] = "done"]

Cancel ==
    /\ ~s.pending /\ s.phase = "ready"
    /\ s' = [s EXCEPT !.phase = "cancelled", !.cancelled = TRUE, !.pending = TRUE]

Authorize(w) ==
    /\ s.worker[w] = "building" /\ ~s.pending
    /\ s.phase \in Open \/ (s.phase = "rejected" /\ Fault = "afterReject")
                        \/ (s.phase = "cancelled" /\ Fault = "afterCancel")
                        \/ (s.phase = "settled" /\ Fault = "afterSettlement")
    /\ s' = [s EXCEPT !.worker[w] = "grant", !.phase = "bound",
                      !.pending = TRUE, !.signed = @ \cup {w},
                      !.retired = @ \/ s.phase = "settled"]

Ack ==
    /\ s.pending
    /\ s' = [s EXCEPT !.pending = FALSE, !.acknowledged = s.signed]

Emit(w) ==
    /\ s.worker[w] = "grant" /\ (w \in s.acknowledged \/ Fault = "grant")
    /\ s' = [s EXCEPT !.worker[w] = "done", !.emitted = @ \cup {w}]

Project(w) ==
    /\ s.worker[w] = "project" /\ (~s.pending \/ Fault = "early")
    /\ s' = [s EXCEPT !.worker[w] = "done", !.early = @ \/ s.pending,
                      !.published = IF Fault = "last" THEN w ELSE s.failure]

\* Each signed hash may independently be the winner. Polling, reorgs and
\* receipt identity are separate obligations. A grant issued before another
\* operation settles can still reach the network after that settlement.
Settle(w) ==
    /\ s.phase = "bound" /\ ~s.pending
    /\ w \in s.emitted \/ (Fault = "foreign" /\ w \notin s.signed)
    /\ s' = [s EXCEPT !.phase = "settled", !.won = w, !.pending = TRUE]

\* Forget both volatile workers and the job projection. Preserve the journal
\* and in-flight checkpoint. Reconstruction must use the retained witness.
Crash ==
    /\ ~s.crash
    /\ s' = [s EXCEPT !.crash = TRUE, !.worker = [w \in Workers |-> "done"],
                      !.published = 0]

ReplayFailure ==
    /\ s.crash /\ ~s.pending /\ s.phase = "rejected" /\ s.published = 0
    /\ s' = [s EXCEPT !.published = IF Fault = "restart" THEN 3 - s.failure
                                   ELSE s.failure, !.recovered = TRUE]

Next == Ack \/ Cancel \/ Crash \/ ReplayFailure
        \/ \E w \in Workers : Reject(w) \/ Authorize(w) \/ Emit(w) \/ Project(w)
                              \/ Settle(w) \/ (\E i \in Inputs : Claim(w, i))
Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ s.phase \in Open \cup {"rejected","cancelled","settled"}
    /\ s.worker \in [Workers -> {"idle","building","grant","project","done"}]
    /\ s.signed \subseteq Workers /\ s.emitted \subseteq Workers
    /\ s.acknowledged \subseteq Workers /\ s.clean \subseteq Workers
    /\ {s.won,s.failure,s.published} \subseteq 0..2
    /\ {s.cancelled,s.pending,s.crash,s.recovered,s.stale,s.substituted,
        s.early,s.retired} \subseteq BOOLEAN
ExactClaim == ~s.substituted
SignedBeforeEmit == s.emitted \subseteq s.acknowledged
RejectionIsUnsigned == s.failure # 0 => s.signed = {}
CancellationIsUnsigned == s.cancelled => s.signed = {}
ProjectionHasProof == s.published # 0 => s.published = s.failure /\ s.signed = {}
NoCachedFailure == ~s.stale
NoEarlyFailure == ~s.early
WinnerWasAuthorized == s.won # 0 => s.won \in s.signed
ClosedToNewGrants == ~s.retired
NoRecoveredFailure == ~s.recovered
NoEarlierWinner == ~(s.won = 1 /\ s.emitted = Workers)
NoReadyRace == ~(s.clean = Workers /\ s.phase = "bound" /\ s.worker[2] = "done"
                  /\ s.signed = {1})
=============================================================================
