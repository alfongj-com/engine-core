---------------------------- MODULE HealthSnapshot --------------------------
EXTENDS Naturals, FiniteSets

CONSTANT Fault
VARIABLE s
vars == <<s>>
Probes == {1,2,3}
Init ==
    s = [unseen |-> Probes, waiting |-> {}, frozen |-> {}, eligible |-> {},
         ok |-> {}, disconnected |-> {}, rejected |-> {},
         reading |-> FALSE, closed |-> FALSE, valid |-> TRUE,
         observed |-> FALSE, stale |-> FALSE, falseSuccess |-> FALSE,
         shared |-> FALSE, late |-> FALSE]

\* Each watch receiver subscribes before waiting for a lane. Independent
\* owners may have registered but only one holds the serial guard. Freeze
\* removes the sender from circulation BEFORE the first continuity read.
Arrive ==
    /\ ~s.closed /\ s.unseen # {}
    /\ \E i \in s.unseen :
       LET cached == Fault = "cache" /\ s.observed
           joined == Fault = "late" /\ s.reading
       IN s' = [s EXCEPT !.unseen = @ \ {i},
                  !.frozen = IF joined THEN @ \cup {i} ELSE @,
                  !.waiting = IF cached \/ joined THEN @ ELSE @ \cup {i},
                  !.ok = IF cached THEN @ \cup {i} ELSE @,
                  !.stale = @ \/ cached, !.late = @ \/ s.reading]

Freeze ==
    /\ ~s.closed /\ ~s.reading /\ s.waiting # {}
    /\ s' = [s EXCEPT !.reading = TRUE, !.frozen = s.waiting,
                     !.eligible = s.waiting, !.waiting = {}]

\* A successful read abstracts healthy_locked including any complete pending
\* repair. Failed continuity can never be converted to a success by a waiter.
Finish ==
    /\ s.reading
    /\ LET allow == s.valid \/ Fault = "failure"
           recipients == IF Fault = "revive" THEN s.frozen ELSE s.frozen \ s.disconnected
       IN s' = [s EXCEPT !.observed = TRUE, !.reading = FALSE,
                    !.stale = @ \/ ~(recipients \subseteq s.eligible),
                    !.falseSuccess = @ \/ (~s.valid /\ allow /\ recipients # {}),
                    !.shared = @ \/ (allow /\ Cardinality(recipients) > 1),
                    !.ok = IF allow THEN @ \cup recipients ELSE @,
                    !.rejected = IF allow THEN @ ELSE @ \cup recipients,
                    !.frozen = {}, !.eligible = {}]

Disconnect ==
    \E i \in (s.waiting \cup s.frozen) \ s.disconnected :
        s' = [s EXCEPT !.disconnected = @ \cup {i}, !.waiting = @ \ {i}]
LoseRedis ==
    /\ s.valid /\ s' = [s EXCEPT !.valid = FALSE]
Close ==
    /\ ~s.closed /\ (~s.reading \/ Fault = "close")
    /\ s' = [s EXCEPT !.closed = TRUE, !.rejected = @ \cup s.waiting, !.waiting = {}]

Next == Arrive \/ Freeze \/ Finish \/ Disconnect \/ LoseRedis \/ Close
Spec == Init /\ [][Next]_vars
TypeOK ==
    /\ {s.unseen, s.waiting, s.frozen, s.eligible, s.ok, s.disconnected, s.rejected} \subseteq SUBSET Probes
    /\ {s.valid, s.observed, s.stale, s.falseSuccess, s.closed, s.reading, s.shared, s.late} \subseteq BOOLEAN
Fresh == ~s.stale
NoRevival == s.ok \cap s.disconnected = {}
NoFalseSuccess == ~s.falseSuccess
Closed == s.closed => (~s.reading /\ s.waiting = {})
NoSharing == ~s.shared
NoLateFailure == ~(s.late /\ s.observed /\ s.rejected # {} /\ s.ok # {} /\ ~s.closed)
============================================================================
