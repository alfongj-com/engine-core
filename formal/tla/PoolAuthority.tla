-------------------------- MODULE PoolAuthority ----------------------------
EXTENDS Naturals
CONSTANT Fault
VARIABLE s
vars == <<s>>

\* One ID and two different valid operator secrets, one per owner. Zero is
\* absent or wrong. The operator can stage a new configuration at any time.
\* Changing the client's copy does not edit a running server's environment.
Ops == {"submit", "read", "check"}
Forms == {"single", "duplicate", "mixed"}
Phases == {"empty", "admitted", "attempted", "settled"}
Live == s.phase \in {"admitted", "attempted"}
Good == s.token = s.owner /\ s.form = "single"
Init ==
    s = [owner |-> 1, staged |-> 1, phase |-> "empty", origin |-> 0,
         request |-> "idle", op |-> "submit", token |-> 0, form |-> "single",
         grant |-> 0, event |-> "none"]

Stage ==
    /\ s.staged = 1
    /\ s' = [s EXCEPT !.staged = 2]
\* A submitted HTTP request might not be in a handler yet. In-process
\* grants end with the process. Bytes already handed to the network can
\* still be delivered. Collapse downtime into the owner switch.
Restart ==
    /\ s.owner # s.staged
    /\ LET cancel == s.request = "granted" /\ Fault # "persist"
       IN s' = [s EXCEPT !.owner = s.staged,
               !.phase = IF Fault = "purge" THEN "empty" ELSE @,
               !.request = IF cancel THEN "idle" ELSE @,
               !.grant = IF cancel THEN 0 ELSE @]
Arrive ==
    /\ s.request = "idle"
    /\ \E op \in Ops, token \in 0..2, form \in Forms :
           s' = [s EXCEPT !.request = "sent", !.op = op, !.form = form, !.token = token]
Authenticate ==
    /\ s.request = "sent"
    /\ LET configured == CASE Fault = "early" -> s.staged
                            [] Fault = "old" -> 1
                            [] OTHER -> s.owner
           eligible == \/ s.token = configured /\ (s.form = "single" \/ s.form = Fault)
                       \/ Fault = "pin" /\ s.phase # "empty" /\ s.op = "submit"
           accepted == eligible /\ ~(Fault = "bound" /\ s.origin = 1 /\ s.owner = 2)
       IN s' = [s EXCEPT !.request = IF accepted THEN "granted" ELSE "idle",
                !.grant = IF accepted THEN s.owner ELSE 0,
                !.event = CASE accepted -> "grant"
                            [] Good -> "denied"
                            [] s.token = 1 /\ s.owner = 2 /\ s.form = "single"
                               /\ s.origin = 1 -> "revoked"
                            [] OTHER -> "invalid"]
\* One possible successful effect per route class. A retry does not get
\* another grant to spend. The receipt path can observe an existing wire.
Use ==
    /\ s.request = "granted"
    /\ LET fresh == s.op = "submit" /\ s.phase = "empty"
           proof == s.op = "check" /\ s.phase = "attempted"
       IN s' = [s EXCEPT !.request = "reply",
               !.phase = IF fresh THEN "admitted" ELSE IF proof THEN "settled" ELSE @,
               !.origin = IF fresh THEN s.owner ELSE @,
               !.event = CASE s.op = "submit" /\ s.origin = 1 /\ s.owner = 2 -> "retry"
                           [] proof /\ s.origin = 1 /\ s.owner = 2 -> "probe"
                           [] OTHER -> "used"]
Deliver ==
    /\ s.request = "reply"
    /\ s' = [s EXCEPT !.request = "idle", !.grant = 0,
                     !.event = IF s.owner # s.grant THEN "late" ELSE "sent"]
Worker ==
    /\ Live
    /\ Fault # "recheck" \/ s.origin = s.owner
    /\ s' = [s EXCEPT !.phase = IF @ = "admitted" THEN "attempted" ELSE "settled",
                      !.event = IF s.origin # s.owner THEN "resumed" ELSE "work"]
Next == Stage \/ Restart \/ Arrive \/ Authenticate \/ Use \/ Deliver \/ Worker
Spec == Init /\ [][Next]_vars

TypeOK == /\ s.owner \in 1..s.staged /\ s.staged \in 1..2
          /\ s.phase \in Phases /\ s.origin \in 0..s.owner
          /\ s.request \in {"idle","sent","granted","reply"}
          /\ s.op \in Ops /\ s.token \in 0..2 /\ s.form \in Forms
          /\ s.grant \in 0..s.owner
          /\ s.event \in {"none","grant","denied","revoked","invalid",
                         "retry","probe","used","late","sent","resumed","work"}
Current == s.request = "granted" => s.grant = s.owner
Authenticated == s.request = "granted" => Good
ScopedReply == s.request = "reply" =>
    (s.grant # 0 /\ s.token = s.grant /\ s.form = "single")
AdmittedOperator == s.event # "denied"
Durable == (s.origin = 0) = (s.phase = "empty")
Autonomous == Live => ENABLED Worker
\* Reachability checks, each deliberately refuted on the unmodified model.
NoRevocation == s.event # "revoked"
NoRecovery == s.event # "resumed"
NoRetry == s.event # "retry"
NoProbe == s.event # "probe"
NoLateReply == s.event # "late"
=============================================================================
