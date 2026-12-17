--------------------------- MODULE HookCommit -----------------------------
EXTENDS Naturals
CONSTANT Fault
VARIABLE s
vars == <<s>>
\* Two callers can submit the same completion after losing a reply.
\* A broken hook destination or source can be repaired between attempts.
Init ==
    \E valid \in BOOLEAN, dst \in BOOLEAN, src \in BOOLEAN :
        s = [lease |-> TRUE, valid |-> valid, dst |-> dst, src |-> src,
             hooks |-> 0, jobs |-> 0, calls |-> 0, rejected |-> FALSE, stale |-> FALSE]
Retry ==
    /\ s.calls < 2
    /\ LET can == (s.lease \/ Fault = "twice") /\ (s.valid \/ Fault = "stale")
           hook == can /\ s.dst /\ (s.src \/ Fault = "prefix")
           job == can /\ s.src /\ (s.dst \/ Fault = "trailing")
       IN s' = [s EXCEPT !.calls = @+1, !.lease = @ /\ ~job,
                  !.rejected = @ \/ (~job /\ ~hook /\ s.calls = 0),
                  !.hooks = IF hook THEN @+1 ELSE @, !.jobs = IF job THEN @+1 ELSE @,
                  !.stale = @ \/ (~s.valid /\ (hook \/ job))]
Next ==
    \/ Retry
    \/ s' = [s EXCEPT !.dst = ~@]
    \/ s' = [s EXCEPT !.src = ~@]
    \/ s' = [s EXCEPT !.valid = FALSE]
Spec == Init /\ [][Next]_vars
AllOrNone == s.jobs = s.hooks /\ (s.lease = (s.jobs = 0))
OnlyOwner == ~s.stale
Unique == s.hooks <= 1 /\ s.jobs <= 1
NeverRetried == ~(s.rejected /\ s.calls = 2 /\ s.jobs = 1)
=========================================================================
