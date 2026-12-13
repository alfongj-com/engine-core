-------------------------- MODULE ReceiptProbe -----------------------------
EXTENDS Naturals
CONSTANT Fault
VARIABLE s
vars == <<s>>

\* A signer-pool operator can ask for a fresh observation without acquiring
\* send authority. One ordinary worker may settle the same intent at any
\* point. The initial queue state, caller scope and wire validation result
\* are fixed. A spent read budget is distinct from a quarantined admission.
Rows == {"unbound", "active", "spent", "quarantined", "settled"}
Callers == {"owner", "wrongPool", "otherFamily", "wrongSignature", "badWire"}
Outcomes == {"success", "reverted"}
Views == Outcomes \cup {"absent", "provisional", "mismatch"}
Live == s.row \in {"active","spent"}
Qualified == Live /\ s.caller = "owner"

Init ==
    \E r \in Rows, who \in Callers :
        s = [row |-> r, caller |-> who, phase |-> "start",
             proof |-> IF r = "settled" THEN "success" ELSE "none",
             prior |-> "none", required |-> FALSE,
             worker |-> "none", view |-> "absent", conflict |-> FALSE,
             contacted |-> FALSE, grant |-> FALSE, reset |-> FALSE,
             observed |-> FALSE, healthy |-> TRUE, stale |-> FALSE]

Open ==
    /\ s.phase = "start"
    /\ LET permitted == /\ s.healthy
                        /\ (Live \/ Fault = "closed")
                        /\ (s.proof = "none" \/ Fault = "late" \/ Fault = "closed")
                        /\ (s.caller = "owner" \/ s.caller = Fault)
       IN s' = [s EXCEPT !.phase = IF permitted THEN "query" ELSE "done",
                       !.contacted = permitted,
                       !.stale = permitted /\ s.proof # "none"]
Read ==
    /\ s.phase = "query"
    /\ \E view \in Views :
        s' = [s EXCEPT !.phase = "result", !.view = view,
                       !.grant = Fault = "broadcast",
                       !.reset = Fault = "rearm" /\ s.row = "spent"]
Apply ==
    /\ s.phase = "result"
    /\ LET write == (s.healthy \/ Fault = "unhealthy")
                   /\ (s.view \in Outcomes \/ s.view = Fault) /\ Fault # "omit"
           candidate == IF s.view = "reverted" /\ Fault # "successOnly"
                        THEN "reverted" ELSE "success"
           conflict == write /\ s.proof # "none" /\ candidate # s.proof
       IN s' = [s EXCEPT !.phase = "done", !.observed = write,
                     !.prior = s.proof, !.required = s.healthy /\ s.view \in Outcomes,
                     !.conflict = conflict, !.stale = @ \/ (write /\ ~s.healthy),
                     !.proof = IF write /\ (s.proof = "none" \/ Fault = "erase")
                               THEN candidate ELSE @,
                     !.healthy = @ /\ (~conflict \/ Fault = "ignore")]
Worker ==
    /\ Live /\ s.healthy /\ s.worker = "none"
    /\ \E outcome \in Outcomes :
        LET conflict == s.proof # "none" /\ s.proof # outcome
        IN s' = [s EXCEPT !.worker = outcome,
                          !.proof = IF @ = "none" THEN outcome ELSE @,
                          !.conflict = conflict, !.healthy = ~conflict]
Lose == s.healthy /\ s' = [s EXCEPT !.healthy = FALSE]
Next == Open \/ Read \/ Apply \/ Worker \/ Lose
Spec == Init /\ [][Next]_vars

TypeOK == s.row \in Rows /\ s.caller \in Callers /\ s.view \in Views
          /\ s.proof \in Outcomes \cup {"none"} /\ s.worker \in Outcomes \cup {"none"}
          /\ s.prior \in Outcomes \cup {"none"}
          /\ s.phase \in {"start","query","result","done"}
          /\ {s.conflict,s.contacted,s.grant,s.reset,s.observed,s.required,s.healthy,s.stale} \subseteq BOOLEAN
Authorized == s.contacted => Qualified
Continuity == ~s.stale
NoSend == ~s.grant /\ ~s.reset
ProofOnly == s.observed => s.view \in Outcomes
\* If both sources have a witness, the first one must stay in the
\* journal. A worker that settled before Apply cannot lose its outcome.
PriorWorker == (s.observed /\ s.prior # "none") => s.proof = s.prior
Outcome == (s.observed /\ s.prior = "none") => s.proof = s.view
NoOmission == s.required => s.observed
Halted == s.conflict => ~s.healthy
NoSpentSuccess == ~(s.row = "spent" /\ s.proof = "success" /\ s.observed /\ s.worker = "none")
NoPriorRevert == ~(s.observed /\ s.prior = "reverted" /\ s.proof = "reverted" /\ s.worker = "reverted" /\ s.conflict)
NoMatchingRace == ~(s.observed /\ s.view = "success" /\ s.worker = "success" /\ s.healthy)
=============================================================================
