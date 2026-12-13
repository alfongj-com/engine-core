-------------------------- MODULE PoolNetwork ------------------------------
EXTENDS Naturals
CONSTANT Fault
VARIABLE s
vars == <<s>>

\* One EVM intent and a checkpoint which may predate this process. Policies
\* are compared by exact equality, including depth. 0 denotes absence.
Policies == 1..2
Options == 0..2
Answers == {"right", "wrong", "error"}
Live == s.phase \in {"accepted", "signed"}

Init ==
    \E config,prior \in Options, rpc \in Answers :
        s = [config |-> config, prior |-> prior, rpc |-> rpc, phase |-> "new",
             pin |-> 0, proof |-> 0, cached |-> FALSE, observed |-> FALSE,
             unchecked |-> FALSE, misrouted |-> FALSE, resumed |-> FALSE,
             failed |-> FALSE, archived |-> FALSE, changed |-> FALSE]

\* observed is the independent record of a successful check in the
\* current process and verification interval. Errors can be retried.
Probe ==
    /\ s.config # 0 /\ ~s.cached
    /\ s' = [s EXCEPT !.observed = s.rpc = "right",
             !.cached = s.rpc = "right" \/ (s.rpc = "wrong" /\ Fault = "identity")
                                         \/ (s.rpc = "error" /\ Fault = "error"),
             !.failed = @ \/ (Live /\ s.resumed /\ s.rpc # "right")]

\* An expired entry forces the next check. Provider identity is assumed
\* stable through a successful check and its wallet cycle. The boundary
\* trace breaks that assumption without changing any engine decision.
Expire ==
    \E rpc \in Answers :
        s' = [s EXCEPT !.rpc = rpc, !.observed = FALSE,
              !.cached = @ /\ Fault = "expired"]
Switch ==
    /\ Fault = "switch" /\ s.observed /\ s.rpc = "right"
    /\ s' = [s EXCEPT !.rpc = "wrong"]

Restart ==
    \E config \in Options, rpc \in Answers :
        /\ ~Live \/ (IF config = 0 THEN Fault = "missing"
                    ELSE config = s.pin \/ Fault = "policy")
        /\ s' = [s EXCEPT !.config = config, !.rpc = rpc, !.observed = FALSE,
                 !.cached = @ /\ Fault = "restart",
                 !.resumed = @ \/ s.phase = "signed"]

Admit ==
    /\ s.phase = "new" /\ s.config # 0 /\ s.cached
    /\ s.prior = 0 \/ s.prior = s.config \/ Fault = "prior"
    /\ s' = [s EXCEPT !.phase = "accepted", !.pin = s.config,
             !.unchecked = ~s.observed, !.misrouted = s.rpc # "right"]

\* A worker can prepare or resume a signed intent without an HTTP call.
\* The terminal writer also compares the supplied proof with the pin.
Cycle ==
    /\ Live /\ (s.cached \/ Fault = "worker")
    /\ \E proof \in Policies :
        /\ s.phase # "signed" \/ proof = s.pin \/ Fault = "proof"
        /\ s' = [s EXCEPT !.phase = IF @ = "accepted" THEN "signed" ELSE "settled",
                 !.proof = IF s.phase = "signed" THEN proof ELSE 0,
                 !.unchecked = @ \/ ~s.observed, !.misrouted = @ \/ s.rpc # "right"]

Retry ==
    /\ s.phase = "settled" /\ s.config # 0
    /\ s' = [s EXCEPT !.archived = TRUE, !.changed = @ \/ s.config # s.pin,
             !.phase = IF Fault = "archive" THEN "accepted" ELSE @]

Next == Probe \/ Expire \/ Switch \/ Restart \/ Admit \/ Cycle \/ Retry
Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ {s.config,s.prior,s.pin,s.proof} \subseteq Options /\ s.rpc \in Answers
    /\ s.phase \in {"new","accepted","signed","settled"}
    /\ {s.cached,s.observed,s.unchecked,s.misrouted,s.resumed,s.failed,s.archived,s.changed} \subseteq BOOLEAN
    /\ (s.phase = "new") = (s.pin = 0)
Explicit == Live => s.config # 0
Pinned == Live => s.config = s.pin
Compatible == s.prior # 0 /\ s.pin # 0 => s.prior = s.pin
Current == ~s.unchecked
Network == ~s.misrouted
Final == s.phase = "settled" => s.proof = s.pin
Stable == s.archived => s.phase = "settled"
NoResumption == ~(s.resumed /\ s.failed /\ s.phase = "settled")
NoRetirement == ~s.changed
============================================================================
