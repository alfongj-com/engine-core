------------------------------ MODULE DepthPoll -----------------------------
EXTENDS Naturals

\* Project a full confirmation poll at height 10, depth 2. The receipt, head
\* and block responses are independent observations. A qualified response is
\* evidence under a policy and trusted RPC, never a proof of consensus.
CONSTANT Fault
VARIABLE s
vars == <<s>>
None == "skip"
Reads == {"ok","different","wrongHeight","missing"}
Heads == {"missing","short","exact","beyond"}
Outcomes == {"success","revert"}
Height(t) == CASE t = "exact" -> 12 [] t = "beyond" -> 13 [] OTHER -> 11

Init == s = [
    phase |-> "receipt", receipt |-> None, first |-> None, tip |-> None,
    boundary |-> None, second |-> None, anchor |-> None, last |-> None,
    result |-> None, saved |-> 0]

Receipt(r) ==
    /\ s.phase = "receipt"
    /\ r \in Outcomes \cup {"missing"}
    /\ s' = [s EXCEPT !.receipt = r, !.phase = IF r = "missing" THEN "done" ELSE "first"]

First(r) ==
    /\ s.phase = "first" /\ r \in Reads
    /\ s' = [s EXCEPT !.first = r,
               !.phase = IF r = "ok" \/ Fault = "first" THEN "tip" ELSE "done"]

Tip(t) ==
    /\ s.phase = "tip" /\ t \in Heads
    /\ s' = [s EXCEPT !.tip = t,
               !.phase = IF t = "missing" \/ (t = "short" /\ Fault # "short")
                         THEN "done" ELSE "boundary"]

\* At height 10 the selected block can disagree with the receipt. At height
\* 11 there is no earlier hash to compare. "ok" names that arbitrary hash.
Boundary(r) ==
    /\ s.phase = "boundary" /\ r \in Reads
    /\ r # "different" \/ s.tip = "exact"
    /\ s' = [s EXCEPT !.boundary = r,
               !.phase = IF r \in {"ok","different"} \/ Fault = "boundary"
                         THEN "second" ELSE "done"]

Second(r) ==
    /\ s.phase = "second" /\ r \in Reads
    /\ s' = [s EXCEPT !.second = r,
               !.phase = IF r = "ok" \/ Fault = "second" THEN "anchor" ELSE "done"]

\* Here "ok" means identical to the boundary read, even if that original
\* boundary was at the receipt height and had a different hash.
Anchor(r) ==
    /\ s.phase = "anchor" /\ r \in Reads
    /\ LET stable == r = "ok" \/ Fault = "anchor"
           matches == s.tip # "exact" \/ s.boundary # "different" \/ Fault = "identity"
       IN s' = [s EXCEPT !.anchor = r,
                  !.phase = IF stable /\ matches THEN "last" ELSE "done"]

Last(r) ==
    /\ s.phase = "last" /\ r \in Reads
    /\ LET accepted == r = "ok" \/ Fault = "last"
           persist == Height(s.tip) - (IF Fault = "persist" THEN 0 ELSE 2)
       IN s' = [s EXCEPT !.last = r, !.phase = "done",
                  !.result = IF ~accepted \/ Fault = "drop" THEN None
                             ELSE IF Fault = "status" THEN "success" ELSE s.receipt,
                  !.saved = IF accepted THEN persist ELSE 0]

Next == (\E r \in Outcomes \cup {"missing"} : Receipt(r))
        \/ (\E t \in Heads : Tip(t))
        \/ (\E r \in Reads : First(r) \/ Boundary(r) \/ Second(r) \/ Anchor(r) \/ Last(r))
Spec == Init /\ [][Next]_vars
TypeOK ==
    /\ s.phase \in {"receipt","first","tip","boundary","second","anchor","last","done"}
    /\ s.receipt \in Outcomes \cup {None,"missing"} /\ s.tip \in Heads \cup {None}
    /\ {s.first,s.boundary,s.second,s.anchor,s.last} \subseteq Reads \cup {None}
    /\ s.result \in Outcomes \cup {None} /\ s.saved \in 0..13

\* State the contract separately from the phases and their short circuits.
Complete == s.receipt \in Outcomes /\ s.tip \in {"exact","beyond"}
            /\ {s.first,s.boundary,s.second,s.anchor,s.last} = {"ok"}
ExactEvidence == s.result # None => Complete
NoDroppedResult == s.phase = "done" /\ Complete => s.result # None
SameOutcome == s.result # None => s.result = s.receipt
QualifiedAnchor == s.result # None =>
                   (s.tip = "exact" /\ s.saved = 10) \/ (s.tip = "beyond" /\ s.saved = 11)
NoUnqualifiedWrite == s.result = None => s.saved = 0
NoExactSuccess == ~(s.result = "success" /\ s.saved = 10)
NoOlderRevert == ~(s.result = "revert" /\ s.saved = 11)
=============================================================================
