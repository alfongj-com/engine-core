--------------------------- MODULE ReceiptPage ---------------------------
EXTENDS Naturals
CONSTANT Fault
VARIABLE s
vars == <<s>>

\* Two otherwise eligible receipt blocks. The detailed per-block RPC checks
\* are in Finality and DepthPoll. Here the race is after those checks.
Init == s = [phase |-> "read", saved |-> 0, previous |-> 0, observed |-> 0,
             stable |-> TRUE, tried |-> 0, proofs |-> <<0,0>>,
             raced |-> FALSE, compatible |-> TRUE]

Read ==
    /\ s.phase = "read" /\ s.tried < 3
    /\ \E h \in 1..2, compatible \in BOOLEAN:
        s' = [s EXCEPT !.phase = "cas", !.tried = @ + 1, !.previous = s.saved,
                       !.observed = h, !.compatible = compatible]

Advance ==
    /\ s.phase = "cas" /\ s.saved < 2
    /\ \E changed \in BOOLEAN:
        s' = [s EXCEPT !.saved = 2, !.raced = TRUE, !.stable = ~changed]

Eligible == s.compatible /\ s.stable /\ s.observed >= s.previous
Commit ==
    /\ s.phase = "cas"
    /\ IF s.previous # s.saved /\ Fault \notin {"stale", "blind"}
       THEN s' = [s EXCEPT !.phase = IF s.tried = 3 \/ Fault = "skip" THEN "stop" ELSE "read"]
       ELSE IF (Eligible \/ (Fault = "stale" /\ s.raced /\ s.compatible))
               /\ (s.observed >= s.saved \/ Fault = "blind")
            THEN s' = [s EXCEPT !.phase = "done", !.saved = s.observed,
                 !.proofs = <<s.observed, IF Fault = "split" THEN 3-s.observed ELSE s.observed>>]
            ELSE s' = [s EXCEPT !.phase = "stop"]

Spec == Init /\ [][Read \/ Advance \/ Commit]_vars
FreshEvidence == s.phase = "done" => s.stable /\ s.compatible
Monotone == s.raced => s.saved = 2
OneBoundary == s.phase = "done" => s.proofs = <<s.saved, s.saved>>
StableProgress == ~(s.phase = "stop" /\ s.raced /\ s.tried = 1 /\ Eligible)
NoRetryWitness == ~(s.phase = "done" /\ s.raced /\ s.tried > 1)
============================================================================
