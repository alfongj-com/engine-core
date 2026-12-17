--------------------------- MODULE PoolStatus -----------------------------
EXTENDS Naturals
CONSTANT Fault
VARIABLE s
vars == <<s>>

\* One public read of the authority, concurrent with a single intent's
\* progression. An EVM replacement (wire 2) can lose to the original.
Chains == {"evm","solana"}
Wins == {"first","original","replacement"}
Closed == Wins \cup {"rejected"}
Fenced == {"held","heldAgain"}
Rows == Closed \cup Fenced \cup {"missing","ready","sent","replaced"}
Successors(row) ==
    CASE row = "missing" -> {"ready"}
      [] row = "ready" -> {"sent","rejected"}
      [] row = "sent" -> {"first","held"} \cup
                       (IF s.chain = "evm" THEN {"replaced"} ELSE {})
      [] row = "replaced" -> {"original","replacement","heldAgain"}
      [] OTHER -> {}
Latest(row) ==
    CASE row \in {"replaced","original","replacement","heldAgain"} -> 2
      [] row \in {"sent","first","held"} -> 1
      [] OTHER -> 0
Winner(row) == IF row = "replacement" THEN 2 ELSE IF row \in Wins THEN 1 ELSE 0
\* Success and revert require identical evidence. Both are represented.
Outcome(row) == IF row = "rejected" THEN "preparationFailed"
                ELSE IF row \in Wins THEN s.receipt ELSE "unknown"
State(row) == CASE row = "missing" -> "missing"
                [] row = "ready" -> "admitted"
                [] row \in Closed -> "terminal"
                [] row \in Fenced -> "quarantined"
                [] OTHER -> "attempted"

Init ==
    \E chain \in Chains, result \in {"success","reverted"} :
        s = [chain |-> chain, receipt |-> result, row |-> "missing",
             pending |-> FALSE, healthy |-> TRUE, step |-> "idle",
             snapshot |-> "missing", own |-> FALSE, wasPending |-> FALSE,
             badCheck |-> FALSE, answer |-> "missing",
             out |-> "unknown", wire |-> 0]
Write ==
    /\ s.healthy /\ ~s.pending
    /\ \E row \in Successors(s.row) :
           s' = [s EXCEPT !.row = row, !.pending = TRUE]
Acknowledge ==
    /\ s.healthy /\ s.pending /\ s' = [s EXCEPT !.pending = FALSE]
LoseContinuity ==
    /\ s.healthy /\ s' = [s EXCEPT !.healthy = FALSE]

\* The authority read cannot straddle changes to its own rows. It may see
\* a committed change awaiting Redis publication. The health check follows
\* the snapshot and waits for any outstanding publication to complete.
Read ==
    /\ s.step = "idle"
    /\ \E own \in BOOLEAN : s' = [s EXCEPT !.step = "read",
             !.snapshot = s.row, !.own = own, !.wasPending = s.pending]
Check ==
    /\ s.step = "read"
    /\ s.healthy \/ Fault = "halt"
    /\ ~s.pending \/ Fault = "pending"
    /\ s' = [s EXCEPT !.step = "checked", !.badCheck = s.pending \/ ~s.healthy]
Reply ==
    /\ s.step = "checked"
    /\ LET row == IF Fault = "late" THEN s.row ELSE s.snapshot
           found == (s.own \/ Fault = "scope") /\ row # "missing"
           phase == IF ~found THEN "missing" ELSE IF row \in Closed THEN "terminal"
                    ELSE IF row \in Fenced /\ Fault # "resume" THEN "quarantined"
                    ELSE IF Latest(row) = 0 THEN "admitted"
                    ELSE IF Fault = "signed" THEN "terminal" ELSE "attempted"
           out == IF phase # "terminal" THEN "unknown"
                  ELSE IF Latest(row) = 0 /\ Fault # "unsigned" THEN "preparationFailed"
                  ELSE IF Fault = "success" THEN "success" ELSE s.receipt
           wire == IF ~found THEN 0
                   ELSE IF Winner(row) # 0 /\ Fault # "last" THEN Winner(row)
                   ELSE IF Fault = "split" THEN Latest(s.row) ELSE Latest(row)
       IN s' = [s EXCEPT !.step = "done", !.answer = phase, !.out = out, !.wire = wire]
Next == Write \/ Acknowledge \/ LoseContinuity \/ Read \/ Check \/ Reply
Spec == Init /\ [][Next]_vars

TypeOK == s.row \in Rows /\ s.snapshot \in Rows /\ s.chain \in Chains
          /\ s.step \in {"idle","read","checked","done"} /\ s.wire \in 0..2
          /\ {s.own,s.healthy,s.pending,s.wasPending,s.badCheck} \subseteq BOOLEAN
Checked == ~s.badCheck
Done == s.step = "done"
Hidden == (Done /\ ~s.own) => (s.answer = "missing" /\ s.out = "unknown" /\ s.wire = 0)
Snapshot == (Done /\ s.own) => s.answer = State(s.snapshot)
Attribution == (Done /\ s.own) => s.out = Outcome(s.snapshot)
Identity == (Done /\ s.own) =>
    s.wire = (IF s.snapshot = "original" THEN 1 ELSE Latest(s.snapshot))
NoOldWinner == ~(Done /\ s.own /\ s.snapshot = "original" /\ s.wire = 1)
NoRepair == ~(Done /\ s.wasPending /\ s.chain = "solana" /\ s.out = "reverted")
NoOverlap == ~(Done /\ s.own /\ s.answer = "attempted" /\ s.row \in Closed /\ s.pending)
============================================================================
