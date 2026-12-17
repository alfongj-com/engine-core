----------------------------- MODULE PoolViews -----------------------------
EXTENDS Naturals, FiniteSets
CONSTANT Fault
VARIABLES s, first, badStep, badPage
vars == <<s, first, badStep, badPage>>

\* Import the actual execution relation and the single-result model.
\* The latter's row graph only consults chain, never a read in flight.
Exec == INSTANCE PooledExecution WITH s <- s, Fault <- Fault
Status == INSTANCE PoolStatus WITH s <- [chain |-> s.chain], Fault <- "none"
Page == INSTANCE PoolStatusPage WITH s <- [rows |-> <<0,0>>], Fault <- "none"
Ids == Exec!Ids

\* Execution uses arbitrary wire labels. The HTTP model numbers distinct
\* attempts by first appearance. Remember which wire was authorized first.
Init == /\ Exec!Init /\ first = <<0,0>> /\ badStep = FALSE /\ badPage = FALSE
First(i) ==
    IF first[i] = 0 /\ s'.wires[i] # {} THEN CHOOSE w \in s'.wires[i] : TRUE
    ELSE first[i]

Row(history, order, i) ==
    LET phase == history.phase[i]
        two == Cardinality(history.wires[i]) = 2
    IN CASE phase = "ready" -> "ready"
         [] phase = "rejected" -> "rejected"
         [] phase = "quarantined" -> IF Fault = "resume" THEN "sent"
                                      ELSE IF two THEN "heldAgain" ELSE "held"
         [] phase = "bound" -> IF two THEN "replaced" ELSE "sent"
         [] ~two -> "first"
         [] Fault = "last" -> "replacement"
         [] history.proof[i] = order[i] -> "original"
         [] OTHER -> "replacement"
View(i) == Row(s,first,i)

\* Every durable change visible to one ID must stutter or take one of the
\* actual status model's edges. Both rows can change in one quarantine.
Code(i) ==
    CASE Fault = "tentative" /\ s.phase[i] = "bound" /\ s.canonical[i] # 0 -> 2
      [] Status!State(View(i)) = "admitted" -> 0
      [] Status!State(View(i)) = "attempted" -> 1
      [] Status!State(View(i)) = "terminal" -> 2
      [] OTHER -> 3
Codes == [i \in Ids |-> Code(i)]
\* Rotate uses "done" only to remove IDs from the key requirements.
\* For that purpose a quarantine releases custody too. It never becomes
\* a retryable success. Redis projection loss releases nothing.
Released ==
    CASE Fault = "queueOnly" -> Ids \ s.live
      [] Fault = "dropBound" -> {i \in Ids : Code(i) # 0}
      [] Fault = "retain" -> {i \in Ids : Code(i) = 2}
      [] OTHER -> {i \in Ids : Code(i) \in {2,3}}
Rotation == INSTANCE PoolRotation WITH
    s <- [pin |-> s.payers, done |-> Released], Fault <- "none"

\* Derive the same requirement directly from durable execution phases.
\* Both IDs can share a payer. One release cannot free the other's key.
Custody ==
    /\ \A k \in Exec!Keys : Rotation!Assigned(k) =
          {i \in Ids : s.payers[i] = k /\ s.phase[i] \in {"ready","bound"}}
    /\ \A r \in Rotation!Rosters :
          Rotation!Valid(r) = (\A i \in Ids :
            s.phase[i] \in {"ready","bound"} => r[s.payers[i]] # "absent")
Step(i) ==
    LET after == Row(s',first',i) IN
      after = View(i) \/ after \in Status!Successors(View(i))
Next ==
    /\ Exec!Next
    /\ first' = [i \in Ids |-> First(i)]
    /\ badStep' = (badStep \/ ~(\A i \in Ids : Step(i)))
    /\ badPage' = (badPage \/ ~Page!CanPublish(Codes,Codes'))
Spec == Init /\ [][Next]_vars

Follow == ~badStep
Publish == ~badPage
Shape ==
    /\ first \in [Ids -> 0..2]
    /\ "ready" \in Status!Successors("missing")
    /\ \A i \in Ids :
         /\ View(i) \in Status!Rows
         /\ IF s.wires[i] = {} THEN first[i] = 0 ELSE first[i] \in s.wires[i]
         /\ Status!Latest(View(i)) = Cardinality(s.wires[i])
Phase ==
    \A i \in Ids : Status!State(View(i)) =
        CASE s.phase[i] = "ready" -> "admitted"
          [] s.phase[i] = "bound" -> "attempted"
          [] s.phase[i] = "quarantined" -> "quarantined"
          [] OTHER -> "terminal"
\* Wire labels are local to an ID. An older winner can be the first
\* distinct attempted wire even if the execution model labels it 2.
Attribution ==
    \A i \in Ids :
        LET win == Status!Winner(View(i))
            label == CASE win = 0 -> 0 [] win = 1 -> first[i] [] OTHER -> 3 - first[i]
        IN /\ label = s.proof[i]
           /\ label # 0 => label = s.final[i] /\ label \in s.sent[i]

NoLostWork == ~(s.live = {} /\ Rotation!Required = {1,2})
NoSharedHold == ~(s.phase = <<"quarantined","bound">> /\ s.payers = <<1,1>>
                   /\ Rotation!Required = {1})
NoSplitHold == ~(s.phase = <<"quarantined","bound">> /\ s.payers = <<1,2>>
                  /\ Rotation!Required = {2})
NoPair == ~(View(1) = "original" /\ View(2) = "replacement" /\ first = <<2,1>>)
NoHeld == ~(s.chain = "solana" /\ View(1) = "held" /\ View(2) = "rejected")
NoDoubleCut == ~(View(1) = "heldAgain" /\ View(2) = "held")
=============================================================================
