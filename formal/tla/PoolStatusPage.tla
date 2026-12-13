------------------------ MODULE PoolStatusPage -----------------------------
EXTENDS Naturals, Sequences
CONSTANT Fault
VARIABLE s
vars == <<s>>

\* IDs 1 and 2 are in the requested pool. 3 belongs to a different pool.
\* 4 has never been admitted. The visible IDs can independently progress
\* from admitted through attempted to terminal, as abstracted by PoolStatus.
Ids == 1..4
Visible == 1..2
Ledgers == [Visible -> 0..2]
Page == [Visible -> Ids]
Value(rows, id) == IF id \in Visible THEN (id-1)*3 + rows[id] + 1 ELSE 0
Cost(id) == IF id \in Visible THEN id ELSE 0
TooBig(ids) == Cost(ids[1]) + Cost(ids[2]) > 3

Init ==
    s = [rows |-> <<0,0>>, snap |-> <<0,0>>, ids |-> <<1,1>>,
         phase |-> "idle", pending |-> FALSE, healthy |-> TRUE,
         unsafe |-> FALSE, split |-> FALSE, answer |-> <<>>]
Advance ==
    /\ s.healthy /\ ~s.pending
    /\ \E id \in Visible :
         /\ s.rows[id] < 2
         /\ s' = [s EXCEPT !.rows[id] = @ + 1, !.pending = TRUE]
Ack == /\ s.healthy /\ s.pending /\ s' = [s EXCEPT !.pending = FALSE]
Halt == /\ s.healthy /\ s' = [s EXCEPT !.healthy = FALSE]

\* One critical section for every field and every position. A later
\* publication check may cover a newer state, but must never replace snap.
Read == /\ s.phase = "idle"
        /\ \E ids \in Page :
             s' = [s EXCEPT !.phase = "read", !.ids = ids, !.snap = s.rows,
                 !.split = (TooBig(ids) /\ Fault # "budget")]
Check == /\ s.phase = "read"
         /\ (s.healthy \/ Fault = "halt") /\ (~s.pending \/ Fault = "pending")
         /\ s' = [s EXCEPT !.phase = "checked", !.unsafe = s.pending \/ ~s.healthy]
Item(rows,id) == IF id = 3 /\ Fault = "scope" THEN 7 ELSE Value(rows,id)
Reply ==
    /\ s.phase = "checked"
    /\ LET a == Item(s.snap,s.ids[1])
           b == IF Fault = "collapse" /\ s.ids[1] = s.ids[2] THEN 0 ELSE
                Item(IF Fault = "torn" THEN s.rows ELSE s.snap, s.ids[2])
           result == IF s.split THEN (IF Fault = "prefix" THEN <<a>> ELSE <<>>)
                       ELSE IF Fault = "reverse" THEN <<b,a>> ELSE <<a,b>>
       IN s' = [s EXCEPT !.phase = "done", !.answer = result]
Next == Advance \/ Ack \/ Halt \/ Read \/ Check \/ Reply
Spec == Init /\ [][Next]_vars
Done == s.phase = "done"
TypeOK == /\ s.rows \in Ledgers /\ s.snap \in Ledgers /\ s.ids \in Page
          /\ s.phase \in {"idle","read","checked","done"}
          /\ {s.pending,s.healthy,s.unsafe,s.split} \subseteq BOOLEAN
          /\ Len(s.answer) <= 2
Checked == ~s.unsafe
Size == (s.phase # "idle") => (s.split = TooBig(s.ids))
Whole == Done => Len(s.answer) = (IF s.split THEN 0 ELSE 2)
Ordered == (Done /\ ~s.split) =>
    s.answer = <<Value(s.snap,s.ids[1]),Value(s.snap,s.ids[2])>>

\* Witnesses include both ledger changes after capture and repeated IDs.
NoOverlap == ~(Done /\ s.ids = <<1,2>> /\ s.answer = <<2,5>> /\ s.rows = <<2,2>>)
NoRepeat == ~(Done /\ s.answer = <<3,3>>)
NoHidden == ~(Done /\ s.ids = <<3,4>> /\ s.answer = <<0,0>>)
NoSplit == ~(Done /\ s.split)
=============================================================================
