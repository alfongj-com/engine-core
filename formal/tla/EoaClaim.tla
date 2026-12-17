----------------------------- MODULE EoaClaim -----------------------------
EXTENDS Naturals, FiniteSets
CONSTANT Fault
VARIABLE before, s
vars == <<before,s>>

\* Two distinct prepared intents. Before the Redis turn, either can leave
\* pending or acquire an existing borrowed record. A third admission may
\* arrive on either side of the script, including during a lost reply.
Ids == {1,2}
Empty == [i \in Ids |-> 0]
Valid == [i \in Ids |-> 2]
\* 0 absent, 1 stale cursor or wrong score, 2 correct. Fresh nonces are 2
\* and 3. Recycled nonces are 0 and 1, with the fresh cursor already at 6.
Sources ==
    {[fresh |-> TRUE, cursor |-> n, holes |-> Empty] : n \in 0..2}
    \cup {[fresh |-> FALSE, cursor |-> 6, holes |-> h] : h \in [Ids -> 0..2]}

Init ==
    /\ before \in [source: Sources, owner: BOOLEAN, pending: SUBSET Ids, busy: SUBSET Ids]
    /\ s = [calls |-> 0, grants |-> 0, lost |-> FALSE, peer |-> FALSE,
            pending |-> before.pending, busy |-> before.busy,
            cursor |-> before.source.cursor, holes |-> before.source.holes]
Append ==
    /\ ~s.peer
    /\ s' = [s EXCEPT !.peer = TRUE, !.pending = @ \cup {3}]
    /\ UNCHANGED before

Eligible ==
    /\ before.owner /\ before.pending = Ids /\ before.busy = {}
    /\ IF before.source.fresh THEN before.source.cursor = 2
                                ELSE before.source.holes = Valid

Claim(drop) ==
    /\ s.calls = 0 \/ (s.calls = 1 /\ s.lost)
    /\ LET fresh == before.source.fresh
           checks == /\ (before.owner \/ Fault = "owner")
                     /\ (Ids \subseteq s.pending \/ Fault = "pending")
                     /\ (s.busy \cap Ids = {} \/ Fault = "overwrite")
                     /\ IF fresh THEN s.cursor = 2 \/ Fault = "cursor"
                           ELSE \A i \in Ids : s.holes[i] = 2 \/ Fault = "hole"
                     /\ (~s.peer \/ Fault # "unrelated")
           grant == checks \/ (s.grants = 1 /\ Fault = "replay")
           record == [s EXCEPT !.calls = @ + 1, !.lost = @ \/ drop]
       IN s' = IF grant THEN
                 [record EXCEPT !.grants = @ + 1,
                         !.pending = IF Fault = "erase" THEN {} ELSE @ \ Ids,
                         !.busy = @ \cup (IF Fault = "partial" THEN {1} ELSE Ids),
                         !.cursor = IF fresh /\ Fault # "advance" THEN 4 ELSE @,
                         !.holes = IF ~fresh /\ Fault # "reuse" THEN Empty ELSE @]
               ELSE record
    /\ UNCHANGED before
Next == Append \/ Claim(TRUE) \/ Claim(FALSE)
Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ s.calls \in 0..2 /\ s.grants \in 0..s.calls
    /\ s.pending \subseteq {1,2,3} /\ s.busy \subseteq Ids
    /\ s.cursor \in 0..6 /\ s.holes \in [Ids -> 0..2]
    /\ {s.lost,s.peer} \subseteq BOOLEAN
Authorized == s.grants > 0 => Eligible
Available == s.calls > 0 /\ Eligible => s.grants > 0
SingleGrant == s.grants <= 1
PeerPreserved == s.peer = (3 \in s.pending)
AllOrNothing ==
    IF s.grants = 0
    THEN /\ s.pending \cap Ids = before.pending /\ s.busy = before.busy
         /\ s.cursor = before.source.cursor /\ s.holes = before.source.holes
    ELSE /\ s.pending \cap Ids = {} /\ s.busy = Ids
         /\ s.cursor = (IF before.source.fresh THEN 4 ELSE 6) /\ s.holes = Empty
NoFreshRetry == ~(s.grants = 1 /\ s.calls = 2 /\ before.source.fresh /\ s.peer)
NoHoleRetry == ~(s.grants = 1 /\ s.calls = 2 /\ ~before.source.fresh /\ s.peer)
NoStaleRetry == ~(s.grants = 0 /\ s.calls = 2 /\ before.pending # Ids /\ s.peer)
=============================================================================
