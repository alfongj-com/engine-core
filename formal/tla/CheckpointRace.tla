-------------------------- MODULE CheckpointRace ---------------------------
EXTENDS Naturals, FiniteSets
CONSTANT Fault
VARIABLE s
vars == <<s>>

Workers == 1..2
None == <<0,0,0>>
\* <<qualified height, policy, hash at that height>>. Each candidate
\* represents an independently checked receipt and its covering block.
Candidates == {<<1,1,1>>, <<1,1,2>>, <<2,1,1>>, <<3,1,1>>, <<2,2,1>>}
Points == Candidates \cup {None}
Empty == [i \in Workers |-> None]

Init ==
    s = [tip |-> None, checked |-> {}, prior |-> Empty, proof |-> Empty,
         terminal |-> {}, accepted |-> {}, halted |-> FALSE, conflict |-> FALSE,
         stale |-> FALSE, retried |-> {}, reused |-> FALSE, late |-> FALSE]

\* A non-null prior was checked against the canonical chain under its
\* retained policy. Acquisition of the authority transaction comes later.
Read(i) ==
    /\ ~s.halted /\ i \notin s.checked /\ s.proof[i] = None
    /\ s' = [s EXCEPT !.checked = @ \cup {i}, !.prior[i] = s.tip]

Compare(i, p) ==
    /\ ~s.halted /\ i \in s.checked
    /\ LET fresh == s.prior[i] = s.tip
           current == fresh \/ Fault = "blind"
           otherPolicy == s.tip # None /\ s.tip[2] # p[2]
           otherHash == s.tip[1] = p[1] /\ s.tip[3] # p[3]
           stop == current /\ ((otherPolicy /\ Fault # "policy") \/
                               (otherHash /\ Fault # "fork"))
           grant == current /\ ~stop /\ (p[1] >= s.tip[1] \/ Fault = "rewind")
       IN s' = [s EXCEPT
           !.checked = @ \ {i}, !.prior[i] = None,
           !.halted = stop,
           !.conflict = @ \/ (fresh /\ (otherPolicy \/ otherHash)),
           !.tip = IF grant THEN p ELSE @,
           !.proof[i] = IF grant THEN p ELSE @,
           !.accepted = IF grant THEN @ \cup {p} ELSE @,
           !.stale = @ \/ (~fresh /\ (grant \/ stop)),
           !.retried = IF ~fresh /\ ~grant /\ ~stop THEN @ \cup {i} ELSE @,
           !.reused = @ \/ (grant /\ p = s.tip)]

\* The receipt may wait behind another wallet's checkpoint or halt.
\* Recheck the chain fence inside the terminal authority transaction.
Settle(i) ==
    /\ i \notin s.terminal /\ (s.proof[i] # None \/ Fault = "unproved")
    /\ (~s.halted \/ Fault = "late")
    /\ s' = [s EXCEPT !.terminal = @ \cup {i}, !.late = @ \/ s.halted]

Detect ==
    /\ ~s.halted /\ s.tip # None
    /\ s' = [s EXCEPT !.halted = TRUE, !.conflict = TRUE]

\* Volatile observations and uncommitted authorizations disappear. Preserve
\* the first terminal record and its evidence, the latest fence and history.
Restart ==
    s' = [s EXCEPT !.checked = {}, !.prior = Empty,
         !.proof = [i \in Workers |-> IF i \in s.terminal THEN s.proof[i] ELSE None],
         !.halted = IF Fault = "clear" THEN FALSE ELSE @]

Next == Restart \/ Detect \/
        (\E i \in Workers : Read(i) \/ Settle(i) \/ (\E p \in Candidates : Compare(i,p)))
Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ s.tip \in Points /\ s.prior \in [Workers -> Points] /\ s.proof \in [Workers -> Points]
    /\ s.checked \subseteq Workers /\ s.terminal \subseteq Workers /\ s.retried \subseteq Workers
    /\ s.accepted \subseteq Candidates
    /\ {s.halted,s.conflict,s.stale,s.reused,s.late} \subseteq BOOLEAN
Monotone == \A p \in s.accepted : p[1] <= s.tip[1]
OnePolicy == \A p \in s.accepted : p[2] = s.tip[2]
OneHash == \A p,q \in s.accepted : p[1] = q[1] => p[3] = q[3]
Current == ~s.stale
Durable == s.conflict = s.halted
Authorized == \A i \in s.terminal : s.proof[i] \in s.accepted
Fenced == ~s.late
NoRaceRetry == s.terminal \cap s.retried = {}
NoReuse == ~(s.reused /\ s.terminal = Workers)
NoAdvance == ~(Cardinality(s.accepted) = 3 /\ s.terminal = Workers)
NoWaitingProof == ~(s.halted /\ (\E i \in Workers : i \notin s.terminal /\ s.proof[i] # None))
============================================================================
