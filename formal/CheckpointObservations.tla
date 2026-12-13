------------------------ MODULE CheckpointObservations ----------------------
EXTENDS CheckpointRace, TLC

\* A compact view of the repository state and each worker's volatile facts.
\* History flags are checked by the invariants but never gate an action.
Point(p) == CASE p = None -> 0
              [] p = <<1,1,1>> -> 1
              [] p = <<1,1,2>> -> 2
              [] p = <<2,1,1>> -> 3
              [] p = <<3,1,1>> -> 4
              [] p = <<2,2,1>> -> 5

Worker(i) == CASE i \in s.terminal -> 11 + Point(s.proof[i])
               [] s.proof[i] # None -> 6 + Point(s.proof[i])
               [] i \in s.checked -> 1 + Point(s.prior[i])
               [] OTHER -> 0

View == <<Point(s.tip), IF s.halted THEN 1 ELSE 0, Worker(1), Worker(2)>>
Row(op, i, value) == PrintT(<<View, <<op, i, value>>, View'>>)

\* Retry, halt and restart may coincide on the same pair of views.
\* Emit *every* matching command, including every candidate value.
Emit ==
    /\ IF Restart THEN Row("restart", 0, 0) ELSE TRUE
    /\ IF Detect THEN Row("detect", 0, 0) ELSE TRUE
    /\ \A i \in Workers :
        /\ IF Read(i) THEN Row("read", i, 0) ELSE TRUE
        /\ IF Settle(i) THEN Row("settle", i, 0) ELSE TRUE
        /\ \A p \in Candidates :
            IF Compare(i,p) THEN Row("compare", i, Point(p)) ELSE TRUE

Capture == [][Emit]_vars
=============================================================================
