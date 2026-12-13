-------------------- MODULE PoolStatusPageObservations ----------------------
EXTENDS PoolStatusPage, TLC
\* Captured phases, input positions, split flag, public row codes.
Emit ==
    IF Reply THEN
        PrintT(<<s.snap[1], s.snap[2], s.ids[1], s.ids[2],
                 IF s.split THEN 1 ELSE 0,
                 IF s.split THEN 0 ELSE s'.answer[1],
                 IF s.split THEN 0 ELSE s'.answer[2]>>)
    ELSE TRUE
Capture == [][Emit]_vars
=============================================================================
