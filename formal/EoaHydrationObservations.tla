---------------------- MODULE EoaHydrationObservations ----------------------
EXTENDS EoaHydration, TLC
Emit == IF Load /\ ~s.repaired
        THEN PrintT(<<s.kind, s.input[1], s.input[2], s'.step, Cardinality(s'.returned)>>)
        ELSE TRUE
Capture == [][Emit]_vars
============================================================================
