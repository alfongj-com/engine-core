---------------------- MODULE EoaPollObservations ----------------------
EXTENDS EoaPoll, TLC

Bit(b) == IF b THEN 1 ELSE 0

\* State just before a new owner checks the schedule. A late reply and a
\* peer's own early check can independently race this poll. Include cases
\* where the current decision is to leave the health record alone.
Emit ==
    \A i \in Ids :
        LET w == wallet[i]
        IN ~w.busy => PrintT(<<w.age, Bit(w.fast), Bit(wallet[3-i].fast),
                              Bit(w.stale), Bit(Due(i))>>)
Capture == [][Emit]_vars
========================================================================
