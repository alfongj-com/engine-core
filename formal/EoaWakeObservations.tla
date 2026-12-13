----------------------- MODULE EoaWakeObservations -------------------------
EXTENDS EoaWake, TLC

Bit(v, i) == IF i \in v THEN 2^(i-1) ELSE 0
Mask(v) == Bit(v, 1) + Bit(v, 2) + Bit(v, 3)
Owner(r) == IF r.active THEN "active"
            ELSE IF r.queued = 0 THEN "idle" ELSE r.wait

\* Include every choice at each reachable source, even retries that do
\* not change the state. Omit history that cannot influence admission.
Emit ==
    \A i \in Ids :
        LET t == Admission(i)
        IN PrintT(<<Mask(s.seen), Mask(s.pending), Owner(s), i,
                    Mask(t.seen), Mask(t.pending), Owner(t)>>)
Capture == [][Emit]_vars
=============================================================================
