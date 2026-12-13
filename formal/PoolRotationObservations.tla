---------------------- MODULE PoolRotationObservations ----------------------
EXTENDS PoolRotation, TLC

\* 0 = no admission, 1/2 = live on key 1/2, 3/4 = archived on key 1/2.
Phase(i) == IF i \in s.done THEN s.pin[i] + 2 ELSE s.pin[i]
Mode(k) == CASE s.proposed[k] = "absent" -> 0
             [] s.proposed[k] = "draining" -> 1
             [] s.proposed[k] = "eligible" -> 2

\* Observe a stopped owner *before* each edit. Even a roster that blocks
\* Start can be edited again, so rejected restarts are included as well.
Emit == IF ~s.running /\ Edit
        THEN PrintT(<<Phase(1), Phase(2), Mode(1), Mode(2),
                      IF ENABLED Start THEN 1 ELSE 0>>)
        ELSE TRUE

Capture == [][Emit]_vars
=============================================================================
