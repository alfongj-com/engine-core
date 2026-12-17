----------------------- MODULE PoolViewsObservations ------------------------
EXTENDS PoolViews, TLC
\* Project the two visible rows and the public signer information needed
\* for restart. The first payer is always 1 in this execution model.
Stage(i) ==
    CASE s.phase[i] = "ready" -> 0 [] s.phase[i] = "bound" -> 1
      [] s.phase[i] = "rejected" -> 2 [] s.phase[i] = "settled" -> 3
      [] s.phase[i] = "quarantined" -> 4
Need(k) == IF k \in Rotation!Required THEN 1 ELSE 0
Emit == PrintT(<<s.chain, View(1), View(2), s.payers[2], Stage(1), Stage(2),
                 Need(1), Need(2)>>)
Capture == []Emit
=============================================================================
