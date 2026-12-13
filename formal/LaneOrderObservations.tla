----------------------- MODULE LaneOrderObservations ------------------------
EXTENDS LaneOrder
Emit == IF Finish THEN PrintT(<<origin,ready,limit,loan,Sorted(ranks)>>) ELSE TRUE
Capture == [][Emit]_vars
=============================================================================
