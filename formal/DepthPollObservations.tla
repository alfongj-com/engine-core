------------------------- MODULE DepthPollObservations -----------------------
EXTENDS DepthPoll, TLC

Emit == s'.phase = "done" =>
    PrintT(<<s'.receipt, s'.first, s'.tip, s'.boundary, s'.second, s'.anchor,
             s'.last, s'.result, s'.saved>>)
Capture == [][Emit]_vars
=============================================================================
