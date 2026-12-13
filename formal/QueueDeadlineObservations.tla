------------------- MODULE QueueDeadlineObservations -----------------------
EXTENDS QueueDeadline, TLC
Bit(b) == IF b THEN 1 ELSE 0

\* Omit the previous reader. It has no effect on the current poll.
Emit == IF Poll(FALSE) \/ Poll(TRUE)
        THEN PrintT(<<s.start, s.delay, Bit(s.old), s.now, Bit(s'.legacy),
                      Bit(s.cancelled), s.score, s'.phase>>)
        ELSE TRUE
Capture == [][Emit]_vars
=============================================================================
