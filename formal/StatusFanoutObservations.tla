-------------------- MODULE StatusFanoutObservations -----------------------
EXTENDS StatusFanout, TLC

\* Record each logical request at the response boundary. Zero denotes an
\* unused position, 1 a cancelled receiver and 2 a reported error.
Code(b,d,j) ==
    IF j > Len(b) THEN 0
    ELSE IF b[j] \in s.cancelled THEN 1
    ELSE CASE Delivered(b,d,j) = "error" -> 2
           [] Delivered(b,d,j) = "provisional" -> 3
           [] Delivered(b,d,j) = "absent" -> 4
           [] Delivered(b,d,j) = "finalized" -> 5

Emit ==
    \A b \in s.flight :
        \A d \in 0..(Len(b)+1) :
            IF Reply(b,d)
            THEN PrintT(<<b[1], IF Len(b) = 2 THEN b[2] ELSE 0, d,
                          Code(b,d,1), Code(b,d,2)>>)
            ELSE TRUE
Capture == [][Emit]_vars
============================================================================
