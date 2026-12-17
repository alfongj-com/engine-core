----------------------- MODULE EoaDispatchObservations -----------------------
EXTENDS EoaDispatch, TLC

\* Five bits per set, one per input position in nonce order. Inclusion
\* and a matching reply are inputs. Dispatch and a new submission
\* acknowledgement are distinct modeled decisions.
Weight(i,set) == IF i \in set THEN 2^(i-1) ELSE 0
Mask(set) == Weight(1,set) + Weight(2,set) + Weight(3,set) + Weight(4,set) + Weight(5,set)
Emit == IF Finish
        THEN PrintT(<<Mask(s.included), Mask(s.matched), Mask(s.sent), Mask(s.ack)>>)
        ELSE TRUE
Capture == [][Emit]_vars
============================================================================
