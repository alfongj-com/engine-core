------------------------ MODULE PoolRetryObservations -----------------------
EXTENDS PoolRetry, TLC

\* Collapse timing differences. Replay the decision at the authoritative
\* read, or at the first lookup for a different pool or family.
Emit == IF s.step = "done"
        THEN PrintT(<<s.chain, IF s.request \in {"otherPool","otherFamily"}
                               THEN s.observed ELSE s.snapshot,
                    s.mode, s.request, IF s.full THEN 1 ELSE 0, s.answer>>)
        ELSE TRUE
Capture == []Emit
=============================================================================
