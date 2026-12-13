----------------------- MODULE PoolStatusObservations ------------------------
EXTENDS PoolStatus, TLC

\* Project every completed reply to the row captured under the read lock.
\* A write after the snapshot may change s.row before Reply. Include both
\* possible execution outcomes even where a hidden row should suppress them.
Emit == IF Reply
        THEN PrintT(<<s.chain, s.snapshot, s.receipt, IF s.own THEN 1 ELSE 0,
                      s'.answer, s'.out, s'.wire>>)
        ELSE TRUE

Capture == [][Emit]_vars
=============================================================================
