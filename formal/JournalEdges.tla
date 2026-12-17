---------------------------- MODULE JournalEdges -----------------------------
EXTENDS PooledExecution, TLC

\* Observer for formal/replay.py. Use the original positive specification,
\* including every invariant. PrintT is true, so it cannot disable an action.
\* Two bits encode membership of the two possible signed wires. The first
\* payer is always 1. The second is either the same or an independent signer.
Bit(b) == IF b THEN 1 ELSE 0
Intent(i) == <<s.phase[i], s.key[i], Bit(1 \in s.wires[i]),
               Bit(2 \in s.wires[i]), s.proof[i]>>
Durable == <<s.chain, s.payers[2], Bit(s.halted), <<Intent(1), Intent(2)>>>>

\* Queue eligibility and chain observations can change without a journal write.
Emit == Durable = Durable' \/ PrintT(<<Durable, Durable'>>)
Capture == [][Emit]_vars
============================================================================
