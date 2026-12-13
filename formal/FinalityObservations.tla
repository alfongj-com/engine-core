------------------------- MODULE FinalityObservations -----------------------
EXTENDS Finality, TLC

\* Observe completed finalized-policy polls. A, B and empty are block hashes
\* at the receipt height. None means no receipt, a lagging finalized head or
\* a read the worker need not make. Never use a test for a particular result
\* to decide which observation to report.
Row(r, first, head, second, checkpoint, result) ==
    PrintT(<<r, first, head, second, checkpoint, result>>)

Emit ==
    CASE ReadReceipt /\ s'.receipt = None ->
            Row(None, None, None, None, None, None)
      [] ReadHead /\ s'.head = None ->
            Row(s.receipt, s.firstCanonical, None, None, None, None)
      [] RecheckCheckpoint /\ s.head # None /\ s'.phase = "idle" ->
            Row(s.receipt, s.firstCanonical, s.head, s.secondCanonical,
                s.canonical, None)
      [] Commit ->
            Row(s.receipt, s.firstCanonical, s.head, s.secondCanonical,
                s.canonical, s'.terminalOutcome)
      [] OTHER -> TRUE

Capture == [][Emit]_vars
=============================================================================
