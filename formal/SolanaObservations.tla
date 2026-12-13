------------------------- MODULE SolanaObservations --------------------------
EXTENDS SolanaRecovery

\* One completed round against a retained attempt. Include the counters
\* before and after, the ordered observations, and the actual next phase.
\* "Live" is the non-expired result of the blockheight check. No initial
\* send is logged. Crash and lease races are separate safety runs.
Row(w, spent, first, second) ==
    PrintT(<<s.checks - spent, s.broadcasts, first, second,
             s'.phase[w], s'.checks, s'.broadcasts>>)

Emit(w) ==
    CASE CheckBudget(w) ->
            Row(w, 0, "None", "None")
      [] Decide(w) /\ s.phase[w] = "Observed" /\ s'.phase[w] # "Validity" ->
            Row(w, 1, s.observed[w], "None")
      [] Decide(w) /\ s.phase[w] = "ObservedAgain" ->
            Row(w, 1, "Absent", s.observed[w])
      [] (PrepareSend(w) \/ NoSendAllowance(w)) /\ s.observed[w] = "Absent" ->
            Row(w, 1, "Absent", "Live")
      [] OTHER -> TRUE

Capture == [][\A w \in Workers : Emit(w)]_vars
=============================================================================
