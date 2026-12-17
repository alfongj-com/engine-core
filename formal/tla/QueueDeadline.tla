--------------------------- MODULE QueueDeadline ---------------------------
EXTENDS Naturals
CONSTANT Fault
VARIABLE s
vars == <<s>>

\* A delayed push, hook or negative acknowledgement. QueueLease separately
\* checks authority and promotion. Each second has eight ticks and two ticks
\* per quantum. Older writers can leave a whole-second deadline. Once stored,
\* that score is the only evidence of the due time. Clocks are comparable.
Second == 8
Quantum == 2
Floor(t, unit) == (t \div unit) * unit
Ceil(t, unit) == Floor(t + unit - 1, unit)
Score(t, delay) ==
    CASE Fault = "coarse" /\ delay >= Second -> Floor(t,Second) + Floor(delay,Second)
      [] Fault = "roundDown" -> Floor(t + delay, Quantum)
      [] Fault = "scale" -> Ceil(t + delay, Quantum) * Second
      [] OTHER -> Ceil(t + delay, Quantum)

Init ==
    \E t \in 0..7, d \in 0..17, old \in BOOLEAN :
        /\ (~old \/ d \in {Second, 2*Second})
        /\ s = [start |-> t, now |-> t, delay |-> d, old |-> old,
             score |-> IF old THEN d ELSE Score(t,d),
             due |-> IF old THEN d ELSE t + d,
             cancelled |-> FALSE, phase |-> "delayed", legacy |-> FALSE,
             missed |-> FALSE]
Tick ==
    /\ s.phase = "delayed" /\ s.now < 24
    /\ s' = [s EXCEPT !.now = @ + 1]
Cancel ==
    /\ s.phase = "delayed" /\ ~s.cancelled
    /\ s' = [s EXCEPT !.cancelled = TRUE]
Poll(legacy) ==
    /\ s.phase = "delayed"
    /\ LET unit == IF legacy THEN Second ELSE Quantum
           read == IF Fault = "roundUp" THEN Ceil(s.now,unit) ELSE Floor(s.now,unit)
           promote == read >= s.score /\ (Fault # "ignoreOld" \/ ~s.old)
           remove == s.cancelled /\ (Fault # "promoteFirst" \/ ~promote)
           expected == Floor(s.now,unit) >= s.due
       IN s' = [s EXCEPT !.legacy = legacy,
               !.phase = IF remove THEN "cancelled" ELSE IF promote THEN "ready" ELSE "delayed",
               !.missed = expected /\ ~remove /\ ~promote]
Next == Tick \/ Cancel \/ Poll(FALSE) \/ Poll(TRUE)
Spec == Init /\ [][Next]_vars
TypeOK ==
    /\ s.start \in 0..7 /\ s.now \in s.start..24 /\ s.delay \in 0..17
    /\ s.phase \in {"delayed","cancelled","ready"}
    /\ {s.old, s.legacy, s.missed, s.cancelled} \subseteq BOOLEAN
    /\ s.due \in 0..24 /\ s.score \in Nat
NotEarly == s.phase = "ready" => s.now >= s.due
FirstEligiblePoll == ~s.missed
CancellationWins == s.phase = "ready" => ~s.cancelled
NoSubsecondPromotion == ~(s.phase = "ready" /\ s.delay > 0 /\ s.now < Second)
NoLegacyReader == ~(s.phase = "ready" /\ s.legacy /\ s.delay > 0 /\ s.score % Second # 0)
NoLegacyScore == ~(s.phase = "ready" /\ ~s.legacy /\ s.old)
=============================================================================
