--------------------------- MODULE QueueDeadline ---------------------------
EXTENDS Naturals
CONSTANT Fault
VARIABLE s
vars == <<s>>

\* A single delayed requeue at a successful lease commit. QueueLease checks
\* who can commit and what can happen after promotion. One model second is
\* eight time ticks, with two ticks per score quantum. Both generations of
\* consumers can run. Clock units are fixed, skew and backwards jumps excluded.
Second == 8
Quantum == 2
Floor(t, unit) == (t \div unit) * unit
Ceil(t, unit) == Floor(t + unit - 1, unit)
Score(t, delay) ==
    IF delay = Second
    THEN Floor(t, Second) + Second
    ELSE CASE Fault = "roundDown" -> Floor(t + delay, Quantum)
           [] Fault = "scale" -> Ceil(t + delay, Quantum) * Second
           [] OTHER -> Ceil(t + delay, Quantum)

Init ==
    \E t \in 0..7, d \in 1..8 :
        s = [start |-> t, now |-> t, delay |-> d, score |-> Score(t,d),
             due |-> IF d = Second THEN Second ELSE t + d,
             cancelled |-> FALSE, phase |-> "delayed", legacy |-> FALSE,
             missed |-> FALSE]
Tick ==
    /\ s.phase = "delayed" /\ s.now < 16
    /\ s' = [s EXCEPT !.now = @ + 1]
Cancel ==
    /\ s.phase = "delayed" /\ ~s.cancelled
    /\ s' = [s EXCEPT !.cancelled = TRUE]
Poll(legacy) ==
    /\ s.phase = "delayed"
    /\ LET unit == IF legacy THEN Second ELSE Quantum
           read == IF Fault = "roundUp" THEN Ceil(s.now,unit) ELSE Floor(s.now,unit)
           promote == read >= s.score /\ (Fault # "ignoreOld" \/ s.delay # Second)
           remove == s.cancelled /\ (Fault # "promoteFirst" \/ ~promote)
           expected == Floor(s.now,unit) >= s.due
       IN s' = [s EXCEPT !.legacy = legacy,
               !.phase = IF remove THEN "cancelled" ELSE IF promote THEN "ready" ELSE "delayed",
               !.missed = expected /\ ~remove /\ ~promote]
Next == Tick \/ Cancel \/ Poll(FALSE) \/ Poll(TRUE)
Spec == Init /\ [][Next]_vars
TypeOK ==
    /\ s.start \in 0..7 /\ s.now \in s.start..16 /\ s.delay \in 1..8
    /\ s.phase \in {"delayed","cancelled","ready"}
    /\ {s.legacy, s.missed, s.cancelled} \subseteq BOOLEAN
    /\ s.due \in 1..14 /\ s.score \in Nat
NotEarly == s.phase = "ready" => s.now >= s.due
FirstEligiblePoll == ~s.missed
CancellationWins == s.phase = "ready" => ~s.cancelled
NoSubsecondPromotion == ~(s.phase = "ready" /\ s.now < Second)
NoLegacyReader == ~(s.phase = "ready" /\ s.legacy /\ s.score % Second # 0)
NoLegacyScore == ~(s.phase = "ready" /\ ~s.legacy /\ s.delay = Second)
=============================================================================
