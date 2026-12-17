----------------------------- MODULE PoolRetry -----------------------------
EXTENDS Naturals
CONSTANT Fault
VARIABLE s
vars == <<s>>

\* A retry of one admitted ID under a running owner. Key 1 is its immutable
\* payer. Another eligible key is available even while the first drains.
\* Replay the exact row graph used for public status and PoolViews.
Status == INSTANCE PoolStatus WITH s <- [chain |-> s.chain], Fault <- "none"
Done(r) == r \in Status!Closed \cup Status!Fenced
Rotation == INSTANCE PoolRotation WITH s <- [
    active |-> <<s.mode, "eligible">>, pin |-> <<1,0>>,
    done |-> IF Done(s.row) THEN {1} ELSE {}], Fault <- "none"

\* 202 can either resume projection or simply return the archived identity.
\* Full means a saturated EVM pending queue with no retained Redis entry.
Requests == {"same","changed","otherPool","otherFamily"}
Answers == {"resume","archived","conflict","pending","held","missingKey","none"}
Init ==
   \E chain \in Status!Chains :
      s = [chain |-> chain, mode |-> "eligible", row |-> "ready",
           pending |-> FALSE, healthy |-> TRUE, step |-> "idle",
           request |-> "same", full |-> FALSE, key |-> 1,
           observed |-> "ready", captured |-> "ready", snapshot |-> "ready", answer |-> "none",
           badRead |-> FALSE, wasPending |-> FALSE]

\* Each roster change represents a new owner before the request starts.
Rotate ==
    /\ s.step = "idle" /\ ~s.pending /\ s.healthy
    /\ \E m \in Rotation!Modes :
        /\ m # s.mode /\ Rotation!Valid(<<m,"eligible">>)
        /\ s' = [s EXCEPT !.mode = m]
Write ==
    /\ s.healthy /\ ~s.pending
    /\ \E r \in Status!Successors(s.row) :
        /\ s' = [s EXCEPT !.row = r, !.pending = TRUE]
Ack == s.healthy /\ s.pending /\ s' = [s EXCEPT !.pending = FALSE]
Halt == s.healthy /\ s' = [s EXCEPT !.healthy = FALSE]
Resolve ==
    /\ s.step = "idle"
    /\ \E req \in Requests, capped \in BOOLEAN :
         /\ (capped => s.chain = "evm")
         /\ LET pin == IF Fault = "rehash" /\ s.mode # "eligible" THEN 2 ELSE 1
                foreign == req \in {"otherPool","otherFamily"}
                need == ~Done(s.row) \/ (Fault = "key" /\ s.row \in Status!Fenced)
                absent == need /\ pin \notin Rotation!Installed(<<s.mode,"eligible">>)
            IN s' = [s EXCEPT !.observed = s.row, !.request = req,
                   !.full = capped, !.key = pin,
                   !.step = IF foreign \/ absent THEN "done" ELSE "matched",
                   !.answer = IF foreign THEN "conflict"
                              ELSE IF absent THEN "missingKey" ELSE "none"]
\* Normal reservations compare and decide serially at a healthy checkpoint.
\* A full queue instead captures read-only metadata, then checks continuity.
\* Neither path may treat the earlier pin lookup as its authority.
Earlier ==
    /\ Fault = "early" /\ s.full /\ s.step = "matched"
    /\ s.healthy /\ ~s.pending
    /\ s' = [s EXCEPT !.step = "early"]
Read ==
    /\ s.step \in {"matched","early"}
    /\ (s.full \/ (s.healthy /\ ~s.pending))
    /\ s' = [s EXCEPT !.snapshot = IF Fault = "stale" THEN s.observed ELSE s.row,
              !.captured = s.row, !.wasPending = s.pending,
              !.badRead = (s.step = "early" /\ (s.pending \/ ~s.healthy)),
              !.step = IF ~s.full \/ s.step = "early" THEN "checked" ELSE "read"]
Check ==
    /\ s.step = "read"
    /\ (s.healthy \/ Fault = "halt") /\ (~s.pending \/ Fault = "pending")
    /\ s' = [s EXCEPT !.step = "checked", !.badRead = s.pending \/ ~s.healthy]
Reply ==
    /\ s.step = "checked"
    /\ LET row == s.snapshot
           outcome == CASE s.request # "same" /\ Fault # "body" -> "conflict"
                        [] row \in Status!Fenced /\ Fault # "release" -> "held"
                        [] row \in Status!Closed /\ Fault # "again" ->
                               IF s.full /\ Fault = "deny" THEN "pending" ELSE "archived"
                        [] s.full /\ Fault # "saturated" -> "pending"
                        [] OTHER -> "resume"
       IN s' = [s EXCEPT !.answer = outcome, !.step = "done"]
Next == Rotate \/ Write \/ Ack \/ Halt \/ Resolve \/ Earlier \/ Read \/ Check \/ Reply
Spec == Init /\ [][Next]_vars

TypeOK == /\ {s.observed,s.snapshot,s.row} \subseteq Status!Rows
          /\ s.chain \in Status!Chains /\ s.mode \in Rotation!Modes
          /\ s.step \in {"idle","matched","early","read","checked","done"}
          /\ s.key \in Rotation!Keys /\ s.request \in Requests
          /\ s.answer \in Answers
          /\ {s.healthy,s.pending,s.full,s.badRead,s.wasPending} \subseteq BOOLEAN
          /\ Rotation!Valid(<<s.mode,"eligible">>)
Pinned == s.step # "idle" => Rotation!CanUse(1,s.key)
ReadOnce == ~s.badRead
CurrentRow == s.captured = s.snapshot
Compare == s.step = "done" => (s.answer = "conflict") = (s.request # "same")
Identical == s.step = "done" /\ s.request = "same"
Retired == s.answer # "missingKey"
Quarantine == Identical /\ Status!State(s.snapshot) = "quarantined" => s.answer = "held"
Terminal == Identical /\ Status!State(s.snapshot) = "terminal" => s.answer = "archived"
Live == Identical /\ Status!State(s.snapshot) \in {"admitted","attempted"} =>
              s.answer = IF s.full THEN "pending" ELSE "resume"

NoPause == ~(s.mode = "draining" /\ s.answer = "resume" /\ s.chain = "solana")
NoEarlySnapshot == ~(s.wasPending /\ s.answer = "archived")
NoNewWinner == ~(s.observed = "sent" /\ s.snapshot = "original" /\ s.answer = "archived")
NoLateWinner == ~(s.snapshot = "sent" /\ s.row = "first" /\ s.answer = "pending")
NoRemovedHold == ~(s.mode = "absent" /\ s.answer = "held")
=============================================================================
