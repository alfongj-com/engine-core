-------------------------- MODULE UserOpReceipt -----------------------------
EXTENDS Naturals

\* One exact admission with three retained hashes, oldest first. The send
\* response may be lost (job = 0), or a later hash may already be queued.
\* Each positive receipt is a hint only. Evidence for only one hash can be
\* canonical on this chain. There is no guarantee of eventually observing it.
CONSTANT Fault
VARIABLE s
vars == <<s>>
Stored == 1..3
Foreign == 4
Replies == Stored \cup {Foreign}
Outcomes == {"success","reverted"}
Phases == {"poll","hint","checked","closed"}

Init == \E winner \in Stored, result \in Outcomes, job \in {0, 3} :
    s = [winner |-> winner, result |-> result, job |-> job,
         lost |-> job = 0, stage |-> "poll", halted |-> FALSE,
         misses |-> 0, older |-> 1, seen |-> {}, selected |-> 0,
         recorded |-> 0, outcome |-> "none", unverified |-> FALSE,
         wrongQuery |-> FALSE, badEvent |-> FALSE, afterHalt |-> FALSE]

\* One queued query, if present, plus at most two historical lookups. Only
\* complete negative polls progress the two-turn coverage assertion.
Queries == {3, s.older} \cup (IF s.job = 0 THEN {} ELSE {s.job})
Miss ==
    /\ s.stage = "poll" /\ ~s.halted
    /\ s' = [s EXCEPT !.seen = @ \cup Queries,
                      !.misses = IF @ = 2 THEN 2 ELSE @ + 1,
                      !.older = IF Fault = "stuck" THEN 1 ELSE 3 - @]

Found(query, reply) ==
    /\ s.stage = "poll" /\ ~s.halted
    /\ query \in Queries \/ (Fault = "foreign" /\ query = Foreign)
    /\ reply = query \/ Fault = "substitute"
    /\ IF s.job = 0
       THEN s' = [s EXCEPT !.job = reply, !.wrongQuery = @ \/ reply # query]
       ELSE s' = [s EXCEPT !.stage = "hint", !.selected = reply,
                           !.wrongQuery = @ \/ reply # query]

\* Placeholder outcomes include a missing or duplicate matching event,
\* incorrect fields or placement and a provisional or orphaned transaction.
Check(observation) ==
    /\ s.stage = "hint" /\ ~s.halted
    /\ IF (s.selected = s.winner /\ observation = "valid")
          \/ (Fault = "wrongHash" /\ observation = "valid")
          \/ (Fault = "duplicate" /\ observation = "duplicate")
          \/ (Fault = "placement" /\ observation = "placement")
          \/ (Fault = "fields" /\ observation = "fields")
          \/ (Fault = "pending" /\ observation = "pending")
       THEN s' = [s EXCEPT !.stage = "checked",
                    !.badEvent = observation # "valid" \/ s.selected # s.winner]
       ELSE s' = [s EXCEPT !.stage = "poll", !.selected = 0]

Halt == /\ ~s.halted /\ s' = [s EXCEPT !.halted = TRUE]

Commit ==
    /\ s.stage = "checked" \/ (Fault = "hint" /\ s.stage = "hint")
    /\ ~s.halted \/ Fault = "halt"
    /\ s' = [s EXCEPT !.stage = "closed",
                !.afterHalt = s.halted, !.unverified = s.stage # "checked",
                !.recorded = IF Fault = "latest" THEN s.job ELSE s.selected,
                !.outcome = IF Fault = "outer" THEN "success" ELSE s.result]

Next == Miss \/ Halt \/ Commit
        \/ (\E q,r \in Replies : Found(q,r))
        \/ (\E obs \in {"valid","duplicate","placement","fields","pending","missing"} : Check(obs))
Spec == Init /\ [][Next]_vars
TypeOK ==
    /\ s.stage \in Phases /\ s.winner \in Stored /\ s.result \in Outcomes
    /\ s.outcome \in Outcomes \cup {"none"}
    /\ {s.job,s.selected,s.recorded} \subseteq 0..4 /\ s.older \in 1..2
    /\ s.seen \subseteq Replies /\ s.misses \in 0..2
    /\ {s.lost,s.halted,s.unverified,s.wrongQuery,s.badEvent,s.afterHalt} \subseteq BOOLEAN

BoundHashes == {s.job,s.selected,s.recorded} \subseteq Stored \cup {0}
MatchedQuery == ~s.wrongQuery
CompleteScan == s.misses = 2 => s.seen = Stored
CanonicalEvent == ~s.badEvent
HintCannotSettle == ~s.unverified
HaltFencesWrite == ~s.afterHalt
CorrectAttribution == s.stage = "closed" => s.recorded = s.winner
CorrectOutcome == s.stage = "closed" => s.outcome = s.result
NoRecoveredSend == ~(s.stage = "closed" /\ s.lost /\ s.job = 1 /\ s.recorded = 1)
NoMiddleWinner == ~(s.stage = "closed" /\ ~s.lost /\ s.misses > 0 /\ s.recorded = 2)
NoOldRevert == ~(s.stage = "closed" /\ s.job = 3 /\ s.recorded = 1 /\ s.outcome = "reverted")
=============================================================================
