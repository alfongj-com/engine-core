---------------------------- MODULE PoolAssignment -------------------------
EXTENDS Naturals, FiniteSets

CONSTANT Fault
VARIABLE s
vars == <<s>>

\* One global ID. The three fingerprints stand for the original, a different
\* payload and a different chain/family or pool. A pending proposal models
\* the read/resolve gap. A second caller may win during that gap.
Intents == 1..3
Wallets == 1..2
Configs == SUBSET Wallets
None == <<0,0>>
Proposals == {<<r, w>> : r \in Intents, w \in Wallets} \cup {None}

Init ==
    s = [members |-> {1}, running |-> TRUE, proposal |-> None,
         record |-> None, original |-> None, answer |-> None,
         pending |-> FALSE, queued |-> FALSE, done |-> FALSE,
         collision |-> FALSE, unsafeReply |-> FALSE, retryAfterGrowth |-> FALSE,
         restartAfterReserve |-> FALSE, recovered |-> FALSE, retired |-> FALSE, archivedRetry |-> FALSE]

\* Canonically ordered membership. Use a bucket whose choice changes on
\* growth. The actual full-width hash partition is verified separately.
Fresh(r) == IF 2 \in s.members /\ (r # 2 \/ 1 \notin s.members) THEN 2 ELSE 1
Resolve(r) ==
    IF s.record = None \/ Fault = "rehash" THEN Fresh(r) ELSE s.record[2]

Read ==
    /\ s.running /\ ~s.pending /\ s.proposal = None /\ (s.members # {} \/ s.done)
    /\ \E r \in Intents :
        LET pin == Resolve(r) IN
        /\ (pin \in s.members \/ s.done)
        /\ s' = [s EXCEPT !.proposal = <<r, pin>>]

\* The first full canonical job is committed before projecting to Redis.
\* Other proposals have no write permission. A compare includes the pin.
Reserve(p, nextProposal) ==
    /\ s.running /\ ~s.pending /\ p # None /\ p[2] \in s.members
    /\ (s.record = None \/ Fault = "overwrite")
    /\ s' = [s EXCEPT !.record = p, !.proposal = nextProposal,
                      !.original = IF @ = None THEN p ELSE @, !.pending = TRUE]
Compete ==
    /\ s.proposal # None /\ s.members # {}
    /\ \E r \in Intents : Reserve(<<r, Fresh(r)>>, s.proposal)

Compare ==
    /\ s.running /\ ~s.pending /\ s.proposal # None /\ s.record # None
    /\ LET sameBody == s.proposal[1] = s.record[1]
           exact == s.proposal = s.record
           accept == exact \/ Fault = "skipCompare" \/ (Fault = "rehash" /\ sameBody)
       IN s' = [s EXCEPT !.proposal = None,
             !.answer = IF accept THEN s.proposal ELSE @,
             !.archivedRetry = @ \/ (exact /\ s.done /\ s.record[2] \notin s.members),
             !.collision = @ \/ (~sameBody /\ ~accept),
             !.retryAfterGrowth = @ \/ (exact /\ s.members = Wallets /\ s.record[2] # Fresh(s.record[1])),
             !.queued = @ \/ (accept /\ ~s.done),
             !.recovered = @ \/ (accept /\ s.restartAfterReserve)]

Publish ==
    /\ s.running /\ s.pending
    /\ s' = [s EXCEPT !.pending = FALSE]
Project ==
    /\ s.running /\ s.record # None /\ ~s.done
    /\ (~s.pending \/ Fault = "early")
    /\ s' = [s EXCEPT !.queued = TRUE, !.answer = s.record,
                      !.unsafeReply = @ \/ s.pending,
                      !.recovered = @ \/ s.restartAfterReserve]
Settle ==
    /\ s.running /\ s.queued /\ ~s.pending /\ ~s.done
    /\ s' = [s EXCEPT !.done = TRUE, !.queued = FALSE, !.pending = TRUE]

Crash ==
    /\ s.running
    /\ s' = [s EXCEPT !.running = FALSE, !.queued = FALSE, !.proposal = None,
            !.restartAfterReserve = @ \/ (s.record # None /\ ~s.queued /\ ~s.done),
            !.record = IF Fault = "expire" /\ s.done THEN None ELSE @]
Start ==
    /\ ~s.running
    /\ \E m \in Configs :
       /\ (s.record = None \/ s.done \/ s.record[2] \in m \/ Fault = "missing")
       /\ s' = [s EXCEPT !.running = TRUE, !.members = m,
               !.retired = @ \/ (s.done /\ s.record[2] \notin m)]

Next == Read \/ Reserve(s.proposal, None) \/ Compete \/ Compare \/ Publish
        \/ Project \/ Settle \/ Crash \/ Start
Spec == Init /\ [][Next]_vars
TypeOK ==
    /\ s.members \in Configs
    /\ {s.proposal,s.original,s.record,s.answer} \subseteq Proposals
    /\ {s.running,s.pending,s.queued,s.done,s.collision,s.unsafeReply,s.retired,s.archivedRetry,
         s.retryAfterGrowth,s.restartAfterReserve,s.recovered} \subseteq BOOLEAN

Pinned == s.record = s.original
Responses == s.answer = None \/ s.answer = s.original
Available == (s.running /\ s.record # None /\ ~s.done) => s.record[2] \in s.members
Durable == ~s.unsafeReply
NoRequeue == s.done => ~s.queued
NoGrowthRetry == ~s.retryAfterGrowth
NoRecovery == ~s.recovered
NoCollision == ~s.collision
NoRetirement == ~s.retired
NoArchivedRetry == ~s.archivedRetry
============================================================================
