---------------------- MODULE SolanaProcessingLease ----------------------
EXTENDS Naturals, FiniteSets

CONSTANT Fault
Workers == {0, 1}
NoOwner == 2
VARIABLE s
vars == <<s>>

\* One intended job, an unrelated target and two duplicate claimants. Live
\* includes both matching queue metadata and an existing expiring lease key.
\* Wire 1 is the retained identity. Wire 2 represents substitution. The small
\* debit counter stands for the Redis projection, not the separate journal
\* grant budget in SolanaRetainedAttempt. Only new-format locks are modeled.
Init ==
    \E prior \in {0,1} :
        s = [live |-> Workers, owner |-> NoOwner, wire |-> prior,
             debit |-> prior, seen |-> 0, authorized |-> {}, pending |-> {},
             stale |-> FALSE, steal |-> FALSE, reclaimed |-> FALSE,
             crossed |-> FALSE, rewound |-> FALSE, recreated |-> FALSE,
             revoked |-> FALSE, sent |-> FALSE, lost |-> FALSE]

Own(w) == s.owner = w /\ w \in s.live
Acquire(w) ==
    /\ w \in s.live /\ s.owner # w
    /\ (s.owner = NoOwner \/ s.owner \notin s.live \/ Fault = "steal_live")
    /\ s' = [s EXCEPT !.owner = w, !.seen = s.wire,
             !.steal = @ \/ (s.owner # NoOwner /\ s.owner \in s.live),
             !.reclaimed = @ \/ (s.owner # NoOwner /\ s.owner \notin s.live)]
Expire(w) == w \in s.live /\ s' = [s EXCEPT !.live = @ \ {w}]
Release(w) ==
    /\ s.owner = w
    /\ s' = [s EXCEPT !.owner = NoOwner, !.seen = 0,
                       !.pending = @ \ {w}, !.authorized = @ \ {w}]
LoseAttempt ==
    /\ s.wire # 0
    /\ s' = [s EXCEPT !.wire = 0, !.debit = 0, !.lost = TRUE]

\* First projections charge before dispatch. Once Redis has lost that
\* projection only the separately modeled recovery path can restore it.
Insert(w) ==
    /\ Own(w) /\ s.seen = 0 /\ s.wire = 0 /\ ~s.lost
    /\ s' = [s EXCEPT !.wire = 1, !.seen = 1, !.debit = 1,
             !.pending = @ \cup {w}]
Update(w) ==
    /\ s.owner = w /\ s.seen # 0
    /\ (w \in s.live \/ Fault = "ignore_queue")
    /\ (s.wire # 0 \/ Fault = "resurrect")
    /\ \E target \in {"own","other"}, wire \in 1..2, debit \in 0..2 :
         /\ (target = "own" \/ Fault = "other_id")
         /\ (wire = s.seen \/ Fault = "substitute")
         /\ (debit >= s.debit \/ Fault = "refund")
         /\ s' = [s EXCEPT !.wire = wire, !.debit = debit,
                    !.stale = @ \/ w \notin s.live, !.crossed = @ \/ target # "own",
                    !.rewound = @ \/ debit < s.debit, !.recreated = @ \/ s.wire = 0,
                    !.pending = IF debit > s.debit THEN @ \cup {w} ELSE @]

\* The journal can take time to issue its exact-wire permission. A worker
\* must still own the processing lock at the final pre-RPC check. The model
\* does not require a lease to remain live after that check.
Authorize(w) ==
    /\ w \in s.pending
    /\ s' = [s EXCEPT !.authorized = @ \cup {w}, !.pending = @ \ {w}]
Dispatch(w) ==
    /\ w \in s.authorized /\ (Own(w) \/ Fault = "skip_final")
    /\ s' = [s EXCEPT !.revoked = @ \/ ~Own(w), !.sent = TRUE,
                       !.authorized = @ \ {w}]

Next == LoseAttempt \/ \E w \in Workers : Acquire(w) \/ Expire(w) \/ Update(w)
        \/ Insert(w) \/ Release(w) \/ Authorize(w) \/ Dispatch(w)
Spec == Init /\ [][Next]_vars
TypeOK == /\ s.live \subseteq Workers /\ s.owner \in Workers \cup {NoOwner}
          /\ {s.wire,s.debit,s.seen} \subseteq 0..2
          /\ s.authorized \subseteq Workers /\ s.pending \subseteq Workers
          /\ {s.stale,s.steal,s.reclaimed,s.crossed,s.rewound,s.recreated,
              s.revoked,s.sent,s.lost} \subseteq BOOLEAN
AttemptMutationsHaveQueueOwner == ~s.stale
LiveProcessingOwnerNotStolen == ~s.steal
SameId == ~s.crossed
SameWire == s.wire # 2
NoRefund == ~s.rewound
OnlyExplicitRestoration == ~s.recreated
CheckAfterAuthorization == ~s.revoked
DeadOwnerReclaimNotReached == ~s.reclaimed
NoTakeoverAndSend == ~(s.sent /\ s.reclaimed /\ s.debit = 2)
============================================================================
