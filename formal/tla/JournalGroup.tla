--------------------------- MODULE JournalGroup ---------------------------
EXTENDS Naturals, FiniteSets

CONSTANT Fault
VARIABLE s
vars == <<s>>

\* Model one lock turn. The queue order is arbitrary, the staging order is
\* serial. A+B form one all-or-nothing caller. B and C compete for one nonce.
\* D and its retry have identical contents. Letters stand for complete rows
\* (intent, replay owner, digest and exact wire), not just projected metadata.
Callers == {"pair", "competitor", "independent", "retry"}
Rows == {"a", "b", "c", "d"}
Wires(i) == CASE i = "pair" -> {"a","b"}
              [] i = "competitor" -> {"c"}
              [] OTHER -> {"d"}
Compatible(rows) == ~({"b","c"} \subseteq rows)
Written(winners) == UNION {Wires(i) : i \in winners}

Init ==
    \E prior \in {{}, {"c"}, {"d"}} :
    s = [prior |-> prior, staged |-> prior, db |-> prior,
         remaining |-> Callers, ok |-> {}, live |-> Callers,
         phase |-> "stage", mirror |-> "old", pending |-> FALSE,
         acked |-> FALSE, crashed |-> FALSE, storageFailed |-> FALSE,
         conflict |-> FALSE, returned |-> {}]

Stage ==
    /\ s.phase = "stage"
    /\ \E i \in s.remaining :
        LET view == IF Fault = "snapshot" THEN s.prior ELSE s.staged
            success == Compatible(view \cup Wires(i))
            delta == IF success THEN Wires(i)
                     ELSE IF Fault = "partial" /\ i = "pair" THEN {"a"} ELSE {}
        IN s' = [s EXCEPT !.remaining = @ \ {i}, !.staged = @ \cup delta,
                           !.ok = IF success THEN @ \cup {i} ELSE @]

\* Only savepoint-local validation failures are eligible for partial service.
\* SQL failure rolls back the outer transaction; terminal contradiction commits
\* its evidence but durably halts all replies, including earlier successes.
StorageError ==
    /\ s.phase = "stage"
    /\ s' = [s EXCEPT !.phase = "halt", !.storageFailed = TRUE,
              !.db = IF Fault = "sql" THEN s.staged ELSE @]
TerminalConflict ==
    /\ s.phase = "stage"
    /\ s' = [s EXCEPT !.phase = "halt", !.conflict = TRUE,
              !.db = IF Fault = "unrelated" THEN s.staged ELSE s.prior,
              !.returned = IF Fault = "prefix" THEN s.ok \cap s.live ELSE {}]

Commit ==
    /\ s.phase = "stage" /\ s.remaining = {}
    /\ IF s.staged = s.prior
       THEN s' = [s EXCEPT !.phase = "release", !.acked = TRUE]
       ELSE s' = [s EXCEPT !.phase = "publish", !.db = s.staged,
                  !.pending = TRUE,
                  !.returned = IF Fault = "early" THEN s.ok \cap s.live ELSE {}]

\* Redis identity/role and exact predecessor/target are expanded separately
\* in DisasterRecoveryProjection. Here "foreign" includes run or role change.
Publish ==
    /\ s.phase = "publish" /\ s.mirror \in {"old", "new"}
    /\ s' = [s EXCEPT !.phase = "observe", !.mirror = "new"]
Observe ==
    /\ s.phase = "observe" /\ s.mirror = "new"
    /\ s' = [s EXCEPT !.phase = "ack"]
Ack ==
    /\ s.phase = "ack" /\ s.pending
    /\ s' = [s EXCEPT !.phase = "recheck", !.pending = FALSE, !.acked = TRUE]
Recheck ==
    /\ s.phase = "recheck"
    /\ s' = [s EXCEPT !.phase = IF s.mirror = "new" \/ Fault = "skip"
                                 THEN "release" ELSE "halt"]
RedisChange ==
    /\ s.phase \in {"publish","observe","ack","recheck"} /\ s.mirror # "foreign"
    /\ s' = [s EXCEPT !.mirror = "foreign"]
Refuse ==
    /\ s.phase \in {"publish","observe"} /\ s.mirror = "foreign"
    /\ s' = [s EXCEPT !.phase = "halt"]
Disconnect ==
    /\ s.phase \notin {"done","halt"}
    /\ \E i \in s.live : s' = [s EXCEPT !.live = @ \ {i}]
\* A crash loses all caller channels. Ambiguous CAS/observation failure
\* returns errors to the entire group. Both can leave a repairable marker.
CrashOrLoseReply ==
    /\ s.phase \notin {"done","halt"} /\ ~s.crashed
    /\ s' = [s EXCEPT !.crashed = TRUE, !.live = {},
             !.phase = IF s.pending THEN "publish" ELSE "done"]
Release ==
    /\ s.phase = "release"
    /\ LET successes == IF Fault = "all" THEN Callers ELSE s.ok
           recipients == IF Fault = "revive" THEN Callers ELSE s.live
       IN s' = [s EXCEPT !.phase = "done", !.returned = successes \cap recipients]

Next == Stage \/ StorageError \/ TerminalConflict \/ Commit \/ Publish \/ Observe \/ Ack
        \/ Recheck \/ RedisChange \/ Refuse \/ Disconnect \/ CrashOrLoseReply \/ Release
Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ s.db \subseteq Rows /\ s.staged \subseteq Rows /\ s.ok \subseteq Callers
    /\ s.live \subseteq Callers /\ s.returned \subseteq Callers /\ s.remaining \subseteq Callers
    /\ s.phase \in {"stage","publish","observe","ack","recheck","release","done","halt"}
    /\ s.mirror \in {"old","new","foreign"} /\ s.pending \in BOOLEAN /\ s.acked \in BOOLEAN
OneOwner == Compatible(s.db)
WholeRanges == s.db \in {s.prior, s.prior \cup Written(s.ok)}
NoUnrelatedGrant == s.conflict => s.db = s.prior
StorageRollsBack == s.storageFailed => s.db = s.prior
HaltStopsAll == (s.storageFailed \/ s.conflict) => s.returned = {}
EveryReplyBacked == /\ s.returned \subseteq s.ok /\ Written(s.returned) \subseteq s.db
NoEarlyReply == s.returned # {} => (s.acked /\ ~s.pending)
NoRevival == s.returned \subseteq s.live
Continuity == s.returned # {} => s.mirror # "foreign"
NoSharedSuccess == ~({"pair","independent","retry"} \subseteq s.returned)
NoRepair == ~(s.phase = "done" /\ s.acked /\ s.crashed /\ s.db # s.prior /\ s.returned = {})
=============================================================================
