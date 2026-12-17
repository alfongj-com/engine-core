------------------------- MODULE WorkerGeneration --------------------------
EXTENDS Naturals, FiniteSets

CONSTANT Fault
VARIABLE s
vars == <<s>>
Serials == 1..3
Owners == 0..3
Labels == {"expired", "old", "same", "next", "foreign", "epoch", "legacy",
           "width", "zero", "digit", "upper", "type", "persistent", "prefix", "empty"}

\* A nonzero serial exists only under an exclusive local deployment lock.
\* Only the owner relation matters here. Other commits may advance the
\* checkpoint in between, but cannot decrease it. Actor 0 is an ordinary
\* queue with no exclusive-owner proof.
Retire(actor, label) ==
    \/ label = "expired"
    \/ /\ actor # 0 \/ Fault = "shared"
       /\ \/ label = "old" /\ Fault # "wait"
          \/ label = "same" /\ Fault = "same"
          \/ label = "next" /\ Fault = "next"
          \/ Fault = "unrecognized" /\ label \notin {"expired","old","same","next"}

\* Probe all tag classes, including inputs no healthy owner would emit.
Probe ==
    \/ \E a \in Owners, k \in Labels :
         s = [phase |-> "probe", actor |-> a, label |-> k, take |-> FALSE]
Read ==
    /\ s.phase = "probe"
    /\ s' = [s EXCEPT !.phase = "result", !.take = Retire(s.actor, s.label)]

\* One job, three possible starts. lease=0 means no active lease. Commands
\* already issued to Redis can run after the issuing process has died.
Initial ==
    s = [phase |-> "idle", db |-> 0, marker |-> 0, ack |-> 0,
         issued |-> {}, held |-> 0, borrowed |-> {}, done |-> FALSE,
         checked |-> FALSE, reused |-> FALSE, stolen |-> FALSE,
         stale |-> FALSE, replaced |-> FALSE, late |-> FALSE]

Reserve ==
    /\ s.phase = "idle" /\ s.db < 3
    /\ s' = [s EXCEPT !.phase = "reserved",
                    !.db = IF @ # 0 /\ Fault = "reuse" THEN @ ELSE @ + 1]
Publish ==
    /\ s.phase = "reserved"
    /\ s' = [s EXCEPT !.phase = "published", !.marker = s.db]
Ack ==
    /\ s.phase = "published"
    /\ s' = [s EXCEPT !.phase = "ack", !.ack = s.db]
Verify ==
    /\ s.phase = "ack"
    /\ s' = [s EXCEPT !.phase = "verified", !.checked = TRUE]
Start ==
    /\ \/ s.phase = "verified"
       \/ Fault = "reserved" /\ s.phase = "reserved"
       \/ Fault = "published" /\ s.phase = "published"
       \/ Fault = "ack" /\ s.phase = "ack"
    /\ s' = [s EXCEPT !.phase = "active", !.issued = @ \cup {s.db},
             !.reused = s.db \in s.issued]
\* Collapse process death and successful exact repair of an interrupted
\* checkpoint. A halt simply stops. Repair itself never returns a session.
Restart ==
    /\ s.phase # "idle"
    /\ s' = [s EXCEPT !.phase = "idle", !.marker = s.db, !.ack = s.db, !.checked = FALSE]

Relation(a,b) ==
    IF b = 0 THEN "expired" ELSE IF a > b THEN "old" ELSE IF a = b THEN "same" ELSE "next"
Pop ==
    /\ ~s.done
    /\ \E a \in s.issued :
        /\ Retire(a, Relation(a,s.held))
        /\ s' = [s EXCEPT !.held = a, !.borrowed = @ \cup {a},
                 !.stolen = s.held # 0 /\ a <= s.held,
                 !.replaced = @ \/ (s.held # 0 /\ a > s.held),
                 !.late = @ \/ (a < s.db /\ s.phase = "active")]
\* The queue token also contains per-borrow randomness. For this one job,
\* no TTL expires during the restart trace, so each generation gets at most
\* one borrow. Ordinary TTL expiry and same-generation races use QueueLease.
Complete ==
    /\ ~s.done
    /\ \E a \in s.borrowed :
        /\ s.held = a \/ Fault = "stale"
        /\ s' = [s EXCEPT !.done = TRUE, !.held = 0, !.stale = s.held # a]

Init == Initial \/ Probe
Running == s.phase \notin {"probe","result"}
Next == IF Running THEN Reserve \/ Publish \/ Ack \/ Verify \/ Start \/ Restart \/ Pop \/ Complete ELSE Read
Spec == Init /\ [][Next]_vars

TypeOK == IF Running
    THEN /\ s.phase \in {"idle","reserved","published","ack","verified","active"}
         /\ s.db \in Owners /\ s.ack <= s.marker /\ s.marker <= s.db
         /\ s.issued \subseteq Serials /\ s.borrowed \subseteq s.issued
         /\ s.held \in s.borrowed \cup {0} /\ (s.done => s.held = 0)
    ELSE /\ s.label \in Labels /\ s.actor \in Owners /\ s.take \in BOOLEAN
OnlyChecked == IF Running /\ s.phase = "active"
               THEN s.checked /\ s.ack = s.db /\ s.marker = s.db ELSE TRUE
Unique == IF Running THEN ~s.reused ELSE TRUE
NoTheft == IF Running THEN ~s.stolen ELSE TRUE
CurrentHook == IF Running THEN ~s.stale ELSE TRUE
Exact == IF s.phase = "result"
         THEN s.take = (s.label = "expired" \/ (s.actor \in Serials /\ s.label = "old")) ELSE TRUE
NoRestart == IF Running THEN ~(s.done /\ s.replaced) ELSE TRUE
NoLate == IF Running THEN ~(s.done /\ s.replaced /\ s.late) ELSE TRUE

============================================================================
