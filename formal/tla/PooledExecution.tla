---------------------------- MODULE PooledExecution -------------------------
EXTENDS Naturals, FiniteSets

CONSTANT Fault
VARIABLE s
vars == <<s>>
Ids == 1..2
Keys == 1..2
Wires == 1..2
States == {"ready","bound","rejected","settled","quarantined"}

\* Two immutable admissions on one network, either sharing a payer or
\* sharded. EVM key labels are nonce slots scoped by payer. Solana key
\* labels are signatures scoped by network, independent of Redis queues.
Init ==
    /\ \E chain \in {"evm","solana"}, payers \in {<<1,1>>,<<1,2>>} :
         s = [chain |-> chain, payers |-> payers, live |-> Ids,
              phase |-> [i \in Ids |-> "ready"], key |-> <<0,0>>,
              wires |-> <<{},{}>>, sent |-> <<{},{}>>,
              canonical |-> <<0,0>>, final |-> <<0,0>>, proof |-> <<0,0>>,
              failed |-> {}, revoked |-> FALSE, changed |-> FALSE,
              halted |-> FALSE, conflict |-> FALSE]

SameLane(i,j) == s.chain = "solana" \/ s.payers[i] = s.payers[j]
Available(i,k) == \A j \in Ids \ {i} : ~SameLane(i,j) \/ s.key[j] # k

\* The first attempt can win against a competing preparation failure. Each
\* later authorization sees the first durable key, including after a crash.
Authorize(i) ==
    /\ i \in s.live /\ s.phase[i] \in {"ready","bound"}
    /\ \E k \in Keys, w \in Wires :
        /\ (Available(i,k) \/ Fault = "duplicate")
        /\ (s.key[i] \in {0,k} \/ Fault = "rebind")
        /\ (s.chain = "evm" \/ s.wires[i] = {} \/ w \in s.wires[i] \/ Fault = "resign")
        /\ s' = [s EXCEPT !.phase[i] = "bound", !.key[i] = k,
                   !.wires[i] = @ \cup {w},
                   !.changed = @ \/ s.key[i] \notin {0,k}]
Reject(i) ==
    /\ i \in s.live
    /\ (s.phase[i] = "ready" \/ (s.phase[i] = "bound" /\ Fault = "lateReject"))
    /\ s' = [s EXCEPT !.phase[i] = "rejected", !.live = @ \ {i}]

\* Dispatch models an effective authorization, not the arrival time. Sent
\* bytes may still land after queue loss, a disconnection or quarantine.
Dispatch(i) ==
    /\ ((i \in s.live /\ s.phase[i] = "bound") \/
             (Fault = "closed" /\ s.phase[i] \in {"quarantined","settled"}))
    /\ \E w \in Wires :
        /\ (w \in s.wires[i] \/ Fault = "substitute")
        /\ s' = [s EXCEPT !.sent[i] = @ \cup {w},
                   !.revoked = @ \/ s.phase[i] # "bound"]
Observe(i) ==
    /\ s.final[i] = 0
    /\ \E w \in s.sent[i] \cup {0} :
        s' = [s EXCEPT !.canonical[i] = w]
Finalize(i) ==
    /\ s.canonical[i] # 0 /\ s.final[i] = 0
    /\ s' = [s EXCEPT !.final[i] = s.canonical[i]]
Settle(i) ==
    /\ i \in s.live /\ s.phase[i] = "bound"
    /\ \E w \in s.wires[i] :
        /\ (w = s.final[i] \/ (Fault = "premature" /\ w = s.canonical[i])
                          \/ (Fault = "wrongWire" /\ s.final[i] # 0))
        /\ s' = [s EXCEPT !.phase[i] = "settled", !.proof[i] = w,
                   !.live = @ \ {i}]

\* Second contradictory final witness. The original must stay intact.
Contradiction(i) ==
    /\ s.phase[i] = "settled" /\ ~s.halted
    /\ s' = [s EXCEPT !.conflict = TRUE, !.halted = Fault # "ignore",
               !.proof[i] = IF Fault = "rewrite" THEN 3 - @ ELSE @]

\* Projection rebuild and operator namespace recovery are distinct.
\* Rebuild cannot issue send authority. An operator who discards a lost
\* namespace isolates all nonterminal attempted work, retaining the keys.
LoseProjection == s.live # {} /\ s' = [s EXCEPT !.live = {}]
Rebuild(i) ==
    /\ i \notin s.live
    /\ (s.phase[i] \in {"ready","bound"} \/ Fault = "resurrect")
    /\ s' = [s EXCEPT !.live = @ \cup {i}]
Quarantine ==
    /\ s.live = {}
    /\ s' = [s EXCEPT !.phase = [i \in Ids |->
                IF s.phase[i] = "bound" THEN "quarantined" ELSE s.phase[i]]]
Report(i) ==
    /\ (s.phase[i] = "rejected" \/ (s.phase[i] = "ready" /\ Fault = "redisOnly"))
    /\ s' = [s EXCEPT !.failed = @ \cup {i}, !.live = @ \ {i}]

Next ==
    \/ \E i \in Ids : Observe(i) \/ Finalize(i)
    \/ /\ ~s.halted
       /\ \/ LoseProjection \/ Quarantine
          \/ \E i \in Ids : Authorize(i) \/ Dispatch(i) \/ Reject(i)
                            \/ Settle(i) \/ Contradiction(i) \/ Rebuild(i) \/ Report(i)
Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ s.chain \in {"evm","solana"} /\ s.payers \in {<<1,1>>,<<1,2>>}
    /\ s.phase \in [Ids -> States] /\ s.live \subseteq Ids
    /\ s.key \in [Ids -> 0..2] /\ s.wires \in [Ids -> SUBSET Wires]
    /\ s.sent \in [Ids -> SUBSET Wires]
    /\ {s.canonical,s.final,s.proof} \subseteq [Ids -> 0..2]
    /\ s.failed \subseteq Ids
    /\ {s.revoked,s.changed,s.halted,s.conflict} \subseteq BOOLEAN
Owner == s.key[1] = 0 \/ s.key[1] # s.key[2] \/ ~SameLane(1,2)
StableKey == ~s.changed
SolanaWire == s.chain = "solana" => \A i \in Ids : Cardinality(s.wires[i]) <= 1
ExactSend == \A i \in Ids : s.sent[i] \subseteq s.wires[i]
NoRevival == \A i \in s.live : s.phase[i] \in {"ready","bound"}
NoNewAuthorization == ~s.revoked
Unsigned == \A i \in Ids : s.phase[i] = "rejected" => s.key[i] = 0 /\ s.wires[i] = {}
NoFalseFailure == \A i \in s.failed : s.phase[i] = "rejected"
Receipts == \A i \in Ids : s.phase[i] = "settled" =>
             s.proof[i] # 0 /\ s.proof[i] = s.final[i] /\ s.proof[i] \in s.sent[i]
Halt == s.conflict => s.halted
NoIndependentSettlement ==
    ~(s.chain = "evm" /\ s.key = <<1,1>> /\ s.proof[1] # 0 /\ s.proof[2] # 0)
NoSolanaSettlement ==
    ~(s.chain = "solana" /\ s.payers = <<1,2>> /\ s.proof[1] # 0 /\ s.proof[2] # 0)
NoLateLanding ==
    ~(s.phase[1] = "quarantined" /\ s.final[1] # 0 /\ s.phase[2] = "settled")
NoReplacementWin == ~(s.wires[1] = Wires /\ s.proof[1] = 2)
============================================================================
