-------------------------- MODULE SolanaDelivery --------------------------
EXTENDS Naturals, FiniteSets

\* One arbitrary request admitted on either payer. The two abstract credits
\* allow interruption and replay. SolanaRetainedAttempt models the full
\* 20+20 counters, durable handoff and spacing. Each wire stands for the
\* complete signed bytes, including the selected payer, blockhash and bid.
CONSTANT Fault
VARIABLE s
vars == <<s>>
Payers == {1,2}
Views == {"one","two","repeat","disabled","expired","wrongPeer","foreign"}
Ready(v) == v \in {"one","two","repeat"}
Eligible(v) == CASE v = "two" -> {1,2}
                 [] v \in {"one","repeat"} -> {1}
                 [] OTHER -> {}
Published == s.rpc > 0 \/ s.direct > 0
Accepted == s.reply = "match"
Preflight == Accepted \/ (s.reply = "pending" /\ s.probe = "ok")

Init ==
    \E payer \in Payers :
        s = [payer |-> payer, reserved |-> 0, owner |-> TRUE, phase |-> "idle",
             credits |-> 0, rpc |-> 0, direct |-> 0, mirrored |-> FALSE,
             reply |-> "none", probe |-> "none", sent |-> {},
             badOwner |-> FALSE, badProof |-> FALSE, badPeer |-> FALSE,
             repeated |-> FALSE, receipt |-> "none", terminal |-> "none",
             overtook |-> FALSE]

Reserve ==
    /\ s.reserved = 0 /\ s.owner
    /\ s' = [s EXCEPT !.reserved = s.payer]

\* Projection loss, a lost grant response and a worker restart can burn
\* a credit, never reset the first reservation or authorize a new signature.
Debit ==
    /\ s.reserved # 0 /\ s.phase = "idle" /\ s.owner /\ s.credits < 2
    /\ s' = [s EXCEPT !.credits = @ + 1, !.phase = "charged",
                      !.mirrored = FALSE, !.reply = "none", !.probe = "none"]

Start ==
    /\ s.phase = "charged" /\ s.owner
    /\ s' = [s EXCEPT !.phase = "sent", !.rpc = @ + 1,
                      !.reply = "pending", !.sent = @ \cup {s.reserved}]

Reply(answer) ==
    /\ s.reply = "pending" /\ s.phase = "sent"
    /\ s' = [s EXCEPT !.reply = answer]

\* A signed simulation can win the race. A known rejection or different
\* signature before the write must override even a successful simulation.
Probe(result) ==
    /\ s.phase = "sent" /\ s.owner /\ s.reply = "pending" /\ s.probe = "none"
    /\ s' = [s EXCEPT !.probe = result]

Mirror(v) ==
    /\ s.phase = "sent" \/ (Fault = "early" /\ s.phase = "idle" /\ s.reserved # 0)
    /\ s.owner \/ Fault = "owner"
    /\ Preflight \/ Fault \in {"unchecked", "early"}
       \/ (Fault = "ignoreReply" /\ s.probe = "ok")
    /\ Ready(v) \/ Fault = "peer"
    /\ ~s.mirrored \/ Fault = "again"
    /\ LET targets == IF Ready(v) THEN Eligible(v) ELSE {1}
           copies == IF Fault = "duplicate" /\ v = "repeat" THEN 2 ELSE Cardinality(targets)
           wire == IF Fault = "resign" THEN 3 - s.payer ELSE s.reserved
       IN s' = [s EXCEPT
                 !.sent = @ \cup {wire}, !.direct = @ + copies,
                 !.badPeer = @ \/ ~(targets \subseteq Eligible(v)),
                 !.badOwner = @ \/ ~s.owner,
                 !.badProof = @ \/ ~Preflight,
                 !.repeated = @ \/ s.mirrored \/ copies > Cardinality(targets),
                 !.mirrored = TRUE, !.overtook = @ \/ s.reply = "pending"]

LoseOwner ==
    /\ s.owner
    /\ s' = [s EXCEPT !.owner = FALSE]

Restart ==
    /\ s.phase # "idle" \/ ~s.owner
    /\ s' = [s EXCEPT !.phase = "idle", !.owner = TRUE, !.reply = "none",
                      !.probe = "none", !.mirrored = FALSE]

\* Either transport may lose its response, and the network may never deliver.
\* A matching finalized receipt is an independent input after a publication.
Receipt(result) ==
    /\ Published /\ s.receipt \in {"none","mismatch"}
    /\ s' = [s EXCEPT !.receipt = result]

Complete ==
    /\ s.receipt \in {"success","revert"} \/ (Fault = "optimistic" /\ s.mirrored)
    /\ s' = [s EXCEPT !.terminal = IF s.receipt = "revert" THEN "revert" ELSE "success"]

Next ==
    /\ s.terminal = "none"
    /\ \/ Reserve \/ Debit \/ Start \/ LoseOwner \/ Restart \/ Complete
       \/ \E r \in {"match","wrong","rejected","lost"} : Reply(r)
       \/ \E p \in {"ok","invalid"} : Probe(p)
       \/ \E v \in Views : Mirror(v)
       \/ \E r \in {"mismatch","success","revert"} : Receipt(r)

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ s.payer \in Payers /\ s.reserved \in (Payers \cup {0})
    /\ s.phase \in {"idle","charged","sent"}
    /\ s.reply \in {"none","pending","match","wrong","rejected","lost"}
    /\ s.probe \in {"none","ok","invalid"}
    /\ s.credits \in 0..2 /\ s.rpc \in 0..2 /\ s.direct \in 0..6
    /\ s.sent \subseteq Payers
    /\ s.receipt \in {"none","mismatch","success","revert"}
    /\ s.terminal \in {"none","success","revert"}
    /\ {s.owner,s.mirrored,s.badOwner,s.badProof,s.badPeer,s.repeated,s.overtook} \subseteq BOOLEAN

Identical == s.sent \subseteq {s.payer} /\ s.reserved \in {0,s.payer}
Debited == s.rpc <= s.credits /\ s.direct <= 2 * s.rpc
Unique == ~s.repeated
Fenced == ~s.badOwner
Checked == ~s.badProof
Scoped == ~s.badPeer
FinalOnly == s.terminal = "none" \/ (Published /\ s.receipt = s.terminal)
NoOvertake == ~(s.overtook /\ s.terminal = "success" /\ s.reply = "lost")
NoReplay == ~(s.credits = 2 /\ s.direct = 4 /\ s.terminal = "revert")
=============================================================================
