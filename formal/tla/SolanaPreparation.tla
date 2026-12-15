----------------------- MODULE SolanaPreparation -----------------------
EXTENDS Naturals
CONSTANT Fault
VARIABLE s
vars == <<s>>
\* The packet already includes the budget, memo and empty signature slots.
\* A valid recent blockhash and valid cosignatures are assumed here.
Init ==
    \E kind \in {"instructions", "serialized"}, size \in {1232,1233},
        nonce \in BOOLEAN, key \in {"absent","rotated","original"} :
        s = [phase |-> "active", kind |-> kind, size |-> size, nonce |-> nonce,
             key |-> key, delayed |-> FALSE, wrong |-> FALSE, rpc |-> TRUE]
Pass ==
    /\ s.size <= 1232 \/ (s.kind = "instructions" /\ Fault = "oversize")
    /\ ~s.nonce \/ (s.kind = "instructions" /\ Fault = "nonce")
Eligible == s.size <= 1232 /\ ~s.nonce
Prepare ==
    /\ s.phase = "active" /\ s.rpc
    /\ CASE ~Pass -> s' = [s EXCEPT !.phase = "refused"]
          [] Pass /\ (s.key = "original" \/ (s.key = "rotated" /\ Fault = "rotated"))
              -> s' = [s EXCEPT !.phase = "signed", !.wrong = (s.key # "original")]
          [] OTHER -> s' = [s EXCEPT !.delayed = TRUE,
                !.phase = IF s.delayed /\ Fault = "exhausted" THEN "refused" ELSE "parked"]
Project ==
    /\ s.phase = "refused" /\ (s.rpc \/ Fault # "rpc")
    /\ s' = [s EXCEPT !.phase = "published"]
Next ==
    \/ Prepare
    \/ Project
    \/ /\ s.phase = "signed"
       /\ \E p \in {"active", "authorized"} : s' = [s EXCEPT !.phase = p]
    \/ /\ s.phase = "parked"
       /\ \E k \in {"absent","rotated","original"} :
              s' = [s EXCEPT !.phase = "active", !.key = k]
    \/ s' = [s EXCEPT !.rpc = ~@]
Spec == Init /\ [][Next]_vars
AuthorizedPacket == s.phase \in {"signed","authorized"} => Eligible
NoKeyRefusal == s.phase \in {"refused","published"} => ~Eligible
OfflineProjection == s.phase = "refused" => ENABLED Project
BoundToKey == ~s.wrong
NeverResumed == ~(s.phase = "authorized" /\ s.delayed)
=========================================================================
