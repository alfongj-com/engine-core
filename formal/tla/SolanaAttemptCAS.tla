---------------------------- MODULE SolanaAttemptCAS -------------------------
EXTENDS Naturals

\* Two operations can read the same version under one live lock. A raw value
\* is modeled by a typed payload and its encoding. Kani checks the production
\* credit arithmetic. The identity, timestamp and exact encoding of each
\* typed payload are held fixed here except for legacy normalization.
CONSTANT Fault
VARIABLE s
vars == <<s>>
Calls == {1,2}
Versions == [checks : 0..3, sends : 0..2]
Raw == [data : Versions, legacy : BOOLEAN]
Actions == {"check", "send", "resume", "catchUp"}
Enabled(v,k) ==
    CASE k = "check" -> v.checks < 3
      [] k = "resume" -> v.checks > 0
      [] k = "send" -> v.sends < 2
      [] k = "catchUp" -> v.sends = 0
Change(v,k) ==
    CASE k = "check" -> [v EXCEPT !.checks = @ + 1]
      [] k = "resume" -> [v EXCEPT !.checks = 0]
      [] k = "send" -> [v EXCEPT !.sends = @ + 1]
      [] k = "catchUp" -> [v EXCEPT !.sends = 2]
Canonical(v) == [data |-> v, legacy |-> FALSE]

Init ==
    \E v \in [checks : 0..1, sends : 0..1], legacy \in BOOLEAN :
    s = [raw |-> [data |-> v, legacy |-> legacy], live |-> TRUE, present |-> TRUE,
         pc |-> [c \in Calls |-> "idle"], before |-> [c \in Calls |-> v],
         action |-> [c \in Calls |-> "check"], expected |-> [c \in Calls |-> Canonical(v)],
         stale |-> FALSE, expired |-> FALSE, resurrected |-> FALSE, refund |-> FALSE,
         charged |-> {}, duplicate |-> FALSE, normalized |-> FALSE, raced |-> FALSE]

Begin(c,k) ==
    /\ s.pc[c] = "idle" /\ s.live /\ s.present /\ Enabled(s.raw.data,k)
    /\ s' = [s EXCEPT !.pc[c] = "first", !.before[c] = s.raw.data,
                      !.action[c] = k, !.expected[c] = Canonical(s.raw.data)]

\* One invocation of the CAS script. An unseen reply leaves the resulting
\* state unchanged. Only a known no-write mismatch can start a second call.
Compare(c) ==
    LET prior == s.before[c]
        value == Change(prior, s.action[c])
        first == s.pc[c] = "first"
        valid == s.live \/ Fault = "lease"
        exists == s.present \/ Fault = "missing"
        matches == s.expected[c] = s.raw
                   \/ (first /\ Fault = "primary") \/ (~first /\ Fault = "second")
        grant == value.sends > prior.sends
    IN /\ s.pc[c] \in {"first","retry"}
       /\ IF valid /\ exists /\ matches THEN
              s' = [s EXCEPT !.pc[c] = "done", !.raw = Canonical(value), !.present = TRUE,
                      !.expired = @ \/ ~s.live, !.resurrected = @ \/ ~s.present,
                      !.stale = @ \/ prior # s.raw.data,
                      !.refund = @ \/ value.sends < s.raw.data.sends,
                      !.duplicate = @ \/ (grant /\ value.sends \in s.charged),
                      !.charged = IF grant THEN @ \cup {value.sends} ELSE @,
                      !.normalized = @ \/ ~first]
          ELSE IF valid /\ exists /\ first
                  /\ (prior = s.raw.data \/ Fault = "legacy") THEN
              s' = [s EXCEPT !.pc[c] = "retry", !.expected[c] = s.raw]
          ELSE
              s' = [s EXCEPT !.pc[c] = "done",
                      !.raced = @ \/ (~first /\ s.live /\ s.present /\ prior # s.raw.data)]

Expire == s.live /\ s' = [s EXCEPT !.live = FALSE]
Delete == s.present /\ s' = [s EXCEPT !.present = FALSE]
Next == Expire \/ Delete \/ \E c \in Calls : Compare(c) \/ (\E k \in Actions : Begin(c,k))
Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ s.raw \in Raw /\ s.before \in [Calls -> Versions] /\ s.expected \in [Calls -> Raw]
    /\ s.pc \in [Calls -> {"idle","first","retry","done"}] /\ s.action \in [Calls -> Actions]
    /\ s.charged \subseteq 1..2
    /\ {s.live,s.present,s.expired,s.resurrected,s.stale,s.refund,s.duplicate,
        s.normalized,s.raced} \subseteq BOOLEAN
CurrentVersion == ~s.stale
LiveOwner == ~s.expired
NoResurrection == ~s.resurrected
NoRefund == ~s.refund
OneDebitPerCredit == ~s.duplicate
NoNormalization == ~s.normalized
NoLegacyRace == ~s.raced
=============================================================================
