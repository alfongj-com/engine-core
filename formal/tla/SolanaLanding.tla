--------------------------- MODULE SolanaLanding ---------------------------
EXTENDS Naturals

\* One arbitrary admitted ID pinned to one of two shards. Both workers may
\* finish competing quotes. Cache entries represent two writable markets.
\* A price is in tenths per unit so non-integral charges are reachable.
CONSTANT Fault
VARIABLE s
vars == <<s>>
Shards == {1,2}
Workers == {1,2}
Prices == {0,3,5,9}
Units == {2,3}
Wire(p,n,b) == [payer |-> p, units |-> n, price |-> b]
Wires == [payer : Shards, units : Units, price : 0..9]
Empty == Wire(0,0,0)
Min(a,b) == IF a <= b THEN a ELSE b
Charge(w) == (w.units * w.price + 9) \div 10

Init ==
    \E shard \in Shards, cap \in 0..2 :
    s = [payer |-> shard, cap |-> cap,
         cache |-> [p \in Shards |-> 0],
         quotes |-> [w \in Workers |-> Empty],
         first |-> Empty, bound |-> Empty, redis |-> Empty, sent |-> {},
         pending |-> FALSE, result |-> "none", learned |-> 0, mixed |-> FALSE]

\* One owner can lose the lock after a simulation. A later quote may see
\* another price, headroom, shard roster, or cache hit.
Sample(p, price) ==
    /\ s.bound = Empty
    /\ s' = [s EXCEPT !.cache[p] = price]

Quote(w, units) ==
    /\ s.bound = Empty
    /\ LET market == IF Fault = "share" THEN 1 ELSE s.payer
           ceiling == (s.cap * 10 + (IF Fault = "round" THEN 9 ELSE 0)) \div units
           payer == IF Fault = "rotate" THEN 1 ELSE s.payer
       IN s' = [s EXCEPT !.quotes[w] = Wire(payer, units, Min(s.cache[market], ceiling)),
                        !.mixed = @ \/ market # s.payer]

\* A successful durable reservation wins, before the first Redis projection.
Reserve(w) ==
    /\ s.quotes[w] # Empty
    /\ s.bound = Empty \/ Fault = "replace"
    \* Record the first winner even if Redis disappears before the first send.
    /\ s' = [s EXCEPT !.bound = s.quotes[w],
                      !.first = (IF @ = Empty THEN s.quotes[w] ELSE @)]

Project ==
    /\ s.bound # Empty /\ s.redis = Empty
    /\ s' = [s EXCEPT !.redis = s.bound, !.pending = @ \/ s.sent = {}]

Send ==
    /\ s.redis # Empty /\ s.result = "none"
    /\ LET wire == IF Fault = "reprice" /\ s.sent # {}
                   THEN [s.redis EXCEPT !.price = (IF @ = 0 THEN 1 ELSE 0)]
                   ELSE s.redis
       IN s' = [s EXCEPT !.sent = @ \cup {wire}]

Forget ==
    /\ s.pending
    /\ s' = [s EXCEPT !.pending = FALSE]

LoseProjection ==
    /\ s.redis # Empty
    /\ s' = [s EXCEPT !.redis = Empty, !.pending = FALSE]

\* Absence may change a future price suggestion. It has no authority to
\* conclude failure, train the finalized controller or edit this wire.
Unseen(price) ==
    /\ s.sent # {} /\ s.result = "none"
    /\ s' = [s EXCEPT !.cache[s.payer] = price,
                       !.bound.price = (IF Fault = "bump" THEN price ELSE @)]

Finalize(result) ==
    /\ s.sent # {} /\ s.result = "none"
    /\ s' = [s EXCEPT !.result = result]

Observe ==
    /\ s.pending /\ s.learned < 2
    /\ s.result = "success" \/ Fault = "early"
    /\ s' = [s EXCEPT !.learned = @ + 1, !.pending = (Fault = "repeat")]

Next ==
    \/ \E p \in Shards, price \in Prices : Sample(p, price)
    \/ \E w \in Workers, n \in Units : Quote(w, n)
    \/ \E w \in Workers : Reserve(w)
    \/ Project \/ Send \/ LoseProjection \/ Forget
    \/ \E price \in Prices : Unseen(price)
    \/ \E result \in {"success","failed"} : Finalize(result)
    \/ Observe

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ s.payer \in Shards /\ s.cap \in 0..2
    /\ s.cache \in [Shards -> Prices]
    /\ s.pending \in BOOLEAN /\ s.mixed \in BOOLEAN
    /\ s.result \in {"none","success","failed"}
    /\ s.first \in Wires \cup {Empty}
    /\ s.bound \in Wires \cup {Empty} /\ s.redis \in Wires \cup {Empty}
    /\ s.sent \subseteq Wires /\ s.learned \in 0..2
    /\ s.quotes \in [Workers -> Wires \cup {Empty}]
MarketIsolation == ~s.mixed
PinnedPayer ==
    /\ s.bound = Empty \/ s.bound.payer = s.payer
    /\ \A w \in Workers : s.quotes[w] = Empty \/ s.quotes[w].payer = s.payer
Capped ==
    /\ \A w \in Workers : Charge(s.quotes[w]) <= s.cap
    /\ \A wire \in s.sent \cup {s.bound, s.redis} : Charge(wire) <= s.cap
OneWire == s.bound = s.first /\ s.sent \subseteq {s.first} /\ s.redis \in {Empty,s.first}
LearnOnce == s.learned <= 1 /\ (s.learned = 1 => s.result = "success")
NoFeedback == s.learned = 0
=============================================================================
