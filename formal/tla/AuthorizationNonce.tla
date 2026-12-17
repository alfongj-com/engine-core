------------------------ MODULE AuthorizationNonce ------------------------
EXTENDS Naturals, FiniteSets
CONSTANT Fault
VARIABLE s
vars == <<s>>
\* 1 is fixed, 2 is a pool member, 3 signs third-party authorizations.
\* A signed authorization can consume the authority's then-current nonce.
Managed == {1,2}
Slots == {0,1}
Init ==
    s = [queue |-> {}, count |-> [a \in 1..3 |-> 0], executed |-> {}]
Reserve(a,n,authority) ==
    /\ n = Cardinality({item \in s.queue : item[1] = a})
    /\ (authority = 0 \/ a = 1 \/ Fault = "pool")
    /\ (authority \notin Managed \/
        (authority = a /\ Fault = "self") \/
        (authority # a /\ Fault = "other"))
    /\ s' = [s EXCEPT !.queue = @ \cup {<<a,n,authority>>}]
Include(item) ==
    LET a == item[1]
        auth == item[3]
        next == [s.count EXCEPT ![a] = @ + 1]
    IN /\ s.count[a] = item[2] /\ item \notin s.executed
       /\ s' = [s EXCEPT !.executed = @ \cup {item},
                !.count = IF auth = 0 THEN next ELSE [next EXCEPT ![auth] = @ + 1]]
Next ==
    \/ \E a \in Managed, n \in Slots, b \in 0..3 : Reserve(a,n,b)
    \/ \E item \in s.queue : Include(item)
Spec == Init /\ [][Next]_vars
TypeOK == /\ s.executed \subseteq s.queue
          /\ s.queue \subseteq (Managed \X Slots \X (0..3))
          /\ s.count \in [1..3 -> 0..8]
NoStrandedNonce == \A item \in s.queue \ s.executed : item[2] >= s.count[item[1]]
NoPoolTypeFour == \A item \in s.queue : item[1] = 2 => item[3] = 0
NoIndependentPair == ~(s.count[3] > 0 /\ s.count[1] = 2 /\ s.count[2] = 2)
=========================================================================
