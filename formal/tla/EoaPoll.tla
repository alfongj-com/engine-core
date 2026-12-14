------------------------------- MODULE EoaPoll -------------------------------
EXTENDS Naturals

CONSTANTS Fault, Short
VARIABLES wallet, advanced, crossed
vars == <<wallet, advanced, crossed>>

\* One ordinary health record per sender. Age counts seconds since the last
\* durable start. Larger ages are equivalent for these two deadlines. The
\* specification remembers which kind of completed page earned the hint.
Ids == {1, 2}
BusyPages == {"allSuccess", "someReverts"}
Ordinary == {"small", "empty", "unknown", "partial", "disputed", "noWrite"}
Initial == [age |-> 5, busy |-> FALSE, stale |-> FALSE,
            fast |-> FALSE, earned |-> FALSE]
Init ==
    /\ wallet = [i \in Ids |-> Initial]
    /\ advanced = FALSE /\ crossed = FALSE

Tick ==
    /\ wallet' = [i \in Ids |-> [wallet[i] EXCEPT !.age = IF @ < 5 THEN @ + 1 ELSE 5]]
    /\ UNCHANGED <<advanced, crossed>>

Due(i) ==
    LET w == wallet[i]
        hint == IF Fault = "peer" THEN wallet[3 - i].fast ELSE w.fast
        interval == IF Fault = "early" THEN 0 ELSE IF hint THEN Short ELSE 5
    IN w.age >= interval

\* This is the lock-checked write BEFORE the continuity or candidate RPC.
\* Failed writes with no effect, missed turns and failed reads before this
\* decision are stutters. A lost reply after a successful write can use Lose.
Start(i) ==
    /\ ~wallet[i].busy /\ Due(i)
    /\ wallet' = [wallet EXCEPT ![i].age = 0, ![i].busy = TRUE,
                    ![i].earned = FALSE, ![i].fast = @ /\ Fault = "reuse"]
    /\ advanced' = (advanced \/ wallet[i].age < 5)
    /\ UNCHANGED crossed

\* The outcome class includes a persisted result. If the optional last write
\* was lost, noWrite leaves the initial cleared value in force. Terminal
\* evidence, journal and projection changes have their own models.
Finish(i, page) ==
    /\ wallet[i].busy
    /\ LET grant == page \in BusyPages
           fast == (grant /\ ~(page = "someReverts" /\ Fault = "revert"))
                   \/ (page \in Ordinary /\ Fault = page)
       IN wallet' = [wallet EXCEPT ![i].busy = FALSE, ![i].earned = grant, ![i].fast = fast]
    /\ UNCHANGED <<advanced, crossed>>

Lose(i) ==
    /\ wallet[i].busy
    /\ wallet' = [wallet EXCEPT ![i].busy = FALSE, ![i].stale = TRUE]
    /\ UNCHANGED <<advanced, crossed>>

\* A superseded owner can still return from an RPC. Its write must be fenced.
Late(i) ==
    /\ wallet[i].stale
    /\ wallet' = [wallet EXCEPT ![i].stale = FALSE, ![i].fast = @ \/ Fault = "lease"]
    /\ crossed' = (crossed \/ wallet[i].busy)
    /\ UNCHANGED advanced

Step(i) == Start(i) \/ Lose(i) \/ Late(i)
           \/ (\E p \in BusyPages \cup Ordinary : Finish(i, p))
Next == Tick \/ (\E i \in Ids : Step(i))
Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ {advanced, crossed} \subseteq BOOLEAN
    /\ wallet \in [Ids -> [age : 0..5, busy : BOOLEAN, stale : BOOLEAN,
                              fast : BOOLEAN, earned : BOOLEAN]]
OneUse == \A i \in Ids : wallet[i].busy => ~wallet[i].fast
CleanOnly == \A i \in Ids : wallet[i].fast = wallet[i].earned
Cadence ==
    \A i \in Ids :
        LET w == wallet[i]
        IN ~w.busy => (Due(i) = (w.age = 5 \/ (w.earned /\ w.age >= Short)))
NoEarlyCheck == ~advanced
NoLateReturn == ~crossed
=============================================================================
