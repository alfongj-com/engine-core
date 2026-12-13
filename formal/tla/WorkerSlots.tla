--------------------------- MODULE WorkerSlots ------------------------------
EXTENDS Naturals, FiniteSets, TLC
CONSTANT Fault
(***************************************************************************
 Scheduler for either queue. Three distinct loan generations, each borrowed
 at most once. Pop includes housekeeping and may return less than requested.
 Lease expiry, retries, hook conflicts and cancellation are in QueueLease.
 An unobserved reply, failed completion or handler panic can strand a loan.
 It must remain recoverable. Never infer that the effect did not happen.
 ***************************************************************************)
Jobs == 1..3
VARIABLES capacity, phase, pending, loans, reply, slots, exited, started,
          successful, acked, frozen, stopping
vars == <<capacity, phase, pending, loans, reply, slots, exited, started,
          successful, acked, frozen, stopping>>
Live == slots \ exited
Init ==
    /\ capacity \in 1..2 /\ phase = "idle"
    /\ pending = Jobs /\ loans = {} /\ reply = {}
    /\ slots = {} /\ exited = {} /\ started = {}
    /\ successful = {} /\ acked = {}
    /\ frozen = {} /\ stopping = FALSE

(* A tick or a task exit lets the worker reap all observed exits, then
   supply the available count. Further exits can arrive before the reply.
   Zero-capacity housekeeping does not borrow. *)
Request ==
    /\ phase = "idle" /\ ~stopping
    /\ phase' = "asking" /\ slots' = Live /\ exited' = {}
    /\ UNCHANGED <<capacity,pending,loans,reply,started,successful,acked,frozen,stopping>>
Limit == IF Fault = "extra" THEN capacity ELSE capacity - Cardinality(slots)
Apply ==
    /\ phase = "asking" /\ ~stopping
    /\ reply' \in SUBSET pending /\ Cardinality(reply') <= Limit
    /\ pending' = pending \ reply' /\ loans' = loans \cup reply'
    /\ phase' = "returning"
    /\ UNCHANGED <<capacity,slots,exited,started,successful,acked,frozen,stopping>>
(* Dispatch linearizes on the observed Redis reply. No suspension in the
   spawn loop. The next stop observation can only follow the whole batch. *)
Dispatch ==
    /\ phase = "returning" /\ (~stopping \/ Fault = "late")
    /\ slots' = slots \cup reply /\ started' = started \cup reply
    /\ phase' = "idle" /\ reply' = {}
    /\ UNCHANGED <<capacity,pending,loans,exited,successful,acked,frozen,stopping>>
Failed ==
    /\ phase \in {"asking","returning"} /\ ~stopping
    /\ phase' = "backoff" /\ reply' = {}
    /\ loans' = IF Fault = "discard" THEN loans \ reply ELSE loans
    /\ UNCHANGED <<capacity,pending,slots,exited,started,successful,acked,frozen,stopping>>
Retry ==
    /\ phase = "backoff" /\ ~stopping /\ phase' = "idle"
    /\ UNCHANGED <<capacity,pending,loans,reply,slots,exited,started,successful,acked,frozen,stopping>>

(* Completion is either an applied acknowledgement or a task that exits
   without acknowledging. A lost EXEC reply may already be applied. *)
Finish ==
    /\ \E j \in Live, ok \in BOOLEAN :
        /\ exited' = exited \cup {j}
        /\ successful' = IF ok THEN successful \cup {j} ELSE successful
        /\ LET consume == ok \/ Fault = "panicAck"
           IN /\ acked' = IF consume THEN acked \cup {j} ELSE acked
              /\ loans' = IF consume THEN loans \ {j} ELSE loans
    /\ UNCHANGED <<capacity,phase,pending,reply,slots,started,frozen,stopping>>

(* The shutdown receiver is ready. A biased select abandons only the pop
   or the idle/backoff wait. The worker joins every task before returning. *)
Stop ==
    /\ ~stopping /\ stopping' = TRUE /\ frozen' = started
    /\ UNCHANGED <<capacity,phase,pending,loans,reply,slots,exited,started,successful,acked>>
CancelWait ==
    /\ stopping /\ phase \in {"idle","asking","returning","backoff"}
    /\ ~(Fault = "block" /\ phase = "asking")
    /\ phase' = "draining" /\ reply' = {}
    /\ UNCHANGED <<capacity,pending,loans,slots,exited,started,successful,acked,frozen,stopping>>
Join ==
    /\ phase = "draining"
    /\ (Live = {} \/ Fault = "detach")
    /\ phase' = "done"
    /\ slots' = Live /\ exited' = {}
    /\ UNCHANGED <<capacity,pending,loans,reply,started,successful,acked,frozen,stopping>>

Drain == CancelWait \/ Join
Next == Request \/ Apply \/ Dispatch \/ Failed \/ Retry \/ Finish \/ Stop \/ Drain
Spec == Init /\ [][Next]_vars
Fair == Spec /\ WF_vars(Drain) /\ WF_vars(Finish)
Stalled == Spec /\ WF_vars(Drain)
Joined == stopping ~> phase = "done"
TypeOK ==
    /\ phase \in {"idle","asking","returning","backoff","draining","done"}
    /\ capacity \in 1..2 /\ stopping \in BOOLEAN
    /\ pending \subseteq Jobs /\ loans \subseteq Jobs /\ started \subseteq Jobs
    /\ acked \subseteq Jobs /\ frozen \subseteq Jobs
    /\ exited \subseteq slots /\ slots \subseteq started
    /\ successful \subseteq started /\ reply \subseteq loans
    /\ reply \cap started = {} /\ Live \subseteq loans
    /\ (phase # "returning" => reply = {})
WithinBudget == Cardinality(slots) + Cardinality(reply) <= capacity
Conservation ==
    /\ pending \cup loans \cup acked = Jobs
    /\ pending \cap (loans \cup acked) = {} /\ loans \cap acked = {}
OnlyApplied == acked = successful
NoLateStart == stopping => started = frozen
JoinedAll == phase = "done" => slots = {}
AlwaysClean == phase = "done" => loans = {}
=============================================================================
