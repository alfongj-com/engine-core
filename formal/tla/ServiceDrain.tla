--------------------------- MODULE ServiceDrain -----------------------------
EXTENDS Naturals, FiniteSets
CONSTANT Fault
(***************************************************************************
 Normal signal or unexpected end of a supervised HTTP or scheduler task.
 Two schedulers stand in for the five concurrent queues. A scheduler can
 stop while its peer is still draining. Work already handed to the journal
 has an independent lifetime. The journal remains locked until it drains.
 Listener failure can leave detached connection code, just as abrupt process
 loss can leave a queue lease. Those effects require normal recovery.
 ***************************************************************************)
Workers == {"first","second"}
Tasks == Workers \cup {"listener"}
VARIABLES valid, phase, alive, signal, failed, owned, locked, result
vars == <<valid, phase, alive, signal, failed, owned, locked, result>>
Init ==
    /\ valid \in BOOLEAN /\ phase = "check" /\ alive = {}
    /\ signal = FALSE /\ failed = FALSE /\ owned = 0 /\ locked = FALSE /\ result = "pending"
Start ==
    /\ phase = "check"
    /\ IF valid \/ Fault = "skip"
       THEN /\ phase' = "open" /\ alive' = Tasks /\ locked' = TRUE
            /\ result' = result
       ELSE /\ phase' = "done" /\ result' = "error"
            /\ UNCHANGED <<alive,locked>>
    /\ UNCHANGED <<valid,signal,failed,owned>>
Signal ==
    /\ phase = "open" /\ ~signal /\ signal' = TRUE
    /\ UNCHANGED <<valid,phase,alive,failed,owned,locked,result>>
Failure ==
    /\ phase \in {"open","http","workers"}
    /\ \E task \in alive: alive' = alive \ {task}
    /\ failed' = TRUE
    /\ UNCHANGED <<valid,phase,signal,owned,locked,result>>
BeginDrain ==
    /\ phase = "open"
    /\ (signal \/ (failed /\ Fault # "ignore"))
    /\ phase' = "http"
    /\ UNCHANGED <<valid,alive,signal,failed,owned,locked,result>>
StopHTTP ==
    /\ phase = "http" /\ phase' = "workers"
    /\ alive' = IF Fault = "listener" THEN alive ELSE alive \ {"listener"}
    /\ UNCHANGED <<valid,signal,failed,owned,locked,result>>
Shutdown ==
    /\ phase = "workers" /\ phase' = "journal"
    /\ alive' = IF Fault = "abandon" /\ failed THEN alive ELSE {}
    /\ UNCHANGED <<valid,signal,failed,owned,locked,result>>
(* A worker or in-flight request can transfer a final mutation to the
   journal until it closes, including during coordinated shutdown. *)
Submit ==
    /\ phase \in {"open","http","workers"}
    /\ owned < 2 /\ owned' = owned + 1
    /\ UNCHANGED <<valid,phase,alive,signal,failed,locked,result>>
Commit ==
    /\ owned > 0 /\ owned' = owned - 1
    /\ UNCHANGED <<valid,phase,alive,signal,failed,locked,result>>
Close ==
    /\ phase = "journal" /\ (owned = 0 \/ Fault = "early")
    /\ phase' = "done" /\ locked' = FALSE
    /\ result' = IF failed /\ Fault # "clean" THEN "error" ELSE "ok"
    /\ UNCHANGED <<valid,alive,signal,failed,owned>>
Advance == BeginDrain \/ StopHTTP \/ Shutdown \/ Close
Next == Start \/ Signal \/ Failure \/ Advance \/ Submit \/ Commit
Spec == Init /\ [][Next]_vars
Fair == Spec /\ WF_vars(Advance) /\ WF_vars(Commit)
Stops == (signal \/ failed) ~> (phase = "done")
TypeOK ==
    /\ valid \in BOOLEAN /\ phase \in {"check","open","http","workers","journal","done"}
    /\ alive \subseteq Tasks /\ signal \in BOOLEAN /\ failed \in BOOLEAN
    /\ owned \in 0..2 /\ locked \in BOOLEAN
    /\ result \in {"pending","ok","error"}
    /\ locked = (phase \notin {"check","done"})
    /\ (result # "pending") = (phase = "done")
Preflight == ~valid => ~locked /\ alive = {} /\ result # "ok"
IntakeFirst == phase = "workers" => "listener" \notin alive
Supervised == phase \in {"journal","done"} => alive = {}
Locked == owned > 0 => locked
Honest == result = "ok" => signal /\ ~failed
=============================================================================
