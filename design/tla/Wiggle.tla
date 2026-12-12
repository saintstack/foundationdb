---------------------------- MODULE Wiggle ----------------------------
(* The perpetual storage wiggle: the control state machine of the wiggler in DDTeamCollection.cpp, against operator exclusions, health
   pauses and DD restarts. Data movement is abstracted away: a server whose status is not NONE is "undesired" and is eventually drained
   and removed (Remove, the drained removal of Removal.tla), and the recruiter then brings a replacement up (Recruit).

   Per server, in memory: status in {NONE, WIGGLING, EXCLUDED}. The wiggler holds wid (the server being wiggled; a copy, wmap, is
   persisted and restored at restart), pause (starts TRUE; set by the health check), and fut, the future it waits on:
   "none", "onRemoved" (armed: the server leaving the server list ends the wiggle) or "ready" (the wait is already over).
   Start sets the status to WIGGLING and arms fut, unless the server already has a status other than NONE (an operator exclusion is not
   overwritten) or is gone, in which case the wait is over at once. A pause un-excludes a wiggling server and drops fut. FinishWiggle
   runs when fut is ready: un-exclude, forget wid, pick the next server.

   Operator actions: OpExclude sets the status to EXCLUDED whatever it was, including WIGGLING. OpInclude sets a status that is not
   WIGGLING to NONE. (The tracker leaves a WIGGLING address alone when an exclusion is removed, but the exclusion had already
   overwritten it.) IncludeKeepsWiggle is the proposed change: removing an exclusion on the server the wiggler is armed on puts it back
   to WIGGLING. A DD restart loses all statuses (rebuilt from the exclusion keys), the future and the pause flag.

   Properties: ArmedImpliesDraining (the wiggler never waits for a server that nothing is draining) and WiggleCompletes (once the
   pause flag stays off and a second server keeps being available, an in-progress wiggle ends). Not modelled: data movement and its budget; the age and rest gates; replacement
   placement; failed servers; TSS; several regions; the health-pause hysteresis (the pause flag is a free environment variable). *)
EXTENDS Naturals, FiniteSets

CONSTANTS Servers, MaxToggles, MaxOps, MaxRestarts, IncludeKeepsWiggle

None == "none"
ASSUME None \notin Servers

VARIABLES status, opEx, removed, wiggled, wid, wmap, fut, pause, toggles, ops, restarts
vars == <<status, opEx, removed, wiggled, wid, wmap, fut, pause, toggles, ops, restarts>>

Alive == {s \in Servers : ~removed[s]}

TypeOK ==
    /\ status \in [Servers -> {"NONE", "WIGGLING", "EXCLUDED"}]
    /\ opEx \in [Servers -> BOOLEAN] /\ removed \in [Servers -> BOOLEAN] /\ wiggled \in [Servers -> BOOLEAN]
    /\ wid \in Servers \cup {None} /\ wmap \in Servers \cup {None}
    /\ fut \in {"none", "onRemoved", "ready"} /\ pause \in BOOLEAN
    /\ toggles \in Nat /\ ops \in Nat /\ restarts \in Nat

Init ==
    /\ status = [s \in Servers |-> "NONE"]
    /\ opEx = [s \in Servers |-> FALSE] /\ removed = [s \in Servers |-> FALSE] /\ wiggled = [s \in Servers |-> FALSE]
    /\ wid = None /\ wmap = None /\ fut = "none" /\ pause = TRUE
    /\ toggles = 0 /\ ops = 0 /\ restarts = 0

\* ---- The environment ----

SetPause(b) ==
    /\ toggles < MaxToggles /\ pause # b
    /\ pause' = b /\ toggles' = toggles + 1
    /\ UNCHANGED <<status, opEx, removed, wiggled, wid, wmap, fut, ops, restarts>>

OpExclude(s) ==
    /\ ops < MaxOps /\ ~opEx[s] /\ ~removed[s]
    /\ opEx' = [opEx EXCEPT ![s] = TRUE] /\ status' = [status EXCEPT ![s] = "EXCLUDED"] /\ ops' = ops + 1
    /\ UNCHANGED <<removed, wiggled, wid, wmap, fut, pause, toggles, restarts>>

OpInclude(s) ==
    /\ ops < MaxOps /\ opEx[s]
    /\ opEx' = [opEx EXCEPT ![s] = FALSE]
    /\ status' = [status EXCEPT ![s] =
         IF status[s] = "WIGGLING" THEN "WIGGLING"
         ELSE IF IncludeKeepsWiggle /\ s = wid /\ fut = "onRemoved" THEN "WIGGLING"
         ELSE "NONE"]
    /\ ops' = ops + 1
    /\ UNCHANGED <<removed, wiggled, wid, wmap, fut, pause, toggles, restarts>>

Restart ==
    /\ restarts < MaxRestarts
    /\ status' = [s \in Servers |-> IF opEx[s] THEN "EXCLUDED" ELSE "NONE"]
    /\ wid' = wmap /\ fut' = "none" /\ pause' = TRUE /\ restarts' = restarts + 1
    /\ UNCHANGED <<opEx, removed, wiggled, wmap, toggles, ops>>

\* ---- The wiggler ----

Pick(s) ==
    /\ wid = None /\ ~removed[s] /\ ~wiggled[s] /\ status[s] = "NONE"
    /\ wid' = s /\ wmap' = s
    /\ UNCHANGED <<status, opEx, removed, wiggled, fut, pause, toggles, ops, restarts>>

CanStart == wid # None /\ ~pause /\ fut = "none"

Start ==
    /\ CanStart
    /\ IF removed[wid] \/ status[wid] # "NONE"
       THEN /\ fut' = "ready" /\ status' = status
       ELSE /\ fut' = "onRemoved" /\ status' = [status EXCEPT ![wid] = "WIGGLING"]
    /\ UNCHANGED <<opEx, removed, wiggled, wid, wmap, pause, toggles, ops, restarts>>

CanReactPause == wid # None /\ pause /\ (fut # "none" \/ status[wid] = "WIGGLING")

ReactPause ==
    /\ CanReactPause
    /\ fut' = "none"
    /\ status' = [status EXCEPT ![wid] = IF status[wid] = "WIGGLING" THEN "NONE" ELSE status[wid]]
    /\ UNCHANGED <<opEx, removed, wiggled, wid, wmap, pause, toggles, ops, restarts>>

CanFinish == wid # None /\ fut = "ready"

FinishWiggle ==
    /\ CanFinish
    /\ status' = [status EXCEPT ![wid] = IF status[wid] = "WIGGLING" THEN "NONE" ELSE status[wid]]
    /\ wiggled' = [wiggled EXCEPT ![wid] = TRUE]
    /\ wid' = None /\ wmap' = None /\ fut' = "none"
    /\ UNCHANGED <<opEx, removed, pause, toggles, ops, restarts>>

\* ---- The drained removal of an undesired server ----

Remove(s) ==
    /\ ~removed[s] /\ status[s] # "NONE" /\ Cardinality(Alive) > 1
    /\ removed' = [removed EXCEPT ![s] = TRUE]
    /\ fut' = IF s = wid /\ fut = "onRemoved" THEN "ready" ELSE fut
    /\ UNCHANGED <<status, opEx, wiggled, wid, wmap, pause, toggles, ops, restarts>>

\* The recruiter brings a replacement up where a server was removed; it is new, so it is not wiggled again in this run.
Recruit(s) ==
    /\ removed[s] /\ ~opEx[s]
    /\ removed' = [removed EXCEPT ![s] = FALSE] /\ status' = [status EXCEPT ![s] = "NONE"]
    /\ UNCHANGED <<opEx, wiggled, wid, wmap, fut, pause, toggles, ops, restarts>>

Next ==
    \/ \E b \in BOOLEAN : SetPause(b)
    \/ \E s \in Servers : OpExclude(s) \/ OpInclude(s) \/ Pick(s) \/ Remove(s) \/ Recruit(s)
    \/ Restart \/ Start \/ ReactPause \/ FinishWiggle

Fairness ==
    /\ WF_vars(\E s \in Servers : Pick(s)) /\ WF_vars(Start) /\ WF_vars(ReactPause) /\ WF_vars(FinishWiggle)
    /\ WF_vars(\E s \in Servers : Remove(s)) /\ WF_vars(\E s \in Servers : Recruit(s))

Spec == Init /\ [][Next]_vars /\ Fairness

\* ---- Properties ----

ArmedImpliesDraining == fut = "onRemoved" => (removed[wid] \/ status[wid] # "NONE")
\* Conditional on the pause flag ending up off and on a second server being available again and again to take the data.
WiggleCompletes == (<>[](~pause) /\ []<>(Cardinality(Alive) > 1)) => (wid # None ~> wid = None)

=============================================================================
