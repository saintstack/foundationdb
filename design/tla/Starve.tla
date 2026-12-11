---------------------------- MODULE Starve ----------------------------
(* Can a restored (persisted) data move be starved by newer, higher-priority work on the same
   source server? Abstracts DDQueue::launchQueuedWork, which visits queued relocations in priority
   order and starts one when canLaunchSrc finds a free source slot.

   One source server with Cap slots. Streams stand for ordinary relocations (rebalance, split) of
   higher priority than a restored move (priority 110); each completion immediately re-requests, so
   a stream is always queued while the backlog lasts. Restored stands for persisted moves found at
   DD startup. RestoredGate selects how a restored move is admitted:
     "gate"      canLaunchSrc applies (DD_ADOPT_RESTORED_MOVES_INTO_QUEUE before the fix)
     "bypass"    never deferred by busyness (today's default, and after the fix)
     "ownbudget" never deferred by streams, but at most RestoredCap restored moves run at once
   Not modelled: destinations, the finish stage, supersede (see DataMove.tla), several servers. *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Streams,        \* higher-priority relocations that re-request on completion
    Restored,       \* persisted moves resumed at startup
    Cap,            \* source slots (RELOCATION_PARALLELISM_PER_SOURCE_SERVER)
    RestoredCap,    \* "ownbudget" only: restored moves allowed to run at once
    RestoredGate    \* "gate" | "bypass" | "ownbudget"

ASSUME RestoredGate \in {"gate", "bypass", "ownbudget"}

VARIABLES st  \* [Streams \cup Restored -> {"queued", "running", "done"}]
vars == <<st>>

Moves == Streams \cup Restored
Running == {m \in Moves : st[m] = "running"}
RunningRestored == Running \cap Restored
QueuedStreams == {m \in Streams : st[m] = "queued"}

Init == st = [m \in Moves |-> "queued"]

LaunchStream(m) ==
    /\ m \in Streams /\ st[m] = "queued"
    /\ Cardinality(Running) < Cap
    /\ st' = [st EXCEPT ![m] = "running"]

\* The launch pass is in priority order, so a restored move only gets a slot that no queued stream wants.
LaunchRestored(m) ==
    /\ m \in Restored /\ st[m] = "queued"
    /\ CASE RestoredGate = "gate"      -> Cardinality(Running) < Cap /\ QueuedStreams = {}
         [] RestoredGate = "bypass"    -> TRUE
         [] RestoredGate = "ownbudget" -> Cardinality(RunningRestored) < RestoredCap
    /\ st' = [st EXCEPT ![m] = "running"]

CompleteStream(m) ==
    /\ m \in Streams /\ st[m] = "running"
    /\ st' = [st EXCEPT ![m] = "queued"]

CompleteRestored(m) ==
    /\ m \in Restored /\ st[m] = "running"
    /\ st' = [st EXCEPT ![m] = "done"]

Next == \E m \in Moves :
    LaunchStream(m) \/ LaunchRestored(m) \/ CompleteStream(m) \/ CompleteRestored(m)

\* Weak fairness: an action that stays enabled eventually happens. A launch that is enabled only for an
\* instant (a slot frees and is retaken) is not forced, which is exactly what starvation exploits.
Spec == Init /\ [][Next]_vars
        /\ \A m \in Moves : WF_vars(LaunchStream(m)) /\ WF_vars(LaunchRestored(m))
                            /\ WF_vars(CompleteStream(m)) /\ WF_vars(CompleteRestored(m))

SlotsInUse == Cardinality(Running)
WithinCap == SlotsInUse <= Cap
\* What a restored move may cost: slots over Cap are charged to restored moves only.
WithinCapPlusRestored == SlotsInUse <= Cap + Cardinality(Restored)
WithinCapPlusBudget == SlotsInUse <= Cap + RestoredCap

RestoredLaunches == \A r \in Restored : <>(st[r] # "queued")
AllRestoredDone == \A r \in Restored : <>(st[r] = "done")

=========================================================================
