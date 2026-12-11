---------------------------- MODULE Admission ----------------------------
(* Queue admission: when is a move's busyness slot released, and what bounds the number of
   moves in flight? Abstracts DDQueue: launchQueuedWork (admit), dataTransferComplete
   (processCompletedDataTransfers frees busyness), relocationComplete (InFlight decrements).
   LatchedGate models a launcher that, on finding a queued move blocked by the finish cap, stops
   until something wakes it (the shape of the pipeline ceiling's lost wakeup). *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Moves,
    Slots,              \* per-cluster stand-in for source/destination busyness capacity
    ReleaseAtComplete,  \* FALSE: slot freed when the fetch finishes (today). TRUE: when the move completes
    FinishCap,          \* most moves allowed to sit fetched-but-uncommitted before no new move launches
    LatchedGate,        \* TRUE: a launch blocked by the cap latches the launcher until woken
    WakeOnComplete      \* TRUE: a move completing wakes a latched launcher

VARIABLES st, latched  \* st: [Moves -> {"idle","queued","fetching","fetched","done"}]
vars == <<st, latched>>

In(s) == {m \in Moves : st[m] = s}
InFlight == In("fetching") \cup In("fetched")
SlotsHeld == IF ReleaseAtComplete THEN InFlight ELSE In("fetching")
CapReached == Cardinality(In("fetched")) >= FinishCap

Init == st = [m \in Moves |-> "idle"] /\ latched = FALSE

Enqueue(m) == st[m] = "idle" /\ st' = [st EXCEPT ![m] = "queued"] /\ UNCHANGED latched

\* A launcher pass finds a queued move blocked by the cap and stops.
GiveUp(m) ==
    /\ LatchedGate /\ ~latched /\ st[m] = "queued" /\ CapReached
    /\ latched' = TRUE
    /\ UNCHANGED st

Launch(m) ==
    /\ st[m] = "queued"
    /\ ~(LatchedGate /\ latched)
    /\ Cardinality(SlotsHeld) < Slots
    /\ ~CapReached
    /\ st' = [st EXCEPT ![m] = "fetching"]
    /\ UNCHANGED latched

FetchDone(m) == st[m] = "fetching" /\ st' = [st EXCEPT ![m] = "fetched"] /\ UNCHANGED latched

\* The finish commit can be arbitrarily slow, so it has no fairness below.
Complete(m) ==
    /\ st[m] = "fetched"
    /\ st' = [st EXCEPT ![m] = "done"]
    /\ latched' = IF WakeOnComplete THEN FALSE ELSE latched

Next == \E m \in Moves : Enqueue(m) \/ GiveUp(m) \/ Launch(m) \/ FetchDone(m) \/ Complete(m)

Spec == Init /\ [][Next]_vars
        /\ \A m \in Moves : WF_vars(Enqueue(m)) /\ WF_vars(GiveUp(m)) /\ WF_vars(Launch(m))
                            /\ WF_vars(FetchDone(m)) /\ WF_vars(Complete(m))

\* The number the designers expect busyness to enforce, and the staged bound.
InFlightWithinSlots == Cardinality(InFlight) <= Slots
InFlightWithinStages == Cardinality(InFlight) <= Slots + FinishCap
AllDone == <>(In("done") = Moves)

=========================================================================
