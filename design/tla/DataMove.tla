---------------------------- MODULE DataMove ----------------------------
(* Shard-encoded data move protocol (startMoveShards / finishMoveShards /
   cleanUpDataMove) across data distributor crashes. One DD at a time; each
   action is one system-keyspace transaction. Modelled from fdbserver/core/MoveKeys.cpp.
   See README.md in this directory for the code-to-spec mapping and the known
   simplifications. *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Servers,           \* storage servers
    Moves,             \* data move ids (each requested at most once)
    NumChunks,         \* a move's range is split into chunks, one transaction each
    MaxCrashes,        \* bound on DD crashes so liveness is checkable
    CancelConflicting, \* TRUE: a conflicting start cleans up the other move
    CheckFetched,      \* FALSE removes the destination-ready guard (negative control)
    LaunchBudget,      \* most moves that may be launched (running or cleaning up) at once
    RestartMode,       \* "adopt": persisted moves join the queue; "bypass": all launch at once; "drop": at most
                       \* LaunchBudget launch and the rest are forgotten (a busyness check on moves that are not queued)
    InitTeam,          \* initial source team of every chunk
    Dest               \* [Moves -> SUBSET Servers]: destination team of each move

NoMove == "none"
Chunks == 1..NumChunks
Absent == [phase |-> "absent", b |-> 0, e |-> 0]
Range(d) == d.b .. (d.e - 1)

VARIABLES
    src, dest, destId,  \* keyServers[c]
    assigned,           \* serverKeys[s][c]
    fetched,            \* storage server s holds chunk c's data
    dm,                 \* dataMoves[m]: phase and remaining chunks [b, e)
    alive, act, tgt,    \* DD volatile state
    requested, crashes

vars == <<src, dest, destId, assigned, fetched, dm, alive, act, tgt, requested, crashes>>

Init ==
    /\ src = [c \in Chunks |-> InitTeam]
    /\ dest = [c \in Chunks |-> {}]
    /\ destId = [c \in Chunks |-> NoMove]
    /\ assigned = [s \in Servers |-> [c \in Chunks |-> s \in InitTeam]]
    /\ fetched = assigned
    /\ dm = [m \in Moves |-> Absent]
    /\ alive = TRUE
    /\ act = [m \in Moves |-> "none"]
    /\ tgt = [m \in Moves |-> NumChunks + 1]
    /\ requested = [m \in Moves |-> FALSE]
    /\ crashes = 0

Request(m) ==
    /\ alive /\ ~requested[m] /\ act[m] = "none"
    /\ requested' = [requested EXCEPT ![m] = TRUE]
    /\ act' = [act EXCEPT ![m] = "queued"]
    /\ tgt' = [tgt EXCEPT ![m] = NumChunks + 1]
    /\ UNCHANGED <<src, dest, destId, assigned, fetched, dm, alive, crashes>>

NextStartChunk(m) == IF dm[m].phase = "absent" THEN 1 ELSE dm[m].e

CanStart(m) ==
    /\ alive /\ act[m] = "run"
    /\ dm[m].phase \in {"absent", "Prepare"}

StartChunk(m) ==
    /\ CanStart(m)
    /\ LET c == NextStartChunk(m) IN
       /\ c < tgt[m]
       /\ destId[c] = NoMove
       /\ dest' = [dest EXCEPT ![c] = Dest[m]]
       /\ destId' = [destId EXCEPT ![c] = m]
       /\ assigned' = [s \in Servers |->
                          [assigned[s] EXCEPT ![c] = assigned[s][c] \/ s \in Dest[m]]]
       /\ dm' = [dm EXCEPT ![m] = [phase |-> IF c + 1 = tgt[m] THEN "Running" ELSE "Prepare",
                                   b |-> 1, e |-> c + 1]]
    /\ UNCHANGED <<src, fetched, alive, act, tgt, requested, crashes>>

\* Restart with a shortened target: nothing left to start, publish Running.
StartFinalize(m) ==
    /\ CanStart(m)
    /\ dm[m].phase = "Prepare" /\ dm[m].e = tgt[m]
    /\ dm' = [dm EXCEPT ![m].phase = "Running"]
    /\ UNCHANGED <<src, dest, destId, assigned, fetched, alive, act, tgt, requested, crashes>>

\* Start hit a chunk owned by another move and does not clean it up. An owner already
\* being cancelled is waited for, not aborted on.
StartConflictAbort(m) ==
    /\ ~CancelConflicting
    /\ CanStart(m)
    /\ LET c == NextStartChunk(m) IN
       /\ c < tgt[m] /\ destId[c] \notin {NoMove, m}
       /\ act[destId[c]] /= "cancel"
    /\ act' = [act EXCEPT ![m] = IF dm[m].phase = "absent" THEN "none" ELSE "cancel"]
    /\ dm' = [dm EXCEPT ![m].phase = IF @ = "Prepare" THEN "Deleting" ELSE @]
    /\ UNCHANGED <<src, dest, destId, assigned, fetched, alive, tgt, requested, crashes>>

\* The queue subsumes an older move that holds a range a newer move needs, whether the
\* older one is running or still waiting to be resumed: it is cancelled and cleaned up.
Supersede(m) ==
    /\ CanStart(m)
    /\ LET c == NextStartChunk(m) IN
       /\ c < tgt[m] /\ destId[c] \notin {NoMove, m}
       /\ act[destId[c]] /= "cancel"
       /\ act' = [act EXCEPT ![destId[c]] = "cancel"]
    /\ UNCHANGED <<src, dest, destId, assigned, fetched, dm, alive, tgt, requested, crashes>>

\* One chunk of cancel cleanup for move o: drop its destination and checkpoint-free
\* serverKeys, shrink or delete its dataMove entry.
CleanNext(o) ==
    LET c == dm[o].b
        owned == destId[c] = o
    IN /\ dest' = IF owned THEN [dest EXCEPT ![c] = {}] ELSE dest
       /\ destId' = IF owned THEN [destId EXCEPT ![c] = NoMove] ELSE destId
       /\ assigned' = IF owned
                      THEN [s \in Servers |-> [assigned[s] EXCEPT ![c] = s \in src[c]]]
                      ELSE assigned
       /\ fetched' = IF owned
                     THEN [s \in Servers |-> [fetched[s] EXCEPT ![c] = fetched[s][c] /\ s \in src[c]]]
                     ELSE fetched
       /\ dm' = [dm EXCEPT ![o] = IF dm[o].b + 1 = dm[o].e THEN Absent
                                  ELSE [phase |-> "Deleting", b |-> dm[o].b + 1, e |-> dm[o].e]]

\* A start that finds another move's destination cleans that move up, then retries.
ConflictClean(m) ==
    /\ CancelConflicting
    /\ CanStart(m)
    /\ LET c == NextStartChunk(m) IN
       /\ c < tgt[m]
       /\ destId[c] \notin {NoMove, m}
       /\ dm[destId[c]].phase /= "absent" /\ dm[destId[c]].b < dm[destId[c]].e
       /\ CleanNext(destId[c])
    /\ UNCHANGED <<src, alive, act, tgt, requested, crashes>>

\* Cancel by the owning actor, including tombstone write and its later removal.
Clean(m) ==
    /\ alive /\ act[m] = "cancel"
    /\ \/ /\ dm[m].phase = "absent"
          /\ dm' = [dm EXCEPT ![m] = [phase |-> "Deleting", b |-> 1, e |-> 1]]
          /\ UNCHANGED <<src, dest, destId, assigned, fetched, act>>
       \/ /\ dm[m].phase /= "absent" /\ dm[m].b = dm[m].e
          /\ dm' = [dm EXCEPT ![m] = Absent]
          /\ act' = [act EXCEPT ![m] = "none"]
          /\ UNCHANGED <<src, dest, destId, assigned, fetched>>
       \/ /\ dm[m].phase /= "absent" /\ dm[m].b < dm[m].e
          /\ CleanNext(m)
          /\ act' = [act EXCEPT ![m] = IF dm[m].b + 1 = dm[m].e THEN "none" ELSE "cancel"]
          /\ UNCHANGED src
    /\ UNCHANGED <<alive, tgt, requested, crashes>>

\* The move's actor reads Deleting in its next transaction and stops.
ObserveCancelled(m) ==
    /\ alive /\ act[m] = "run" /\ dm[m].phase = "Deleting"
    /\ act' = [act EXCEPT ![m] = "cancel"]
    /\ UNCHANGED <<src, dest, destId, assigned, fetched, dm, alive, tgt, requested, crashes>>

\* Cancel decided from outside (destination failure, priority change, ...).
DecideCancel(m) ==
    /\ alive /\ act[m] = "run"
    /\ act' = [act EXCEPT ![m] = "cancel"]
    /\ UNCHANGED <<src, dest, destId, assigned, fetched, dm, alive, tgt, requested, crashes>>

Finish(m) ==
    /\ alive /\ act[m] = "run"
    /\ dm[m].phase = "Running" /\ dm[m].b < dm[m].e
    /\ LET c == dm[m].b IN
       /\ destId[c] = m
       /\ CheckFetched => \A s \in dest[c] : fetched[s][c]
       /\ src' = [src EXCEPT ![c] = dest[c]]
       /\ dest' = [dest EXCEPT ![c] = {}]
       /\ destId' = [destId EXCEPT ![c] = NoMove]
       /\ assigned' = [s \in Servers |-> [assigned[s] EXCEPT ![c] = s \in dest[c]]]
       /\ fetched' = [s \in Servers |-> [fetched[s] EXCEPT ![c] = fetched[s][c] /\ s \in dest[c]]]
       /\ dm' = [dm EXCEPT ![m] = IF c + 1 = dm[m].e THEN Absent
                                  ELSE [phase |-> "Running", b |-> c + 1, e |-> dm[m].e]]
       /\ act' = [act EXCEPT ![m] = IF c + 1 = dm[m].e THEN "none" ELSE "run"]
    /\ UNCHANGED <<alive, tgt, requested, crashes>>

Fetch(s, c) ==
    /\ assigned[s][c] /\ s \in dest[c] /\ ~fetched[s][c]
    /\ fetched' = [fetched EXCEPT ![s][c] = TRUE]
    /\ UNCHANGED <<src, dest, destId, assigned, dm, alive, act, tgt, requested, crashes>>

Crash ==
    /\ alive /\ crashes < MaxCrashes
    /\ alive' = FALSE
    /\ act' = [m \in Moves |-> "none"]
    /\ crashes' = crashes + 1
    /\ UNCHANGED <<src, dest, destId, assigned, fetched, dm, tgt, requested>>

\* A new DD rebuilds its work from persisted dataMoves only. Every persisted move is put
\* in the queue at once, where it stays visible to supersession; nothing is held outside.
Valid(m) == \A c \in Range(dm[m]) : destId[c] = m /\ dest[c] = Dest[m]

LaunchedAct(m) ==
    CASE dm[m].phase = "absent" -> "none"
      [] dm[m].phase = "Deleting" -> "cancel"
      [] Valid(m) -> "run"
      [] OTHER -> "cancel"

Restart ==
    /\ ~alive
    /\ alive' = TRUE
    /\ \/ /\ RestartMode = "adopt"
          /\ act' = [m \in Moves |-> IF dm[m].phase = "absent" THEN "none" ELSE "queued"]
       \/ /\ RestartMode = "bypass"
          /\ act' = [m \in Moves |-> LaunchedAct(m)]
       \/ /\ RestartMode = "drop"
          /\ \E S \in SUBSET Moves :
               /\ Cardinality(S) <= LaunchBudget
               /\ act' = [m \in Moves |-> IF m \in S THEN LaunchedAct(m) ELSE "none"]
    /\ tgt' = [m \in Moves |-> IF dm[m].phase \in {"Prepare", "Running"}
                               THEN dm[m].e ELSE NumChunks + 1]
    /\ UNCHANGED <<src, dest, destId, assigned, fetched, dm, requested, crashes>>

\* Launching is limited by how much work is active, never by what may enter the queue.
Launch(m) ==
    /\ alive /\ act[m] = "queued"
    /\ Cardinality({x \in Moves : act[x] \in {"run", "cancel"}}) < LaunchBudget
    /\ act' = [act EXCEPT ![m] = IF dm[m].phase = "Deleting" THEN "cancel"
                                 ELSE IF Valid(m) THEN "run" ELSE "cancel"]
    /\ UNCHANGED <<src, dest, destId, assigned, fetched, dm, alive, tgt, requested, crashes>>

Next ==
    \/ \E m \in Moves :
         \/ Request(m) \/ StartChunk(m) \/ StartFinalize(m) \/ StartConflictAbort(m)
         \/ ConflictClean(m) \/ Clean(m) \/ ObserveCancelled(m) \/ DecideCancel(m)
         \/ Finish(m) \/ Launch(m) \/ Supersede(m)
    \/ \E s \in Servers, c \in Chunks : Fetch(s, c)
    \/ Crash \/ Restart

Fairness ==
    /\ \A m \in Moves :
         /\ WF_vars(Request(m)) /\ WF_vars(StartChunk(m)) /\ WF_vars(StartFinalize(m))
         /\ WF_vars(StartConflictAbort(m)) /\ WF_vars(ConflictClean(m))
         /\ WF_vars(Clean(m)) /\ WF_vars(ObserveCancelled(m)) /\ WF_vars(Finish(m))
         /\ WF_vars(Launch(m)) /\ WF_vars(Supersede(m))
    /\ \A s \in Servers, c \in Chunks : WF_vars(Fetch(s, c))
    /\ WF_vars(Restart)

Spec == Init /\ [][Next]_vars /\ Fairness

(* Safety *)
Consistent == \A c \in Chunks, s \in Servers : assigned[s][c] = (s \in src[c] \cup dest[c])
DestIdMatch == \A c \in Chunks : (destId[c] = NoMove) = (dest[c] = {})
SrcNonEmpty == \A c \in Chunks : src[c] /= {}
DataSafe == \A c \in Chunks : \A s \in src[c] : fetched[s][c]
OwnedByMove ==
    \A c \in Chunks : destId[c] /= NoMove =>
        /\ dm[destId[c]].phase /= "absent"
        /\ c \in Range(dm[destId[c]])
        /\ dest[c] = Dest[destId[c]]
CoveredByDest ==
    \A m \in Moves : dm[m].phase /= "absent" => \A c \in Range(dm[m]) : destId[c] = m

(* Liveness: with finitely many crashes everything drains. *)
Settled ==
    /\ \A m \in Moves : dm[m].phase = "absent" /\ act[m] = "none"
    /\ \A c \in Chunks : destId[c] = NoMove
    /\ alive
Drains == <>[]Settled

=========================================================================
