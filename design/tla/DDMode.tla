---------------------------- MODULE DDMode ----------------------------
(* The data distributor's off switch, a `configure`, and a snapshot, against one range with one move in flight. Separate from
   Reconciler.tla; the move is reduced to what the switches touch: a persisted destination written by a start, data arriving on the
   destination (the storage servers' own work), and a finish that makes the destination the replica set and drops the source.

   Two ways the DD is told to stop, which differ in where the check lives (DataDistribution.cpp, MoveKeys.cpp checkMoveKeysLock):
   - Persisted: `datadistribution off` and `configure` write the move-keys lock owner. Every placement transaction reads the lock key,
     so a transaction that began before the write conflicts at commit. The DD notices through its lock poll (a few seconds), tears down
     its actors and, with the mode off, waits; after a `configure` with the mode on, the DD role exits and a new one takes the lock.
   - In memory: a snapshot sets a flag in the DD process. A placement transaction reads that flag when it begins, not at commit, and
     nothing in the snapshot sequence waits for transactions already begun. The actors are torn down by the same lock poll, which
     reports the flag as a conflict.

   Switches. SnapCheckAtCommit (FALSE in the code): a placement transaction also rechecks the snapshot flag at commit.
   Variables of the check: `begun` is a transaction that passed its checks and has not committed ("start" or "finish").
   Counters: offWrites (a placement write committed with the persisted mode off), snapWrites (a placement write committed while the
   snapshot flag was set).

   Properties: OwnersHaveData; NoLiveDataDestroyed (a DD or operator step that changes no server's liveness never takes the range from
   a live copy to none); NoOffWrites; NoSnapWrites. Liveness: MoveSettles (with the mode on, no snapshot, a live copy and a live destination, a move in
   flight is finished or cancelled; recovery after a restart is the persisted destination being adopted, which is why Finish reads only
   persisted state).

   Not modelled: what a snapshot does to the storage servers or the logs (so whether a placement write inside the window does harm is not
   decided here), the pace of the lock poll, a snapshot that ends before the poll notices (then the DD role exits instead of waiting),
   mode 2, audits, several ranges. *)
EXTENDS Naturals, FiniteSets

CONSTANTS Servers, K, InitOwners, MaxFailures, MaxOps, SnapCheckAtCommit

ASSUME K \in Nat /\ K >= 1 /\ InitOwners \subseteq Servers /\ Cardinality(InitOwners) = K

VARIABLES up, has, owners, dest, mode, lockMine, snap, dd, begun, failures, ops, offWrites, snapWrites
vars == <<up, has, owners, dest, mode, lockMine, snap, dd, begun, failures, ops, offWrites, snapWrites>>

LiveData == {s \in Servers : up[s] /\ has[s]}
Disabled == mode = "off" \/ snap

TypeOK ==
    /\ up \in [Servers -> BOOLEAN] /\ has \in [Servers -> BOOLEAN]
    /\ owners \subseteq Servers /\ dest \subseteq Servers
    /\ mode \in {"on", "off"} /\ lockMine \in BOOLEAN /\ snap \in BOOLEAN
    /\ dd \in {"run", "wait"} /\ begun \in {"none", "start", "finish"}
    /\ failures \in Nat /\ ops \in Nat /\ offWrites \in Nat /\ snapWrites \in Nat

Init ==
    /\ up = [s \in Servers |-> TRUE] /\ has = [s \in Servers |-> s \in InitOwners]
    /\ owners = InitOwners /\ dest = {}
    /\ mode = "on" /\ lockMine = TRUE /\ snap = FALSE /\ dd = "run" /\ begun = "none"
    /\ failures = 0 /\ ops = 0 /\ offWrites = 0 /\ snapWrites = 0

\* ---- Environment, operator ----

Fail(s) ==
    /\ up[s] /\ failures < MaxFailures
    /\ up' = [up EXCEPT ![s] = FALSE] /\ failures' = failures + 1
    /\ UNCHANGED <<has, owners, dest, mode, lockMine, snap, dd, begun, ops, offWrites, snapWrites>>

\* The storage servers fetch the destination's data on their own.
Fetch(s) ==
    /\ s \in dest /\ up[s] /\ ~has[s] /\ LiveData # {}
    /\ has' = [has EXCEPT ![s] = TRUE]
    /\ UNCHANGED <<up, owners, dest, mode, lockMine, snap, dd, begun, failures, ops, offWrites, snapWrites>>

\* `datadistribution off`, and a `configure`, rewrite the lock owner; a pending transaction conflicts and is lost.
Off ==
    /\ mode = "on" /\ ops < MaxOps
    /\ mode' = "off" /\ lockMine' = FALSE /\ begun' = "none" /\ ops' = ops + 1
    /\ UNCHANGED <<up, has, owners, dest, snap, dd, failures, offWrites, snapWrites>>

On ==
    /\ mode = "off" /\ ops < MaxOps
    /\ mode' = "on" /\ ops' = ops + 1
    /\ UNCHANGED <<up, has, owners, dest, lockMine, snap, dd, begun, failures, offWrites, snapWrites>>

Configure ==
    /\ lockMine /\ ops < MaxOps
    /\ lockMine' = FALSE /\ begun' = "none" /\ ops' = ops + 1
    /\ UNCHANGED <<up, has, owners, dest, mode, snap, dd, failures, offWrites, snapWrites>>

SnapBegin ==
    /\ ~snap /\ ops < MaxOps
    /\ snap' = TRUE /\ ops' = ops + 1
    /\ UNCHANGED <<up, has, owners, dest, mode, lockMine, dd, begun, failures, offWrites, snapWrites>>

SnapEnd ==
    /\ snap
    /\ snap' = FALSE
    /\ UNCHANGED <<up, has, owners, dest, mode, lockMine, dd, begun, failures, ops, offWrites, snapWrites>>

\* ---- The DD ----

\* The lock poll sees a foreign lock owner, or the snapshot flag, and tears the DD down. A begun transaction that is already at the
\* proxy is not recalled: it survives a snapshot, and is lost if the lock owner changed.
Teardown ==
    /\ dd = "run" /\ (~lockMine \/ snap)
    /\ dd' = "wait"
    /\ UNCHANGED <<up, has, owners, dest, mode, lockMine, snap, begun, failures, ops, offWrites, snapWrites>>

\* A (new) DD starts when the mode is on and no snapshot is running: it takes the lock and adopts the persisted destination.
Restart ==
    /\ dd = "wait" /\ mode = "on" /\ ~snap
    /\ dd' = "run" /\ lockMine' = TRUE /\ begun' = "none"
    /\ UNCHANGED <<up, has, owners, dest, mode, snap, failures, ops, offWrites, snapWrites>>

Begin(kind) ==
    /\ dd = "run" /\ lockMine /\ ~snap /\ mode = "on" /\ begun = "none"
    /\ (kind = "start" => dest = {} /\ \E T \in SUBSET Servers : Cardinality(T) = K /\ T \cap owners = {})
    /\ (kind = "finish" => dest # {} /\ \A t \in dest : up[t] /\ has[t])
    /\ begun' = kind
    /\ UNCHANGED <<up, has, owners, dest, mode, lockMine, snap, dd, failures, ops, offWrites, snapWrites>>

\* The commit reads the persisted lock (so is lost if the owner changed: begun is cleared by Off and Configure), not the snapshot flag.
CanCommit == begun # "none" /\ (SnapCheckAtCommit => ~snap)
Counters == /\ offWrites' = offWrites + (IF mode = "off" THEN 1 ELSE 0)
            /\ snapWrites' = snapWrites + (IF snap THEN 1 ELSE 0)

CommitStart ==
    /\ CanCommit /\ begun = "start"
    /\ \E T \in SUBSET Servers : Cardinality(T) = K /\ T \cap owners = {} /\ dest' = T
    /\ begun' = "none" /\ Counters
    /\ UNCHANGED <<up, has, owners, mode, lockMine, snap, dd, failures, ops>>

CommitFinish ==
    /\ CanCommit /\ begun = "finish"
    /\ \A t \in dest : up[t] /\ has[t]
    /\ owners' = dest /\ dest' = {}
    /\ has' = [s \in Servers |-> s \in dest /\ has[s]]
    /\ begun' = "none" /\ Counters
    /\ UNCHANGED <<up, mode, lockMine, snap, dd, failures, ops>>

\* A cancel clears the destination (the source was never touched); as in Reconciler.tla it is issued when a destination is unusable.
Cancel ==
    /\ dd = "run" /\ lockMine /\ ~snap /\ mode = "on" /\ begun = "none" /\ dest # {} /\ ~(\A t \in dest : up[t])
    /\ dest' = {} /\ has' = [s \in Servers |-> s \in owners /\ has[s]]
    /\ UNCHANGED <<up, owners, mode, lockMine, snap, dd, begun, failures, ops, offWrites, snapWrites>>

Next ==
    \/ \E s \in Servers : Fail(s) \/ Fetch(s)
    \/ Off \/ On \/ Configure \/ SnapBegin \/ SnapEnd
    \/ Teardown \/ Restart
    \/ Begin("start") \/ Begin("finish") \/ CommitStart \/ CommitFinish \/ Cancel

Fairness ==
    /\ WF_vars(\E s \in Servers : Fetch(s))
    /\ WF_vars(Teardown) /\ WF_vars(Restart)
    /\ WF_vars(Begin("finish")) /\ WF_vars(CommitFinish)

Spec == Init /\ [][Next]_vars /\ Fairness

OwnersHaveData == \A s \in owners : has[s]
NoOffWrites == offWrites = 0
NoSnapWrites == snapWrites = 0

NoLiveDataDestroyed ==
    [][(\A s \in Servers : up'[s] = up[s]) => (LiveData # {} => (\E s \in Servers : up'[s] /\ has'[s]))]_vars

MoveSettles == (<>[](mode = "on" /\ ~snap /\ LiveData # {} /\ \A t \in dest : up[t])) => (dest # {} ~> dest = {})

=============================================================================
