---------------------------- MODULE Removal ----------------------------
(* Removing a server from the cluster: the drain-then-remove path used for exclusions, and the failed-server path that strips a
   server from every range without moving data. Separate from Reconciler.tla (whose proof it must not disturb); the move lifecycle is
   abstracted to one atomic step per replica.

   Model of today's code (MoveKeys.cpp removeKeysFromFailedServer and removeStorageServer, DataDistribution.cpp teardown):
   - Replace(r, o, n): a replica on an unhealthy server o is replaced by a usable server n that copies from a live holder.
   - AddReplica(r, n): a range with fewer than K replicas gets one more.
   - DropFailed(s): for a server the operator marked failed, every range loses s from its replica set in one lock-checked sequence
     with no queue and no budget. A range whose replica set becomes empty is assigned, as an empty range, to a random team (the same team
     for every such range in the call); the data it had is no longer reachable. The range carries a persistent empty-range marker that a
     later move overwrites, and the loss is traced; nothing records the range as lost. The model requires a healthy team of K servers; the
     code prefers one but accepts any team with another server, which can be unhealthy or short.
   - RemoveStorageServer(s): clears the server's entries from the server list. The code requires that the server's serverKeys be
     all false in the same transaction.

   Switches. DrainCheck (TRUE in the code): RemoveStorageServer needs the server to own nothing. GuardLast (FALSE in the code):
   DropFailed refuses to run while the server is the last live holder of some range's data. RecordLoss (FALSE in the code): a
   dropped range is durably declared lost, beyond the empty-range marker. The two FALSE settings are the design question; RM.cfg shows what the proposed
   settings buy and RM_today.cfg shows today's.

   Invariants: ListedIfOwner (nothing is a replica of a range after it has left the server list), OwnersHaveDataUnlessDeclared (every
   replica holds the data unless the range was declared lost), and the action property NoLiveDataDestroyed (a controller step that
   changes no server's liveness never takes a range from having a live copy to having none).

   Not modelled: in-flight moves (the removal runs after the DD has torn down its team collections), destinations of moves, several
   regions, the page-by-page transaction sequence (one atomic step here), a DD generation that dies in the middle of it. *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Servers, Ranges, K, InitOwners,
    MaxFailures, MaxExcludes, MaxMarks,
    DrainCheck, GuardLast, RecordLoss

ASSUME K \in Nat /\ K >= 1 /\ K <= Cardinality(Servers)
ASSUME \A r \in Ranges : InitOwners[r] \subseteq Servers /\ Cardinality(InitOwners[r]) = K

VARIABLES up, listed, excl, marked, owners, has, declared, failures, excludes, marks
vars == <<up, listed, excl, marked, owners, has, declared, failures, excludes, marks>>

Usable(s) == listed[s] /\ up[s] /\ ~excl[s] /\ ~marked[s]
UsableSet == {s \in Servers : Usable(s)}
Unhealthy(s) == ~up[s] \/ excl[s] \/ marked[s]
LiveData(r) == {s \in Servers : up[s] /\ has[s][r]}

\* has' for range r after adding data on the servers in `add` and removing it from those in `gone`.
Assign(r, add, gone) ==
    [s \in Servers |-> [q \in Ranges |->
        IF q = r /\ s \in add THEN TRUE ELSE IF q = r /\ s \in gone THEN FALSE ELSE has[s][q]]]

TypeOK ==
    /\ up \in [Servers -> BOOLEAN] /\ listed \in [Servers -> BOOLEAN]
    /\ excl \in [Servers -> BOOLEAN] /\ marked \in [Servers -> BOOLEAN]
    /\ owners \in [Ranges -> SUBSET Servers]
    /\ has \in [Servers -> [Ranges -> BOOLEAN]]
    /\ declared \in [Ranges -> BOOLEAN]
    /\ failures \in Nat /\ excludes \in Nat /\ marks \in Nat

Init ==
    /\ up = [s \in Servers |-> TRUE] /\ listed = [s \in Servers |-> TRUE]
    /\ excl = [s \in Servers |-> FALSE] /\ marked = [s \in Servers |-> FALSE]
    /\ owners = InitOwners
    /\ has = [s \in Servers |-> [r \in Ranges |-> s \in InitOwners[r]]]
    /\ declared = [r \in Ranges |-> FALSE]
    /\ failures = 0 /\ excludes = 0 /\ marks = 0

\* ---- The environment and the operator ----

Fail(s) ==
    /\ up[s] /\ failures < MaxFailures
    /\ up' = [up EXCEPT ![s] = FALSE] /\ failures' = failures + 1
    /\ UNCHANGED <<listed, excl, marked, owners, has, declared, excludes, marks>>

Exclude(s) ==
    /\ listed[s] /\ ~excl[s] /\ excludes < MaxExcludes
    /\ excl' = [excl EXCEPT ![s] = TRUE] /\ excludes' = excludes + 1
    /\ UNCHANGED <<up, listed, marked, owners, has, declared, failures, marks>>

\* The operator declares the server failed, whether or not it is actually down.
MarkFailed(s) ==
    /\ listed[s] /\ ~marked[s] /\ marks < MaxMarks
    /\ marked' = [marked EXCEPT ![s] = TRUE] /\ marks' = marks + 1
    /\ UNCHANGED <<up, listed, excl, owners, has, declared, failures, excludes>>

\* ---- The controller ----

Replace(r, o, n) ==
    /\ o \in owners[r] /\ Unhealthy(o) /\ n \notin owners[r] /\ Usable(n) /\ LiveData(r) # {}
    /\ owners' = [owners EXCEPT ![r] = (owners[r] \ {o}) \cup {n}]
    /\ has' = Assign(r, {n}, {o})
    /\ UNCHANGED <<up, listed, excl, marked, declared, failures, excludes, marks>>

AddReplica(r, n) ==
    /\ Cardinality(owners[r]) < K /\ n \notin owners[r] /\ Usable(n) /\ LiveData(r) # {}
    /\ owners' = [owners EXCEPT ![r] = owners[r] \cup {n}]
    /\ has' = Assign(r, {n}, {})
    /\ UNCHANGED <<up, listed, excl, marked, declared, failures, excludes, marks>>

HealthyTeam(T) == T \subseteq UsableSet /\ Cardinality(T) = K
Dropped(s) == {q \in Ranges : owners[q] = {s}}

CanDrop(s) ==
    /\ marked[s] /\ listed[s]
    /\ (GuardLast => \A r \in Ranges : LiveData(r) = {} \/ LiveData(r) \ {s} # {})
    /\ (Dropped(s) # {} => \E T \in SUBSET Servers : HealthyTeam(T))

DropFailed(s) ==
    /\ CanDrop(s)
    /\ \E T \in SUBSET Servers :
         /\ (Dropped(s) # {} => HealthyTeam(T))
         /\ owners' = [q \in Ranges |-> IF q \in Dropped(s) THEN T ELSE owners[q] \ {s}]
         /\ has' = [t \in Servers |-> [q \in Ranges |-> IF t = s THEN FALSE ELSE has[t][q]]]
         /\ declared' = [q \in Ranges |-> declared[q] \/ (RecordLoss /\ q \in Dropped(s))]
    /\ UNCHANGED <<up, listed, excl, marked, failures, excludes, marks>>

CanRemove(s) == listed[s] /\ Unhealthy(s) /\ (DrainCheck => \A r \in Ranges : s \notin owners[r])

RemoveStorageServer(s) ==
    /\ CanRemove(s)
    /\ listed' = [listed EXCEPT ![s] = FALSE]
    /\ has' = [t \in Servers |-> [q \in Ranges |-> IF t = s THEN FALSE ELSE has[t][q]]]
    /\ UNCHANGED <<up, excl, marked, owners, declared, failures, excludes, marks>>

Next ==
    \/ \E s \in Servers : Fail(s) \/ Exclude(s) \/ MarkFailed(s) \/ DropFailed(s) \/ RemoveStorageServer(s)
    \/ \E r \in Ranges, o \in Servers, n \in Servers : Replace(r, o, n)
    \/ \E r \in Ranges, n \in Servers : AddReplica(r, n)

Fairness ==
    /\ WF_vars(\E r \in Ranges, o \in Servers, n \in Servers : Replace(r, o, n))
    /\ WF_vars(\E r \in Ranges, n \in Servers : AddReplica(r, n))
    /\ WF_vars(\E s \in Servers : RemoveStorageServer(s))

Spec == Init /\ [][Next]_vars /\ Fairness

\* ---- Properties ----

ListedIfOwner == \A r \in Ranges : \A s \in owners[r] : listed[s]
OwnersHaveDataUnlessDeclared == \A r \in Ranges : declared[r] \/ \A s \in owners[r] : has[s][r]

NoLiveDataDestroyed ==
    [][(\A s \in Servers : up'[s] = up[s]) => \A r \in Ranges : LiveData(r) # {} => (LiveData(r))' # {}]_vars

Enough == Cardinality(UsableSet) >= K
ExcludedRemoved == \A s \in Servers : excl[s] ~> (~listed[s] \/ ~Enough)

=============================================================================
