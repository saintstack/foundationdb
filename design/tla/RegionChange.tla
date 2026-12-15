---------------------------- MODULE RegionChange ----------------------------
(* Changing usable_regions between 1 and 2, and a failover between the regions, at the level of which servers hold each range.
   Separate from Reconciler.tla; a move is one atomic step (the source is dropped in the commit that makes the destination the
   replica set, after the destination is readable: MoveKeys.cpp finishMoveKeys and finishMoveShards).

   Two regions, each with servers; each range has K replicas per active region.
   - Populate(r, n): usable_regions is 2 and the range has fewer than K replicas in n's region; n copies from a live holder.
   - Replace(r, o, n): a replica on a failed server is replaced by a usable server of the same region.
   - Shrink(r, T): usable_regions is 1 and the range still has a replica outside the primary region: one move to a team T of K
     usable primary servers, fetched from a live holder, whose commit drops every other source. This is the unhealthy-team path:
     after the change the old-remote servers are still tracked, are marked undesired, and their shards are relocated to primary teams.
   - Retire(s): a server outside the primary region that owns nothing is removed from the server list.
   Operator and controller: SetUsable(1|2) (also rewrites the move-keys lock, which restarts the DD; no in-memory plan is modelled, so
   the restart changes nothing here), and Failover (swaps the primary region while usable_regions is 2).

   Switches.
   SurvivorGuard (FALSE in the code): SetUsable(1) and Failover need the region that will be primary to hold K live replicas of every range.
   StaleRemote: after SetUsable(1) the servers outside the primary region stop receiving writes, so a copy fetched from one of them is
   stale. This is an assumption, not a reading of the code: whether a fetch from a removed region's server waits, fails or returns old
   data has not been read. Per copy, `old[s][r]` marks a copy that missed writes; a copy made from only old holders is old too.

   Invariant OwnersHaveData; action properties NoLiveDataDestroyed (a step never takes a range from a live copy to none) and
   NoFreshDataDestroyed (nor from a live copy that missed no writes to none).
   Liveness: Shrunk (if usable_regions stays 1, enough primary servers stay usable and every range keeps a live copy, every range ends with all replicas in the primary region).

   Not modelled: chunked moves, in-flight moves at the change (a restored move across a region-count change finds no exact team, is
   cancelled after retries and redone fresh: its effect is a delay), several ranges moving at once, the remote logs and the lag between regions. *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Servers, Ranges, K, RegionOf, InitOwners,
    MaxFailures, MaxSwitches,
    SurvivorGuard, StaleRemote

ASSUME K \in Nat /\ K >= 1
ASSUME RegionOf \in [Servers -> {1, 2}]
ASSUME \A r \in Ranges : InitOwners[r] \subseteq Servers /\ Cardinality(InitOwners[r]) = K

VARIABLES up, listed, has, owners, usable, primary, old, failures, switches
vars == <<up, listed, has, owners, usable, primary, old, failures, switches>>

Reg(g) == {s \in Servers : RegionOf[s] = g}
Other(g) == 3 - g
Usable(s) == listed[s] /\ up[s]
LiveData(r) == {s \in Servers : up[s] /\ has[s][r]}
FreshLive(r) == {s \in LiveData(r) : ~old[s][r]}
Holders(r, g) == {s \in Reg(g) : up[s] /\ has[s][r]}
Active == IF usable = 2 THEN {1, 2} ELSE {primary}
CompleteIn(g) == \A r \in Ranges : Cardinality(Holders(r, g)) >= K

Assign(r, add, gone) ==
    [s \in Servers |-> [q \in Ranges |-> IF q = r /\ s \in add THEN TRUE ELSE IF q = r /\ s \in gone THEN FALSE ELSE has[s][q]]]
\* old' after copying range r to the servers in `add`: the copy is old if no fresh holder exists.
CopyOld(r, add) == [s \in Servers |-> [q \in Ranges |-> IF q = r /\ s \in add THEN FreshLive(r) = {} ELSE old[s][q]]]

TypeOK ==
    /\ up \in [Servers -> BOOLEAN] /\ listed \in [Servers -> BOOLEAN] /\ old \in [Servers -> [Ranges -> BOOLEAN]]
    /\ has \in [Servers -> [Ranges -> BOOLEAN]] /\ owners \in [Ranges -> SUBSET Servers]
    /\ usable \in {1, 2} /\ primary \in {1, 2}
    /\ failures \in Nat /\ switches \in Nat

Init ==
    /\ up = [s \in Servers |-> TRUE] /\ listed = [s \in Servers |-> TRUE] /\ old = [s \in Servers |-> [r \in Ranges |-> FALSE]]
    /\ has = [s \in Servers |-> [r \in Ranges |-> s \in InitOwners[r]]]
    /\ owners = InitOwners
    /\ usable = 1 /\ primary = 1
    /\ failures = 0 /\ switches = 0

Fail(s) ==
    /\ up[s] /\ failures < MaxFailures
    /\ up' = [up EXCEPT ![s] = FALSE] /\ failures' = failures + 1
    /\ UNCHANGED <<listed, has, owners, usable, primary, old, switches>>

\* ---- Operator and controller ----

SetUsable(u) ==
    /\ u # usable /\ switches < MaxSwitches
    /\ (u = 1 /\ SurvivorGuard => CompleteIn(primary))
    /\ usable' = u /\ switches' = switches + 1
    /\ old' = IF u = 1 /\ StaleRemote THEN [s \in Servers |-> [r \in Ranges |-> old[s][r] \/ RegionOf[s] # primary]] ELSE old
    /\ UNCHANGED <<up, listed, has, owners, primary, failures>>

Failover ==
    /\ usable = 2 /\ switches < MaxSwitches
    /\ (SurvivorGuard => CompleteIn(Other(primary)))
    /\ primary' = Other(primary) /\ switches' = switches + 1
    /\ UNCHANGED <<up, listed, has, owners, usable, old, failures>>

\* ---- The DD ----

Populate(r, n) ==
    /\ RegionOf[n] \in Active /\ Usable(n) /\ n \notin owners[r]
    /\ Cardinality(owners[r] \cap Reg(RegionOf[n])) < K
    /\ LiveData(r) # {}
    /\ owners' = [owners EXCEPT ![r] = owners[r] \cup {n}]
    /\ has' = Assign(r, {n}, {}) /\ old' = CopyOld(r, {n})
    /\ UNCHANGED <<up, listed, usable, primary, failures, switches>>

Replace(r, o, n) ==
    /\ o \in owners[r] /\ ~Usable(o) /\ n \notin owners[r] /\ Usable(n) /\ RegionOf[n] = RegionOf[o]
    /\ RegionOf[o] \in Active
    /\ LiveData(r) # {}
    /\ owners' = [owners EXCEPT ![r] = (owners[r] \ {o}) \cup {n}]
    /\ has' = Assign(r, {n}, {o}) /\ old' = CopyOld(r, {n})
    /\ UNCHANGED <<up, listed, usable, primary, failures, switches>>

Shrink(r, T) ==
    /\ usable = 1 /\ owners[r] \ Reg(primary) # {}
    /\ T \subseteq Reg(primary) /\ Cardinality(T) = K /\ \A t \in T : Usable(t)
    /\ LiveData(r) # {}
    /\ owners' = [owners EXCEPT ![r] = T]
    /\ has' = [s \in Servers |-> [q \in Ranges |-> IF q # r THEN has[s][q] ELSE (s \in T)]]
    /\ old' = [s \in Servers |-> [q \in Ranges |-> IF q # r THEN old[s][q] ELSE IF s \in T THEN (FreshLive(r) = {} \/ (old[s][r] /\ has[s][r])) ELSE FALSE]]
    /\ UNCHANGED <<up, listed, usable, primary, failures, switches>>

Retire(s) ==
    /\ listed[s] /\ usable = 1 /\ RegionOf[s] # primary /\ \A r \in Ranges : s \notin owners[r]
    /\ listed' = [listed EXCEPT ![s] = FALSE]
    /\ has' = [t \in Servers |-> [q \in Ranges |-> IF t = s THEN FALSE ELSE has[t][q]]]
    /\ UNCHANGED <<up, owners, usable, primary, old, failures, switches>>

Next ==
    \/ \E s \in Servers : Fail(s) \/ Retire(s)
    \/ \E u \in {1, 2} : SetUsable(u)
    \/ Failover
    \/ \E r \in Ranges, n \in Servers : Populate(r, n)
    \/ \E r \in Ranges, o \in Servers, n \in Servers : Replace(r, o, n)
    \/ \E r \in Ranges, T \in SUBSET Servers : Shrink(r, T)

Fairness ==
    /\ WF_vars(\E r \in Ranges, T \in SUBSET Servers : Shrink(r, T))
    /\ WF_vars(\E r \in Ranges, n \in Servers : Populate(r, n))
    /\ WF_vars(\E s \in Servers : Retire(s))

Spec == Init /\ [][Next]_vars /\ Fairness

OwnersHaveData == \A r \in Ranges : \A s \in owners[r] : has[s][r]

\* A controller step (one that changes no server's liveness) never takes a range from a live copy to none.
NoLiveDataDestroyed ==
    [][(\A s \in Servers : up'[s] = up[s]) => \A r \in Ranges : LiveData(r) # {} => (LiveData(r))' # {}]_vars

\* An operator or controller step (one that changes no server's liveness) never takes a range from a live copy that missed no writes
\* to none: it neither drops the last such copy nor turns it old.
NoFreshDataDestroyed ==
    [][(\A s \in Servers : up'[s] = up[s]) => \A r \in Ranges : FreshLive(r) # {} => (FreshLive(r))' # {}]_vars

EnoughPrimary == Cardinality(Reg(primary) \cap {s \in Servers : Usable(s)}) >= K
Shrunk == (<>[](usable = 1 /\ EnoughPrimary /\ \A r \in Ranges : LiveData(r) # {}))
          => <>[](\A r \in Ranges : owners[r] \subseteq Reg(primary))

=============================================================================
