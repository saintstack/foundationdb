---------------------------- MODULE Placement ----------------------------
(***************************************************************************)
(* The Placement controller of design/dd-reconciler.md: which team each    *)
(* range should have, and which move to start next.                        *)
(*                                                                         *)
(* Reconciler.tla leaves placement arbitrary (Propose may choose any set)   *)
(* and shows the move protocol is safe for every choice. This module says   *)
(* what a good choice is. A move is one step to start and one to finish     *)
(* (Reconciler.tla has the fetch, the data and the crashes); servers fail   *)
(* or are excluded; ranges never split.                                     *)
(*                                                                         *)
(* Policy: K replicas, each on a server that is up and not excluded, in     *)
(* distinct zones. Placement starts at most Budget moves at once, repair     *)
(* before rebalance and the range with the fewest valid replicas first; a   *)
(* repair keeps every owner that is still valid; a rebalance moves one       *)
(* replica from a server to one holding at least Gap fewer ranges.          *)
(* Switches turn off one rule at a time to show it is needed:               *)
(*   Locality      the zone rule is part of the policy                       *)
(*   RiskOrder     repair first, fewest valid replicas first                 *)
(*   MinimalRepair a repair keeps the valid owners                           *)
(*   Gap           2 makes every rebalance lower the spread; 1 allows a move *)
(*                 between servers whose counts differ by one, which undoes *)
(*                 itself                                                   *)
(*   LoadView      with Budget > 1, rebalance must count moves in flight:    *)
(*                 two moves decided from committed counts both pick the    *)
(*                 same light server, overshoot, and are undone for ever    *)
(* Not modelled: bytes or load instead of range counts, server capacity,     *)
(* more than one locality level, policies that differ per range, a          *)
(* rebalance that also fixes locality, the budget ledger (PartitionBudget).  *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Servers, Ranges,
    Zone,             \* [Servers -> zones]
    K, Budget,
    InitOwners,       \* [Ranges -> SUBSET Servers]: K servers in distinct zones
    MaxFailures, MaxExcludes,
    Locality, RiskOrder, MinimalRepair,
    Gap,
    LoadView          \* what rebalance counts: "committed" owners; "inbound" also each target (as today's in-flight
                      \* bytes to a team); "projected" each moving range at its target only

VARIABLES owners, target, up, excluded, failures, excludes
vars == <<owners, target, up, excluded, failures, excludes>>

ValidSet == {s \in Servers : up[s] /\ ~excluded[s]}
ZonesDistinct(T) == \A a, b \in T : a # b => Zone[a] # Zone[b]
PolicyOK(T) == Cardinality(T) = K /\ T \subseteq ValidSet /\ (Locality => ZonesDistinct(T))
Feasible == \E T \in SUBSET Servers : Cardinality(T) = K /\ T \subseteq ValidSet /\ ZonesDistinct(T)

Moving(r) == target[r] # {}
Active == {r \in Ranges : Moving(r)}
ValidCount(r) == Cardinality(owners[r] \cap ValidSet)
NeedsRepair(r) == ~PolicyOK(owners[r])
Waiting == {r \in Ranges : NeedsRepair(r) /\ ~Moving(r)}
Load(s) == Cardinality({r \in Ranges : s \in owners[r]})
Planned(r) == IF Moving(r) THEN target[r] ELSE owners[r]
BalanceLoad(s) == CASE LoadView = "projected" -> Cardinality({r \in Ranges : s \in Planned(r)})
                    [] LoadView = "inbound"   -> Cardinality({r \in Ranges : s \in owners[r] \cup target[r]})
                    [] OTHER                  -> Load(s)

TypeOK ==
    /\ owners \in [Ranges -> SUBSET Servers]
    /\ target \in [Ranges -> SUBSET Servers]
    /\ up \in [Servers -> BOOLEAN] /\ excluded \in [Servers -> BOOLEAN]
    /\ failures \in Nat /\ excludes \in Nat

Init ==
    /\ owners = InitOwners
    /\ target = [r \in Ranges |-> {}]
    /\ up = [s \in Servers |-> TRUE]
    /\ excluded = [s \in Servers |-> FALSE]
    /\ failures = 0 /\ excludes = 0

\* ---- environment ----

Fail(s) ==
    /\ up[s] /\ failures < MaxFailures
    /\ up' = [up EXCEPT ![s] = FALSE]
    /\ failures' = failures + 1
    /\ UNCHANGED <<owners, target, excluded, excludes>>

Exclude(s) ==
    /\ ~excluded[s] /\ excludes < MaxExcludes
    /\ excluded' = [excluded EXCEPT ![s] = TRUE]
    /\ excludes' = excludes + 1
    /\ UNCHANGED <<owners, target, up, failures>>

\* ---- placement ----

StartRepair(r, T) ==
    /\ r \in Waiting
    /\ Cardinality(Active) < Budget
    /\ PolicyOK(T)
    /\ (MinimalRepair => owners[r] \cap ValidSet \subseteq T)
    /\ (RiskOrder => \A q \in Waiting : ValidCount(r) <= ValidCount(q))
    /\ target' = [target EXCEPT ![r] = T]
    /\ UNCHANGED <<owners, up, excluded, failures, excludes>>

\* Move one replica of r from a to b.
StartBalance(r, a, b) ==
    /\ ~Moving(r) /\ PolicyOK(owners[r])
    /\ (RiskOrder => Waiting = {})
    /\ Cardinality(Active) < Budget
    /\ a \in owners[r] /\ b \notin owners[r]
    /\ BalanceLoad(a) >= BalanceLoad(b) + Gap
    /\ PolicyOK((owners[r] \ {a}) \cup {b})
    /\ target' = [target EXCEPT ![r] = (owners[r] \ {a}) \cup {b}]
    /\ UNCHANGED <<owners, up, excluded, failures, excludes>>

Finish(r) ==
    /\ Moving(r) /\ target[r] \subseteq ValidSet
    /\ owners' = [owners EXCEPT ![r] = target[r]]
    /\ target' = [target EXCEPT ![r] = {}]
    /\ UNCHANGED <<up, excluded, failures, excludes>>

Cancel(r) ==
    /\ Moving(r) /\ ~(target[r] \subseteq ValidSet)
    /\ target' = [target EXCEPT ![r] = {}]
    /\ UNCHANGED <<owners, up, excluded, failures, excludes>>

Next ==
    \/ \E s \in Servers : Fail(s) \/ Exclude(s)
    \/ \E r \in Ranges, T \in SUBSET Servers : StartRepair(r, T)
    \/ \E r \in Ranges, a, b \in Servers : StartBalance(r, a, b)
    \/ \E r \in Ranges : Finish(r) \/ Cancel(r)

Spec == Init /\ [][Next]_vars
        /\ WF_vars(\E r \in Ranges, T \in SUBSET Servers : StartRepair(r, T))
        /\ WF_vars(\E r \in Ranges, a, b \in Servers : StartBalance(r, a, b))
        /\ (\A r \in Ranges : WF_vars(Finish(r)) /\ WF_vars(Cancel(r)))

\* ---- properties ----

\* Teams span zones, whatever the planner was told: the zone rule is the real constraint.
TeamsSpanZones == \A r \in Ranges : ZonesDistinct(owners[r]) /\ ZonesDistinct(target[r])
FloorRecorded == \A r \in Ranges : Cardinality(owners[r]) = K

Started(r) == ~Moving(r) /\ Moving(r)'

\* While any range waits for repair, the move started is a repair of a range with the fewest valid replicas.
RiskFirst == [][\A r \in Ranges : Started(r) =>
                 \A q \in Waiting \ {r} : r \in Waiting /\ ValidCount(r) <= ValidCount(q)]_vars

\* A repair does not move replicas that are still valid.
RepairKeepsValid == [][\A r \in Ranges : (Started(r) /\ NeedsRepair(r)) => owners[r] \cap ValidSet \subseteq target'[r]]_vars

\* Every range meets the policy in the end, unless too few servers are left to meet it.
EventuallyValid == <>[](\A r \in Ranges : PolicyOK(owners[r]) /\ ZonesDistinct(owners[r])) \/ <>[]~Feasible

\* Rebalance stops: no move runs for ever after.
EventuallyQuiet == <>[](\A r \in Ranges : ~Moving(r))
=============================================================================
