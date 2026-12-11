---------------------------- MODULE Fencing ----------------------------
(* A stale data distributor and the lock that fences it, against the reconciler core in Reconciler.tla (same placement model,
   without exclusions).

   DD generations 1..MaxGens run as separate processes. A new generation takes the persisted lock (Takeover) without stopping the old
   one, which stays alive as a zombie until it dies. Each generation keeps in memory a plan per range: the move it believes it is
   driving (a target set and the identity of the persisted move record). Start reads only persisted state, so a stale generation
   cannot start a bad move; Finish and Cancel act on the generation's plan, which can be stale: the move it planned may have been
   finished, cancelled and replaced by the new generation since.

   Two safeguards can each be switched off. Fence: every controller transaction checks, atomically with its write, that the
   generation still holds the lock (the real check reads the lock key in the same transaction as the write). MatchMove: Finish and
   Cancel require the persisted move record to still be the one the plan was made for (the real check compares the data-move id).
   Real code has both; the model asks what each is worth alone, and what happens with neither.

   Harm is counted in `stale`: a Finish or Cancel committed while the persisted move record is not the one the plan was made for.
   That overwrites or deletes a newer generation's move. A zombie that finishes the very move the owner is driving is a duplicate,
   not harm.

   Safety invariants as in Reconciler (DataAvailable, OwnersHaveData, FloorHeld, BudgetHeld) plus NoStaleWrites. Liveness:
   EventuallyConverged, assuming some generation ends up holding the lock and staying alive.

   Not modelled: a lock held by a generation that does not know it lost it between reading and committing (the check and the write are
   one atomic step here); other lock users (the cluster can take the lock too); data-move ids that are reused; storage-side effects of
   a stale generation's requests; exclusions and the queue. Move ids are distinct by construction, bounded by MaxMoves. *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Servers, Ranges, K, Budget,
    MaxGens,            \* DD generations that can ever exist
    MaxDeaths, MaxFailures, MaxProposals,
    MaxMoves,           \* moves that can ever be started (bounds the move ids)
    InitOwners,
    Fence,              \* TRUE: controller steps need to hold the lock
    MatchMove           \* TRUE: Finish and Cancel need the persisted move to be the one planned

ASSUME K \in Nat /\ K >= 1 /\ K <= Cardinality(Servers)
ASSUME \A r \in Ranges : InitOwners[r] \subseteq Servers /\ Cardinality(InitOwners[r]) = K

Gens == 1..MaxGens

VARIABLES up, has, owners, target, mid, want, lock, gens, alive, pt, pid, failures, deaths, proposals, starts, stale
vars == <<up, has, owners, target, mid, want, lock, gens, alive, pt, pid, failures, deaths, proposals, starts, stale>>

UpSet == {s \in Servers : up[s]}
Valid(T) == T \subseteq UpSet /\ Cardinality(T) = K
LiveData(r) == {s \in Servers : up[s] /\ has[s][r]}
Moving(r) == target[r] # {}
Active == {r \in Ranges : Moving(r)}
Cleared(r, gone) == [s \in Servers |-> [q \in Ranges |-> IF q = r /\ s \in gone THEN FALSE ELSE has[s][q]]]
Holds(g) == ~Fence \/ lock = g
Planned(g, r) == pt[g][r] # {}
Current(g, r) == Moving(r) /\ mid[r] = pid[g][r]

TypeOK ==
    /\ up \in [Servers -> BOOLEAN]
    /\ has \in [Servers -> [Ranges -> BOOLEAN]]
    /\ owners \in [Ranges -> SUBSET Servers]
    /\ target \in [Ranges -> SUBSET Servers]
    /\ mid \in [Ranges -> 0..MaxMoves]
    /\ want \in [Ranges -> SUBSET Servers]
    /\ lock \in Gens /\ gens \in Gens
    /\ alive \in [Gens -> BOOLEAN]
    /\ pt \in [Gens -> [Ranges -> SUBSET Servers]]
    /\ pid \in [Gens -> [Ranges -> 0..MaxMoves]]
    /\ failures \in Nat /\ deaths \in Nat /\ proposals \in Nat /\ starts \in 0..MaxMoves /\ stale \in Nat

Init ==
    /\ up = [s \in Servers |-> TRUE]
    /\ has = [s \in Servers |-> [r \in Ranges |-> s \in InitOwners[r]]]
    /\ owners = InitOwners
    /\ target = [r \in Ranges |-> {}]
    /\ mid = [r \in Ranges |-> 0]
    /\ want = InitOwners
    /\ lock = 1 /\ gens = 1
    /\ alive = [g \in Gens |-> g = 1]
    /\ pt = [g \in Gens |-> [r \in Ranges |-> {}]]
    /\ pid = [g \in Gens |-> [r \in Ranges |-> 0]]
    /\ failures = 0 /\ deaths = 0 /\ proposals = 0 /\ starts = 0 /\ stale = 0

\* ---- The environment ----

Fail(s) ==
    /\ up[s] /\ failures < MaxFailures
    /\ up' = [up EXCEPT ![s] = FALSE]
    /\ failures' = failures + 1
    /\ UNCHANGED <<has, owners, target, mid, want, lock, gens, alive, pt, pid, deaths, proposals, starts, stale>>

Die(g) ==
    /\ alive[g] /\ deaths < MaxDeaths
    /\ alive' = [alive EXCEPT ![g] = FALSE]
    /\ pt' = [pt EXCEPT ![g] = [r \in Ranges |-> {}]]
    /\ deaths' = deaths + 1
    /\ UNCHANGED <<up, has, owners, target, mid, want, lock, gens, pid, failures, proposals, starts, stale>>

Propose(r, T) ==
    /\ proposals < MaxProposals /\ T # want[r]
    /\ want' = [want EXCEPT ![r] = T]
    /\ proposals' = proposals + 1
    /\ UNCHANGED <<up, has, owners, target, mid, lock, gens, alive, pt, pid, failures, deaths, starts, stale>>

CanRepair(r) == ~Valid(want[r]) /\ \E T \in SUBSET Servers : Valid(T)

Repair(r) ==
    /\ CanRepair(r)
    /\ \E T \in SUBSET Servers : Valid(T) /\ want' = [want EXCEPT ![r] = T]
    /\ UNCHANGED <<up, has, owners, target, mid, lock, gens, alive, pt, pid, failures, deaths, proposals, starts, stale>>

Fetch(s, r) ==
    /\ s \in target[r] /\ up[s] /\ ~has[s][r] /\ LiveData(r) # {}
    /\ has' = [has EXCEPT ![s][r] = TRUE]
    /\ UNCHANGED <<up, owners, target, mid, want, lock, gens, alive, pt, pid, failures, deaths, proposals, starts, stale>>

\* A new generation takes the lock; the old one is not stopped.
Takeover ==
    /\ gens < MaxGens
    /\ gens' = gens + 1 /\ lock' = gens + 1
    /\ alive' = [alive EXCEPT ![gens + 1] = TRUE]
    /\ UNCHANGED <<up, has, owners, target, mid, want, pt, pid, failures, deaths, proposals, starts, stale>>

TakeoverNeeded == ~alive[lock] /\ Takeover

\* ---- The controller, per generation ----

CanStart(g, r) ==
    /\ alive[g] /\ Holds(g)
    /\ starts < MaxMoves
    /\ ~Moving(r) /\ want[r] # owners[r] /\ Valid(want[r])
    /\ Cardinality(Active) < Budget

Start(g, r) ==
    /\ CanStart(g, r)
    /\ target' = [target EXCEPT ![r] = want[r]]
    /\ mid' = [mid EXCEPT ![r] = starts + 1]
    /\ starts' = starts + 1
    /\ pt' = [pt EXCEPT ![g][r] = want[r]]
    /\ pid' = [pid EXCEPT ![g][r] = starts + 1]
    /\ UNCHANGED <<up, has, owners, want, lock, gens, alive, failures, deaths, proposals, stale>>

CanAdopt(g, r) == alive[g] /\ Holds(g) /\ Moving(r) /\ ~Planned(g, r)

Adopt(g, r) ==
    /\ CanAdopt(g, r)
    /\ pt' = [pt EXCEPT ![g][r] = target[r]]
    /\ pid' = [pid EXCEPT ![g][r] = mid[r]]
    /\ UNCHANGED <<up, has, owners, target, mid, want, lock, gens, alive, failures, deaths, proposals, starts, stale>>

CanFinish(g, r) ==
    /\ alive[g] /\ Holds(g) /\ Planned(g, r)
    /\ (MatchMove => Current(g, r))
    /\ \A s \in pt[g][r] : up[s] /\ has[s][r]

Finish(g, r) ==
    /\ CanFinish(g, r)
    /\ owners' = [owners EXCEPT ![r] = pt[g][r]]
    /\ has' = Cleared(r, owners[r] \ pt[g][r])
    /\ target' = [target EXCEPT ![r] = {}]
    /\ pt' = [pt EXCEPT ![g][r] = {}]
    /\ stale' = IF Current(g, r) THEN stale ELSE stale + 1
    /\ UNCHANGED <<up, mid, want, lock, gens, alive, pid, failures, deaths, proposals, starts>>

CanCancel(g, r) ==
    /\ alive[g] /\ Holds(g) /\ Planned(g, r)
    /\ ~(pt[g][r] \subseteq UpSet)
    /\ (MatchMove => Current(g, r))

Cancel(g, r) ==
    /\ CanCancel(g, r)
    /\ has' = Cleared(r, pt[g][r] \ owners[r])
    /\ target' = [target EXCEPT ![r] = {}]
    /\ pt' = [pt EXCEPT ![g][r] = {}]
    /\ stale' = IF Current(g, r) THEN stale ELSE stale + 1
    /\ UNCHANGED <<up, owners, mid, want, lock, gens, alive, pid, failures, deaths, proposals, starts>>

\* A generation that finds its planned move gone from the persisted state drops the plan.
CanForget(g, r) == alive[g] /\ MatchMove /\ Planned(g, r) /\ ~Current(g, r)

Forget(g, r) ==
    /\ CanForget(g, r)
    /\ pt' = [pt EXCEPT ![g][r] = {}]
    /\ UNCHANGED <<up, has, owners, target, mid, want, lock, gens, alive, pid, failures, deaths, proposals, starts, stale>>

Next ==
    \/ \E s \in Servers : Fail(s)
    \/ \E g \in Gens : Die(g)
    \/ Takeover
    \/ \E r \in Ranges, T \in SUBSET Servers : Propose(r, T)
    \/ \E r \in Ranges : Repair(r)
    \/ \E s \in Servers, r \in Ranges : Fetch(s, r)
    \/ \E g \in Gens, r \in Ranges : Start(g, r) \/ Adopt(g, r) \/ Finish(g, r) \/ Cancel(g, r) \/ Forget(g, r)

Fairness ==
    /\ WF_vars(TakeoverNeeded)
    /\ WF_vars(\E r \in Ranges : Repair(r))
    /\ WF_vars(\E s \in Servers, r \in Ranges : Fetch(s, r))
    /\ WF_vars(\E g \in Gens, r \in Ranges : Start(g, r))
    /\ WF_vars(\E g \in Gens, r \in Ranges : Adopt(g, r))
    /\ WF_vars(\E g \in Gens, r \in Ranges : Finish(g, r))
    /\ WF_vars(\E g \in Gens, r \in Ranges : Cancel(g, r))
    /\ WF_vars(\E g \in Gens, r \in Ranges : Forget(g, r))

Spec == Init /\ [][Next]_vars /\ Fairness

\* ---- Properties ----

DataAvailable == \A r \in Ranges : LiveData(r) # {}
OwnersHaveData == \A r \in Ranges : \A s \in owners[r] : has[s][r]
FloorHeld == \A r \in Ranges : Cardinality(owners[r]) >= K
BudgetHeld == Cardinality(Active) <= Budget
NoStaleWrites == stale = 0

Converged == \A r \in Ranges : owners[r] = want[r] /\ ~Moving(r) /\ Valid(want[r])
TooFewServers == Cardinality(UpSet) < K

EventuallyConverged == (<>[]alive[lock]) => (<>[]Converged \/ <>[]TooFewServers)

=============================================================================
