---------------------------- MODULE Reconciler ----------------------------
(* A first specification of the reconciler core described in design/dd-reconciler.md: observed state, desired state, and the
   controller steps that move one toward the other, under server failures, data distributor crashes and arbitrary policy changes.

   Observed state (persisted, one transaction per step): owners[r] is the replica set recorded for range r; target[r] is the
   persisted move record, empty when there is none. Desired state: want[r] is what the policy proposes for r; it may be any set of
   servers, valid or not. The DD's memory is running[r]: whether this DD incarnation is driving r's persisted move; a crash loses it.
   Storage: has[s][r] means server s holds the range's data; a server that has failed (up[s] = FALSE) is unusable but its recorded
   ownership stays until a move replaces it.

   Steps. Start(r) records a move to the proposed set after the core validates it (a valid set has K servers, all up) and the budget
   allows. The destination fetches (Fetch), a storage-side step that needs a live copy. Finish(r) makes the target the owner set once
   every target server is up and has the data, and only then drops the replicas that are not wanted. Cancel(r) abandons a move whose
   target has lost a server. ReplanMove(r) replaces a valid persisted move when the policy now wants a different valid set. After a crash, AdoptMove(r) re-adopts a persisted move. Repair(r) is the policy's eventual correction
   when its proposal is no longer valid.

   The policy is a nondeterministic choice: Propose(r, T) sets any set T. The safety invariants must hold for every such choice;
   that is the claim to check. Configuration switches turn off one safeguard at a time (see README.md) to show that each check bites.

   Exclusion. An operator can exclude a server (Exclude); the core never chooses an excluded server as a destination, so the policy's
   proposals for the ranges on it become invalid and the controller moves them off. The progress measure Pot counts replicas recorded
   on failed servers (weighted first) and on excluded servers; controller steps never raise it, only failures and exclusions do.
   Done(s) is the completion proof: no range lists s as an owner or a move target, and s holds no data. When the controller has
   work left but no step it can take, BlockReason says why.

   Invariants: DataAvailable (some live server holds each range's data), OwnersHaveData (every recorded owner holds it), FloorHeld
   (a range keeps at least K recorded replicas), BudgetHeld, QuietWhenConverged (a converged range has no enabled controller step,
   the idempotence requirement), DoneMeansEmpty, NoSilentStall. Action property PotentialOnlyRisesByEnvironment. Liveness:
   EventuallyConverged and ExclusionSettles (an excluded server ends up Done, or there are too few servers left to hold K replicas),
   under weak fairness of the controller steps, once the bounded environment (failures, crashes, proposals, exclusions) is exhausted.

   Not modelled: a second, stale DD (the lock that fences it); several replicas per transaction chunk; data written during a move;
   the queue's priorities; budgets per server; more than one range sharing a server's capacity; locality; storage-side failure
   detection delay. Failures are bounded so that, with K = 2 and MaxFailures = 1, at most one replica of a range is lost between
   repairs: the model assumes that bound, and Reconciler configurations with a larger one violate DataAvailable, as they must. *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Servers, Ranges,
    K,                  \* replicas per range: the durability floor
    Budget,             \* most moves in flight at once
    MaxFailures, MaxCrashes, MaxProposals, MaxExcludes,
    InitOwners,         \* [Ranges -> SUBSET Servers], each of size K
    ValidateProposals,  \* TRUE: the core refuses to start a move toward an invalid proposal
    CheckFetched,       \* TRUE: Finish needs every target server up and holding the data
    AddBeforeRemove,    \* TRUE: replicas are added first and removed at Finish; FALSE removes first
    Adopt,              \* TRUE: a restarted DD re-adopts persisted moves; FALSE leaves them with no driver
    RecheckExcluded,    \* TRUE: a move whose target was excluded is cancelled and is not finished
    PolicyRepairs,      \* TRUE: a policy corrects an invalid proposal; FALSE: it never does
    ReportBlocked,      \* TRUE: a stalled controller reports why in BlockReason
    Replan              \* TRUE: a valid persisted move is replaced when the policy now wants a different valid set

ASSUME K \in Nat /\ K >= 1 /\ K <= Cardinality(Servers)
ASSUME \A r \in Ranges : InitOwners[r] \subseteq Servers /\ Cardinality(InitOwners[r]) = K

VARIABLES up, has, owners, target, running, want, excluded, failures, crashes, proposals, excludes
vars == <<up, has, owners, target, running, want, excluded, failures, crashes, proposals, excludes>>

UpSet == {s \in Servers : up[s]}
ExcludedSet == {s \in Servers : excluded[s]}
Valid(T) == T \subseteq UpSet /\ T \cap ExcludedSet = {} /\ Cardinality(T) = K
LiveData(r) == {s \in Servers : up[s] /\ has[s][r]}
Moving(r) == target[r] # {}
Active == {r \in Ranges : Moving(r)}

CanAdopt(r) == Adopt /\ Moving(r) /\ ~running[r]
CanRepair(r) == PolicyRepairs /\ ~Valid(want[r]) /\ \E T \in SUBSET Servers : Valid(T)
CanFetch(s, r) == s \in target[r] /\ up[s] /\ ~has[s][r] /\ LiveData(r) # {}

\* has' with the data of range r removed from the servers in `gone`.
Cleared(r, gone) == [s \in Servers |-> [q \in Ranges |-> IF q = r /\ s \in gone THEN FALSE ELSE has[s][q]]]

TypeOK ==
    /\ up \in [Servers -> BOOLEAN]
    /\ has \in [Servers -> [Ranges -> BOOLEAN]]
    /\ owners \in [Ranges -> SUBSET Servers]
    /\ target \in [Ranges -> SUBSET Servers]
    /\ running \in [Ranges -> BOOLEAN]
    /\ want \in [Ranges -> SUBSET Servers]
    /\ excluded \in [Servers -> BOOLEAN]
    /\ failures \in Nat /\ crashes \in Nat /\ proposals \in Nat /\ excludes \in Nat

Init ==
    /\ up = [s \in Servers |-> TRUE]
    /\ has = [s \in Servers |-> [r \in Ranges |-> s \in InitOwners[r]]]
    /\ owners = InitOwners
    /\ target = [r \in Ranges |-> {}]
    /\ running = [r \in Ranges |-> FALSE]
    /\ want = InitOwners
    /\ excluded = [s \in Servers |-> FALSE]
    /\ failures = 0 /\ crashes = 0 /\ proposals = 0 /\ excludes = 0

\* ---- The environment ----

Fail(s) ==
    /\ up[s] /\ failures < MaxFailures
    /\ up' = [up EXCEPT ![s] = FALSE]
    /\ failures' = failures + 1
    /\ UNCHANGED <<has, owners, target, running, want, crashes, proposals, excluded, excludes>>

Crash ==
    /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1
    /\ running' = [r \in Ranges |-> FALSE]
    /\ UNCHANGED <<up, has, owners, target, want, failures, proposals, excluded, excludes>>

Propose(r, T) ==
    /\ proposals < MaxProposals /\ T # want[r]
    /\ want' = [want EXCEPT ![r] = T]
    /\ proposals' = proposals + 1
    /\ UNCHANGED <<up, has, owners, target, running, failures, crashes, excluded, excludes>>

Exclude(s) ==
    /\ ~excluded[s] /\ excludes < MaxExcludes
    /\ excluded' = [excluded EXCEPT ![s] = TRUE]
    /\ excludes' = excludes + 1
    /\ UNCHANGED <<up, has, owners, target, running, want, failures, crashes, proposals>>

\* ---- The storage side ----

Fetch(s, r) ==
    /\ CanFetch(s, r)
    /\ has' = [has EXCEPT ![s][r] = TRUE]
    /\ UNCHANGED <<up, owners, target, running, want, failures, crashes, proposals, excluded, excludes>>

\* ---- The controller ----

CanStart(r) ==
    /\ ~Moving(r) /\ want[r] # owners[r]
    /\ (ValidateProposals => Valid(want[r]))
    /\ Cardinality(Active) < Budget

Start(r) ==
    /\ CanStart(r)
    /\ target' = [target EXCEPT ![r] = want[r]]
    /\ running' = [running EXCEPT ![r] = TRUE]
    /\ IF AddBeforeRemove
       THEN UNCHANGED <<owners, has>>
       ELSE /\ owners' = [owners EXCEPT ![r] = owners[r] \cap want[r]]
            /\ has' = Cleared(r, owners[r] \ want[r])
    /\ UNCHANGED <<up, want, failures, crashes, proposals, excluded, excludes>>

CanFinish(r) ==
    /\ Moving(r) /\ running[r]
    /\ (CheckFetched => \A s \in target[r] : up[s] /\ has[s][r])
    /\ (RecheckExcluded => target[r] \cap ExcludedSet = {})

Finish(r) ==
    /\ CanFinish(r)
    /\ owners' = [owners EXCEPT ![r] = target[r]]
    /\ has' = Cleared(r, owners[r] \ target[r])
    /\ target' = [target EXCEPT ![r] = {}]
    /\ running' = [running EXCEPT ![r] = FALSE]
    /\ UNCHANGED <<up, want, failures, crashes, proposals, excluded, excludes>>

CanCancel(r) ==
    /\ Moving(r) /\ running[r]
    /\ \/ ~(target[r] \subseteq UpSet)
       \/ RecheckExcluded /\ target[r] \cap ExcludedSet # {}

Cancel(r) ==
    /\ CanCancel(r)
    /\ has' = Cleared(r, target[r] \ owners[r])
    /\ target' = [target EXCEPT ![r] = {}]
    /\ running' = [running EXCEPT ![r] = FALSE]
    /\ UNCHANGED <<up, owners, want, failures, crashes, proposals, excluded, excludes>>

CanReplan(r) == Replan /\ Moving(r) /\ want[r] # target[r] /\ Valid(want[r])

\* The move's record is dropped and the data fetched toward the old target is discarded; owners are untouched.
ReplanMove(r) ==
    /\ CanReplan(r)
    /\ has' = Cleared(r, target[r] \ owners[r])
    /\ target' = [target EXCEPT ![r] = {}]
    /\ running' = [running EXCEPT ![r] = FALSE]
    /\ UNCHANGED <<up, owners, want, failures, crashes, proposals, excluded, excludes>>

AdoptMove(r) ==
    /\ CanAdopt(r)
    /\ running' = [running EXCEPT ![r] = TRUE]
    /\ UNCHANGED <<up, has, owners, target, want, failures, crashes, proposals, excluded, excludes>>

\* The policy's eventual correction: when its proposal is no longer valid it proposes a valid one.
Repair(r) ==
    /\ CanRepair(r)
    /\ \E T \in SUBSET Servers : Valid(T) /\ want' = [want EXCEPT ![r] = T]
    /\ UNCHANGED <<up, has, owners, target, running, failures, crashes, proposals, excluded, excludes>>

Next ==
    \/ \E s \in Servers : Fail(s)
    \/ \E s \in Servers : Exclude(s)
    \/ Crash
    \/ \E r \in Ranges, T \in SUBSET Servers : Propose(r, T)
    \/ \E s \in Servers, r \in Ranges : Fetch(s, r)
    \/ \E r \in Ranges : Start(r) \/ Finish(r) \/ Cancel(r) \/ ReplanMove(r) \/ AdoptMove(r) \/ Repair(r)

Fairness ==
    /\ WF_vars(\E r \in Ranges : Start(r))
    /\ WF_vars(\E r \in Ranges : Finish(r))
    /\ WF_vars(\E r \in Ranges : Cancel(r))
    /\ WF_vars(\E r \in Ranges : ReplanMove(r))
    /\ WF_vars(\E r \in Ranges : AdoptMove(r))
    /\ WF_vars(\E r \in Ranges : Repair(r))
    /\ WF_vars(\E s \in Servers, r \in Ranges : Fetch(s, r))

Spec == Init /\ [][Next]_vars /\ Fairness

\* ---- Properties ----

DataAvailable == \A r \in Ranges : LiveData(r) # {}
OwnersHaveData == \A r \in Ranges : \A s \in owners[r] : has[s][r]
FloorHeld == \A r \in Ranges : Cardinality(owners[r]) >= K
BudgetHeld == Cardinality(Active) <= Budget

NotEnoughServers == Cardinality(UpSet \ ExcludedSet) < K

Converged == \A r \in Ranges : owners[r] = want[r] /\ ~Moving(r) /\ Valid(want[r])

QuietWhenConverged ==
    \A r \in Ranges :
        (owners[r] = want[r] /\ ~Moving(r) /\ Valid(want[r])) => ~CanStart(r) /\ ~CanFinish(r) /\ ~CanCancel(r)

EventuallyConverged == <>[]Converged \/ <>[]NotEnoughServers

\* ---- Exclusion progress ----

RECURSIVE SumOver(_, _)
SumOver(S, f) == IF S = {} THEN 0 ELSE LET x == CHOOSE y \in S : TRUE IN f[x] + SumOver(S \ {x}, f)

\* Replicas recorded on failed servers count 100 times a replica on an excluded server: under-replication first.
Pot == 100 * SumOver(Ranges, [r \in Ranges |-> Cardinality(owners[r] \ UpSet)])
       + SumOver(Ranges, [r \in Ranges |-> Cardinality(owners[r] \cap ExcludedSet)])

\* The completion proof for an exclusion: nothing is assigned to s and it holds no data.
Done(s) == (\A r \in Ranges : s \notin owners[r] /\ s \notin target[r]) /\ (\A r \in Ranges : ~has[s][r])

BlockReason ==
    IF ~ReportBlocked THEN "none"
    ELSE IF NotEnoughServers THEN "NotEnoughServers"
    ELSE IF \E r \in Ranges : ~Valid(want[r]) THEN "ProposalInvalid"
    ELSE "none"

Stuck ==
    /\ \A r \in Ranges : ~CanStart(r) /\ ~CanFinish(r) /\ ~CanCancel(r) /\ ~CanReplan(r) /\ ~CanAdopt(r) /\ ~CanRepair(r)
    /\ \A s \in Servers, r \in Ranges : ~CanFetch(s, r)

\* A controller with work left and nothing it can do says why.
NoSilentStall == ((\E s \in Servers : excluded[s] /\ ~Done(s)) /\ Stuck) => BlockReason # "none"

\* A reachability witness, not a property: a configuration that lists it as an invariant is expected to fail.
NoReplanEnabled == \A r \in Ranges : ~CanReplan(r)

DoneMeansEmpty == \A s \in Servers : (excluded[s] /\ \A r \in Ranges : s \notin owners[r] /\ s \notin target[r]) => \A r \in Ranges : ~has[s][r]

\* Only a failure or an exclusion may raise the progress measure; a controller step never does.
PotentialOnlyRisesByEnvironment == [][Pot' > Pot => \E s \in Servers : Fail(s) \/ Exclude(s)]_vars

ExclusionSettles == \A s \in Servers : excluded[s] ~> (Done(s) \/ NotEnoughServers)

=============================================================================
