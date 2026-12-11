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
   target has lost a server. After a crash, AdoptMove(r) re-adopts a persisted move. Repair(r) is the policy's eventual correction
   when its proposal is no longer valid.

   The policy is a nondeterministic choice: Propose(r, T) sets any set T. The safety invariants must hold for every such choice;
   that is the claim to check. Configuration switches turn off one safeguard at a time (see README.md) to show that each check bites.

   Invariants: DataAvailable (some live server holds each range's data), OwnersHaveData (every recorded owner holds it), FloorHeld
   (a range keeps at least K recorded replicas), BudgetHeld, QuietWhenConverged (a converged range has no enabled controller step,
   the idempotence requirement). Liveness: EventuallyConverged, under weak fairness of the controller steps, once the bounded
   environment (failures, crashes, proposals) is exhausted.

   Not modelled: a second, stale DD (the lock that fences it); several replicas per transaction chunk; data written during a move;
   the queue's priorities; budgets per server; more than one range sharing a server's capacity; locality; storage-side failure
   detection delay. Failures are bounded so that, with K = 2 and MaxFailures = 1, at most one replica of a range is lost between
   repairs: the model assumes that bound, and Reconciler configurations with a larger one violate DataAvailable, as they must. *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Servers, Ranges,
    K,                  \* replicas per range: the durability floor
    Budget,             \* most moves in flight at once
    MaxFailures, MaxCrashes, MaxProposals,
    InitOwners,         \* [Ranges -> SUBSET Servers], each of size K
    ValidateProposals,  \* TRUE: the core refuses to start a move toward an invalid proposal
    CheckFetched,       \* TRUE: Finish needs every target server up and holding the data
    AddBeforeRemove,    \* TRUE: replicas are added first and removed at Finish; FALSE removes first
    Adopt               \* TRUE: a restarted DD re-adopts persisted moves; FALSE leaves them with no driver

ASSUME K \in Nat /\ K >= 1 /\ K <= Cardinality(Servers)
ASSUME \A r \in Ranges : InitOwners[r] \subseteq Servers /\ Cardinality(InitOwners[r]) = K

VARIABLES up, has, owners, target, running, want, failures, crashes, proposals
vars == <<up, has, owners, target, running, want, failures, crashes, proposals>>

UpSet == {s \in Servers : up[s]}
Valid(T) == T \subseteq UpSet /\ Cardinality(T) = K
LiveData(r) == {s \in Servers : up[s] /\ has[s][r]}
Moving(r) == target[r] # {}
Active == {r \in Ranges : Moving(r)}

\* has' with the data of range r removed from the servers in `gone`.
Cleared(r, gone) == [s \in Servers |-> [q \in Ranges |-> IF q = r /\ s \in gone THEN FALSE ELSE has[s][q]]]

TypeOK ==
    /\ up \in [Servers -> BOOLEAN]
    /\ has \in [Servers -> [Ranges -> BOOLEAN]]
    /\ owners \in [Ranges -> SUBSET Servers]
    /\ target \in [Ranges -> SUBSET Servers]
    /\ running \in [Ranges -> BOOLEAN]
    /\ want \in [Ranges -> SUBSET Servers]
    /\ failures \in Nat /\ crashes \in Nat /\ proposals \in Nat

Init ==
    /\ up = [s \in Servers |-> TRUE]
    /\ has = [s \in Servers |-> [r \in Ranges |-> s \in InitOwners[r]]]
    /\ owners = InitOwners
    /\ target = [r \in Ranges |-> {}]
    /\ running = [r \in Ranges |-> FALSE]
    /\ want = InitOwners
    /\ failures = 0 /\ crashes = 0 /\ proposals = 0

\* ---- The environment ----

Fail(s) ==
    /\ up[s] /\ failures < MaxFailures
    /\ up' = [up EXCEPT ![s] = FALSE]
    /\ failures' = failures + 1
    /\ UNCHANGED <<has, owners, target, running, want, crashes, proposals>>

Crash ==
    /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1
    /\ running' = [r \in Ranges |-> FALSE]
    /\ UNCHANGED <<up, has, owners, target, want, failures, proposals>>

Propose(r, T) ==
    /\ proposals < MaxProposals /\ T # want[r]
    /\ want' = [want EXCEPT ![r] = T]
    /\ proposals' = proposals + 1
    /\ UNCHANGED <<up, has, owners, target, running, failures, crashes>>

\* ---- The storage side ----

Fetch(s, r) ==
    /\ s \in target[r] /\ up[s] /\ ~has[s][r] /\ LiveData(r) # {}
    /\ has' = [has EXCEPT ![s][r] = TRUE]
    /\ UNCHANGED <<up, owners, target, running, want, failures, crashes, proposals>>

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
    /\ UNCHANGED <<up, want, failures, crashes, proposals>>

CanFinish(r) ==
    /\ Moving(r) /\ running[r]
    /\ (CheckFetched => \A s \in target[r] : up[s] /\ has[s][r])

Finish(r) ==
    /\ CanFinish(r)
    /\ owners' = [owners EXCEPT ![r] = target[r]]
    /\ has' = Cleared(r, owners[r] \ target[r])
    /\ target' = [target EXCEPT ![r] = {}]
    /\ running' = [running EXCEPT ![r] = FALSE]
    /\ UNCHANGED <<up, want, failures, crashes, proposals>>

CanCancel(r) == Moving(r) /\ running[r] /\ ~(target[r] \subseteq UpSet)

Cancel(r) ==
    /\ CanCancel(r)
    /\ has' = Cleared(r, target[r] \ owners[r])
    /\ target' = [target EXCEPT ![r] = {}]
    /\ running' = [running EXCEPT ![r] = FALSE]
    /\ UNCHANGED <<up, owners, want, failures, crashes, proposals>>

AdoptMove(r) ==
    /\ Adopt /\ Moving(r) /\ ~running[r]
    /\ running' = [running EXCEPT ![r] = TRUE]
    /\ UNCHANGED <<up, has, owners, target, want, failures, crashes, proposals>>

\* The policy's eventual correction: when its proposal is no longer valid it proposes a valid one.
Repair(r) ==
    /\ ~Valid(want[r])
    /\ \E T \in SUBSET Servers : Valid(T) /\ want' = [want EXCEPT ![r] = T]
    /\ UNCHANGED <<up, has, owners, target, running, failures, crashes, proposals>>

Next ==
    \/ \E s \in Servers : Fail(s)
    \/ Crash
    \/ \E r \in Ranges, T \in SUBSET Servers : Propose(r, T)
    \/ \E s \in Servers, r \in Ranges : Fetch(s, r)
    \/ \E r \in Ranges : Start(r) \/ Finish(r) \/ Cancel(r) \/ AdoptMove(r) \/ Repair(r)

Fairness ==
    /\ WF_vars(\E r \in Ranges : Start(r))
    /\ WF_vars(\E r \in Ranges : Finish(r))
    /\ WF_vars(\E r \in Ranges : Cancel(r))
    /\ WF_vars(\E r \in Ranges : AdoptMove(r))
    /\ WF_vars(\E r \in Ranges : Repair(r))
    /\ WF_vars(\E s \in Servers, r \in Ranges : Fetch(s, r))

Spec == Init /\ [][Next]_vars /\ Fairness

\* ---- Properties ----

DataAvailable == \A r \in Ranges : LiveData(r) # {}
OwnersHaveData == \A r \in Ranges : \A s \in owners[r] : has[s][r]
FloorHeld == \A r \in Ranges : Cardinality(owners[r]) >= K
BudgetHeld == Cardinality(Active) <= Budget

Converged == \A r \in Ranges : owners[r] = want[r] /\ ~Moving(r) /\ Valid(want[r])

QuietWhenConverged ==
    \A r \in Ranges :
        (owners[r] = want[r] /\ ~Moving(r) /\ Valid(want[r])) => ~CanStart(r) /\ ~CanFinish(r) /\ ~CanCancel(r)

EventuallyConverged == <>[]Converged

=============================================================================
