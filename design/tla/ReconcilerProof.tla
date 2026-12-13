---------------------------- MODULE ReconcilerProof ----------------------------
(* Machine-checked proof (TLAPS) that Reconciler.tla's safety invariants hold in every reachable state, for all bounds, with the
   safeguards on (ValidateProposals, CheckFetched, AddBeforeRemove) and fewer failures than replicas. TLC checks only the bounds in each
   configuration; this proof covers every number of servers and ranges, every K and every budget.

   Proved: Inv is inductive; Inv implies TypeOK, OwnersHaveData, FloorHeld, BudgetHeld and DataAvailable.
   Not proved: the liveness properties, the exclusion-progress properties, and the behaviour with a safeguard off (TLC's negative
   controls show those fail). RecheckExcluded, Adopt, Replan, PolicyRepairs and ReportBlocked are left free: the proof holds for each value. *)
EXTENDS Reconciler, FiniteSetTheorems, TLAPS

ASSUME Finite == IsFiniteSet(Servers) /\ IsFiniteSet(Ranges)
ASSUME Sizes == K \in Nat /\ K >= 1 /\ Budget \in Nat /\ MaxFailures \in Nat /\ MaxFailures < K
ASSUME Seeds == /\ InitOwners \in [Ranges -> SUBSET Servers]
               /\ \A r \in Ranges : Cardinality(InitOwners[r]) = K
ASSUME Maxes == MaxCrashes \in Nat /\ MaxExcludes \in Nat /\ MaxProposals \in Nat
ASSUME Safeguards == ValidateProposals = TRUE /\ CheckFetched = TRUE /\ AddBeforeRemove = TRUE

Inv ==
    /\ TypeOK
    /\ OwnersHaveData
    /\ FloorHeld
    /\ BudgetHeld
    /\ \A r \in Ranges : Moving(r) => Cardinality(target[r]) = K
    /\ Cardinality(Servers \ UpSet) = failures
    /\ failures <= MaxFailures

LEMMA InitInv == Init => Inv
<1> SUFFICES ASSUME Init PROVE Inv OBVIOUS
<1>1. TypeOK
  BY Seeds DEF Init, TypeOK
<1>2. OwnersHaveData
  BY Seeds DEF Init, OwnersHaveData
<1>3. FloorHeld
  BY Sizes, Seeds DEF Init, FloorHeld
<1>4. BudgetHeld
  <2>1. Active = {}
    BY DEF Init, Active, Moving
  <2>2. Cardinality({}) = 0
    BY FS_EmptySet
  <2> QED BY <2>1, <2>2, Sizes DEF BudgetHeld
<1>5. \A r \in Ranges : Moving(r) => Cardinality(target[r]) = K
  BY DEF Init, Moving
<1>6. Cardinality(Servers \ UpSet) = failures
  <2>1. Servers \ UpSet = {}
    BY DEF Init, UpSet
  <2> QED BY <2>1, FS_EmptySet, Finite DEF Init
<1>7. failures <= MaxFailures
  BY Sizes DEF Init
<1> QED BY <1>1, <1>2, <1>3, <1>4, <1>5, <1>6, <1>7 DEF Inv

\* Facts about the sets involved, used by several steps.
LEMMA ActiveSubset ==
    ASSUME Inv, NEW r \in Ranges, target' = [target EXCEPT ![r] = {}]
    PROVE  BudgetHeld'
<1>1. Active' \subseteq Active
  BY DEF Active, Moving, Inv, TypeOK
<1>2. IsFiniteSet(Active) /\ Cardinality(Active') <= Cardinality(Active)
  BY <1>1, Finite, FS_Subset DEF Active, Inv, TypeOK
<1>3. IsFiniteSet(Active') /\ Cardinality(Active') <= Cardinality(Active)
  BY <1>1, <1>2, Finite, FS_Subset DEF Active
<1>4. Cardinality(Active') \in Nat /\ Cardinality(Active) \in Nat
  BY <1>2, <1>3, FS_CardinalityType DEF Active
<1> QED BY <1>3, <1>4, Sizes DEF Inv, BudgetHeld

LEMMA FailStep ==
    ASSUME Inv, NEW s \in Servers, Fail(s)
    PROVE  Inv'
<1>1. UpSet' = UpSet \ {s}
  BY DEF Fail, UpSet, Inv, TypeOK
<1>2. Servers \ UpSet' = (Servers \ UpSet) \cup {s}
  BY <1>1 DEF UpSet, Fail
<1>3. IsFiniteSet(Servers \ UpSet)
  BY Finite, FS_Subset
<1>4. s \notin Servers \ UpSet
  BY DEF Fail, UpSet
<1>5. Cardinality(Servers \ UpSet') = failures + 1
  BY <1>2, <1>3, <1>4, FS_AddElement DEF Inv
<1> QED
  BY <1>5, Sizes DEF Inv, Fail, TypeOK, OwnersHaveData, FloorHeld, BudgetHeld, Moving, Active, UpSet

LEMMA StartStep ==
    ASSUME Inv, NEW r \in Ranges, Start(r)
    PROVE  Inv'
<1>1. ~Moving(r) /\ Cardinality(Active) < Budget /\ Valid(want[r])
  BY Safeguards DEF Start, CanStart
<1>2. target' = [target EXCEPT ![r] = want[r]] /\ UNCHANGED <<owners, has, up, failures>>
  BY Safeguards DEF Start
<1>3. want[r] \subseteq Servers /\ Cardinality(want[r]) = K
  BY <1>1 DEF Valid, UpSet
<1>4. want[r] # {}
  <2>1. IsFiniteSet(want[r])
    BY <1>3, Finite, FS_Subset
  <2> QED BY <2>1, <1>3, FS_EmptySet, Sizes
<1>5. \A q \in Ranges : target'[q] = IF q = r THEN want[r] ELSE target[q]
  BY <1>2 DEF Inv, TypeOK
<1>6. Active' = Active \cup {r}
  BY <1>4, <1>5 DEF Active, Moving
<1>7. r \notin Active
  BY <1>1 DEF Active
<1>8. IsFiniteSet(Active)
  BY Finite, FS_Subset DEF Active
<1>9. Cardinality(Active') = Cardinality(Active) + 1
  BY <1>6, <1>7, <1>8, FS_AddElement
<1>10. TypeOK'
  BY <1>2, <1>3 DEF Start, Inv, TypeOK
<1>11. BudgetHeld'
  BY <1>1, <1>9, <1>8, FS_CardinalityType, Sizes DEF BudgetHeld
<1>12. \A q \in Ranges : Moving(q)' => Cardinality(target'[q]) = K
  BY <1>3, <1>5 DEF Inv, Moving
<1>13. UpSet' = UpSet
  BY <1>2 DEF UpSet
<1> QED
  BY <1>2, <1>10, <1>11, <1>12, <1>13 DEF Inv, Start, OwnersHaveData, FloorHeld

LEMMA FinishStep ==
    ASSUME Inv, NEW r \in Ranges, Finish(r)
    PROVE  Inv'
<1>1. Moving(r) /\ \A s \in target[r] : up[s] /\ has[s][r]
  BY Safeguards DEF Finish, CanFinish
<1>2. BudgetHeld'
  BY ActiveSubset DEF Finish
<1>3. TypeOK'
  BY DEF Finish, Inv, TypeOK, Cleared
<1>4. OwnersHaveData'
  <2> SUFFICES ASSUME NEW q \in Ranges, NEW s \in owners'[q] PROVE has'[s][q]
    BY DEF OwnersHaveData
  <2>1. owners'[q] = IF q = r THEN target[r] ELSE owners[q]
    BY DEF Finish, Inv, TypeOK
  <2>2. s \in Servers
    BY <2>1 DEF Inv, TypeOK
  <2> QED BY <1>1, <2>1, <2>2 DEF Finish, Cleared, Inv, OwnersHaveData
<1>5. FloorHeld'
  <2> SUFFICES ASSUME NEW q \in Ranges PROVE Cardinality(owners'[q]) >= K
    BY DEF FloorHeld
  <2>1. owners'[q] = IF q = r THEN target[r] ELSE owners[q]
    BY DEF Finish, Inv, TypeOK
  <2> QED BY <1>1, <2>1, Sizes DEF Inv, FloorHeld
<1>6. \A q \in Ranges : Moving(q)' => Cardinality(target'[q]) = K
  BY DEF Finish, Inv, TypeOK, Moving
<1>7. UpSet' = UpSet
  BY DEF Finish, UpSet
<1> QED
  BY <1>2, <1>3, <1>4, <1>5, <1>6, <1>7 DEF Inv, Finish

LEMMA DropMoveStep ==
    ASSUME Inv, NEW r \in Ranges,
           has' = Cleared(r, target[r] \ owners[r]),
           target' = [target EXCEPT ![r] = {}],
           UNCHANGED <<up, owners, failures>>,
           running' \in [Ranges -> BOOLEAN],
           UNCHANGED <<want, crashes, proposals, excluded, excludes>>
    PROVE  Inv'
<1>1. BudgetHeld'
  BY ActiveSubset
<1> QED
  BY <1>1, Sizes DEF Inv, TypeOK, OwnersHaveData, FloorHeld, Moving, UpSet, Cleared

LEMMA CancelStep == ASSUME Inv, NEW r \in Ranges, Cancel(r) PROVE Inv'
BY DropMoveStep DEF Cancel, Inv, TypeOK

LEMMA ReplanStep == ASSUME Inv, NEW r \in Ranges, ReplanMove(r) PROVE Inv'
BY DropMoveStep DEF ReplanMove, Inv, TypeOK

LEMMA FetchStep ==
    ASSUME Inv, NEW s \in Servers, NEW r \in Ranges, Fetch(s, r)
    PROVE  Inv'
BY Sizes DEF Inv, Fetch, TypeOK, OwnersHaveData, FloorHeld, BudgetHeld, Moving, Active, UpSet

LEMMA QuietStep ==
    ASSUME Inv,
           UNCHANGED <<up, has, owners, target, failures>>,
           running' \in [Ranges -> BOOLEAN],
           want' \in [Ranges -> SUBSET Servers],
           excluded' \in [Servers -> BOOLEAN],
           crashes' \in Nat, proposals' \in Nat, excludes' \in Nat
    PROVE  Inv'
BY DEF Inv, TypeOK, OwnersHaveData, FloorHeld, BudgetHeld, Moving, Active, UpSet

LEMMA StepInv == Inv /\ [Next]_vars => Inv'
<1> SUFFICES ASSUME Inv, [Next]_vars PROVE Inv' OBVIOUS
<1>1. CASE UNCHANGED vars
  BY <1>1 DEF Inv, vars, TypeOK, OwnersHaveData, FloorHeld, BudgetHeld, Moving, Active, UpSet
<1>2. CASE Next
  <2>1. CASE \E s \in Servers : Fail(s)  BY <2>1, FailStep
  <2>2. CASE \E s \in Servers : Exclude(s)
    <3>1. PICK s \in Servers : Exclude(s)  BY <2>2
    <3> QED BY <3>1, QuietStep DEF Exclude, Inv, TypeOK
  <2>3. CASE Crash
    BY <2>3, QuietStep DEF Crash, Inv, TypeOK
  <2>4. CASE \E r \in Ranges, T \in SUBSET Servers : Propose(r, T)
    <3>1. PICK r \in Ranges, T \in SUBSET Servers : Propose(r, T)  BY <2>4
    <3> QED BY <3>1, QuietStep DEF Propose, Inv, TypeOK
  <2>5. CASE \E s \in Servers, r \in Ranges : Fetch(s, r)
    <3>1. PICK s \in Servers, r \in Ranges : Fetch(s, r)  BY <2>5
    <3> QED BY <3>1, FetchStep
  <2>6. CASE \E r \in Ranges : Start(r) \/ Finish(r) \/ Cancel(r) \/ ReplanMove(r) \/ AdoptMove(r) \/ Repair(r)
    <3>1. PICK r \in Ranges : Start(r) \/ Finish(r) \/ Cancel(r) \/ ReplanMove(r) \/ AdoptMove(r) \/ Repair(r)  BY <2>6
    <3>2. CASE Start(r)  BY <3>2, StartStep
    <3>3. CASE Finish(r)  BY <3>3, FinishStep
    <3>4. CASE Cancel(r)  BY <3>4, CancelStep
    <3>5. CASE ReplanMove(r)  BY <3>5, ReplanStep
    <3>6. CASE AdoptMove(r)  BY <3>6, QuietStep DEF AdoptMove, Inv, TypeOK
    <3>7. CASE Repair(r)
      <4>1. PICK T \in SUBSET Servers : Valid(T) /\ want' = [want EXCEPT ![r] = T]  BY <3>7 DEF Repair
      <4> QED BY <3>7, <4>1, QuietStep DEF Repair, Inv, TypeOK
    <3> QED BY <3>1, <3>2, <3>3, <3>4, <3>5, <3>6, <3>7
  <2> QED BY <1>2, <2>1, <2>2, <2>3, <2>4, <2>5, <2>6 DEF Next
<1> QED BY <1>1, <1>2

THEOREM Safe == Spec => []Inv
<1>1. Init => Inv  BY InitInv
<1>2. Inv /\ [Next]_vars => Inv'  BY StepInv
<1> QED BY <1>1, <1>2, PTL DEF Spec

LEMMA AvailableFromInv == Inv => DataAvailable
<1> SUFFICES ASSUME Inv, NEW r \in Ranges PROVE LiveData(r) # {}
  BY DEF DataAvailable
<1>1. IsFiniteSet(Servers \ UpSet)
  BY Finite, FS_Subset
<1>2. SUFFICES ASSUME LiveData(r) = {} PROVE FALSE  OBVIOUS
<1>3. owners[r] \subseteq Servers \ UpSet
  BY <1>2 DEF Inv, TypeOK, OwnersHaveData, LiveData, UpSet
<1>4. IsFiniteSet(owners[r]) /\ Cardinality(owners[r]) <= Cardinality(Servers \ UpSet)
  BY <1>1, <1>3, FS_Subset
<1>5. Cardinality(Servers \ UpSet) \in Nat /\ Cardinality(owners[r]) \in Nat
  BY <1>1, <1>4, FS_CardinalityType
<1> QED
  BY <1>4, <1>5, Sizes DEF Inv, FloorHeld

THEOREM Safety == Spec => [](TypeOK /\ OwnersHaveData /\ FloorHeld /\ BudgetHeld /\ DataAvailable)
<1>1. Inv => TypeOK /\ OwnersHaveData /\ FloorHeld /\ BudgetHeld /\ DataAvailable
  BY AvailableFromInv DEF Inv
<1> QED BY Safe, <1>1, PTL

\* ---- A liveness proof (WF1) ----
(* Once the bounded environment is used up (no more failures, exclusions or crashes), a range whose move is ready to finish stops
   moving. The proof uses weak fairness of Finish(r) for that one range: stronger than the specification's fairness, which is on
   "some range's Finish" and does not force a particular range's. Convergence of the whole system (EventuallyConverged) is not
   proved here. *)

Quiet == failures = MaxFailures /\ crashes = MaxCrashes /\ excludes = MaxExcludes

LEMMA ReadyStep ==
    ASSUME Inv, NEW r \in Ranges, Quiet, CanFinish(r), [Next]_vars
    PROVE  (Quiet /\ CanFinish(r))' \/ ~Moving(r)'
<1>1. CASE UNCHANGED vars
  BY <1>1 DEF Quiet, CanFinish, Moving, vars, UpSet, ExcludedSet
<1>2. CASE Next
  <2>1. CASE \E s \in Servers : Fail(s)
    BY <2>1, Sizes, Maxes DEF Quiet, Fail
  <2>2. CASE \E s \in Servers : Exclude(s)
    BY <2>2, Sizes, Maxes DEF Quiet, Exclude
  <2>3. CASE Crash
    BY <2>3, Sizes, Maxes DEF Quiet, Crash
  <2>4. CASE \E q \in Ranges, T \in SUBSET Servers : Propose(q, T)
    BY <2>4 DEF Quiet, CanFinish, Moving, Propose, UpSet, ExcludedSet
  <2>5. CASE \E s \in Servers, q \in Ranges : Fetch(s, q)
    <3>1. PICK s \in Servers, q \in Ranges : Fetch(s, q)  BY <2>5
    <3> QED BY <3>1, Inv DEF Quiet, CanFinish, Moving, Fetch, UpSet, ExcludedSet, Inv, TypeOK
  <2>6. CASE \E q \in Ranges : Start(q) \/ Finish(q) \/ Cancel(q) \/ ReplanMove(q) \/ AdoptMove(q) \/ Repair(q)
    <3>1. PICK q \in Ranges : Start(q) \/ Finish(q) \/ Cancel(q) \/ ReplanMove(q) \/ AdoptMove(q) \/ Repair(q)  BY <2>6
    <3>2. CASE Start(q)
      BY <3>2, Safeguards, Inv DEF Quiet, CanFinish, Moving, Start, CanStart, UpSet, ExcludedSet, Inv, TypeOK
    <3>3. CASE Finish(q)
      <4>1. CASE q = r
        BY <4>1, <3>3, Inv DEF Finish, Moving, Inv, TypeOK
      <4>2. CASE q # r
        BY <4>2, <3>3, Inv DEF Quiet, CanFinish, Moving, Finish, Cleared, UpSet, ExcludedSet, Inv, TypeOK
      <4> QED BY <4>1, <4>2
    <3>4. CASE Cancel(q)
      <4>1. CASE q = r
        BY <4>1, <3>4, Safeguards, Inv DEF CanFinish, CanCancel, Cancel, UpSet, ExcludedSet, Inv, TypeOK
      <4>2. CASE q # r
        BY <4>2, <3>4, Inv DEF Quiet, CanFinish, Moving, Cancel, Cleared, UpSet, ExcludedSet, Inv, TypeOK
      <4> QED BY <4>1, <4>2
    <3>5. CASE ReplanMove(q)
      <4>1. CASE q = r
        BY <4>1, <3>5, Inv DEF ReplanMove, Moving, Inv, TypeOK
      <4>2. CASE q # r
        BY <4>2, <3>5, Inv DEF Quiet, CanFinish, Moving, ReplanMove, Cleared, UpSet, ExcludedSet, Inv, TypeOK
      <4> QED BY <4>1, <4>2
    <3>6. CASE AdoptMove(q)
      BY <3>6, Inv DEF Quiet, CanFinish, Moving, AdoptMove, CanAdopt, UpSet, ExcludedSet, Inv, TypeOK
    <3>7. CASE Repair(q)
      BY <3>7 DEF Quiet, CanFinish, Moving, Repair, UpSet, ExcludedSet
    <3> QED BY <3>1, <3>2, <3>3, <3>4, <3>5, <3>6, <3>7
  <2> QED BY <1>2, <2>1, <2>2, <2>3, <2>4, <2>5, <2>6 DEF Next
<1> QED BY <1>1, <1>2

LEMMA ReadyEnabled ==
    ASSUME Inv, NEW r \in Ranges, Quiet, CanFinish(r)
    PROVE  ENABLED <<Finish(r)>>_vars
BY ExpandENABLED, Inv DEF Finish, CanFinish, Moving, vars, Cleared, Inv, TypeOK

ReadyPre(r) == Quiet /\ CanFinish(r) /\ Inv

(* The three premises of the WF1 rule for P = ReadyPre(r), Q = ~Moving(r), A = Finish(r). With them, the rule
   [][Next]_vars /\ WF_vars(Finish(r)) => (ReadyPre(r) ~> ~Moving(r)) gives the leads-to; this version of TLAPS does not apply the
   temporal rules, so the last step is the paper rule, not a machine-checked one. *)
THEOREM FinishLivePremises ==
    ASSUME NEW r \in Ranges
    PROVE  /\ ReadyPre(r) /\ [Next]_vars => ReadyPre(r)' \/ (~Moving(r))'
           /\ ReadyPre(r) /\ <<Next /\ Finish(r)>>_vars => (~Moving(r))'
           /\ ReadyPre(r) => ENABLED <<Finish(r)>>_vars
<1>1. ReadyPre(r) /\ [Next]_vars => ReadyPre(r)' \/ (~Moving(r))'
  BY ReadyStep, StepInv DEF ReadyPre
<1>2. ReadyPre(r) /\ <<Next /\ Finish(r)>>_vars => (~Moving(r))'
  BY DEF ReadyPre, Finish, Moving, Inv, TypeOK
<1>3. ReadyPre(r) => ENABLED <<Finish(r)>>_vars
  BY ReadyEnabled DEF ReadyPre
<1> QED BY <1>1, <1>2, <1>3

=============================================================================
