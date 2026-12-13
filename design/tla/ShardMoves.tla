---------------------------- MODULE ShardMoves ----------------------------
(* Several shard-encoded moves at once, each with its own data-move record, over keyspace atoms 1..N: what split and merge need
   when the metadata is in the record-based format. A split sends one relocation per child and a merge one relocation for the whole
   run, so moves over disjoint runs run together, and a new relocation that overlaps an in-flight one supersedes it: the queue cancels
   the old move and the new one waits for the old one's cleanup (DDRelocationQueue.cpp awaits it before moving keys). ShardMove.tla
   has the same lifecycle for one record; this module adds ids.

   Per atom, persisted: src, dest, did (the id of the move that wrote dest, 0 when none). Per move id i: the record rec[i] (ph in
   {none, Prepare, Running, Deleting}, id, the range covered so far [lo, hi], dset), and the in-memory job (jph[i], jlo[i], jhi[i],
   jD[i], jat[i]). cpend is the set of ids whose cleanup is pending in memory. A crash loses jobs and cpend; recovery then handles each
   record once (rhandled is the set handled in this round): adopt a valid Prepare or Running one, clean up a Deleting one, cancel an invalid one.

   A start or finish proceeds one atom per step, as in ShardMove.tla. NewJob(i) needs every atom of its run to have no destination left
   by an earlier move, no job running on it and no cleanup pending on it: the queue's wait for the old move's cleanup.

   Switches: QueueCancelsUnhealthy and RecoverCleansDeleting as in ShardMove.tla.

   Invariants: SrcHasData, FloorHeld, DataAvailable, RecordCoversDest (an atom's move id belongs to that move's record range),
   DestCovered (a persisted dest belongs to a running job, a pending cleanup or a recovery in progress), DisjointJobs. Liveness:
   EventuallyClean. AtMostOneJob is a witness that moves do run together: expect it to fail.

   Not modelled: conflicting destination ids written by different moves (the start refuses and the DD restarts), bulk-load state,
   the original format (SplitMerge.tla), the lock, removals of servers, checkpoints. *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Servers, N, K, InitSrc, MaxIds,
    MaxFailures, MaxCrashes, MaxCancels,
    QueueCancelsUnhealthy, RecoverCleansDeleting

Atoms == 1..N
Ids == 1..MaxIds
ASSUME N >= 2 /\ K >= 1 /\ K <= Cardinality(Servers) /\ MaxFailures < K
ASSUME InitSrc \in [Atoms -> SUBSET Servers] /\ \A a \in Atoms : Cardinality(InitSrc[a]) = K

VARIABLES up, has, src, dest, did, rec, jph, jlo, jhi, jD, jat, cpend, recovering, rhandled, used, crashes, failures, cancels
vars == <<up, has, src, dest, did, rec, jph, jlo, jhi, jD, jat, cpend, recovering, rhandled, used, crashes, failures, cancels>>

NoRec == [ph |-> "none", lo |-> 1, hi |-> 0, dset |-> {}]
UpSet == {s \in Servers : up[s]}
LiveData(a) == {s \in Servers : up[s] /\ has[s][a]}
Active(i) == jph[i] # "idle"
Covers(i, a) == Active(i) /\ jlo[i] <= a /\ a <= jhi[i]
Clear(a, gone) == [s \in Servers |-> [q \in Atoms |-> IF q = a /\ s \in gone THEN FALSE ELSE has[s][q]]]
ResetJob(i) == /\ jph' = [jph EXCEPT ![i] = "idle"] /\ jlo' = [jlo EXCEPT ![i] = 1] /\ jhi' = [jhi EXCEPT ![i] = 1]
               /\ jD' = [jD EXCEPT ![i] = {}] /\ jat' = [jat EXCEPT ![i] = 1]

TypeOK ==
    /\ up \in [Servers -> BOOLEAN] /\ has \in [Servers -> [Atoms -> BOOLEAN]]
    /\ src \in [Atoms -> SUBSET Servers] /\ dest \in [Atoms -> SUBSET Servers] /\ did \in [Atoms -> 0..MaxIds]
    /\ rec \in [Ids -> [ph: {"none", "Prepare", "Running", "Deleting"}, lo: 1..(N + 1), hi: 0..N, dset: SUBSET Servers]]
    /\ jph \in [Ids -> {"idle", "start", "finish"}] /\ jD \in [Ids -> SUBSET Servers]
    /\ cpend \subseteq Ids /\ used \subseteq Ids /\ recovering \in BOOLEAN /\ rhandled \subseteq Ids
    /\ crashes \in Nat /\ failures \in Nat /\ cancels \in Nat

Init ==
    /\ up = [s \in Servers |-> TRUE] /\ has = [s \in Servers |-> [a \in Atoms |-> s \in InitSrc[a]]]
    /\ src = InitSrc /\ dest = [a \in Atoms |-> {}] /\ did = [a \in Atoms |-> 0]
    /\ rec = [i \in Ids |-> NoRec]
    /\ jph = [i \in Ids |-> "idle"] /\ jlo = [i \in Ids |-> 1] /\ jhi = [i \in Ids |-> 1] /\ jD = [i \in Ids |-> {}] /\ jat = [i \in Ids |-> 1]
    /\ cpend = {} /\ recovering = FALSE /\ rhandled = {} /\ used = {} /\ crashes = 0 /\ failures = 0 /\ cancels = 0

\* ---- The environment ----

Fail(s) ==
    /\ up[s] /\ failures < MaxFailures
    /\ up' = [up EXCEPT ![s] = FALSE] /\ failures' = failures + 1
    /\ UNCHANGED <<has, src, dest, did, rec, jph, jlo, jhi, jD, jat, cpend, recovering, rhandled, used, crashes, cancels>>

Crash ==
    /\ crashes < MaxCrashes
    /\ jph' = [i \in Ids |-> "idle"] /\ jlo' = [i \in Ids |-> 1] /\ jhi' = [i \in Ids |-> 1]
    /\ jD' = [i \in Ids |-> {}] /\ jat' = [i \in Ids |-> 1]
    /\ cpend' = {} /\ recovering' = TRUE /\ rhandled' = {} /\ crashes' = crashes + 1
    /\ UNCHANGED <<up, has, src, dest, did, rec, used, failures, cancels>>

\* ---- The queue and the moves ----

NewJob(i, lo, hi, D) ==
    /\ i \notin used /\ ~recovering
    /\ lo \in Atoms /\ hi \in Atoms /\ lo <= hi /\ D \subseteq UpSet /\ Cardinality(D) = K
    /\ \A a \in lo..hi : did[a] = 0 /\ \A j \in Ids : ~Covers(j, a)
    /\ jph' = [jph EXCEPT ![i] = "start"] /\ jlo' = [jlo EXCEPT ![i] = lo] /\ jhi' = [jhi EXCEPT ![i] = hi]
    /\ jD' = [jD EXCEPT ![i] = D] /\ jat' = [jat EXCEPT ![i] = lo] /\ used' = used \cup {i}
    /\ UNCHANGED <<up, has, src, dest, did, rec, cpend, recovering, rhandled, crashes, failures, cancels>>

CanStartChunk(i) == jph[i] = "start" /\ jat[i] <= jhi[i] /\ did[jat[i]] \in {0, i}

StartChunk(i) ==
    /\ CanStartChunk(i)
    /\ dest' = [dest EXCEPT ![jat[i]] = jD[i]] /\ did' = [did EXCEPT ![jat[i]] = i]
    /\ has' = Clear(jat[i], dest[jat[i]] \ src[jat[i]])
    /\ rec' = [rec EXCEPT ![i] = [ph |-> IF jat[i] = jhi[i] THEN "Running" ELSE "Prepare", lo |-> jlo[i], hi |-> jat[i],
                                   dset |-> IF rec[i].ph # "none" THEN rec[i].dset \cup jD[i] ELSE jD[i]]]
    /\ IF jat[i] = jhi[i]
       THEN /\ jph' = [jph EXCEPT ![i] = "finish"] /\ jat' = [jat EXCEPT ![i] = jlo[i]]
       ELSE /\ jph' = jph /\ jat' = [jat EXCEPT ![i] = jat[i] + 1]
    /\ UNCHANGED <<up, src, jlo, jhi, jD, cpend, recovering, rhandled, used, crashes, failures, cancels>>

CanFetch(s, a) == s \in dest[a] /\ up[s] /\ ~has[s][a] /\ LiveData(a) # {}

Fetch(s, a) ==
    /\ CanFetch(s, a)
    /\ has' = [has EXCEPT ![s][a] = TRUE]
    /\ UNCHANGED <<up, src, dest, did, rec, jph, jlo, jhi, jD, jat, cpend, recovering, rhandled, used, crashes, failures, cancels>>

CanFinishChunk(i) ==
    /\ jph[i] = "finish"
    /\ \A s \in jD[i] : up[s] /\ has[s][jat[i]]
    /\ rec[i].ph = "Running" /\ did[jat[i]] = i /\ dest[jat[i]] = rec[i].dset

FinishChunk(i) ==
    /\ CanFinishChunk(i)
    /\ src' = [src EXCEPT ![jat[i]] = jD[i]] /\ dest' = [dest EXCEPT ![jat[i]] = {}] /\ did' = [did EXCEPT ![jat[i]] = 0]
    /\ has' = Clear(jat[i], src[jat[i]] \ jD[i])
    /\ rec' = [rec EXCEPT ![i] = IF jat[i] = jhi[i] THEN NoRec ELSE [rec[i] EXCEPT !.lo = jat[i] + 1]]
    /\ IF jat[i] = jhi[i] THEN ResetJob(i)
       ELSE /\ jph' = jph /\ jlo' = jlo /\ jhi' = jhi /\ jD' = jD /\ jat' = [jat EXCEPT ![i] = jat[i] + 1]
    /\ UNCHANGED <<up, cpend, recovering, rhandled, used, crashes, failures, cancels>>

CanQueueCancelHealth(i) == QueueCancelsUnhealthy /\ Active(i) /\ ~(jD[i] \subseteq UpSet)
CanQueueCancelOverlap(i) == Active(i) /\ cancels < MaxCancels

QueueCancel(i) ==
    /\ CanQueueCancelHealth(i) \/ CanQueueCancelOverlap(i)
    /\ cancels' = IF CanQueueCancelHealth(i) THEN cancels ELSE cancels + 1
    /\ cpend' = cpend \cup {i} /\ ResetJob(i)
    /\ UNCHANGED <<up, has, src, dest, did, rec, recovering, rhandled, used, crashes, failures>>

CanClean(i) == i \in cpend

CleanStep(i) ==
    /\ CanClean(i)
    /\ LET A == {a \in Atoms : did[a] = i}
       IN IF A = {}
          THEN /\ rec' = [rec EXCEPT ![i] = NoRec] /\ cpend' = cpend \ {i} /\ UNCHANGED <<dest, did, has>>
          ELSE LET a == CHOOSE x \in A : \A y \in A : x <= y
               IN /\ dest' = [dest EXCEPT ![a] = {}] /\ did' = [did EXCEPT ![a] = 0]
                  /\ has' = Clear(a, dest[a] \ src[a])
                  /\ IF A \ {a} = {} THEN /\ rec' = [rec EXCEPT ![i] = NoRec] /\ cpend' = cpend \ {i}
                                     ELSE /\ rec' = [rec EXCEPT ![i].ph = "Deleting"] /\ cpend' = cpend
    /\ UNCHANGED <<up, src, jph, jlo, jhi, jD, jat, recovering, rhandled, used, crashes, failures, cancels>>

\* ---- Recovery at DD start ----

ValidRec(i) == /\ rec[i].ph \in {"Prepare", "Running"}
               /\ \A a \in rec[i].lo..rec[i].hi : did[a] = i /\ dest[a] # {}

RecoverAdopt(i) ==
    /\ recovering /\ ValidRec(i) /\ ~Active(i) /\ i \notin rhandled
    /\ rhandled' = rhandled \cup {i}
    /\ rec' = [rec EXCEPT ![i].ph = "Running"]
    /\ jph' = [jph EXCEPT ![i] = "finish"] /\ jlo' = [jlo EXCEPT ![i] = rec[i].lo] /\ jhi' = [jhi EXCEPT ![i] = rec[i].hi]
    /\ jD' = [jD EXCEPT ![i] = rec[i].dset] /\ jat' = [jat EXCEPT ![i] = rec[i].lo]
    /\ UNCHANGED <<up, has, src, dest, did, cpend, recovering, used, crashes, failures, cancels>>

RecoverCancelInvalid(i) ==
    /\ recovering /\ rec[i].ph \in {"Prepare", "Running"} /\ ~ValidRec(i) /\ i \notin rhandled
    /\ rhandled' = rhandled \cup {i}
    /\ rec' = [rec EXCEPT ![i].ph = "Deleting"] /\ cpend' = cpend \cup {i}
    /\ UNCHANGED <<up, has, src, dest, did, jph, jlo, jhi, jD, jat, recovering, used, crashes, failures, cancels>>

RecoverClean(i) ==
    /\ recovering /\ rec[i].ph = "Deleting" /\ RecoverCleansDeleting /\ i \notin rhandled
    /\ cpend' = cpend \cup {i} /\ rhandled' = rhandled \cup {i}
    /\ UNCHANGED <<up, has, src, dest, did, rec, jph, jlo, jhi, jD, jat, recovering, used, crashes, failures, cancels>>

Handled(i) == rec[i].ph = "none" \/ i \in rhandled \/ (rec[i].ph = "Deleting" /\ ~RecoverCleansDeleting)

RecoverDone ==
    /\ recovering /\ \A i \in Ids : Handled(i)
    /\ recovering' = FALSE /\ rhandled' = {}
    /\ UNCHANGED <<up, has, src, dest, did, rec, jph, jlo, jhi, jD, jat, cpend, used, crashes, failures, cancels>>

Next ==
    \/ \E s \in Servers : Fail(s)
    \/ Crash
    \/ \E i \in Ids, lo \in Atoms, hi \in Atoms, D \in SUBSET Servers : NewJob(i, lo, hi, D)
    \/ \E i \in Ids : StartChunk(i) \/ FinishChunk(i) \/ QueueCancel(i) \/ CleanStep(i)
                      \/ RecoverAdopt(i) \/ RecoverCancelInvalid(i) \/ RecoverClean(i)
    \/ \E s \in Servers, a \in Atoms : Fetch(s, a)
    \/ RecoverDone

Fairness ==
    /\ \A i \in Ids : WF_vars(StartChunk(i)) /\ WF_vars(FinishChunk(i)) /\ WF_vars(CleanStep(i))
                      /\ WF_vars(QueueCancel(i) /\ CanQueueCancelHealth(i))
                      /\ WF_vars(RecoverAdopt(i)) /\ WF_vars(RecoverCancelInvalid(i)) /\ WF_vars(RecoverClean(i))
    /\ WF_vars(\E s \in Servers, a \in Atoms : Fetch(s, a))
    /\ WF_vars(RecoverDone)

Spec == Init /\ [][Next]_vars /\ Fairness

\* ---- Properties ----

SrcHasData == \A a \in Atoms : \A s \in src[a] : has[s][a]
FloorHeld == \A a \in Atoms : Cardinality(src[a]) >= K
DataAvailable == \A a \in Atoms : LiveData(a) # {}
RecordCoversDest == \A a \in Atoms : did[a] # 0 =>
    (rec[did[a]].ph # "none" /\ rec[did[a]].lo <= a /\ a <= rec[did[a]].hi)
DestCovered == \A a \in Atoms : dest[a] # {} => (Active(did[a]) \/ did[a] \in cpend \/ recovering)
DisjointJobs == \A i, j \in Ids : i # j => \A a \in Atoms : ~(Covers(i, a) /\ Covers(j, a))
AtMostOneJob == Cardinality({i \in Ids : Active(i)}) <= 1

Clean == /\ \A i \in Ids : ~Active(i) /\ rec[i].ph = "none"
         /\ cpend = {} /\ ~recovering /\ \A a \in Atoms : dest[a] = {} /\ did[a] = 0
EventuallyClean == <>[]Clean

=============================================================================
