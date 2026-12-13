---------------------------- MODULE ShardMove ----------------------------
(* The shard-encoded move: startMoveShards and finishMoveShards (MoveKeys.cpp) with their data-move record, the queue's cancel,
   the row-limited cleanup, and recovery at DD start. Keyspace atoms 1..N; a chunk is one atom, so a move over several atoms has
   partial states.

   Persisted, per atom: src, dest (a move's destination, empty when none) and did (the id of the move that wrote dest, 0 when none).
   One data-move record at a time: ph in {none, Prepare, Running, Deleting}, the move's id, the range it covers so far [lo, hi], and
   dset, the union of the destinations written so far.

   Start (StartChunk), one transaction per atom: write dest and did on the atom and extend the record: Prepare, and Running on the last
   atom. A destination that is not in the server list stops the step for good (move_to_removed_server in the code: the call retries).
   Finish (FinishChunk), one transaction per atom, uncapped: it waits until every destination server is up and holds the atom's data,
   re-verifies that the record is Running, has the move's id, and that the atom's dest equals the record's dset, then makes dest the
   replica set and advances the record, clearing it on the last atom.

   The queue: QueueCancel kills a move (a new overlapping relocation, or a destination team that is unhealthy) and asks for cleanup;
   CleanStep clears the move's atoms one at a time (the code's cleanup works in row-limited passes) and rewrites the record as Deleting
   in between, then clears it. A DD crash loses the job and the pending cleanup; Recover then adopts a valid Prepare or Running record,
   cleans up a Deleting one, and cancels an invalid one.

   Switches. QueueCancelsUnhealthy: the queue cancels a move whose destination is not healthy (the code does, for the shard-encoded
   format). RecoverCleansDeleting: recovery finishes the cleanup of a Deleting record. RetryChangesDest: a retried start may use a
   different destination under the same move id. The queue's retry loop does reuse the move id and choose a new team
   (DDRelocationQueue.cpp, MoveKeysParams built from rd.dataMoveId); but a destination written by an earlier chunk can become unlisted
   only through failed-server removal, which restarts the DD and sends the move through recovery, so this case looks unreachable in
   one DD generation (not proved).

   Invariants: SrcHasData, FloorHeld, DataAvailable, RecordCoversDest (an atom with a move id belongs to that move's record range) and
   DestCovered (a persisted dest belongs to the running job, a pending cleanup, or a recovery in progress). Liveness: EventuallyClean.

   Not modelled: two records at once and conflicting destination ids; the bulk-load task state in the record; multi-pass chunks inside
   one atom; the original format; the lock check (a lock loss is a crash here); checkpoints. *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Servers, N, K, InitSrc,
    MaxIds, MaxFailures, MaxCrashes, MaxCancels, MaxRemovals,
    QueueCancelsUnhealthy, RecoverCleansDeleting, RetryChangesDest

Atoms == 1..N
ASSUME N >= 2 /\ K >= 1 /\ K <= Cardinality(Servers) /\ MaxFailures < K
ASSUME InitSrc \in [Atoms -> SUBSET Servers] /\ \A a \in Atoms : Cardinality(InitSrc[a]) = K

VARIABLES up, listed, has, src, dest, did, rec, jph, jid, jlo, jhi, jD, jat, cpend, recovering,
          nextId, crashes, failures, cancels, removals
vars == <<up, listed, has, src, dest, did, rec, jph, jid, jlo, jhi, jD, jat, cpend, recovering,
          nextId, crashes, failures, cancels, removals>>

NoRec == [ph |-> "none", id |-> 0, lo |-> 1, hi |-> 0, dset |-> {}]
UsableSet == {s \in Servers : up[s] /\ listed[s]}
LiveData(a) == {s \in Servers : up[s] /\ has[s][a]}
Idle == jph = "idle"
Clear(a, gone) == [s \in Servers |-> [q \in Atoms |-> IF q = a /\ s \in gone THEN FALSE ELSE has[s][q]]]
JobIdle == /\ jph' = "idle" /\ jid' = 0 /\ jlo' = 1 /\ jhi' = 1 /\ jD' = {} /\ jat' = 1

TypeOK ==
    /\ up \in [Servers -> BOOLEAN] /\ listed \in [Servers -> BOOLEAN]
    /\ has \in [Servers -> [Atoms -> BOOLEAN]]
    /\ src \in [Atoms -> SUBSET Servers] /\ dest \in [Atoms -> SUBSET Servers] /\ did \in [Atoms -> 0..MaxIds]
    /\ rec \in [ph: {"none", "Prepare", "Running", "Deleting"}, id: 0..MaxIds, lo: 1..(N + 1), hi: 0..N, dset: SUBSET Servers]
    /\ jph \in {"idle", "start", "finish"} /\ jD \subseteq Servers /\ cpend \in 0..MaxIds
    /\ recovering \in BOOLEAN
    /\ nextId \in 1..(MaxIds + 1) /\ crashes \in Nat /\ failures \in Nat /\ cancels \in Nat /\ removals \in Nat

Init ==
    /\ up = [s \in Servers |-> TRUE] /\ listed = [s \in Servers |-> TRUE]
    /\ has = [s \in Servers |-> [a \in Atoms |-> s \in InitSrc[a]]]
    /\ src = InitSrc /\ dest = [a \in Atoms |-> {}] /\ did = [a \in Atoms |-> 0] /\ rec = NoRec
    /\ jph = "idle" /\ jid = 0 /\ jlo = 1 /\ jhi = 1 /\ jD = {} /\ jat = 1
    /\ cpend = 0 /\ recovering = FALSE
    /\ nextId = 1 /\ crashes = 0 /\ failures = 0 /\ cancels = 0 /\ removals = 0

\* ---- The environment ----

Fail(s) ==
    /\ up[s] /\ failures < MaxFailures
    /\ up' = [up EXCEPT ![s] = FALSE] /\ failures' = failures + 1
    /\ UNCHANGED <<listed, has, src, dest, did, rec, jph, jid, jlo, jhi, jD, jat, cpend, recovering, nextId, crashes, cancels, removals>>

\* A server leaves the server list only when it owns nothing.
RemoveServer(s) ==
    /\ listed[s] /\ removals < MaxRemovals /\ \A a \in Atoms : s \notin src[a] /\ s \notin dest[a]
    /\ listed' = [listed EXCEPT ![s] = FALSE] /\ removals' = removals + 1
    /\ has' = [t \in Servers |-> [a \in Atoms |-> IF t = s THEN FALSE ELSE has[t][a]]]
    /\ UNCHANGED <<up, src, dest, did, rec, jph, jid, jlo, jhi, jD, jat, cpend, recovering, nextId, crashes, failures, cancels>>

Crash ==
    /\ crashes < MaxCrashes
    /\ JobIdle /\ cpend' = 0 /\ recovering' = TRUE /\ crashes' = crashes + 1
    /\ UNCHANGED <<up, listed, has, src, dest, did, rec, nextId, failures, cancels, removals>>

\* ---- The queue and the move ----

NewJob(lo, hi, D) ==
    /\ Idle /\ rec.ph = "none" /\ ~recovering /\ cpend = 0 /\ nextId <= MaxIds
    /\ lo \in Atoms /\ hi \in Atoms /\ lo <= hi /\ D \subseteq UsableSet /\ Cardinality(D) = K
    /\ jph' = "start" /\ jid' = nextId /\ jlo' = lo /\ jhi' = hi /\ jD' = D /\ jat' = lo
    /\ nextId' = nextId + 1
    /\ UNCHANGED <<up, listed, has, src, dest, did, rec, cpend, recovering, crashes, failures, cancels, removals>>

CanStartChunk == jph = "start" /\ jat <= jhi /\ jD \subseteq {s \in Servers : listed[s]}

StartChunk ==
    /\ CanStartChunk
    /\ dest' = [dest EXCEPT ![jat] = jD]
    /\ did' = [did EXCEPT ![jat] = jid]
    /\ has' = Clear(jat, dest[jat] \ src[jat])
    /\ rec' = [ph |-> IF jat = jhi THEN "Running" ELSE "Prepare", id |-> jid, lo |-> jlo, hi |-> jat,
               dset |-> IF rec.id = jid /\ rec.ph # "none" THEN rec.dset \cup jD ELSE jD]
    /\ IF jat = jhi THEN /\ jph' = "finish" /\ jat' = jlo ELSE /\ jph' = jph /\ jat' = jat + 1
    /\ UNCHANGED <<up, listed, src, jid, jlo, jhi, jD, cpend, recovering, nextId, crashes, failures, cancels, removals>>

\* A retried start under the same move id may pick another destination.
Redirect(D2) ==
    /\ RetryChangesDest /\ jph = "start" /\ D2 \subseteq UsableSet /\ Cardinality(D2) = K /\ D2 # jD
    /\ jD' = D2
    /\ UNCHANGED <<up, listed, has, src, dest, did, rec, jph, jid, jlo, jhi, jat, cpend, recovering, nextId, crashes, failures, cancels, removals>>

CanFetch(s, a) == s \in dest[a] /\ listed[s] /\ up[s] /\ ~has[s][a] /\ LiveData(a) # {}

Fetch(s, a) ==
    /\ CanFetch(s, a)
    /\ has' = [has EXCEPT ![s][a] = TRUE]
    /\ UNCHANGED <<up, listed, src, dest, did, rec, jph, jid, jlo, jhi, jD, jat, cpend, recovering, nextId, crashes, failures, cancels, removals>>

CanFinishChunk ==
    /\ jph = "finish"
    /\ \A s \in jD : up[s] /\ has[s][jat]
    /\ rec.ph = "Running" /\ rec.id = jid /\ did[jat] = jid /\ dest[jat] = rec.dset

FinishChunk ==
    /\ CanFinishChunk
    /\ src' = [src EXCEPT ![jat] = jD] /\ dest' = [dest EXCEPT ![jat] = {}] /\ did' = [did EXCEPT ![jat] = 0]
    /\ has' = Clear(jat, src[jat] \ jD)
    /\ rec' = IF jat = jhi THEN NoRec ELSE [rec EXCEPT !.lo = jat + 1]
    /\ IF jat = jhi THEN JobIdle ELSE /\ jph' = jph /\ jid' = jid /\ jlo' = jlo /\ jhi' = jhi /\ jD' = jD /\ jat' = jat + 1
    /\ UNCHANGED <<up, listed, cpend, recovering, nextId, crashes, failures, cancels, removals>>

CanQueueCancelHealth == QueueCancelsUnhealthy /\ ~Idle /\ ~(jD \subseteq UsableSet)
CanQueueCancelOverlap == ~Idle /\ cancels < MaxCancels

QueueCancel ==
    /\ CanQueueCancelHealth \/ CanQueueCancelOverlap
    /\ cancels' = IF CanQueueCancelHealth THEN cancels ELSE cancels + 1
    /\ cpend' = jid /\ JobIdle
    /\ UNCHANGED <<up, listed, has, src, dest, did, rec, recovering, nextId, crashes, failures, removals>>

\* Cleanup works in passes: one atom per pass here. A partial pass rewrites the record as Deleting.
CanClean == cpend # 0

CleanStep ==
    /\ CanClean
    /\ LET A == {a \in Atoms : did[a] = cpend}
       IN IF A = {}
          THEN /\ rec' = NoRec /\ cpend' = 0 /\ UNCHANGED <<dest, did, has>>
          ELSE LET a == CHOOSE x \in A : \A y \in A : x <= y
               IN /\ dest' = [dest EXCEPT ![a] = {}] /\ did' = [did EXCEPT ![a] = 0]
                  /\ has' = Clear(a, dest[a] \ src[a])
                  /\ IF A \ {a} = {} THEN /\ rec' = NoRec /\ cpend' = 0
                                     ELSE /\ rec' = [rec EXCEPT !.ph = "Deleting"] /\ cpend' = cpend
    /\ UNCHANGED <<up, listed, src, jph, jid, jlo, jhi, jD, jat, recovering, nextId, crashes, failures, cancels, removals>>

\* ---- Recovery at DD start ----

ValidRec == /\ rec.ph \in {"Prepare", "Running"}
            /\ \A a \in rec.lo..rec.hi : did[a] = rec.id /\ dest[a] # {}

RecoverAdopt ==
    /\ recovering /\ ValidRec
    /\ rec' = [rec EXCEPT !.ph = "Running"]
    /\ jph' = "finish" /\ jid' = rec.id /\ jlo' = rec.lo /\ jhi' = rec.hi /\ jD' = rec.dset /\ jat' = rec.lo
    /\ recovering' = FALSE
    /\ UNCHANGED <<up, listed, has, src, dest, did, cpend, nextId, crashes, failures, cancels, removals>>

RecoverCancelInvalid ==
    /\ recovering /\ rec.ph \in {"Prepare", "Running"} /\ ~ValidRec
    /\ rec' = [rec EXCEPT !.ph = "Deleting"] /\ cpend' = rec.id /\ recovering' = FALSE
    /\ UNCHANGED <<up, listed, has, src, dest, did, jph, jid, jlo, jhi, jD, jat, nextId, crashes, failures, cancels, removals>>

RecoverClean ==
    /\ recovering /\ rec.ph = "Deleting" /\ RecoverCleansDeleting
    /\ cpend' = rec.id /\ recovering' = FALSE
    /\ UNCHANGED <<up, listed, has, src, dest, did, rec, jph, jid, jlo, jhi, jD, jat, nextId, crashes, failures, cancels, removals>>

\* Nothing to resume: a Deleting record is left alone if cleaning it up is switched off, and a dest with no record is only logged.
RecoverNothing ==
    /\ recovering /\ (rec.ph = "none" \/ (rec.ph = "Deleting" /\ ~RecoverCleansDeleting))
    /\ recovering' = FALSE
    /\ UNCHANGED <<up, listed, has, src, dest, did, rec, jph, jid, jlo, jhi, jD, jat, cpend, nextId, crashes, failures, cancels, removals>>

Next ==
    \/ \E s \in Servers : Fail(s) \/ RemoveServer(s)
    \/ Crash
    \/ \E lo \in Atoms, hi \in Atoms, D \in SUBSET Servers : NewJob(lo, hi, D)
    \/ StartChunk \/ FinishChunk \/ QueueCancel \/ CleanStep
    \/ \E D2 \in SUBSET Servers : Redirect(D2)
    \/ \E s \in Servers, a \in Atoms : Fetch(s, a)
    \/ RecoverAdopt \/ RecoverCancelInvalid \/ RecoverClean \/ RecoverNothing

Fairness ==
    /\ WF_vars(StartChunk) /\ WF_vars(FinishChunk) /\ WF_vars(CleanStep)
    /\ WF_vars(\E s \in Servers, a \in Atoms : Fetch(s, a))
    /\ WF_vars(QueueCancel /\ CanQueueCancelHealth)
    /\ WF_vars(RecoverAdopt) /\ WF_vars(RecoverCancelInvalid) /\ WF_vars(RecoverClean) /\ WF_vars(RecoverNothing)

Spec == Init /\ [][Next]_vars /\ Fairness

\* ---- Properties ----

SrcHasData == \A a \in Atoms : \A s \in src[a] : has[s][a]
FloorHeld == \A a \in Atoms : Cardinality(src[a]) >= K
DataAvailable == \A a \in Atoms : LiveData(a) # {}
RecordCoversDest == \A a \in Atoms : did[a] # 0 => (rec.ph # "none" /\ rec.id = did[a] /\ rec.lo <= a /\ a <= rec.hi)
DestCovered == \A a \in Atoms : dest[a] # {} => ((~Idle /\ jid = did[a]) \/ cpend = did[a] \/ recovering)

Clean == Idle /\ rec.ph = "none" /\ cpend = 0 /\ ~recovering /\ \A a \in Atoms : dest[a] = {} /\ did[a] = 0
EventuallyClean == <>[]Clean

=============================================================================
