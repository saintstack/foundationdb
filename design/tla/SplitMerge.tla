---------------------------- MODULE SplitMerge ----------------------------
(* Split and merge of shards, as the data distributor does them today, over a keyspace cut into N atoms (the smallest pieces a
   boundary can separate).

   Persisted state, per atom: src[a], the replica set, and dest[a], the destination of a move in flight (empty when none). A shard in
   the persisted map is a run of atoms with equal (src, dest); the persisted boundaries are exactly where those values change, so there
   is no operation on persisted boundaries: they appear and disappear only as a move writes values.

   In-memory state: mb, the boundaries the shard tracker and relocation queue use. Split(i) adds a boundary and Merge(i) removes one;
   neither writes anything persistent (the tracker only defines the children and sends relocations). The queue then moves a run of atoms
   (StartJob): chunk by chunk it writes dest (StartChunk), the destination fetches, and chunk by chunk it makes the destination the
   replica set (FinishChunk). A move over a merged run may touch atoms with different replica sets, so a merge can move data.

   A DD crash loses mb and the job. On restart the in-memory boundaries are rebuilt from the persisted values, and a run with a
   persisted dest is re-queued as a new move to any destination (the original format keeps no move record); RequeueOnRecover is that
   re-queueing, and with it off, a half-started move is left behind.

   Invariants: SrcHasData, FloorHeld, DataAvailable, DestCovered (a persisted dest belongs to the running job or to a run waiting to be
   re-queued). Liveness: EventuallyClean, once operations and failures stop. MemBoundariesPersisted is a witness that in-memory
   boundaries need not be persisted: expect it to fail.

   Not modelled: one job at a time; boundaries inside a chunk; the record-based format (Reconciler.tla and the data move spec cover
   moves with records); merge's intersection-team preference; priorities and budgets; exclusions. *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Servers, N, K, InitSrc,
    MaxOps, MaxJobs, MaxCrashes, MaxFailures,
    CheckFetched,       \* TRUE: FinishChunk needs every destination server up and holding the data
    RequeueOnRecover    \* TRUE: after a crash, runs with a persisted dest are re-queued

Atoms == 1..N
Bounds == 1..(N - 1)

ASSUME N >= 2 /\ K >= 1 /\ K <= Cardinality(Servers) /\ MaxFailures < K
ASSUME InitSrc \in [Atoms -> SUBSET Servers] /\ \A a \in Atoms : Cardinality(InitSrc[a]) = K

VARIABLES up, has, src, dest, mb, ph, jlo, jhi, jD, jat, pend, ops, jobs, crashes, failures
vars == <<up, has, src, dest, mb, ph, jlo, jhi, jD, jat, pend, ops, jobs, crashes, failures>>

UpSet == {s \in Servers : up[s]}
LiveData(a) == {s \in Servers : up[s] /\ has[s][a]}
HealthyTeam(D) == D \subseteq UpSet /\ Cardinality(D) = K
Differ(i) == src[i] # src[i + 1] \/ dest[i] # dest[i + 1]
RunOk(lo, hi) ==
    /\ lo \in Atoms /\ hi \in Atoms /\ lo =< hi
    /\ (lo = 1 \/ (lo - 1) \in mb) /\ (hi = N \/ hi \in mb)
    /\ \A c \in lo..(hi - 1) : c \notin mb
Covered(a) == (ph # "idle" /\ a >= jlo /\ a =< jhi) \/ a \in pend
Idle == ph = "idle"

\* has' after clearing atom a on the servers in `gone`.
Clear(a, gone) == [s \in Servers |-> [q \in Atoms |-> IF q = a /\ s \in gone THEN FALSE ELSE has[s][q]]]

TypeOK ==
    /\ up \in [Servers -> BOOLEAN] /\ has \in [Servers -> [Atoms -> BOOLEAN]]
    /\ src \in [Atoms -> SUBSET Servers] /\ dest \in [Atoms -> SUBSET Servers]
    /\ mb \subseteq Bounds /\ pend \subseteq Atoms
    /\ ph \in {"idle", "start", "finish"} /\ jD \subseteq Servers
    /\ ops \in Nat /\ jobs \in Nat /\ crashes \in Nat /\ failures \in Nat

Init ==
    /\ up = [s \in Servers |-> TRUE]
    /\ has = [s \in Servers |-> [a \in Atoms |-> s \in InitSrc[a]]]
    /\ src = InitSrc /\ dest = [a \in Atoms |-> {}]
    /\ mb = {i \in Bounds : InitSrc[i] # InitSrc[i + 1]}
    /\ ph = "idle" /\ jlo = 1 /\ jhi = 1 /\ jD = {} /\ jat = 1
    /\ pend = {} /\ ops = 0 /\ jobs = 0 /\ crashes = 0 /\ failures = 0

Fail(s) ==
    /\ up[s] /\ failures < MaxFailures
    /\ up' = [up EXCEPT ![s] = FALSE] /\ failures' = failures + 1
    /\ UNCHANGED <<has, src, dest, mb, ph, jlo, jhi, jD, jat, pend, ops, jobs, crashes>>

\* ---- The shard tracker: in-memory only ----

Split(i) ==
    /\ i \in Bounds /\ i \notin mb /\ Idle /\ pend = {} /\ ops < MaxOps
    /\ mb' = mb \cup {i} /\ ops' = ops + 1
    /\ UNCHANGED <<up, has, src, dest, ph, jlo, jhi, jD, jat, pend, jobs, crashes, failures>>

Merge(i) ==
    /\ i \in mb /\ Idle /\ pend = {} /\ ops < MaxOps
    /\ mb' = mb \ {i} /\ ops' = ops + 1
    /\ UNCHANGED <<up, has, src, dest, ph, jlo, jhi, jD, jat, pend, jobs, crashes, failures>>

\* ---- The relocation queue and the move ----

CanStartJob(lo, hi, D) ==
    /\ Idle /\ RunOk(lo, hi) /\ HealthyTeam(D)
    /\ IF pend # {} THEN \E a \in pend : a >= lo /\ a =< hi ELSE jobs < MaxJobs

StartJob(lo, hi, D) ==
    /\ CanStartJob(lo, hi, D)
    /\ ph' = "start" /\ jlo' = lo /\ jhi' = hi /\ jD' = D /\ jat' = lo
    /\ pend' = pend \ (lo..hi)
    /\ jobs' = IF pend = {} THEN jobs + 1 ELSE jobs
    /\ UNCHANGED <<up, has, src, dest, mb, ops, crashes, failures>>

CanStartChunk == ph = "start"

StartChunk ==
    /\ CanStartChunk
    /\ dest' = [dest EXCEPT ![jat] = jD]
    /\ has' = Clear(jat, dest[jat] \ src[jat])
    /\ IF jat = jhi THEN /\ ph' = "finish" /\ jat' = jlo ELSE /\ ph' = ph /\ jat' = jat + 1
    /\ UNCHANGED <<up, src, mb, jlo, jhi, jD, pend, ops, jobs, crashes, failures>>

CanFetch(s, a) == dest[a] # {} /\ s \in dest[a] /\ up[s] /\ ~has[s][a] /\ LiveData(a) # {}

Fetch(s, a) ==
    /\ CanFetch(s, a)
    /\ has' = [has EXCEPT ![s][a] = TRUE]
    /\ UNCHANGED <<up, src, dest, mb, ph, jlo, jhi, jD, jat, pend, ops, jobs, crashes, failures>>

CanFinishChunk ==
    /\ ph = "finish"
    /\ (CheckFetched => \A s \in jD : up[s] /\ has[s][jat])

FinishChunk ==
    /\ CanFinishChunk
    /\ src' = [src EXCEPT ![jat] = jD]
    /\ dest' = [dest EXCEPT ![jat] = {}]
    /\ has' = Clear(jat, src[jat] \ jD)
    /\ IF jat = jhi THEN /\ ph' = "idle" /\ jlo' = 1 /\ jhi' = 1 /\ jD' = {} /\ jat' = 1
                    ELSE /\ ph' = ph /\ jlo' = jlo /\ jhi' = jhi /\ jD' = jD /\ jat' = jat + 1
    /\ UNCHANGED <<up, mb, pend, ops, jobs, crashes, failures>>

\* A move whose destination has lost a server is cancelled: the dest it wrote is cleared.
CanCancelJob == ph # "idle" /\ ~(jD \subseteq UpSet)

CancelJob ==
    /\ CanCancelJob
    /\ dest' = [a \in Atoms |-> IF a >= jlo /\ a =< jhi THEN {} ELSE dest[a]]
    /\ has' = [s \in Servers |-> [q \in Atoms |->
                 IF q >= jlo /\ q =< jhi /\ s \in dest[q] /\ s \notin src[q] THEN FALSE ELSE has[s][q]]]
    /\ ph' = "idle" /\ jlo' = 1 /\ jhi' = 1 /\ jD' = {} /\ jat' = 1
    /\ UNCHANGED <<up, src, mb, pend, ops, jobs, crashes, failures>>

\* ---- A crash of the distributor ----

Crash ==
    /\ crashes < MaxCrashes
    /\ mb' = {i \in Bounds : Differ(i)}
    /\ pend' = IF RequeueOnRecover THEN {a \in Atoms : dest[a] # {}} ELSE {}
    /\ ph' = "idle" /\ jlo' = 1 /\ jhi' = 1 /\ jD' = {} /\ jat' = 1
    /\ crashes' = crashes + 1
    /\ UNCHANGED <<up, has, src, dest, ops, jobs, failures>>

Next ==
    \/ \E s \in Servers : Fail(s)
    \/ \E i \in Bounds : Split(i) \/ Merge(i)
    \/ \E lo \in Atoms, hi \in Atoms, D \in SUBSET Servers : StartJob(lo, hi, D)
    \/ StartChunk \/ FinishChunk \/ CancelJob \/ Crash
    \/ \E s \in Servers, a \in Atoms : Fetch(s, a)

Fairness ==
    /\ WF_vars(\E lo \in Atoms, hi \in Atoms, D \in SUBSET Servers : pend # {} /\ StartJob(lo, hi, D))
    /\ WF_vars(StartChunk) /\ WF_vars(FinishChunk) /\ WF_vars(CancelJob)
    /\ WF_vars(\E s \in Servers, a \in Atoms : Fetch(s, a))

Spec == Init /\ [][Next]_vars /\ Fairness

\* ---- Properties ----

SrcHasData == \A a \in Atoms : \A s \in src[a] : has[s][a]
FloorHeld == \A a \in Atoms : Cardinality(src[a]) >= K
DataAvailable == \A a \in Atoms : LiveData(a) # {}
DestCovered == \A a \in Atoms : dest[a] # {} => Covered(a)
MemBoundariesPersisted == \A i \in mb : Differ(i)

Clean == Idle /\ pend = {} /\ \A a \in Atoms : dest[a] = {}
EventuallyClean == <>[]Clean

=============================================================================
