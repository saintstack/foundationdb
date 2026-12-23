---------------------------- MODULE Partition ----------------------------
(***************************************************************************)
(* Key-range partitions owned by leased workers, and the per-server move   *)
(* budget they share (design/dd-reconciler.md, "Partitioning").            *)
(*                                                                         *)
(* Each partition holds one range with one replica (K = 1; replica count   *)
(* and data safety are Reconciler.tla's subject). What is new here:         *)
(*  - a partition is driven by the one worker holding its lease; a lease    *)
(*    can expire while its holder is alive (a pause), so a stale worker     *)
(*    exists; every placement write commits only if the lease key still     *)
(*    names the writer at the epoch it acquired (Fence);                    *)
(*  - a server serves many partitions, so its move budget is a ledger kept  *)
(*    in the system keyspace, charged in the same transaction that records  *)
(*    the move (SharedLedger); with a per-worker count instead, two         *)
(*    workers can both fill the same server;                                *)
(*  - a worker that dies leaves its partition's move record and its charge  *)
(*    behind; the next holder finishes or cancels it, and the charge goes   *)
(*    with the record.                                                      *)
(* One move per partition at a time. No split or merge of partitions, no    *)
(* priorities, no latency feedback: the ledger is a count per server.      *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Servers,
    Partitions,
    Workers,
    InitOwner,        \* [Partitions -> Servers]
    Cap,              \* moves a server may take part in at once, as source or destination
    MaxCrashes,
    MaxExpiries,      \* leases that expire while the holder is alive
    MaxProposals,
    Fence,            \* a write commits only if the lease names the writer at its epoch
    SharedLedger      \* the charge check reads every worker's charges, not only the writer's

None == "none"

VARIABLES
    lease,            \* [Partitions -> [holder, epoch]]
    alive,            \* [Workers -> BOOLEAN]
    view,             \* [Workers -> [Partitions -> Nat]]  the epoch a worker believes it holds, 0 if none
    owner,            \* [Partitions -> Servers]
    move,             \* [Partitions -> [src, dst, phase, by]], the persisted move record; phase "idle" means none
    charged,          \* [Servers -> SUBSET Partitions], the ledger; `by` of the record names whose charge counts for a local ledger
    crashes, expiries, proposals,
    stale             \* ghost: some write committed from a worker the lease did not name at that moment

vars == <<lease, alive, view, owner, move, charged, crashes, expiries, proposals, stale>>

Phases == {"idle", "charged", "started"}
Idle == [phase |-> "idle", src |-> None, dst |-> None, by |-> None]

TypeOK ==
    /\ \A p \in Partitions : lease[p].holder \in Workers \cup {None} /\ lease[p].epoch \in Nat
    /\ alive \in [Workers -> BOOLEAN]
    /\ \A w \in Workers, p \in Partitions : view[w][p] \in Nat
    /\ owner \in [Partitions -> Servers]
    /\ \A p \in Partitions :
         move[p].phase \in Phases
    /\ charged \in [Servers -> SUBSET Partitions]
    /\ stale \in BOOLEAN

Init ==
    /\ lease = [p \in Partitions |-> [holder |-> None, epoch |-> 0]]
    /\ alive = [w \in Workers |-> TRUE]
    /\ view = [w \in Workers |-> [p \in Partitions |-> 0]]
    /\ owner = InitOwner
    /\ move = [p \in Partitions |-> Idle]
    /\ charged = [s \in Servers |-> {}]
    /\ crashes = 0
    /\ expiries = 0
    /\ proposals = 0
    /\ stale = FALSE

\* What the writer's commit checks. Without the fence a worker that ever held the partition keeps writing.
Authorised(w, p) ==
    IF Fence THEN lease[p].holder = w /\ lease[p].epoch = view[w][p]
    ELSE view[w][p] > 0

Writer(w, p) == alive[w] /\ Authorised(w, p)

\* A write that the lease does not name is recorded, so the invariant can see it even when the check is off.
Legit(w, p) == lease[p].holder = w /\ lease[p].epoch = view[w][p]
MarkStale(w, p) == stale' = (stale \/ ~Legit(w, p))

\* ---- leases ----

Acquire(w, p) ==
    /\ alive[w]
    /\ lease[p].holder = None
    /\ lease' = [lease EXCEPT ![p] = [holder |-> w, epoch |-> @.epoch + 1]]
    /\ view' = [view EXCEPT ![w][p] = lease[p].epoch + 1]
    /\ UNCHANGED <<alive, owner, move, charged, crashes, expiries, proposals, stale>>

\* The holder is dead: the lease times out. Always possible, so a dead worker cannot hold a partition for ever.
ExpireDead(p) ==
    /\ lease[p].holder # None
    /\ ~alive[lease[p].holder]
    /\ lease' = [lease EXCEPT ![p].holder = None]
    /\ UNCHANGED <<alive, view, owner, move, charged, crashes, expiries, proposals, stale>>

\* The holder is alive but paused, or the clocks disagree: the lease times out under it.
ExpireLive(p) ==
    /\ expiries < MaxExpiries
    /\ lease[p].holder # None
    /\ alive[lease[p].holder]
    /\ lease' = [lease EXCEPT ![p].holder = None]
    /\ expiries' = expiries + 1
    /\ UNCHANGED <<alive, view, owner, move, charged, crashes, proposals, stale>>

Crash(w) ==
    /\ crashes < MaxCrashes
    /\ alive[w]
    /\ alive' = [alive EXCEPT ![w] = FALSE]
    /\ crashes' = crashes + 1
    /\ UNCHANGED <<lease, view, owner, move, charged, expiries, proposals, stale>>

\* ---- the shared ledger ----

\* Moves charged to a server by this worker's own records (what a worker with no shared ledger can see).
LocalLoad(w, s) == Cardinality({q \in Partitions : move[q].phase # "idle" /\ move[q].by = w /\ (move[q].src = s \/ move[q].dst = s)})
Load(w, s) == IF SharedLedger THEN Cardinality(charged[s]) ELSE LocalLoad(w, s)

ChargeOK(w, src, dst) == Load(w, src) < Cap /\ Load(w, dst) < Cap

Release(p, src, dst) ==
    charged' = [s \in Servers |-> IF s \in {src, dst} THEN charged[s] \ {p} ELSE charged[s]]

\* ---- moves: each is one transaction on the lease, the record, the owner and the ledger ----

Propose(w, p, dst) ==
    /\ proposals < MaxProposals
    /\ Writer(w, p)
    /\ move[p].phase = "idle"
    /\ dst # owner[p]
    /\ ChargeOK(w, owner[p], dst)
    /\ move' = [move EXCEPT ![p] = [src |-> owner[p], dst |-> dst, phase |-> "charged", by |-> w]]
    /\ charged' = [s \in Servers |-> IF s \in {owner[p], dst} THEN charged[s] \cup {p} ELSE charged[s]]
    /\ proposals' = proposals + 1
    /\ MarkStale(w, p)
    /\ UNCHANGED <<lease, alive, view, owner, crashes, expiries>>

\* The destination is recorded; the storage server starts to fetch.
Start(w, p) ==
    /\ Writer(w, p)
    /\ move[p].phase = "charged"
    /\ move' = [move EXCEPT ![p].phase = "started", ![p].by = w]
    /\ MarkStale(w, p)
    /\ UNCHANGED <<lease, alive, view, owner, charged, crashes, expiries, proposals>>

\* Whoever holds the partition now finishes a move left by an earlier holder: a restart is re-planning.
Finish(w, p) ==
    /\ Writer(w, p)
    /\ move[p].phase = "started"
    /\ owner' = [owner EXCEPT ![p] = move[p].dst]
    /\ Release(p, move[p].src, move[p].dst)
    /\ move' = [move EXCEPT ![p] = Idle]
    /\ MarkStale(w, p)
    /\ UNCHANGED <<lease, alive, view, crashes, expiries, proposals>>

Cancel(w, p) ==
    /\ Writer(w, p)
    /\ move[p].phase # "idle"
    /\ Release(p, move[p].src, move[p].dst)
    /\ move' = [move EXCEPT ![p] = Idle]
    /\ MarkStale(w, p)
    /\ UNCHANGED <<lease, alive, view, owner, crashes, expiries, proposals>>

Next ==
    \/ \E w \in Workers, p \in Partitions : Acquire(w, p)
    \/ \E p \in Partitions : ExpireDead(p) \/ ExpireLive(p)
    \/ \E w \in Workers : Crash(w)
    \/ \E w \in Workers, p \in Partitions, d \in Servers : Propose(w, p, d)
    \/ \E w \in Workers, p \in Partitions : Start(w, p) \/ Finish(w, p) \/ Cancel(w, p)

Spec == Init /\ [][Next]_vars
        /\ (\A p \in Partitions : WF_vars(\E w \in Workers : Acquire(w, p)))
        /\ (\A p \in Partitions : WF_vars(ExpireDead(p)))
        /\ (\A p \in Partitions, w \in Workers : WF_vars(Start(w, p)) /\ WF_vars(Finish(w, p)))

\* ---- properties ----

\* I5, I7: no server takes part in more moves than its budget, whoever drives them.
ServerWithinCap == \A s \in Servers :
    Cardinality({p \in Partitions : move[p].phase # "idle" /\ (move[p].src = s \/ move[p].dst = s)}) <= Cap

\* The ledger is the move records, charged in the same transaction: nothing leaks and nothing is missing.
LedgerMatchesMoves == \A s \in Servers :
    charged[s] = {p \in Partitions : move[p].phase # "idle" /\ (move[p].src = s \/ move[p].dst = s)}

\* I3: a move is changed only by the worker the lease names, at the epoch it acquired.
NoStaleWrites == ~stale

\* Every move eventually ends and the ledger empties, once crashes, pauses and proposals are used up.
EventuallyDrained == <>[](\A p \in Partitions : move[p].phase = "idle") \/ <>[](\A w \in Workers : ~alive[w])
=============================================================================
