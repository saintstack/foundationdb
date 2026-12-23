------------------------- MODULE PartitionBudget -------------------------
(***************************************************************************)
(* Can repair be starved when partitions on different workers share a      *)
(* server's move budget? (design/dd-reconciler.md, requirement 6, I5)       *)
(*                                                                         *)
(* Partition.tla shows the budget must be a shared ledger. A ledger alone   *)
(* has no launch order across workers: today's queue visits relocations in  *)
(* priority order (Starve.tla), but two partitions on two workers race for   *)
(* a freed slot, and the one holding repair work need not win. Ordinary      *)
(* partitions here move for ever (rebalance never ends); a repair partition  *)
(* needs one move. Each start and finish is one transaction on the ledger;   *)
(* leases are left out (Partition.tla covers them).                         *)
(*   Reserve  slots on each server that only repair may use                 *)
(*   Preempt  a repair that does not fit cancels an ordinary move on the     *)
(*            full server and starts, in one transaction                    *)
(* Not modelled: more than two classes, bytes instead of moves, latency     *)
(* feedback, the work a preempted move loses, and whose lease a preemption   *)
(* writes under (it changes another partition's record).                    *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Servers,
    Repair,          \* partitions with one move that must happen (a lost replica)
    Ordinary,        \* partitions that keep moving (rebalance)
    InitOwner,       \* [Repair \cup Ordinary -> Servers]
    Cap,             \* moves a server takes part in at once
    Reserve,         \* of Cap, slots ordinary moves may not use
    Preempt,
    WinsRaces        \* strong fairness on the repair launch: a repair that is launchable again and again eventually wins

ASSUME Reserve <= Cap

Parts == Repair \cup Ordinary
None == "none"
Idle == [phase |-> "idle", src |-> None, dst |-> None]

VARIABLES owner, move, done
vars == <<owner, move, done>>

Moving(p) == move[p].phase = "moving"
Touches(p, s) == Moving(p) /\ s \in {move[p].src, move[p].dst}
Load(s) == Cardinality({p \in Parts : Touches(p, s)})
OrdLoad(s) == Cardinality({p \in Ordinary : Touches(p, s)})

TypeOK ==
    /\ owner \in [Parts -> Servers]
    /\ \A p \in Parts : move[p].phase \in {"idle", "moving"}
    /\ done \in [Repair -> BOOLEAN]

Init ==
    /\ owner = InitOwner
    /\ move = [p \in Parts |-> Idle]
    /\ done = [r \in Repair |-> FALSE]

Begin(p, d) == [move EXCEPT ![p] = [phase |-> "moving", src |-> owner[p], dst |-> d]]

StartOrdinary(p, d) ==
    /\ p \in Ordinary /\ ~Moving(p) /\ d # owner[p]
    /\ \A s \in {owner[p], d} : Load(s) < Cap /\ OrdLoad(s) < Cap - Reserve
    /\ move' = Begin(p, d)
    /\ UNCHANGED <<owner, done>>

StartRepair(r, d) ==
    /\ r \in Repair /\ ~done[r] /\ ~Moving(r) /\ d # owner[r]
    /\ \A s \in {owner[r], d} : Load(s) < Cap
    /\ move' = Begin(r, d)
    /\ UNCHANGED <<owner, done>>

\* The repair does not fit; cancelling ordinary move o makes it fit.
PreemptFor(r, d, o) ==
    /\ Preempt
    /\ r \in Repair /\ ~done[r] /\ ~Moving(r) /\ d # owner[r]
    /\ o \in Ordinary /\ Moving(o)
    /\ \E s \in {owner[r], d} : Load(s) >= Cap /\ Touches(o, s)
    /\ \A s \in {owner[r], d} : Load(s) - (IF Touches(o, s) THEN 1 ELSE 0) < Cap
    /\ move' = [Begin(r, d) EXCEPT ![o] = Idle]
    /\ UNCHANGED <<owner, done>>

Launch(r) == \E d \in Servers : StartRepair(r, d) \/ \E o \in Ordinary : PreemptFor(r, d, o)

Finish(p) ==
    /\ Moving(p)
    /\ owner' = [owner EXCEPT ![p] = move[p].dst]
    /\ move' = [move EXCEPT ![p] = Idle]
    /\ done' = IF p \in Repair THEN [done EXCEPT ![p] = TRUE] ELSE done

Next ==
    \/ \E p \in Ordinary, d \in Servers : StartOrdinary(p, d)
    \/ \E r \in Repair : Launch(r)
    \/ \E p \in Parts : Finish(p)

\* Weak fairness: a repair launch is guaranteed when it stays possible. A shared ledger alone gives no more: a worker that
\* finds the server full backs off, and nothing makes it win the next freed slot. WinsRaces assumes it does.
Spec == Init /\ [][Next]_vars
        /\ (\A r \in Repair : IF WinsRaces THEN SF_vars(Launch(r)) ELSE WF_vars(Launch(r)))
        /\ (\A p \in Parts : WF_vars(Finish(p)))

ServerWithinCap == \A s \in Servers : Load(s) <= Cap
OrdinaryWithinShare == \A s \in Servers : OrdLoad(s) <= Cap - Reserve

RepairCompletes == \A r \in Repair : <>done[r]
=============================================================================
