---------------------------- MODULE FinishLock ----------------------------
(* The finish-stage lock (finishMoveKeysParallelismLock): in what order are waiting moves admitted?
   Abstracts FlowLock::take as used by finishMoveKeys / finishMoveShards, where every attempt releases
   the lock and takes it again, so a client in this model is a move that keeps coming back.

   Urgent clients stand for repair-class moves, Ordinary for the rest. FinishOrder:
     "fifo"      arrival order (FlowLock today)
     "priority"  an urgent waiter is always admitted before an ordinary one (DD_PRIORITY_ORDERED_FINISH_LOCK)
     "reserved"  as "priority", but at most P - Res permits can be held by urgent clients at once, so
                 Res permits are always available to ordinary clients
   Restored is a finite set of one-shot clients: persisted moves a restarted DD resumes, which are not
   re-requested once finished. RestoredFirst puts them ahead of every other class; FALSE puts them last, the
   order their own DD priority gives them (110, below every move requested since the restart).
   Properties: NoOvertake (an ordinary client is never admitted while an urgent one could run) and
   progress (every client is admitted at least once while the others keep re-requesting). The
   FinishPriority order is by DD priority number in the code; two classes are enough to state both
   properties. Grants are eager, as in FlowLock::release, which admits every waiter it can before it
   returns. Not modelled: permit amounts above 1, cancellation, the plan and commit steps. *)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Urgent, Ordinary, Restored,
    RestoredFirst,  \* TRUE: a restored waiter is admitted before any other class; FALSE: after all of them
    P,              \* permits (DD_MOVE_KEYS_PARALLELISM)
    Res,            \* "reserved" only: permits urgent clients may not take
    FinishOrder     \* "fifo" | "priority" | "reserved"

ASSUME FinishOrder \in {"fifo", "priority", "reserved"} /\ Res < P

VARIABLES q, hold, granted, overtook
\* q: waiting clients in arrival order; hold: clients holding a permit; granted: clients admitted at
\* least once; overtook: an ordinary client was admitted while an urgent one could have run.
vars == <<q, hold, granted, overtook>>

Clients == Urgent \cup Ordinary \cup Restored
InQ(S) == {i \in 1..Len(q) : q[i] \in S}
UrgentCap == IF FinishOrder = "reserved" THEN P - Res ELSE P
CanUrgent == Cardinality(hold \cap Urgent) < UrgentCap
Free == Cardinality(hold) < P

Min(S) == CHOOSE i \in S : \A j \in S : i <= j
Remove(i) == SubSeq(q, 1, i - 1) \o SubSeq(q, i + 1, Len(q))

\* The waiter admitted next under FinishOrder, if a permit is free. An urgent waiter at its cap cannot run,
\* so the next ordinary one may.
NextIdx ==
    IF \lnot Free \/ Len(q) = 0 THEN {}
    ELSE IF FinishOrder = "fifo" THEN {1}
    ELSE IF RestoredFirst /\ InQ(Restored) # {} THEN {Min(InQ(Restored))}
    ELSE IF CanUrgent /\ InQ(Urgent) # {} THEN {Min(InQ(Urgent))}
    ELSE IF InQ(Ordinary) # {} THEN {Min(InQ(Ordinary))}
    ELSE IF InQ(Restored) # {} THEN {Min(InQ(Restored))}
    ELSE {}

\* FlowLock::release hands out every permit it can before returning, so no other client acts while a
\* waiter could be admitted.
Quiescent == NextIdx = {}

Init == q = <<>> /\ hold = {} /\ granted = {} /\ overtook = FALSE

Request(c) ==
    /\ Quiescent /\ c \notin hold /\ \lnot (\E i \in 1..Len(q) : q[i] = c)
    /\ (c \in Restored => c \notin granted)
    /\ q' = Append(q, c)
    /\ UNCHANGED <<hold, granted, overtook>>

GrantAt(i) ==
    /\ q' = Remove(i)
    /\ hold' = hold \cup {q[i]}
    /\ granted' = granted \cup {q[i]}
    /\ overtook' = (overtook \/ (q[i] \in Ordinary /\ InQ(Urgent) # {} /\ CanUrgent))

Grant == NextIdx # {} /\ GrantAt(CHOOSE i \in NextIdx : TRUE)

Release(c) == Quiescent /\ c \in hold /\ hold' = hold \ {c} /\ UNCHANGED <<q, granted, overtook>>

Next == Grant \/ \E c \in Clients : Request(c) \/ Release(c)

Spec == Init /\ [][Next]_vars /\ WF_vars(Grant)
        \* Clients ask and release in finite time. Request and Release are only enabled while no grant is
        \* pending, so they are enabled intermittently: strong fairness is what "in finite time" means here.
        /\ \A c \in Clients : SF_vars(Request(c)) /\ SF_vars(Release(c))

HoldWithinPermits == Cardinality(hold) <= P
NoOvertake == \lnot overtook
Waiting(c) == \E i \in 1..Len(q) : q[i] = c
\* Once a client is waiting it is eventually admitted (a client that never asks is not a lock problem).
UrgentProgress == \A c \in Urgent : (Waiting(c) ~> c \in hold)
OrdinaryProgress == \A c \in Ordinary : (Waiting(c) ~> c \in hold)
RestoredProgress == \A c \in Restored : (Waiting(c) ~> c \in hold)

=========================================================================
