---------------------------- MODULE WatchLifecycle ----------------------------
(* Lifecycle of the size watches in the "table plus urgent stream" design of the shard tracker
   (the urgent-threshold stream, option C in the alternatives of design/dd-seams-and-scale.md). The DD keeps one row per shard; for each row it registers a watch on
   one replica over that server's stream. A server pushes a notification when a watched range crosses its
   threshold. The DD re-registers when a stream breaks or a shard moves, splits or merges.

   Keyspace: cells 1..N. A shard (row) is a range <<s, e>>; rows partition 1..N+1. owner[c] is the replica set of
   cell c; all cells of one row share it (a move or merge keeps that true). A cell is "over" when size[c] = 2.

   Messages from the DD to a server (register, drop) are not modelled as a queue. A drop is a pending step
   (pendingDrop) that can be applied at any later time, after later registrations of the same range. Every
   registration carries a generation (1..MaxRegs, taken from nextGen) and a drop names the generation it removes. With
   MatchGen the server removes only that registration, so a late drop cannot delete a newer one; without MatchGen the
   drop removes every registration of the range (the bug that a FIFO stream or generations are there to prevent). The
   notification path is a set of in-flight messages (inbox) that a stream break discards.

   ImmediateReply: when a watch is registered on a range that is already over, the server answers at once, as
   WaitMetricsRequest does today for current metrics outside the bounds the DD supplied (a range inside its bounds is
   not reported). Without it, growth that happens while a range is unwatched is lost.

   Checked: invariants RegisteredWhenWatched and WatchOnOwner; liveness EventuallyHandled (an over cell is
   eventually seen by the DD). Not modelled: the sweep for non-urgent data, several replicas failing at once, a
   server that never comes back, thresholds other than "over", read-hot ranges, versions. *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Servers,
    N,              \* number of cells
    MaxBreaks, MaxMoves, MaxMerges, MaxSplits,
    MaxRegs,        \* registrations over the whole run; large enough that it never blocks a needed one
    ImmediateReply, \* BOOLEAN
    MatchGen        \* BOOLEAN

NONE == <<"none", 0>>
Cells == 1..N
Gens == 1..MaxRegs
Ranges == {r \in (1..N) \X (2..(N + 1)) : r[1] < r[2]}
CellsOf(r) == r[1]..(r[2] - 1)
Covers(r, c) == r[1] <= c /\ c < r[2]

VARIABLES
    rows,           \* the DD's shards
    watchOn,        \* [Ranges -> (Servers \X Gens) \cup {NONE}]: where, and as which registration, the DD
                    \* believes the row's watch is
    srv,            \* [Servers -> SUBSET (Ranges \X Gens)]: registrations each server holds
    pendingDrop,    \* [Servers -> SUBSET (Ranges \X Gens)]: drops sent and not yet applied
    up,             \* [Servers -> BOOLEAN]: stream open
    inbox,          \* SUBSET (Servers \X Ranges): notifications in flight to the DD
    owner,          \* [Cells -> SUBSET Servers]
    size,           \* [Cells -> 0..2]
    handled,        \* [Cells -> BOOLEAN]: the DD has processed a notification for a range holding this over cell
    nextGen,
    nBreaks, nMoves, nMerges, nSplits

vars == <<rows, watchOn, srv, pendingDrop, up, inbox, owner, size, handled, nextGen, nBreaks, nMoves, nMerges, nSplits>>

Over(r) == \E c \in CellsOf(r) : size[c] = 2
RowOwner(r) == owner[r[1]]
WatchServer(r) == watchOn[r][1]
HeldRanges(s) == {x[1] : x \in srv[s]}

TypeOK ==
    /\ rows \subseteq Ranges
    /\ watchOn \in [Ranges -> (Servers \X Gens) \cup {NONE}]
    /\ srv \in [Servers -> SUBSET (Ranges \X Gens)]
    /\ pendingDrop \in [Servers -> SUBSET (Ranges \X Gens)]
    /\ up \in [Servers -> BOOLEAN]
    /\ inbox \subseteq (Servers \X Ranges)
    /\ owner \in [Cells -> (SUBSET Servers) \ {{}}]
    /\ size \in [Cells -> 0..2]
    /\ handled \in [Cells -> BOOLEAN]
    /\ nextGen \in 1..(MaxRegs + 1)

Init ==
    /\ rows = {<<1, N + 1>>}
    /\ watchOn = [r \in Ranges |-> NONE]
    /\ srv = [s \in Servers |-> {}]
    /\ pendingDrop = [s \in Servers |-> {}]
    /\ up = [s \in Servers |-> TRUE]
    /\ inbox = {}
    /\ owner = [c \in Cells |-> Servers]
    /\ size = [c \in Cells |-> 0]
    /\ handled = [c \in Cells |-> FALSE]
    /\ nextGen = 1
    /\ nBreaks = 0 /\ nMoves = 0 /\ nMerges = 0 /\ nSplits = 0

\* The DD registers a watch for a row on a replica whose stream is open.
Register(r, s) ==
    /\ r \in rows /\ watchOn[r] = NONE
    /\ up[s] /\ s \in RowOwner(r)
    /\ nextGen <= MaxRegs
    /\ watchOn' = [watchOn EXCEPT ![r] = <<s, nextGen>>]
    /\ srv' = [srv EXCEPT ![s] = @ \cup {<<r, nextGen>>}]
    /\ nextGen' = nextGen + 1
    /\ inbox' = IF ImmediateReply /\ Over(r) THEN inbox \cup {<<s, r>>} ELSE inbox
    /\ UNCHANGED <<rows, pendingDrop, up, owner, size, handled, nBreaks, nMoves, nMerges, nSplits>>

\* The DD notices a closed stream and forgets the watches it placed on it.
DetectBreak(s) ==
    /\ ~up[s] /\ \E r \in rows : WatchServer(r) = s
    /\ watchOn' = [r \in Ranges |-> IF WatchServer(r) = s THEN NONE ELSE watchOn[r]]
    /\ UNCHANGED <<rows, srv, pendingDrop, up, inbox, owner, size, handled, nextGen, nBreaks, nMoves, nMerges, nSplits>>

Reopen(s) ==
    /\ ~up[s] /\ \A r \in rows : WatchServer(r) /= s
    /\ up' = [up EXCEPT ![s] = TRUE]
    /\ UNCHANGED <<rows, watchOn, srv, pendingDrop, inbox, owner, size, handled, nextGen, nBreaks, nMoves, nMerges, nSplits>>

\* Drops owed after the DD replaces or abandons a watched row.
DropsFor(r) == [s \in Servers |-> IF WatchServer(r) = s /\ <<r, watchOn[r][2]>> \in srv[s]
                                  THEN {<<r, watchOn[r][2]>>} ELSE {}]
AddDrops(pd, r) == [s \in Servers |-> pd[s] \cup DropsFor(r)[s]]

SplitRow(r, mid) ==
    /\ rows' = (rows \ {r}) \cup {<<r[1], mid>>, <<mid, r[2]>>}
    /\ watchOn' = [x \in Ranges |-> IF x = r \/ x = <<r[1], mid>> \/ x = <<mid, r[2]>> THEN NONE ELSE watchOn[x]]
    /\ pendingDrop' = AddDrops(pendingDrop, r)
    /\ nSplits' = nSplits + 1

\* The DD processes a notification; one for a range it no longer has is ignored.
Handle(m) ==
    /\ m \in inbox
    /\ inbox' = inbox \ {m}
    /\ LET r == m[2] IN
       IF r \in rows
       THEN /\ handled' = [c \in Cells |-> handled[c] \/ (Covers(r, c) /\ size[c] = 2)]
            /\ \/ /\ nSplits < MaxSplits /\ r[2] - r[1] > 1
                  /\ \E mid \in (r[1] + 1)..(r[2] - 1) : SplitRow(r, mid)
               \/ UNCHANGED <<rows, watchOn, pendingDrop, nSplits>>
       ELSE UNCHANGED <<rows, watchOn, pendingDrop, handled, nSplits>>
    /\ UNCHANGED <<srv, up, owner, size, nextGen, nBreaks, nMoves, nMerges>>

Merge(a, b) ==
    /\ a \in rows /\ b \in rows /\ a[2] = b[1] /\ nMerges < MaxMerges
    /\ RowOwner(a) = RowOwner(b) /\ ~Over(a) /\ ~Over(b)
    /\ LET m == <<a[1], b[2]>> IN
       /\ rows' = (rows \ {a, b}) \cup {m}
       /\ watchOn' = [x \in Ranges |-> IF x = a \/ x = b \/ x = m THEN NONE ELSE watchOn[x]]
       /\ pendingDrop' = AddDrops(AddDrops(pendingDrop, a), b)
    /\ nMerges' = nMerges + 1
    /\ UNCHANGED <<srv, up, inbox, owner, size, handled, nextGen, nBreaks, nMoves, nSplits>>

\* A data move gives the row a new replica set; the DD drops its watch on the old placement.
Move(r, newOwners) ==
    /\ r \in rows /\ nMoves < MaxMoves
    /\ newOwners \in (SUBSET Servers) \ {{}} /\ newOwners /= RowOwner(r)
    /\ owner' = [c \in Cells |-> IF Covers(r, c) THEN newOwners ELSE owner[c]]
    /\ watchOn' = [watchOn EXCEPT ![r] = NONE]
    /\ pendingDrop' = AddDrops(pendingDrop, r)
    /\ nMoves' = nMoves + 1
    /\ UNCHANGED <<rows, srv, up, inbox, size, handled, nextGen, nBreaks, nMerges, nSplits>>

ServerDrop(s, d) ==
    /\ d \in pendingDrop[s]
    /\ srv' = [srv EXCEPT ![s] = IF MatchGen THEN @ \ {d} ELSE {x \in @ : x[1] /= d[1]}]
    /\ pendingDrop' = [pendingDrop EXCEPT ![s] = @ \ {d}]
    /\ UNCHANGED <<rows, watchOn, up, inbox, owner, size, handled, nextGen, nBreaks, nMoves, nMerges, nSplits>>

\* A cell grows. Each open stream with a watch over it, on a replica that holds the data, pushes a notification the
\* moment the cell crosses the threshold.
Grow(c) ==
    /\ size[c] < 2
    /\ size' = [size EXCEPT ![c] = @ + 1]
    /\ inbox' = IF size[c] + 1 = 2
                THEN inbox \cup {m \in Servers \X Ranges :
                                    /\ up[m[1]] /\ m[1] \in owner[c]
                                    /\ m[2] \in HeldRanges(m[1]) /\ Covers(m[2], c)}
                ELSE inbox
    /\ UNCHANGED <<rows, watchOn, srv, pendingDrop, up, owner, handled, nextGen, nBreaks, nMoves, nMerges, nSplits>>

\* A stream breaks: the server forgets its watches, the notifications still in flight are lost.
Break(s) ==
    /\ up[s] /\ nBreaks < MaxBreaks
    /\ up' = [up EXCEPT ![s] = FALSE]
    /\ srv' = [srv EXCEPT ![s] = {}]
    /\ pendingDrop' = [pendingDrop EXCEPT ![s] = {}]
    /\ inbox' = {m \in inbox : m[1] /= s}
    /\ nBreaks' = nBreaks + 1
    /\ UNCHANGED <<rows, watchOn, owner, size, handled, nextGen, nMoves, nMerges, nSplits>>

Next ==
    \/ \E r \in Ranges, s \in Servers : Register(r, s)
    \/ \E s \in Servers : DetectBreak(s)
    \/ \E s \in Servers : Reopen(s)
    \/ \E m \in inbox : Handle(m)
    \/ \E a, b \in Ranges : Merge(a, b)
    \/ \E r \in Ranges, o \in SUBSET Servers : Move(r, o)
    \/ \E s \in Servers, d \in Ranges \X Gens : ServerDrop(s, d)
    \/ \E c \in Cells : Grow(c)
    \/ \E s \in Servers : Break(s)

\* The DD's steps are fair; growth, breaks, moves and merges are the environment's and are bounded.
Fairness ==
    /\ WF_vars(\E r \in Ranges, s \in Servers : Register(r, s))
    /\ WF_vars(\E s \in Servers : DetectBreak(s))
    /\ WF_vars(\E s \in Servers : Reopen(s))
    /\ WF_vars(\E m \in inbox : Handle(m))
    /\ WF_vars(\E s \in Servers, d \in Ranges \X Gens : ServerDrop(s, d))

Spec == Init /\ [][Next]_vars /\ Fairness

----------------------------------------------------------------------------
\* The rows tile 1..N+1.
RowsTile ==
    /\ \A c \in Cells : Cardinality({r \in rows : Covers(r, c)}) = 1
    /\ \A r \in rows : \A c \in CellsOf(r) : owner[c] = owner[r[1]]

\* While a stream is open, a watch the DD believes it holds is held by the server.
RegisteredWhenWatched == \A r \in rows : (watchOn[r] /= NONE /\ up[watchOn[r][1]]) =>
    <<r, watchOn[r][2]>> \in srv[watchOn[r][1]]

\* The DD only watches a row on a replica that holds it.
WatchOnOwner == \A r \in rows : (watchOn[r] /= NONE) => watchOn[r][1] \in RowOwner(r)

\* A cell that is over is eventually seen by the DD.
EventuallyHandled == \A c \in Cells : (size[c] = 2) ~> handled[c]

=============================================================================
