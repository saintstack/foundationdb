# Data Distribution as a reconciler

Status: direction, for discussion. Nothing in this document is built except the pieces listed under "What exists today". It is not
agreed scope. Claims are tagged `(code)` for what the source says, `(measured)` for what a run showed (with its limits), `(inferred)`
for reasoning no run has checked, and `(proposed)` for design that does not exist yet.

This document is the long-term direction. The first steps toward it (interfaces in front of the DD's components, knobs for alternative
behaviour, and a harness) are justified separately in `design/dd-seams-and-scale.md`.

## Objective

Replace the data distributor's (DD) imperative actors, each of which keeps its own copy of placement state, with a **declarative,
level-triggered reconciler** in the style of the Kubernetes control plane: the system keyspace is the store, controllers compare
observed state with desired state and issue bounded, idempotent actions, every operation has a written precondition, effect and set of
invariants, and a restart is a re-list and a re-plan, not a recovery procedure. The invariants are specified formally, model-checked,
and checked again in simulation and at runtime, so that "the DD is correct" is a statement with a defined meaning and a defined limit.

## Background

The DD decides which storage servers hold which key ranges, moves data when servers are added, removed or unbalanced, and keeps every
range replicated. Its state already lives in transactional system keys (`keyServers`, `serverKeys`, the data-move records, the server
list and the exclusions) `(code)`; what is not transactional is the working state each DD component builds from them.

- **Many copies of placement state.** The same fact (which servers hold a range) is kept in nine places that must agree `(code)`: the
  three persistent key ranges, and six structures in the DD process (the initial snapshot, the shard-to-team map, the team collection's
  server and team records, the relocation queue's queued and in-flight maps, the shard tracker's map, and the physical-shard map when
  that is enabled). Failures in this area tend to be one copy diverging from another.
- **Stuck states are illegible.** The failure classes seen include an exclusion that hangs after the data has drained, retry storms that
  grow memory until the process is killed, repair starved behind lower-priority work because of a priority-blind gate, a restart that
  begins above the pipeline limit, and an exclusion that undoes itself. They share one feature: nothing says what the DD is waiting for.
- **It cannot be tested at the scale where it fails.** One failure cascade reproduced only on a Kubernetes cluster at roughly 800k
  shards; simulation does not generate that size with two regions of two replicas each.
- **The scale target is rising.** Consolidating clusters means on the order of 1.4M shards and 4,000 storage servers per DD. One DD
  process measured 28% of a core and 2.35 GB resident at 275k shards on a loaded production cluster `(measured, one cluster)`, and a
  straight line to 1.5M shards is about 12.8 GB, an upper bound `(inferred)`.
- **Movement is regulated by counts, not by capacity.** Commit latency stepped up by about 34% once data-moving relocations crossed a
  knee, and the binding resource on destinations is disk write and compaction, which a relocation count cannot see `(measured, one
  cluster shape)`.

## Requirements

Each requirement is written so that "does the system meet it" has an answer.

1. **Declared placement.** Placement derives from a declared per-range policy (replica count, locality, exclusions). Teams are
   candidates for placement, not a structural constraint. Check: changing the policy of a range changes its placement with no other
   input.
2. **One authoritative copy of placement state;** the rest is derived and rebuilt from it. Check: a DD restart with no persisted
   in-flight moves performs no recovery logic beyond reading the keys.
3. **Restart is re-planning.** A persisted move is re-adopted into the same queue as new work, visible to reordering and supersession by
   newer requests; it is never held outside the queue and never silently dropped. Check: kill the DD at every step of a move in
   simulation; every move completes or is cancelled with cleanup.
4. **Scrutable.** "Why is this range not healthy" and "what blocks this exclusion" are answered from named conditions with reasons,
   computed on demand from the keys. Check: the answer for a set of recorded incidents matches the diagnosis made by hand.
5. **A progress contract.** Every exclusion either makes progress within a bound or sets a Blocked condition with a reason within a bound;
   "exclusion done" is a zero potential, not a dashboard.
6. **Regulated movement.** Admission uses budgets (destination durability lag and disk queue, source read load, a commit-latency SLO),
   not move counts, and a reserved budget per priority class so repair cannot be starved.
7. **Scale.** About 1.4M shards and 4,000 servers: partition by key range across workers leased through the system keyspace, with a thin
   shared per-server budget ledger. A partition fails and recovers alone.
8. **Verifiable.** The invariants below hold in a written specification (model-checked), in simulation (as assertions) and at runtime
   (as a monitor), and the code's behaviour is checked against the specification.
9. **Incremental and reversible.** Each stage is behind a knob that defaults off, and runs beside the existing implementation before it
   replaces it, per priority class, repair first.

Not requirements, listed so that nobody assumes them: elastic per-shard replication driven by load; per-replica hot and cold flags;
mixed full and object-store replicas. The design must be able to express them as policy; it commits to none of them.

## Design Overview

```
        system keyspace  (keyServers, serverKeys, data-move records, server list, exclusions)
              │  observed state                                    ▲ idempotent, fenced transactions
              ▼                                                    │
   typed resource view ──> Health ──> conditions ──> Placement ──> Move executor ──> storage servers fetch / finish
   (spec + status)         Split/Merge  Balance      (risk-ranked   (per-move state machine)
                           Exclusion    Wiggle        moves, within Budgets)
```

- **Resources** have a spec (desired) and a status (observed) with named conditions.
- **Controllers** are level-triggered: they work from the current difference, keep an in-memory cache, a rate-limited work queue keyed by
  range, and back off. Reconciling with no change writes nothing.
- **Workers** each own a partition of the key range, leased through the system keyspace.
- **Budgets** are per-server, shared across partitions through a thin ledger.

## Detailed Design

### State model

| Resource | Spec (desired) | Status (observed) |
|---|---|---|
| Server | in service, excluded or wiggling; capacity budgets | bytes, load, health conditions, move slots in use |
| Range (a shard or a run of shards) | replication policy, locality | current team; conditions Healthy, UnderReplicated(n), Relocating, Blocked(reason) |
| Move | range, source team, destination team, reason, priority | phase (Planned, Fetching, Fetched, Finishing, Done, Cancelled), bytes, last transition, owner |
| Exclusion | selectors | shards and bytes remaining, an estimate, the condition Done |
| Budget | per-server inbound and outbound moves, disk-write budget | in use |

To avoid multiplying writes by the number of shards, status is computed on demand and cached, not stored per shard. Only in-flight
objects (moves and exclusions) are persisted, as data moves already are. `(proposed)`

### Operations

The reconciler's behaviour is the set of operations it may perform. Each is one transaction on the system keyspace, or a short
sequence of fenced ones, and each must name what it requires and what it may not break. This table is the catalogue to review; it is a
draft, and the effect columns state the intent, not a checked reading of the code, except where marked.

| Operation | Trigger (observed differs from desired) | Effect | Must preserve |
|---|---|---|---|
| StartMove | a range has fewer healthy replicas than its policy, sits on an excluded server, or is out of balance | record the move and its destination, one transaction per chunk of the range | I1, I3 |
| FinishMove | the destination has fetched the data | make the destination the owner and remove the source, after re-verifying the move is still current | I1, I2, I3 |
| CancelMove | the move is superseded, the destination becomes unusable, or the DD restarts onto an invalid record | clear the destination and mark the record for deletion, leaving a tombstone if needed | I1, I3 |
| ResumeMove | the DD starts and finds a persisted move | validate it against the current keys; re-adopt into the queue or cancel it | I1, I3, no silent drop |
| Split | a range's size or write bandwidth passes its maximum | change range boundaries; in the existing DD each new piece is then relocated to the same team, which moves no data | I1 |
| Merge | adjacent ranges are small and quiet and share a team | change range boundaries | I1 |
| Exclude / Include | operator intent | change the server spec; the reconciler then emits StartMove for its ranges | I4 |
| Wiggle | operator intent | rotate servers through exclusion at a bounded rate | I4, I5 |

`(code)` for the move rows: a shard-encoded move is committed in chunks, each chunk one transaction that writes the shard's destination,
the server-to-shard mapping and the data-move record together, and the finish step re-verifies the record's phase and destination before
committing.

### Invariants

- **I1.** A range never has zero live replicas that hold the latest data, unless it is explicitly declared lost.
- **I2.** The last replica is never removed before its replacement is durable.
- **I3.** A move has exactly one owner, fenced by its id.
- **I4 (progress).** For every exclusion, its potential decreases within a bound, or a Blocked condition with a reason is set within a
  bound.
- **I5.** Budgets are never exceeded.
- **I6 (idempotence).** Reconciling with no change issues no writes.
- **I7.** In-flight moves never exceed slot capacity (soft, tiered by priority).

The potential is a number that must not rise: under-replication weighted by the redundancy deficit first, then bytes left on excluded
servers, then imbalance. "Stuck" is a flat potential while work is available, and raises the blocking reason. It must be chosen so it
cannot oscillate or be gamed; that choice is an open question.

### Controllers

Health derives conditions from teams and servers. Placement computes the desired team per range and emits moves ranked by risk,
durability first. The move executor runs each move as a state machine whose every step is an idempotent fenced transaction.
Split/Merge acts on shard metrics. Balance consumes budgets. Exclusion reports progress and a completion proof. Wiggle rotates servers.

### Partitioning

Key-range partitions, each with its own tracker, planner and executor on a worker, leased through the system keyspace. A server serves
many partitions, so its move budget is shared through a thin ledger. Partition by key range, not team set: teams come and go, ranges do
not. Only incremental work per partition: dirty-set queues and periodic scrubs, never a full re-list per tick.

### Verification

This is the part that makes the design different from a rewrite, so it states what each layer can and cannot show.

1. **Written specification.** TLA+ specifications of the operations above: each step a transaction; the environment includes DD
   crashes, server failures and stream breaks; the heuristics (which server to pick, which range to move first) are left
   nondeterministic inside the allowed set. Safety: I1 to I3. Liveness: the observed state converges to the desired state under stated
   fairness.
2. **Model checking.** TLC explores every state within chosen bounds. That finds real errors and is exhaustive only inside the bounds; it
   is not a proof. The specifications that exist today are listed below with their bounds.
3. **Proof (proposed).** For the core safety invariants, inductive-invariant proofs in TLAPS, which hold for all sizes; this is not done.
4. **Conformance (proposed).** The code can still differ from the specification, so the harness's operation logs are replayed through the
   specification's next-state relation: a divergence fails the check. Alternatively the specification generates scenarios that drive the
   harness.
5. **Simulation and runtime.** I1 to I7 as assertions in simulation and as a monitor on a live DD, because model checking cannot see the
   scale and resource failures (resume floods, memory growth, starvation) that motivated the work.

Statement of limit: after this, "the DD is correct" means that the specification's invariants hold at the model-checked bounds, that the
core safety invariants hold at all sizes where proved, and that the code has not diverged from the specification on the traces tested.
It does not mean that every behaviour of the production system is proved.

### Scale testing

A harness runs the real DD components over fake storage servers and a modelled placement, so that exclusion drains, restarts in the
middle of them and location-format switches run in a unit test at thousands of servers, with one named replay per recorded incident that
must reproduce on the existing DD and pass on the new one `(proposed for the replays)`.

## What exists today

| Piece | State |
|---|---|
| Read-only typed state view (`DDStateView`: servers, shards, moves, conditions such as UnderReplicated and MoveWithoutDataMove, exclusion progress counted in shards) | built, computed from the keys, takes no lock and writes nothing; progress is counted in shards, not bytes; a snapshot is not one consistent version |
| Interfaces in front of the tracker, queue and team collection, with an alternative queue selectable by a knob | built, off by default |
| Scale harness (real DD components over fakes, restarts, location-format switch) | built; fakes answer instantly and never fail |
| TLA+: data move, cancel and restart across DD crashes (3 servers, 2 to 3 moves, 2 chunks); queue admission; finish-stage lock order; starvation of a restored move; size-watch lifecycle | model-checked at those small bounds; they model today's mechanisms, not the reconciler |
| Specification of the reconciler, operations catalogue review, TLAPS proofs, conformance replay, controllers, partitioning, budget ledger | not started |

The specifications that exist found real errors in designs, and in today's behaviour: a latched launcher that loses a wake-up, a stale
drop that deletes a newer registration, and an urgent move starved behind a first-in-first-out finish lock `(measured, model checker,
small bounds)`.

## Path

Each stage is behind a knob, defaults off, and delivers something on its own.

- **S0, read-only:** the typed view and a conditions engine over the existing keys, with a `describe` query and the exclusion potential,
  validated against recorded incidents. No behaviour change. Started.
- **S1, the scale harness and incident replays** on today's DD. Harness built; replays not.
- **S2, shadow mode:** the new planner runs beside the existing queue, logging the moves it would make and comparing priorities and
  budgets.
- **S3, partition** the tracker and queue behind the ledger.
- **S4, cut over** by priority class, repair first, behind a knob; then retire the old gate and queue.

In parallel with S0 to S2, the specification can be written: it touches no C++.

## Alternatives Considered

- **Keep the actors and add checks.** Cheaper, but does not remove the copies whose divergence causes the failures; the checks would
  watch for the symptom.
- **A big-bang rewrite.** Rejected: it cannot be validated against existing behaviour; shadow mode and per-class cutover can.
- **Partition by team set.** Rejected: team membership changes, ranges do not.
- **The typed API as a cluster-facing service or special-keyspace view, not a library inside the DD.** More useful to operators and a bigger
  commitment. FoundationDB has key watches but no range watch, so live updates need a change log in the DD. Open.
- **Wrap or rewrite the existing queue, component by component.** Open; the second queue behind the interface is the first test of
  replacing one component.

## Testing Considerations

- Shadow mode compares the new planner's decisions with the existing queue's on real and simulated workloads.
- The invariants run as simulation assertions across the existing simulation suite, with the restart-during-drain workload.
- Each incident class has a named replay.
- A scale job nightly; a Kubernetes chaos job at 100k or more shards for end-to-end confirmation.

## Observability/Supportability Considerations

Conditions with reasons are the observability: `describe` for a range, a server and an exclusion, an event stream per object, and an
alarm when the progress potential is flat while work is available. The runtime monitor checks I1 to I7 against trace events.

## Rollout/Migration Considerations

All stages default off. S0 changes nothing. S2 changes nothing. S3 and S4 are per partition and per priority class, reversible by
turning the knob off, because the existing implementation keeps running beside the new one until cutover.

## Open questions

- Who owns this, and what is the staffing; a rewrite of an intricate component (teams, locality policies, large teams, bulk load, audits,
  wiggle, the CDC balancer shares its directory) risks new bugs, which shadow mode and the harness mitigate but do not remove.
- The potential function: choose it so it cannot oscillate or be gamed.
- Where the typed state API lives, and whether live updates need a change log.
- Numeric targets: the commit-latency SLO, bytes per shard, drain-time target, bulk-load restore time.
- How the policy expresses a different replica kind (for example an object-store replica) and what that needs from the log system.
- Whether the shard-encoded location format, required for bulk load, constrains per-range replica counts (it disables per-range large
  teams today).
- Whether commit proxies and the log system accept a varying replica count per range.
- Whether the DD's movement budgets should take per-server latency feedback (fewer moves for a server whose latency is high).
- Level of proof: TLC at stated bounds only, or TLAPS for the core safety invariants.
