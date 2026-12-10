# Data Distribution: seams, regulated movement and a smaller per-shard footprint

Status: draft for discussion. Nothing in this document changes default behaviour. Claims are tagged `(code)` for what the source says,
`(measured)` for what a run showed (with its limits), and `(inferred)` for reasoning that no run has checked.

## Objective

Make the data distributor (DD) replaceable one component at a time, and use that to reduce the memory it holds per shard and to
regulate data movement so that it does not hurt foreground traffic. Every behaviour change is behind a knob that is off by default.
This document says what is being asked for, what the first changes are, how they are tested and how each knob is meant to end (become
the default, or be deleted).

It does not propose a new DD. It proposes the seams a new one would plug into, one tracker mode that uses less memory, a set of queue
behaviours that matter during large drains and restarts, and a harness that exercises the real components at scale with fake storage
servers.

## Background

The DD has four parts that matter here (`design/data-distributor-internals.md` describes them):

- The **team collection** builds teams of servers and answers "where could this shard go".
- The **shard tracker** keeps one size and bandwidth figure per shard, and asks for splits and merges. Today it runs two actors per
  shard: one long-polls a storage server for the shard's metrics (`trackShardMetrics`, calling `waitStorageMetrics`), the other turns
  each new size into a split or merge decision (`shardTracker`) `(code)`.
- The **relocation queue** (`DDQueue`) admits moves by source and destination busyness, runs them, and finishes them through a
  global lock on the finish stage (`DD_MOVE_KEYS_PARALLELISM`) `(code)`.
- The **persisted state** (`keyServers`, `serverKeys`, data move records) is what a restarted DD resumes from.

Two things motivate the work. The DD's resident memory grows with the number of shards, and a large exclusion or a restart in the
middle of a drain exercises parts of the queue that ordinary operation does not.

## Requirements

Proposed, for discussion. A requirement is only useful if one can answer "does the system meet it", so each has a check.

1. **Nothing changes by default.** With every new knob at its default, DD behaviour is unchanged. Check: same-seed simulation runs of
   the base and the changed binaries, buggify off, give the same event stream (see Testing).
2. **Replaceable components.** The tracker, the relocation queue and the team collection are used through interfaces and built by
   factories, so an alternative implementation can be selected by a knob and compared. Check: the knob-off path constructs the existing
   classes.
3. **A smaller tracker footprint.** The tracker's per-shard memory is reduced without delaying the detection of shards that need
   splitting. Check: resident memory of the DD process at the same shard count; detection latency of growth past the maximum size.
4. **Sizes are real.** A shard that cannot be read has no size; nothing is substituted for it, because one invented size moves the
   maximum shard size every shard is judged against. Check: a test where reads fail for part of the keyspace asserts that those shards
   stay without a size and that nothing is split or merged on a guess.
5. **A restart re-adopts every persisted move into the queue**, where it stays visible to reordering and to supersession by newer
   moves; it is not held outside the queue by a count, and it is not dropped silently when it cannot launch. Check: the restart
   workload (`DDRestartMoves`) and the harness restart scenarios.
6. **Repair cannot be starved by rebalancing.** The finish stage orders by priority, a cap on fetched-but-unfinished moves exempts
   urgent priorities, and a restored move is not deferred by source busyness. Check: urgent-stream latency in the queue harness with
   and without the priority-ordered finish lock.
7. **Movement is regulated against the foreground.** Admission should use budgets (destination durability lag and disk queue, source
   read load, commit latency), not move counts. This document does not implement that; it only keeps the queue changes compatible with
   it.
8. **Partition by key range.** Teams come and go, key ranges do not.

Not requirements, listed so that nobody assumes them: elastic per-shard replication driven by load; per-replica hot and cold flags; a
declarative, API-server-like DD. They are directions the seams keep open.

## Design Overview

The approach is a strangler: put an interface in front of each component, keep the existing implementation as the default, and add an
alternative behind a knob only where there is something to measure.

```
DataDistributor ──> IDDShardTracker      ──> DataDistributionTracker (default)
                │                          └─> same class, DD_TRACK_METRICS_TABLE (sweep instead of per-shard actors)
                ├─> IDDRelocationQueue   ──> DDQueue (default)
                │                          ├─> DDQueue with queue-behaviour knobs
                │                          └─> a second, simpler queue (DD_RELOCATION_QUEUE_IMPLEMENTATION=1, harness only)
                └─> IDDTeamCollection    ──> DDTeamCollection (default)
```

Knobs fall into three groups: tracker memory, queue behaviour, and test-only. The harness (`DDFullHarness.cpp`, `DDQueueHarness.cpp`)
runs the real team collection, relocation queue and shard tracker over fake storage servers and a modelled placement, so that a drain
of thousands of servers, a restart in the middle of it, or a switch of location format can be run in a unit test.

## Detailed Design

### Seams

`IDDShardTracker`, `IDDRelocationQueue` and `IDDTeamCollection` expose what `DataDistributor` and its peers use; factories
(`makeDDShardTracker`, `makeDDRelocationQueue`, `makeDDTeamCollection`) build the default class. `IDDTxnProcessor` gains
`cleanUpDataMove`, so the queue no longer reaches into the database context. With the knobs off nothing else changes. `(code)`

### Tracker: one sweep instead of two actors per shard (`DD_TRACK_METRICS_TABLE`)

In table mode a shard is a row (a range and a metrics cell). One actor, `metricsSweep`, reads the metrics of every shard in key order,
`DD_TRACKER_SWEEP_BATCH` ranges per request and one request every `DD_TRACKER_SWEEP_INTERVAL` once every shard has a size, through
`IDDTxnProcessor::getStorageMetricsBatch` (today a request per range, run in chunks of 100; a single batched RPC is future work). A
size is applied by the same rules the long-poll used: nothing happens while it stays inside the bounds derived from the previous size;
otherwise the stats cell is updated, `dbSizeEstimate` is adjusted and the split/merge evaluator is started if the size could need one.

Rules that make it safe `(code)`:

- **Startup waits for real sizes.** `trackInitialShards` waits for every shard's first size, as today. A shard whose read keeps
  failing stays without a size; the sweep retries it after a delay that doubles up to 30 s and traces `ShardSizesMissing`. Nothing is
  substituted (no average, no maximum).
- **A shard created after startup is sized at once** (`sizeNewShards`), not at the sweep's next pass: the relocation queue waits for a
  shard's size before it moves it, so every split would otherwise wait for a pass.
- **Physical-shard mode falls back** to the per-shard actors, which it needs.

What the sweep costs is detection latency: a size change is acted on when the sweep next reaches the shard (a pass is
shards / batch size seconds at one request per second). A push path for the urgent case (growth past the maximum) is prototyped
against fakes only and is not part of this change; its design and the properties checked in a TLA+ model are in the Alternatives
section.

### Relocation queue behaviours

Each is a knob, off by default `(code)`:

| Knob | Behaviour | Why |
|---|---|---|
| `DD_HOLD_BUSYNESS_UNTIL_COMPLETE` | A move's source and destination slots are released when it completes, not when its fetch completes. | With a slow finish, the queue otherwise keeps launching while fetched moves wait for the finish lock. |
| `DD_MAX_FETCHED_UNFINISHED` | Do not launch more moves while this many have fetched and not finished; unhealthy-class priorities are exempt. | Bounds the pile waiting for the finish stage. |
| `DD_ADOPT_RESTORED_MOVES_INTO_QUEUE` | A restored move enters the queue's own structures, waits for busyness like any move, is superseded by a newer overlapping request while queued, and waits for an overlapping in-flight move instead of preempting it. | Today a restored move is launched directly and is silently dropped if it fails the source check. |
| `DD_PRIORITY_ORDERED_FINISH_LOCK` | The finish lock admits waiters by priority (a restored move first) instead of in arrival order; `FlowLock::take` takes an optional waiter priority. | Urgent repair must not wait behind rebalancing at the finish stage. |

`FlowLock::take` with the default waiter priority 0 keeps strict arrival order, so other users of `FlowLock` are unchanged `(code)`.

### A second queue behind the interface

`DD_RELOCATION_QUEUE_IMPLEMENTATION=1` selects a second, simpler `IDDRelocationQueue` (`DDRelocationQueueSimple.cpp`). It exists to show
that the seam works and to compare against: the queue harness runs both on the same scenarios. It is not feature-complete (it has one flat
slot per move and does not preempt overlapping in-flight work), it is selected only by a knob that defaults to 0, and the intent is to
delete it or grow it into a replacement once a replacement is wanted. Its tuning knobs are `DD_SIMPLE_QUEUE_PRIORITY_TIERS`,
`DD_SIMPLE_QUEUE_URGENT_FINISH_SLOTS` and `DD_SIMPLE_QUEUE_CAP_COUNTS_ALL_MOVING`. `(code)`

### Other tracker knobs

Three smaller tracker knobs sit beside the table mode, each off by default: `DD_LAZY_SHARD_TRACKER` defers a shard's split/merge evaluator
until its size could need one; `DD_RELEASE_INIT_DATA` frees the initial-data snapshot once the DD has started;
`DD_USABLE_REGION_SWEEP` replaces one usable-region check actor per shard with one actor. In the harness they save about 976 bytes per
shard, about 220-240 bytes per shard and 520-729 bytes per shard (with the shard-encoded location format on), respectively; in the real DD
at 68.5k shards the first two are not distinguishable from the default (the second knob's expected saving is below the run-to-run noise).
`(measured)`

### Test-only knobs

`DD_TEST_FINISH_COMMIT_DELAY`, `DD_TEST_MAX_INFLIGHT` and `DD_TEST_RESTORED_MOVES_CHECK_SRC_BUSYNESS` exist for simulation tests and are
not intended for operators.

### Knob lifecycle

Every knob here must end. The proposal is: a knob is promoted to the default when its behaviour has run clean in the simulation
matrix and on a non-production cluster with the measurements below holding; otherwise it is removed.

| Knob | Default | Evidence so far | Intended end |
|---|---|---|---|
| `DD_TRACK_METRICS_TABLE` (+ `DD_TRACKER_SWEEP_BATCH`, `DD_TRACKER_SWEEP_INTERVAL`) | off | Real DD, one pod, ~68.5k shards, one run per arm: 636 MiB against 1,053 MiB at the first sample after load (-40%); a heap profile attributes the difference to the per-shard long-poll call chain. Simulation matrix clean (66 of 66). | Promote after a run at the target shard count and a batched RPC; or remove. |
| `DD_HOLD_BUSYNESS_UNTIL_COMPLETE`, `DD_MAX_FETCHED_UNFINISHED` | off / 0 | Queue harness and simulation only. | Needs a non-production drain with a slow finish before promotion. |
| `DD_RELOCATION_QUEUE_IMPLEMENTATION` (+ `DD_SIMPLE_QUEUE_*`) | 0 | Harness comparison only. | Delete, or grow into a replacement when one is wanted. |
| `DD_LAZY_SHARD_TRACKER`, `DD_RELEASE_INIT_DATA` | off | Harness savings of ~976 and ~230 bytes per shard; not distinguishable from the default in the real DD (noise ~45 MiB at 68.5k shards). | Delete unless a run at the target shard count shows a saving. |
| `DD_USABLE_REGION_SWEEP` | off | Harness only: 520-729 bytes per shard with the shard-encoded format on. | Promote with the table mode or delete. |
| `DD_ADOPT_RESTORED_MOVES_INTO_QUEUE` | off | Harness: without it 8 of 20,000 restored moves were dropped on a restart. `DDRestartMoves` simulation workload. | Promote after a non-production restart-during-drain run. |
| `DD_PRIORITY_ORDERED_FINISH_LOCK` | off | Harness: urgent mean latency 1,498-2,905 s with FIFO against 43.9 s ordered, in a model of 10,000 rebalance moves and 200 urgent ones. | Same. |

## Alternatives Considered

**Tracker replacements** (`(inferred)` unless stated):

- *A. One subscription stream per storage server* (push, batched): preserves latency and removes the 600 s renewals; needs a new RPC, a
  protocol-version gate and a watch lifecycle (registration, move, split, merge, stream break).
- *B. Pull sweep*: the chosen first step. Cheapest on the server and simplest to make fail safe; latency is the pass time.
- *C. Hybrid*: the sweep for everything plus a stream for the urgent threshold only (a shard passing its maximum size). A prototype
  against fake storage servers (not in this change) saw growth in 100,000 shards within the 50 ms polling step against a median of 46.6
  s and a maximum of 93 s for the sweep alone, and read about 50 times fewer ranges `(measured, fakes only)`. A TLA+ model of the watch
  lifecycle (generation-numbered registrations, answer at registration for a range already over, re-registration after a stream
  break) holds at 2 and 3 cells with two servers; without the generation, a stale drop deletes a newer registration, and without the
  answer at registration, growth during an unwatched window is lost `(measured, model checker, small bounds)`. C is the intended
  path to low latency if the sweep's is not enough; it needs the storage-server RPC.

**Other options:**

- *Big-bang rewrite of the DD*: rejected; it cannot be validated against the existing behaviour.
- *Partition by team set instead of key range*: rejected; teams change, ranges do not.
- *Coalescing adjacent shards into one larger move*: was tried and reverted.

## Testing Considerations

- **Unit tests** for the new paths run in the existing `fdbserver_datadistributor_test` binary; mutations of the code under test make
  them fail (checked by hand).
- **Simulation.** The 66-run matrix (11 DD tests, three seeds, two table-mode arms) exits clean with no severity-40 events. New knobs
  that are cheap to randomise are buggified in simulation.
- **Knobs-off equivalence.** The base and the changed binaries were run on the same seeds with buggify off (8 tests, 3 seeds, 24
  pairs). Every pair has identical event counts except `Knob` (+18, the new knobs being logged), `CodeCoverage` (+2) and three
  allocator-sampling types that vary between runs of one binary `(measured)`. This is a deterministic sample, not a proof for production.
- **Harness.** The full-DD harness runs the real team collection, queue and tracker over fakes up to 4,000 servers, with restart,
  kill, location-format-switch and merge scenarios. Fakes answer instantly and never fail, so latency and failure-handling results are
  indicative only.
- **Real DD.** A multi-process cluster in one pod (one storage server, the DD alone on its own process), about 68.5k shards, one run
  per arm, resident memory every 30 s. Not run at 275k shards.

## Observability/Supportability Considerations

Table mode traces `ShardSizesMissing` (shards without a size, the first of them and the retry delay) when a pass leaves shards unsized;
startup keeps the existing `TrackInitialShardsMetricsComplete` and `DDInitDone`. No new metric is required to run the knobs off. A
`MovingData` report of finish-lock occupancy was tried and reverted. `ddstate` (`DDStateView`) is a read-only typed view of the DD state in the system keyspace (shards, servers, exclusions, data moves, conditions such as an under-replicated shard or a move without a record, and exclusion progress counted in shards); it takes no lock and writes nothing, and the restart workload uses it to check progress.

## Rollout/Migration Considerations

All knobs default off and need no data or format migration: table mode and queue behaviours do not change persisted state. Rollback
is turning the knob off; the tracker and queue rebuild their state from the system keyspace as they do today. The order of promotion is
the order in the lifecycle table, one knob at a time, each after a non-production run at the target shard count.

## Measured results and their limits

| Result | Value | Limits |
|---|---|---|
| Real DD memory, default vs table | 1,053 vs 636 MiB at ~68.5k shards (first sample after load); 1,123 vs 864 at the last sample | One run per arm; one storage server; two default runs differ by 44 MiB |
| Lazy tracker, release of init data | Not distinguishable from default in the real DD | Same noise; the harness predicted ~64 MiB and ~16 MiB; the heap profile bounds the lazy saving at ~3.5 MiB at 8.8k shards |
| Where the table saves memory | ~3.9 KB per shard in the long-poll call chain's coroutine frames and request state, of ~5.5-7 KB per shard | Heap profile at 8.8k shards, one run per arm |
| Table drain speed | Not established | Early runs on another machine suggested slower; with new-shard sizing, ranges overlap the default's |

## Open questions

- Is the per-shard memory worth a batched metrics RPC on the storage server, and the push path for the urgent case?
- What shard count and cluster shape should gate promotion of the table mode?
- Should the queue-behaviour knobs be promoted individually or as a set?
