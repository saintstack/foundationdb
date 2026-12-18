# Shadow planner (stage S2 of the reconciler path)

Status: the first slice is built (branch `dev/stack/dd-shadow-planner`, on `dev/stack/dd-queue-relocation-view`; off by default; traces only); the rest is a draft for discussion. Nothing here changes behaviour. Claims are tagged `(code)`, `(measured)`, `(inferred)` and
`(proposed)` as in `design/dd-reconciler.md`, whose stage S2 this expands.

## Objective

Run a level-triggered planner beside today's relocation queue, with no authority, and measure where its judgement of what needs
repair differs from what the data distributor (DD) actually asked for. The result is evidence for or against replacing the
event-driven path, collected on real and simulated clusters before any cutover (S4).

## What exists to build on

- A read-only typed view of the system keyspace that takes no lock and writes nothing: servers, shards with source and destination
  lists, persisted data moves, and conditions such as `UnderReplicated`, `OnExcludedServer`, `NoSource`, `MoveWithoutDataMove`
  (`fdbserver/core/DDStateView.h`) `(code)`.
- The queue behind an interface, `IDDRelocationQueue`, with a second implementation selectable by a knob (`DD_RELOCATION_QUEUE_IMPLEMENTATION`),
  usable only in the test harness `(code)`.
- What the real DD decided is held by the queue itself: `DDQueue` keeps a key-range map of the relocations waiting (`queueMap`) and one
  of those running (`inFlight`), each entry a `RelocateData` with the range, priority, health priority, reason, start time and trace id
  `(code: DDRelocationQueue.h)`. The requests arrive from the team trackers (health priorities), the shard tracker (split and merge), the
  rebalancers and the wiggle `(code, agent read)`.
- A scale harness with real DD components over fakes, and TLA+ models of the move lifecycle and of exclusion progress.

## Scope of the first slice

Repair only: shards with too few live sources, shards with a source on a failed or excluded server, and shards with a source on a
server the DD marks undesired. These are the health priorities (`PRIORITY_TEAM_*`, `PRIORITY_TEAM_CONTAINS_UNDESIRED_SERVER`,
`PRIORITY_POPULATE_REGION`). Not in the first slice: split and merge, rebalancing by disk or read load, the wiggle's choice of server,
bulk load, anything that picks a destination. The planner says which ranges need repair and why, not where to put them.

## Design

**Inputs.** The state view, read at an interval (`DD_SHADOW_PLANNER_INTERVAL`), and the queue's repair-priority entries (queued and
in flight) read through one new const accessor on `IDDRelocationQueue`, in the style of the existing `getUnhealthyRelocationCount()`
`(built: branch dev/stack/dd-queue-relocation-view, harness-checked)`. The simple queue returns none. No tap on the request stream, no per-request cost, and no access to the team collection's
memory: the planner sees what a restarted DD would see plus the queue's current work.

**Built `(code, measured)`.** `DDShadowPlanner` (`fdbserver/datadistributor/DDShadowPlanner.h` and `.cpp`) is a pure class over a
snapshot, the queue's entries and the time; the DD actor `shadowPlanner` in `DataDistribution.cpp` feeds it, behind
`DD_SHADOW_PLANNER` (default false, buggified on in simulation) with `DD_SHADOW_PLANNER_INTERVAL` (60 s), `DD_SHADOW_PLANNER_LATE_SECONDS`
(120) and `DD_SHADOW_PLANNER_MAX_EVENTS` (20). It traces `DDShadowPlanner` per reading and `DDShadowPlannerDisagreement` per finding
(`DDShadowPlannerReadFailed` on a failed read). A repair entry is one with a health priority other than healthy, redundant and wiggle,
or the failed-team priority; any other queue entry does not count as attending a need. Reasons: `NoSource`, `UnderReplicated`,
`UnknownSource`, `OnExcludedServer`, the same rules as the state view. Four unit tests (`/fdbserver/DDShadowPlanner/*`), one harness
test against the real queue (`/DataDistribution/DDQueue/Harness/ShadowPlanner`: every shard the keys show unrepaired is covered, no
Missed, Late or Spurious) and simulation seeds with the knob forced on at 5 s (`ExcludeIncludeStorageServers` 3 seeds,
`DDBalanceAndRemove`, `CycleWithKills`, `PerpetualWiggleStats` 2 seeds each: no `SevError`, no read failure, no Missed, Late or Spurious).
**A first version flagged Missed after two readings** and reported 4, 12 and 4 events in the first three seeds: one shard covering
the small simulated keyspace sat on an excluded server with nothing queued for about 20 s and was then repaired, which is the DD's own
reaction delay. Missed now needs the need to be older than the same bound as Late (`DD_SHADOW_PLANNER_LATE_SECONDS`), so both mean
"the DD should have had it by now". The simulated workloads are small (often one shard), so the absence of findings is weak evidence;
the seeded-defect criterion below was then met on a real cluster: seven processes on one machine, 5M rows, an exclusion of one storage
process, and the DD's repair reaction delay set to 100,000 s so it never reacts. The planner traced Missed for all 2,764 shards on the
excluded server from 125 s after the exclusion (age 120.17 s, reason `OnExcludedServer`) and nothing before; the exclusion trace's no-move
signal raised its warning at 105 s, with the potential flat; the control with default knobs queued repairs at once, every need was
attended, and there were no findings `(measured, 2026-12-18)`. One machine and one kind of defect. Spurious on a real cluster: eight processes, double replication, one storage process killed and
not excluded; the keys showed no need at any reading, and from 82 s after the kill (the DD's 60 s failure reaction) the planner traced 3,436
Spurious findings, falling to 901 at 342 s as the queued repairs gained destinations, with no Missed or Late `(measured, 2026-12-18)`.
Consequence for the design: a repair the DD makes because its failure monitor saw a server die is invisible in the keys, so a planner or
reconciler that reads only the keys sees it as spurious; failure observations would have to be written as keys or fed in (open for slice 2).

**Output.** One trace event per reading with counts by condition, and one event per disagreement (below), with the range, the
condition, the priority the DD used, and the ages involved. No relocation is issued `(proposed)`.

**Agreement.** Take two successive readings. For each range:
- *Missed*: the planner flags a repair condition in both readings, and the queue holds no repair-priority entry covering the range in
  either, and the range has no destination. The DD may be stalled or not have noticed.
- *Spurious*: the queue holds a repair-priority entry for a range the planner sees as healthy in both readings. The DD may be acting
  on a transient the keys do not show, or the planner may be blind to something.
- *Late*: both agree, but the entry's start time is more than a bound after the first reading that showed the condition.
- *Agree*: the rest.
What the queue's maps are, as read and then tested `(code, measured)`: `queueMap` and `inFlight` keep the latest request for each range
after the work has gone, so they are lookup maps, not the current state. The queue itself calls an entry live when it is in
`fetchingSourcesQueue` or its first source server's queue (waiting), or when `inFlightActors` has a live actor at its range (running);
the accessor applies the same tests. A first version that returned the map contents failed the harness (it reported finished
relocations as running). A new request over an occupied range folds the old entries into the new one: the start time is the
oldest, the health and boundary priorities are the largest, and `priority` is the largest of the three; so `priority` alone cannot say
that an entry is a repair, and each entry carries `healthPriority` (-1 if no health request is part of it). Entries are per key
range piece of the map. The harness compares the accessor with `activeRelocations` and `queuedRelocations` once a simulated second,
in the smoke, restart and supersede tests: the queued count always agreed; the running count was one low in 3 of 249 samples of the
supersede test and never high, which fits a finished relocation whose completion message the queue has not yet processed, so the
test counts only mismatches that persist into the next sample and none did.

A repair that finished between readings leaves no queue entry and a healthy range in the keys, so it is invisible and harmless; a
short-lived spurious request is likewise invisible, which is accepted. The two-reading rule is because a snapshot is not one version (`readVersionBegin` and `readVersionEnd` bracket it) `(code)` and a repair
that has just started is not yet in the keys.

**Knobs** (all default off) `(proposed)`: `DD_SHADOW_PLANNER`, `DD_SHADOW_PLANNER_INTERVAL`, `DD_SHADOW_PLANNER_MAX_EVENTS`.

## Known limits that shape the design

- **Persisted shards are fewer than the DD's shards.** A split boundary is persisted only when a move commits `(code)`. On a real
  single-machine cluster the DD reported 68,498 partitions while the keys held 23,969 to 29,956 boundaries during the first run
  `(measured)`; after a drain they reached 68,498 `(measured)`. A planner built on the keys judges coarser ranges than the DD acts on;
  a `RelocateShard` for a sub-range must be matched to the persisted shard that contains it.
- **Scan cost.** A full scan of 68,498 persisted shards took a median 0.43 s, at most 1.4 s, while the DD was loaded, and up to 17.7 s
  when the DD process was saturated `(measured)`. At 1.4 million shards, an order of magnitude more, the scan has to be paged and
  rate-limited `(inferred)`; the first slice reads at a long interval (tens of seconds) and skips the scan when nothing could have
  changed, as the exclusion trace does with its fingerprint.
- **No destination logic.** The planner cannot say a destination is wrong. Disagreements about where a move goes are out of scope.
- **Failure detection is not in the keys.** The DD detects a dead server with its failure monitor; the keys show it only once the
  server list or an exclusion changes. A *Missed* flag therefore cannot appear for a server that is down but not yet excluded, and a
  *Spurious* flag can: the planner sees only what was written. First slice: failed and excluded servers only, as in the exclusion
  trace `(inferred)`.
- **Locality exclusions** are not resolved to servers by the view `(code)`.

## Success criteria

The slice is useful if, on the harness and in simulation with kills, exclusions and restarts, and on one real cluster:
1. every disagreement class is explained by a named limit above or by a real defect, none is unexplained;
2. a seeded defect (for example the failed-locality gap, or a stalled exclusion) is reported as *Missed* within a bounded number of
   readings;
3. the planner's CPU and the extra keys it reads are bounded and reported.
It is abandoned or reshaped if disagreements are dominated by the keys' coarseness and the failure-detection gap, because then the
keys are not a sufficient basis for the design and the argument for a keyspace-driven reconciler needs revisiting.

## Testing

A simulation workload that runs the planner with the knob on during `ExcludeIncludeStorageServers`, attrition and
restarts, asserts no `SevError`, and reports disagreement counts; a harness test that seeds a shard with no destination and a
failed source and checks a *Missed* event; a replay of a recorded op log against recorded snapshots (the harness already records an op log
for the conformance replay) `(proposed)`.

## Questions for the owner

- Is a const accessor on the queue interface acceptable (read-only, called only by the planner, off by default), or should the shadow
  planner read only trace events? I read `DDQueue`'s coalescing of overlapping requests only in part; the entries' range and priority
  need checking against it before relying on them.
- Which real cluster, and for how long, is acceptable for the shadow run?
- Should the first slice include the wiggle's moves, since they are the only repair-priority moves the keys cannot explain
  (the wiggle's mark is in memory)?
