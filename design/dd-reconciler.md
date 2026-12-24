# Data Distribution as a reconciler

Status: direction, for discussion. The reconciler itself is not built. What exists (a read-only state view, interfaces in front of the DD's
components, a scale harness, and six small TLA+ models of today's mechanisms) is listed under "What exists today". It is not agreed scope. Claims are tagged `(code)` for what the source says, `(measured)` for what a run showed (with its limits), `(inferred)`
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

Out of scope here, listed so that nobody assumes them: elastic per-shard replication driven by load (more replicas for hot ranges, fewer
for idle ones); a hot or cold flag on each replica of a range; and a team that mixes full replicas with an object-store replica. The
design must keep each of them expressible as a policy (see "Policy"), without changing the model; it schedules and specifies none of
them.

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
draft, and the effect columns state the intent, not a checked reading of the code, except where marked: `(code)` means the author read it at the
code commit this document is based on; `(review)` means an independent review of this table against the code reported it and the author has not
rechecked it; `(recheck)` means the claim was read from the code in a later pass by a subagent, with the author spot-checking a few lines; `(2nd review)` and `(3rd review)` mean a second or third independent review of this table against the code reported it, and the author
rechecked only the points the wiki journal lists. `(agent read)` means a subagent read the code at the commit of the branch `dev/stack/dd-inflight-repro` and the author has not re-read it, except where the cell says the author checked the point. An unmarked cell is intent.

| Operation | Trigger (observed differs from desired) | Effect | Must preserve |
|---|---|---|---|
| StartMove | team-health priorities (replicas lost or too many, undesired or excluded servers, wiggle, populating a region), under-replication repair, enforcing a move out of a physical shard, split, merge, rebalancing by disk, read load or storage queue, bulk load, a retry after a destination failed, and recovery of a move at DD start (which also re-emits unhealthy-team and split relocations) `(2nd review)` | the destination is recorded one transaction per chunk of the range, each checking the move-keys lock; only the shard-encoded format also writes a data-move record and takes a move id, the original format writes the destination on the shard alone; a start of several chunks is not atomic, and a partial shard-encoded start leaves the record in Prepare until the last chunk sets Running `(2nd review)` | I1 (a start only adds a destination), I3 (lock-fenced in both formats, id-stamped only in the shard-encoded one); I5, I7 are limits in the DD's memory, not enforced in the keys. The original-format start gives up after a bounded number of retries (50 by default) and the queue then retries with a new team `(recheck)`; the shard-encoded start is a loop with no cap, and it returns early without writing when its record is already Running (without re-checking the destination), throws when the record is Deleting or mismatched, and writes Deleting and throws when asked to cancel `(code)`. A start that fails part-way (a removed destination, a lost lock, a conflict, a cancel) leaves the record and the destinations the earlier chunks wrote `(3rd review)` |
| FinishMove | started right after the start, not by a signal that the data has fetched: it waits, outside any transaction, for each destination to be readable; with remote regions a destination that is already a complete source is skipped `(2nd review)` | per chunk: read, wait, read again and commit; makes the destination the owner and removes the source. Both formats re-verify that the destination still matches the plan; the shard-encoded format also re-verifies that the record exists, is Running, and that each sub-range carries the move's id `(code)`. The last chunk clears the record. The original format gives up after a bounded number of retries (50 by default, and after repeated transaction-too-old); the shard-encoded format caps only its "changed during the wait" branches, not a destination that never becomes ready `(recheck)`. The queue retries a give-up for three error codes only (a removed destination, too many finish retries, too many start retries) and sends every other error out of the relocator `(code)` | I1: finish never contacts a source; a destination that has failed blocks it for ever, because waiting on a failed server never returns `(code)`; I2: finish waits for "readable" and never reads the durable version in the reply; on the storage server, a fetched shard is signalled readable only after the transferred version is durable there (`storageserver.cpp:8373-8377`, `8473-8479`) `(code)`; the move-in-shard path waits for durability of its final apply version before it signals readable, and the checkpoint data's durability rests on RocksDB's own handling of its import and ingest calls: the sharded store's restore adds no sync of its own and returns when they return, and the range mapping is made durable by a later commit; restoring the same range twice in one process fails cleanly, and after a crash a second restore may hit an assertion on an already-initialised physical shard (inferred from the code, not run) (`storageserver.cpp:8859`, `9016`, `9068`) `(recheck)`. Durable on the destination's own disk only: a replica count is what protects against losing that server `(code)`; no path was found by which a destination crash after finish loses data no source holds `(3rd review)` |
| CancelMove | a shard-encoded move whose destination becomes unusable, a restored move that gave up after many retries, a bulk-load placement miss, supersession by another move, and at restart a bulk-load or cancelled record, or any record when the target format is the original one `(review)` | when the record exists, one transaction clears the destination and deletes the record (Deleting only for a partial chunk); when it does not, a tombstone (a Deleting record with no ranges) is written. A background clear follows only if the caller asks for one, and the cleanup run by a conflicting start does not, so that tombstone stays until the next DD start `(2nd review)`; leftover tombstones are cleared at DD start without a lock check `(code)`. `cancelDataMove` has two callers: a new relocation that overlaps an in-flight one (shard-encoded only, and the new move waits for the cleanup) and the relocator's exit `(code)`; a new overlapping relocation is skipped, not superseding, when the in-flight one has finished fetching, has a live actor, is not contained in the new range, has at least the new one's priority, and the new one is below the unhealthy-team priority; a destination team found unhealthy cancels only in the shard-encoded format, the original format keeps polling `(recheck)`; at restart cancel-flagged relocations are sent for records in either format `(recheck)`. The original format has no cancel when no record exists: the next start overwrites the destination. A start that is asked to cancel writes Deleting and throws, without clearing the ranges `(code)`; moving to the original format clears every record at once, with no per-move cleanup; an overlapping new relocation cleans up in the shard-encoded format only `(3rd review)` | I1 (the source is untouched), I3 (a tombstone blocks a late start with the same id) |
| ResumeMove | the DD starts and finds persisted moves | valid shard-encoded records are re-adopted with the persisted destination, bypassing the source-side admission limit; bulk-load, cancelled and (when the target is the original format) all valid records are cancelled; tombstones are skipped and cleaned later. In the original format there is no record: a shard whose destination is the anonymous sentinel is queued again as a new relocation, with no destination, so it may choose another one `(2nd review)`; `ReplanMove` in `Reconciler.tla` is that case, and the harness replay shows it `(measured)` | I1, I3; "no silent drop" is not guaranteed: a non-anonymous destination with no record is only logged at error severity, and only when the target format is the new one and records exist `(2nd review)` |
| Split | a range's size or write bandwidth passes its maximum; also carving a shard for a bulk load, and, in large-team mode, cutting persisted shards at user range-configuration boundaries when the DD starts, in memory `(2nd review)` | in memory only: the tracker restarts the children's trackers and defines each child with the parent's team, then sends one relocation per child except one random child that gets none `(code)`; the relocation wants new servers, so a child usually goes to a different team and moves its data `(code)`. The boundaries become persistent only when the first move of a child commits. A DD crash in between loses the split and the tracker recomputes it from sizes `(review)` | I1, I2, I3 through the move; I5, I7 through the queue |
| Merge | adjacent ranges are small and quiet for a delay, subject to limits: no healthy-team-zero state, not across the system-key boundary or a range-configuration boundary, not into a bulk-load range `(review)`. They need not share a team | one relocation for the whole merged range `(code)`; it asks for a team inside the intersection of the sources and, if none exists, falls through to normal team selection, which moves data `(review)`. The move's start coalesces each destination's server keys over the range, so server-keys boundaries can change at start, while key-servers boundaries are written at start without coalescing and removed by the finish, chunk by chunk `(code)`; cancelling a merge leaves the old key-servers boundaries `(3rd review)` | I1, I2, I3 through the move; I5, I7 through the queue |
| Exclude / Include | operator intent (the exclusion keys are written outside the DD), and server health or configuration: failure, wrong data centre, wrong store type, version lag `(review)` | the DD writes no exclusion key `(code)`. Its in-memory server tracker marks the server undesired and the team tracker emits relocations of its shards, at a higher priority if a team holds a failed server `(review)`; the exclusion is finished by RemoveStorageServer | I4 as a contract to build: today nothing bounds how long a drain waits `(review)` |
| FailedServerRemoveKeys | the operator marks an address failed; the DD tears down its team collections and runs this once, for one server per DD generation `(2nd review)` | per page of keys, one lock-checked transaction strips the server from every range's source and destination lists and clears its server keys, with no queue and no budget; a range whose source list becomes empty (after trying read-write destination servers) is assigned, as an empty range, to one random team chosen for the call: preferably a healthy team without the server, otherwise any team with another server, which can be unhealthy or short (with none the call fails) `(code)`. With fewer than K usable servers this can be a team whose only member is dead (`RM_team.cfg`); when repair is possible the range recovers (`RM_team_live.cfg`); any move record on it is cleared or marked Deleting. The range is written with a persistent empty-range marker, which a later move overwrites; nothing records it as lost, and the loss is also traced `(code)` | Marking an address failed already goes through a safety check unless the operator adds FORCE (`exclude failed` against `exclude FORCE failed`): the DD refuses when a team would be left below `DD_EXCLUDE_MIN_REPLICAS` (default 1) members, but it counts members whether or not they are down, so a team with one member already down passes when the other is marked failed; nothing re-checks at removal time, because FORCE is a transaction option and is not stored `(code)`. Decision: refuse unless FORCE when the server is the only live holder; `DD_EXCLUDE_SAFETY_COUNTS_LIVE` (default off) makes the existing check count only live members (branch `dev/stack/exclude-failed-live-check`, harness test `ExcludeFailedSafetyCountsLiveMembers`) `(measured)`. Owner decision (2026-12-14): FORCE keeps working as today, a client-side bypass of the marking-time check that is not stored, so no removal-time re-check and no persisted flag; the window between the check and the removal is accepted | I1 is not preserved today: a live last copy can be dropped (`Removal.tla`, `RM_today.cfg`); a guard and a persisted lost-range record are checked in `RM.cfg` |
| RemoveStorageServer | an unhealthy server (excluded, failed or undesired) whose server keys are all false, polled once a second `(review)` | one lock-checked transaction clears the server's entries in the server list, tag and metadata keys `(review)` | M3: only an owner-less server; I1, I2 |
| BulkLoadTask | a bulk-load job's task is scheduled; the DD persists the task as Triggered, publishes it to an in-memory task collection that blocks boundary changes in its range, and sends one relocation for the task range, after cutting shards at its two ends in memory `(code)` | the shard-encoded start attaches the task to the move and, in the same transaction as the last chunk, sets the task Running with the move id; the finish sets it Complete `(2nd review)`. The destination must be disjoint from the range's owners; a task whose phase has moved on cancels the start. The move does not go through the source admission limit `(2nd review)`. A task is abandoned if its persisted state leaves Running or Complete (polled every minute), and at DD start its moves are cancelled and re-issued `(code, 2nd review)` | I1, I2, I3 through the move; M6 (destinations are not checked against other moves, and an overlapping relocation drops a bulk-load task it only partly overwrites `(code)`); I5, I7 are bypassed |
| TSSLifecycle | the recruiter adds a testing storage server paired with a storage server, within the configured count; the pair's removal removes it `(code)` | a TSS has a pair, is tracked beside the storage servers, and is skipped by wiggle and failed-status handling `(code)`. A move waits for its pair's destination to report fetching with a timeout and ignores errors; at finish it waits for the pair in parallel only while a counter allows, then ignores a slow one. Removal of a storage server erases its TSS mapping and quarantine entry in the same transaction `(code)` | I1 unaffected: a TSS never holds the only copy; the move must not block on one (it does not, by the timeout and the counter) |
| RegionReplicaMarker | DD start (clamp the per-datacenter replica count down to the team size and clear other datacenters' keys), then once the datacenter is healthy `(recheck)` | writes `datacenterReplicas/<dc>` outside the move-keys lock, and `rebootWhenDurableKey` when the count grows; a later `configure regions` requires the key (`REGION_NOT_FULLY_REPLICATED`) `(recheck)` | gates a configuration change; M1 (not lock-checked) |
| SnapshotPause | a snapshot request to the DD (`ddSnapCreate`) | `trySetSnapshot` succeeds only when the in-memory state is ENABLED, else the request fails with `operation_failed`; the DD is then disabled in memory only. It does not wait for moves in flight and does not consult the queue or tracker: every lock-checked transaction fails with `movekeys_conflict` while disabled, and the lock poll (every 5 s) turns that into a teardown of the tracker, queue and team collections, after which `init` waits (1 s poll) until the state is ENABLED again. A snapshot that ends before the teardown is evaluated makes the DD exit and be re-recruited instead. Sequence: set `writeRecoveryKey`, disable log pops, snapshot storage servers (tolerating one failure), then logs (none), re-enable pops, snapshot coordinators, clear `writeRecoveryKey`; a database-info change or 300 s ends it with an error and the DD is re-enabled `(agent read)` | I3 (no placement writes during a snapshot). Gaps: `writeRecoveryKey` is cleared only on success, so any failure or timeout leaves it set and a later recovery treats it as recovery from a snapshot `(code: DataDistribution.cpp:3902-3920 is the only clear; the error path only re-enables pops)`; a transaction that began before the snapshot flag was set can commit after it, because the flag is read at begin and the lock at commit (`DDMode.tla`, `DM_today.cfg`) `(measured)`; a reading of the code found no harm (a start only adds a destination; a finish re-reads the flag after its destination is durable and readable; restore replays the logs, whose pops are held off), though the comment in the snapshot test, that no data movement is allowed during a snapshot, can be violated by the window `(agent read)`; the in-memory state is reset if the DD process is recreated |
| Wiggle | the operator's on/off switch `(review)`; the server is chosen automatically, oldest or wrongly configured first `(review)`. The wiggler pauses while the relocation queue is busy with unhealthy relocations, healthy teams are too few, or the best team is stuck, and it starts paused after a DD restart `(code)` | no exclusion key is written. The wiggler marks the server WIGGLING in the DD's memory, which makes it undesired so its data moves off, and waits for the server to leave the server list; recruiting a replacement can begin as soon as the server is marked `(2nd review)`. A pause reverts the status to NONE, and a status already set by an operator exclusion is not overwritten `(code)`. The persisted writes are the wiggle id and metrics, outside the move-keys lock `(review)` | I4 is not provided: the wait for removal has no bound, and an operator exclusion on the wiggled server's exact address and port overwrites WIGGLING, and removing it leaves the wiggler waiting on a server nothing drains until the next pause or restart (`Wiggle.tla`, `WG_today.cfg`; the status loss is reproduced in the real team-collection logic by the harness test `WiggleStatusAfterExclusionRemoved` on the branch `dev/stack/wiggle-include-stall`, with a fix behind `DD_WIGGLE_RESTORE_AFTER_INCLUDE`, default off) `(measured)`; the draining invariants of exclusion and removal apply; I6 does not hold: the metric reset runs whenever the switch reads off, including at DD start `(2nd review)` |
| Configure | `configure` of replication, storage policy, regions, usable_regions or engine (and any `\xff/conf/` change through `changeConfig`) | the transaction also writes a new `moveKeysLockOwnerKey` and the commit forces a transaction-system recovery; the DD is not restarted by recovery but by its own lock poll (5 s), which throws `movekeys_conflict`, tears down and, because mode is on, rethrows, so the DD role exits and is re-recruited; the new DD takes the lock first, then loads the configuration `(agent read)`. An increase in replication makes the old teams bad (no healthy team until new ones are built; with large-team mode off) and an empty healthy-team list stops placement until one exists; a decrease makes the larger teams bad and moves their shards to right-sized teams (with large-team mode on, which is the default unless location metadata is shard-encoded, a larger team that satisfies the policy is not bad and shrinks only through the init-time relocations) `(agent read)`. The replica-count key is raised only after all servers are healthy | every placement write is lock-checked; a raw write under `\xff/conf/` bypasses the lock bump and the DD keeps the old configuration until something else restarts it `(agent read)`; M1: several writes are not lock-checked (`updateReplicaKeys`, the replica-count key, storage metadata, the wiggle's metadata, the data-move tombstone cleanup) `(agent read)` |
| RegionChange | usable_regions changes, or the primary data centre changes | 1 to 2: the remote collection is inert until the logs are recruited; every shard with no remote servers gets the populate-region priority (600) from the empty remote team and, when location metadata is shard-encoded, from the shard tracker's sweep (`checkShardUsableRegions`, every 0.5 s); the destination is one remote server with the rest of the team as extra servers `(agent read)`. 2 to 1: after the restart the old remote servers are counted as primary, so teams are twice the size, become bad or large, and shrink through the unhealthy-team path; the remote servers are marked undesired and wrong-configuration and removed after they drain; the DD clears the remote region's replica key (not lock-checked) `(agent read)`. Failover: the DD has no failover logic; it reads the primary data centre from the master's locality once at start; with a dead remote data centre and usable_regions still 2 the team trackers stay quiet (no healthy team), and the code says in a comment that the DD can get stuck there `(agent read)` | I1 through the move. Checked `(agent read, the drain claim re-read by the author)`: a move's source is dropped in the same commit as the cutover, after the destination is readable, in both formats; cancelling a restored move never removes its source; after 2 to 1 the old-remote servers are still tracked by the primary collection (it is given an empty, present list of other regions, so it accepts them) and `isCorrectDC` is false for them, so they are drained and removed only when their server keys are empty. A restored move whose destination spans both regions has no exact team after 2 to 1 and is cancelled after 50 one-second retries, then redone as a fresh move. Gaps (`RegionChange.tla`: the missing guard loses data only if servers of the dropped region stop receiving writes `(measured, assumption)`; a later reading of the code contradicts that assumption, since such a server either keeps receiving its tags, or dies with `worker_removed` when it was behind, and a lagging source cannot satisfy a fetch `(agent read)`, and the log-router side of recovery was read too, with no path found where such a server stays alive and misses committed mutations; not read: a 2 to 1 where the removed region was the old primary), so this is probably not a loss path). A different cost of 2 to 1 `(agent read)`: the new tlogs' recovery waits for every tag in `allTags`, including each removed-region server's, to be popped past the recovery version; a removed server that was behind the new epoch dies and never pops, and its tag is popped only when the DD removes it after draining it. That delays `FULLY_RECOVERED`, old-generation cleanup and snapshots with no timeout; it does not stall commits (accepting commits is set before) or the DD; but each further recovery in the meantime adds an old generation, with a delay past 70 and a hard stop at 100 (`ClusterRecovery.cpp:1743-1761`): `configure usable_regions=1` has no check that the surviving region holds a complete copy (the completeness marker is checked only when going to 2, and not with FORCE); the controller's failover checks only version difference and health, not that the remote region is fully replicated; a failover that does not bump the lock leaves a running DD with the primary data centre it read at start, which `(inferred)` affects labels and bulk-dump targets, not placement, because every shard still needs a team per region |
| StorageEngineMigration | the configured engine differs from a server's reported engine (a server that has not reported counts as correct); `storage_migration_type`: disabled (nothing), aggressive, gradual | aggressive: after 60 s and a healthy cluster, every wrong-engine server is marked for removal in one pass, so it is undesired and wrong-configured and drained through the normal unhealthy-team path (priority 700); gradual: the wiggler takes wrong-engine servers first (priority 141 for the team if the wiggled server is the only wrong one); the replacement is recruited with the configured engine, or the wiggle's engine when set; removal is the RemoveStorageServer row `(agent read)` | I1, I2 and M3 (a server is removed only after its server keys are empty); aggressive paces nothing beyond the relocation queue; the wrong-engine flag is computed when the server tracker starts, so a changed configuration reaches servers only after a restart `(agent read)`; the wiggle's mark is in memory (Wiggle row) |
| DataDistributionMode | `datadistribution off|on`, and the rebalance switches `disable|enable rebalance, rebalance_disk, rebalance_read`, and `ssfailure` | mode off writes the mode key and the lock owner, so the DD tears down as in Configure but does not rethrow (mode off), and waits in `init` (1 s poll): splits, merges, repairs, rebalance, recruitment, failure handling, the wiggler and every placement write stop; halt, metrics, snapshot and audit requests are still served, and the exclusion safety check answers unsafe. Mode on clears the rebalance bits and the ignore-failures zone; a mode value of 2 is the security mode set on a metadata corruption, and `init` waits in it. The rebalance switches write a bit mask (disk 1, read 2) with no lock and no restart; only the two rebalance actors read it (every 5 s), so repair, wiggle, split and merge are unaffected `(agent read)`. A `configure` while mode is off also bumps the lock, so the DD role exits and a new one idles in `init` `(agent read)` | I3 (no placement writes while off); in-flight moves stay recorded and are resumed or cancelled at the next start; a snapshot is accepted even while the mode is off; clearing the mode key through the special key space does not bump the lock `(agent read)` |
| MaintenanceMode | `maintenance on <zone> <seconds>` (the healthy-zone key: zone and end version) and `datadistribution disable ssfailure` (the same key with the value `IgnoreSSFailures`, no end) | the key is written with no lock and no restart; the DD reads it at start and watches it; while it holds, the failure tracker clears the failed flag of servers in the zone (all servers for `IgnoreSSFailures`), so no team priority fires and no server is drained or removed; teams with a down in-zone server stay healthy and can still be chosen as destinations; at expiry the in-memory zone is cleared and the zone's trackers re-arm the 60 s failure wait before relocations start; with `DD_REMOVE_MAINTENANCE_ON_FAILURE` (default true) a failure outside a named zone clears maintenance `(agent read)` | I1: maintenance must not hide a real loss, and the one guard is the clear-on-failure knob, which does not apply to `IgnoreSSFailures`; the DD's writes to this key are not lock-checked, so a superseded DD can clear it for up to 5 s; with two regions both collections run the watcher and race on the start-version key `(agent read)`; the DD does not re-replicate during maintenance, so availability depends on the other replicas |
| LocalityExclusion | `exclude [failed] locality_<key>:<value>` | the DD's exclusion tracker expands each locality to the addresses of the listed storage servers that match (and their secondary addresses), polling every 10 s while any locality exclusion exists, and then treats them exactly as an address exclusion (excluded or failed): undesired, drained through the unhealthy-team path, removed when empty; a failed locality triggers the FailedServerRemoveKeys path once per server `(agent read)`. The safety check without FORCE: a free-space check from the status document and, for failed, the DD's replica check; FORCE skips both `(agent read)` | I1 and I4 as for Exclude. **The replica check for `exclude failed locality_...` checks nothing**: the commit actor passes an empty address list, and the code that would fill it has an inverted guard (`SpecialKeySpace.cpp:1007-1009`), so only the free-space check and `teamCount() > 1` apply `(code)`; the DD's check covers only the primary region's teams; a failed locality is not refused at storage-server registration (an excluded one is) `(agent read)`; progress tracing notes only that a locality exclusion exists |
| ReadLoadRebalance | the read-aware mountain chopper and valley filler (read-over and read-under priorities 123 and 121), spawned only when `READ_SAMPLING_ENABLED` (default off; the same knob gates read sampling on storage servers), polling 1 to 10 s, off with the `rebalance_read` switch | one pass picks a source team with the most read load and a destination with the least (team read load is the mean of its servers', the larger of bytes and operations), requires the source to exceed the destination by about 43%, a source CPU of at least 15%, more than one shard and a 6 s per-server cooldown, then moves one random shard among the top 10% (at most 40) by read density; the destination it proposes is advisory, because the relocator picks its own (read-over uses a random choice of four eligible teams); it goes through every admission limit; read-hot shards are never split by read load, only moved `(agent read)` | I5, I7 (same budgets as other moves); one move per range; the two rebalance kinds do not know about each other and share only the ledgers and per-range supersession; a lower-priority rebalance can replace a queued higher-priority one `(agent read)`; the simple queue does not implement background rebalance |

`(code)` for the move rows: a shard-encoded move is committed in chunks, each chunk one transaction that writes the shard's destination,
the server-to-shard mapping and the data-move record together, and the finish step re-verifies the record's phase and destination before
committing.

The situations an operator causes beyond data movement (a `configure`, an engine migration, the data-distribution switches, a snapshot, maintenance, a region change, a locality exclusion, read-load rebalancing) have their own rows below, each read from the code, because each changes what the DD may do or what it must not do `(owner decision, 2026-12-14)`. **A restart is the lock handoff.** A `configure` and a change of the data-distribution mode write
`moveKeysLockOwnerKey` in their own transaction; the DD's lock poll then throws `movekeys_conflict`, tears down and reloads its configuration, and
`init()` waits until the mode is on. `dd_config_changed` is a different, narrower signal (user range configuration, the shard-metadata knob, format
mismatches). The reconciler should take the lock handoff as its restart signal. Split, merge and storage-queue rebalance have no switch of their own.

### Invariants

- **I1.** A range never has zero live replicas that hold the latest data, unless it is explicitly declared lost. Today's FailedServerRemoveKeys
  does not keep it, and "declared lost" has no durable form: the range is written as empty with a marker that a later move overwrites, and the
  loss is traced `(code)`.
- **I2.** The last replica is never removed before its replacement is durable.
- **I3.** A move has exactly one owner, fenced by its id.
- **I4 (progress).** For every exclusion, its potential decreases within a bound, or a Blocked condition with a reason is set within a
  bound.
- **I5.** Budgets are soft and tiered by priority, and the exceptions are named. Today bulk load bypasses the source budget, restored moves skip the admission check, and higher priorities may exceed what lower ones can `(review)`. Once partitions run on several workers, each worker's priority order no longer protects repair, because workers race for a freed slot; the ledger must reserve a repair share on each server or let repair preempt ordinary work (`PartitionBudget.tla`, `(measured)` at small bounds). The ledger is charged in the move's own transaction and every write is fenced by the partition's lease (`Partition.tla`).
- **I6 (idempotence).** Reconciling with no change issues no writes to placement. Today a lock check in write mode writes a fresh lock key each time (read-only checks write nothing) `(code)`, the CDC balancer rewrites its load keys every pass `(2nd review)`, and the wiggle resets its metrics at DD start; the contract is about the reconciler's own writes, with the lock key excluded.
- **I7.** In-flight moves never exceed slot capacity (soft, tiered by priority). The same limit as I5 seen from the queue; keep one statement of it when the budget ledger is built `(review)`.

Proposed from the review of the operations table (`(review)`: status in today's code as reported, not rechecked by the author). They are
candidates, not yet part of the specifications:

- **M1.** Every mutation of placement is checked against the move-keys lock. Holds for placement and for the audit transitions that persist or
  initialise audit state. Not checked by the lock `(recheck)`: the DD's storage metadata write, the replica-count keys, the healthy-zone start
  version, the tombstone clear at DD start `(code)`, the bulk-load job task count, bulk-load task erase, bulk-dump failure marks, the
  backup-partition flag, wiggle state and metrics, and four audit writers (cancel, clear by type, persist by range, persist by server). The
  healthy-zone key itself is written by operator code, and the server-list add is called by the storage server, not the DD `(2nd review)`.
- **M2.** A destination is in the server list in the same transaction that writes it. Holds for moves; not checked for the team a failed-server
  removal assigns a dropped range to.
- **M3.** A server leaves the server list only if all its server keys are false, in the same transaction. Holds for RemoveStorageServer
  (`Removal.tla`, `RM_nodraincheck.cfg` is the negative control).
- **M4.** Every data-move record matches the destination id in the key servers map, and an empty-range record is a Deleting tombstone.
  Weakened: the failed-server path rewrites a destination without updating the record's `(code)` ; an assertion on that mismatch is reachable
  in principle, but no DD path was found that reaches it, because the teardown clears the queue first and the next start cancels a mismatched move
  `(2nd review)`.
- **M5.** Team policy holds when a move finishes. Not enforced at finish: no policy check in either finish function; the queue re-checks only
  health, and a remote destination can be a single randomly chosen server `(3rd review)`.
- **M6.** Bulk-load exclusivity. Destinations are checked disjoint from the range's own owners, boundary changes are blocked on a live task's
  range while bulk load is enabled in the DD's memory, and a restart cancels its moves. There is no check that destinations are disjoint from
  other moves' sources and destinations, and a new overlapping relocation cancels the in-flight actors and drops a bulk-load task it only partly
  overwrites (`DDRelocationQueue.cpp:1270-1289`) `(code)`.
- **M7.** One shard-metadata format per DD incarnation. The format is resolved once at start and the finish and cleanup branches raise
  `dd_config_changed` on a mismatch; some code reads the raw knob instead of the resolved value `(3rd review)`.
- **M8.** The key servers and server keys maps agree on ownership but not on boundaries; no document or check may assume identical boundaries.

The potential is a number that must not rise: under-replication weighted by the redundancy deficit first, then bytes left on excluded
servers, then imbalance. "Stuck" is a flat potential while work is available, and raises the blocking reason. It must be chosen so it
cannot oscillate or be gamed; that choice is an open question. A potential counted in replicas rises when a range splits (one replica becomes one on each half), so it can oscillate while shards split `(measured: Reconciler.tla with a split, RS_count.cfg; and the first pod run, where the shard count moved by a few hundred between readings)`; weighting each replica by its range's bytes conserves it under a split `(measured: RS.cfg)`. Today's `exclusionPotential` counts shards, not bytes. Not modelled: writes that grow a range, a split of a range with a move in flight, and a removal that lowers the potential by destroying data (that is `Removal.tla`).

### Controllers

Health derives conditions from teams and servers. Placement computes the desired team per range and emits moves ranked by risk,
durability first. The move executor runs each move as a state machine whose every step is an idempotent fenced transaction.
Split/Merge acts on shard metrics. Balance consumes budgets. Exclusion reports progress and a completion proof. Wiggle rotates servers.

Placement's rules, each shown necessary by a configuration of `design/tla/Placement.tla` that drops it `(measured, small bounds)`: a
team has K servers that are up, not excluded and in distinct zones; while any range waits for repair, the next move is a repair of a
range with the fewest valid replicas; a repair keeps every owner that is still valid; a rebalance moves one replica to a server
holding at least two fewer ranges, so a move cannot be undone by the next one; and with more than one move in flight, rebalance counts
moves already in flight (counting the destination alone, as today's in-flight bytes do, is enough at the checked bounds).

### Policy

Today the DD decides a range's replica set inside its actors. The reconciler separates two questions: *what should a range's replica set
be* (a policy) and *how to get there safely* (the core). A policy only proposes; the core validates the proposal and performs it with
the operations above.

**What exists.** FoundationDB already has a replication policy language (`One`, `Across`, `And`; `design/replication-policy.md`). It
says which sets of servers are acceptable, by locality, and is selected cluster-wide through the redundancy mode. It does not say how
many replicas one range gets, of what kind, or in what role. The per-range policy below works inside that constraint: a replica set
must satisfy the cluster's replication policy, and a per-range policy chooses among the sets that do. `(code)` for the existing
language; `(proposed)` for everything else in this section.

**Interface (proposed).**

- Input: the range (its bounds, size, write bandwidth and read heat), its observed replica set (servers, kinds, roles, health) and a
  read-only view of the cluster (servers, localities, budgets in use).
- Output: the desired replica set: how many replicas of each kind, any roles (for example hot or cold), servers that must be kept, and a
  reason.
- A policy is a pure function: no I/O, deterministic for its inputs, cheap enough to evaluate for the ranges whose inputs changed, never
  for all 1.4M ranges on every tick.

**What the core enforces, and a policy cannot change.**

- Validity: the desired set satisfies the cluster replication policy and a configured durability floor (the number of full replicas
  that must hold the latest data).
- The invariants I1 to I3: a change is made only through the operations in the catalogue, a replacement is durable before the replica it
  replaces is removed, and every move has one owner.
- Budgets and rate: a minimum interval between changes to one range and a limit on churn across the cluster, so that a noisy signal
  cannot cause a storm.
- A proposal that is invalid or unsafe is not acted on; the range gets a Blocked condition naming the policy and the reason, so a bad
  policy is visible and does not take the DD down with it.

**Composition.** A range has a base policy and may have overrides. The base policy reproduces today's behaviour (the replica count of
the configured redundancy mode), so that with no overrides nothing changes. Several policies are merged by a fixed rule: the larger
count and the stricter floor win, locality constraints intersect, and contradictory roles are an error condition, not a tie-break.
Overrides are stored with the range's desired state in the system keyspace. Policies are compiled in and selected by configuration;
loading code at runtime is not proposed.

**Signals and state.** A policy that reacts to load needs data about each range, and the design keeps two kinds apart.

- *Signals* are observed and soft: size, write and read rates, read operations, and how long a range has been above or below a
  threshold. The shard tracker already holds the first four per shard in memory (`ShardMetrics`: bytes, write and read bandwidth, read
  operations), plus the time a shard became low-bandwidth, which is the hysteresis state merging uses; the storage servers compute the
  rates from their own sampling; and the DD already has a read-hot detector `(code)`. Signals live in the per-shard row of the
  table-mode tracker, which is the policy's input, and are never persisted. They are lost on restart and rebuilt by the sweep, which
  takes about 275 s per pass at 275k shards at the sweep's default rate `(inferred from its batch size and interval)`. Until a range has
  a fresh value the policy proposes no change for it, the same rule as for sizes: an unknown signal is never replaced by a guess.
- *Decisions* are desired state: "this range wants four replicas", "replica B is cold". They are persisted in the system keyspace,
  sparsely: only for ranges where a policy overrides the base, so that a restart does not flap replica counts. Temperature itself is not
  persisted: writing a status for every shard is the cost this design rejects, and the value would be stale on read.

What this adds to the design:

- Hysteresis needs a small amount of state per range, such as the time a threshold was first crossed. It is soft, so a policy must be
  conservative after a start: no scale-down for a configured interval, and no change where the signal is not yet known.
- Memory at scale: the whole DD measured about 8.5 KB per shard in table mode on one real run `(measured, one run, ~68.5k shards)`, so
  every field added to the row costs that multiplied by 1.4M. Fields should be a few bytes, and smoothed (for example an exponentially
  weighted rate) so that a policy sees a stable value.
- Delivery: slow signals arrive through the sweep. An urgent threshold (a range passing its maximum size, or becoming read-hot) needs a
  push from the storage server; that path is prototyped against fake storage servers and is not built against real ones.
- Who computes what: the storage servers already sample rates; the DD must not recompute them from raw traffic.

**Why this fits the verification.** The TLA+ specification treats the policy as a nondeterministic choice among valid proposals. If the
invariants hold for every such choice, they hold for any policy that meets the contract, and a new policy needs no new safety argument.
It does need its own argument for stability: that its output does not oscillate for steady inputs and does not fight another policy.
That argument is policy-specific, and is the part of a new policy that can be wrong.

**Worked examples.** None of these is requested; they show what a policy supplies and what lies outside the DD.

| Feature | A policy supplies | Also needed, outside the policy | First thing to establish |
|---|---|---|---|
| Elastic replication | A replica count per range as a function of load, with hysteresis and a rate limit | Per-range load signals at 1.4M shards (through the metrics stream or sweep); acceptance of a varying replica count per range by the commit proxies and the log system (unverified); the shard-encoded location format disables per-range large teams today | Measure per-range skew; show the count does not oscillate under a steady load |
| Hot or cold replica | Which replicas of a range are hot | A per-replica attribute stored with the replica list and sent to clients; client load balancing that prefers hot replicas and falls back to cold; changing the flag is a new operation (no data moves) with its own invariant | Show that reads on the hot replicas do not overload them; specify the flag operation first |
| Mixed full and object-store replicas | The kind of each replica slot | An object-store storage engine; the log pop gating it needs; a move executor that fetches from the object store; invariant I1 restated per kind (how many full replicas must hold the latest data, and what an object-store replica counts for) | Settle the restated I1 and the pop gating before any policy |

**Limits.** A policy cannot add an operation. A feature that needs one (the hot or cold flag change above) first enters the catalogue
and the specification. Pluggable policy makes these features cheap to add on the DD side; it does not make the storage engine, the log
system or the client any easier to change.

**First policy.** The base policy, with a check in shadow mode that it proposes exactly what today's DD decides.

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
| TLA+ models in `design/tla/`: data move, cancel and restart across DD crashes (3 servers, 3 moves, 2 chunks); queue admission; finish-stage lock order; starvation of a restored move; size-watch lifecycle | model-checked at those small bounds, with a verdict per configuration reproducible by `check.sh`; they model today's mechanisms, not the reconciler |
| A first specification of the reconciler core (`design/tla/Reconciler.tla`: policy proposals, start, fetch, finish, cancel, replan and re-adoption of a move, and exclusion progress I4, under failures, exclusions and DD crashes) | model-checked at 3 servers, 2 ranges, 1 failure, 1 exclusion, 1 crash, 2 proposals: safety invariants, exclusion progress (a potential only the environment raises, completion means empty, no silent stall) and settling hold; each of eight negative controls fails as intended. Covers start, finish, cancel, resume and exclusion only |
| A specification of a stale second DD and the lock that fences it (`design/tla/Fencing.tla`) | model-checked at 3 servers, 1 range, 2 DD generations: the lock check and the move-identity check each suffice alone, and with neither a zombie finishes or cancels a move it no longer owns, with no loss of data and no loss of convergence in the model (data stays safe only because Finish re-verifies atomically in the model; an earlier claim that the controller gets stuck was a move-bound artefact and is retracted) |
| A specification of server removal: drain then remove, and the failed-server path (`design/tla/Removal.tla`) | model-checked at 4 servers, 2 ranges, 1 failure, 1 exclusion, 2 operator marks: with a guard that refuses to drop the last live copy and a persisted lost-range record the safety properties hold; today's behaviour (neither) loses a live copy after one failure and one mark of the live replica; removing a server without the drained check leaves it as an owner. Exclusions drain and complete when no failure or mark occurs |
| A specification of a region change (`design/tla/RegionChange.tla`): populate, replace and the 2 to 1 shrink as one move that drops its sources at the cutover | model-checked at 4 servers in 2 regions, 2 ranges, 1 failure, 3 operator steps: with a guard that the region becoming primary holds every range, nothing the operator or DD does takes a range from a fresh live copy to none; without it that fails only under an assumption (servers of the dropped region stop receiving writes) that has not been read in the code; with current servers it passes `(measured)` |
| A specification of the off switch, `configure` and a snapshot against a move in flight (`design/tla/DDMode.tla`) | model-checked at 3 servers, 1 failure, 3 operator steps: no placement write commits with the mode off (the lock is read at commit); a write that began before a snapshot commits after its flag is set (the flag is read at begin), which a recheck at commit removes; a move in flight settles across off, on, configure and restarts `(measured)` |
| A specification of split and merge over keyspace atoms (`design/tla/SplitMerge.tla`) | model-checked at 4 servers, 3 atoms, 2 replicas, 2 split or merge operations, 2 moves, 1 crash, 1 failure: split and merge write nothing persistent, so the persisted invariants (replicas hold the data, the floor, availability, every persisted destination belongs to a running or re-queued move) hold whenever moves are chunk-by-chunk safe; a crash loses in-memory splits, and without re-queueing a half-started move on restart its destination is left behind. Original format only; the record-based format is covered by `Reconciler.tla` |
| A specification of the perpetual wiggle against operator exclusions, pauses and restarts (`design/tla/Wiggle.tla`) | model-checked at 3 servers, 2 (and 4) operator actions, 3 pause toggles, 1 restart: a wiggle waits forever on a server nothing drains after an operator excludes and then includes the wiggled server by its exact address and port (6 steps, matching the code; an exclusion by address alone does not overwrite the wiggler's entry, so it does not reproduce the stall); a change that puts the server back to WIGGLING when its exclusion is removed makes the wiggle always end, given the pause flag ends off and a second server stays available. Data movement, the age and rest gates, and failures are not modelled |
| A specification of the shard-encoded move: chunked start and finish with a record, the queue's cancel, cleanup in passes, and recovery (`design/tla/ShardMove.tla`) | model-checked at 4 servers, 2 atoms, 2 replicas, 2 moves, 1 crash, 1 failure, 1 cancel, 1 removal: records and destinations stay consistent and every move ends clean when the queue cancels a move to an unhealthy destination and recovery finishes a half-done cleanup; without the first, a move waits for ever on a destination that failed; without the second, a crash during cleanup strands a destination. A retry that changes the destination under the same id would also block finish for ever, and looks unreachable in one DD generation |
| A specification of several shard-encoded moves at once (`design/tla/ShardMoves.tla`): the record-based format for split and merge | model-checked at 4 servers, 3 atoms, 2 move ids, 1 crash, 1 failure, 1 cancel: records and destinations stay consistent, jobs on one atom never overlap, and everything ends clean under the same two conditions as the single-move model; moves over disjoint runs do run together |
| The exclusion measure in the state view and a trace of it: a weighted potential (replicas on failed servers 100, on excluded servers 1), a blocked reason (not enough servers; no move in flight, as a hint), a tracker that counts readings with no progress, and a DD actor that traces them (`fdbserver/core/DDStateView`, `DDExclusionProgress` events; branches `dev/stack/dd-describe-potential`, `dev/stack/dd-exclusion-progress-trace`) | built and unit-tested (5 state-view tests); the trace actor is behind `DD_EXCLUSION_PROGRESS_TRACE` (off by default), reads the placement keys (not the DD's memory) every `DD_EXCLUSION_PROGRESS_INTERVAL` (60 s) only while an exclusion exists, rescans at most every ten intervals once nothing is left to move, and warns after `DD_EXCLUSION_PROGRESS_STALL_READINGS` (5) readings with the same positive potential or with nothing moving off the excluded servers (the second signal exists because the potential jitters while shards split). In simulation with the knob on, exclusion drains were traced (potential falling to zero) with no read failures or severity-40 events; no simulated exclusion stalled, so the warning path is covered by the unit test only. On a real single-machine cluster (about 24,000 to 30,000 persisted shards, the DD reporting 68,492 partitions) an exclusion was traced for 36 readings: a scan took 0.03 to 3.0 s, median 0.27 s, with no read failures; a second run with two storage processes reached 68,498 persisted shards (median scan 0.43 s to 0.68 s, outliers to 17.7 s while the DD was saturated; scan wall time 2.4% to 5.9% of the time at a 20 s interval); the DD process was at about one core with or without scans, so the scan's own CPU is not separable; neither run stalled (the other processes could host storage), and the second run's binary predates the no-move signal `(measured)`. A failed server is one the operator marked failed |
| A conformance replay of harness op logs through `Reconciler.tla` (`design/tla/conformance`) | both move formats replay in full (101 and 97 steps, two crashes): the record-based one adopts every move in flight, the original format replaces a valid persisted destination after a restart, which the spec now allows as `ReplanMove` (design: restart is re-planning). Merges are not converted |
| A TLAPS proof of the core safety invariants (`design/tla/ReconcilerProof.tla`) | proved for every size and bound (351 obligations): `OwnersHaveData`, `FloorHeld`, `BudgetHeld`, `DataAvailable`, given validation, the fetched check, add-before-remove and fewer failures than replicas. One liveness piece: the three premises of the WF1 rule for "a move that is ready to finish, once the environment is used up, ends" are proved; applying the rule is by the paper, not by the tool, and it assumes per-range fairness. The rest of liveness and the exclusion properties are model-checked only |
| A specification of partitions and the shared budget (`design/tla/Partition.tla`): leased workers, a lease that expires under a live holder, a per-server ledger charged in the same transaction as the move record, a dead worker's move finished or cancelled by the next holder | model-checked at 3 servers, 2 partitions, 2 workers, budget 1 per server, 1 crash, 1 live expiry, 3 proposals: no server takes part in more moves than its budget, the ledger equals the move records, no write commits from a worker the lease does not name, and every move ends once the faults are used up. Negative controls fail as intended: with no fence a worker whose lease expired still proposes a move; with a per-worker count two workers fill the same servers past the budget. One move per partition, one replica, no priorities, no split or merge of partitions, no latency feedback; the ledger is a count |
| A specification of repair against ordinary work across partitions (`design/tla/PartitionBudget.tla`): partitions on different workers share a server's move budget and have no common launch order | model-checked at 3 servers, 1 repair and 2 ordinary partitions (ordinary ones move for ever), budget 2 per server: with no protection a repair can wait for ever under weak fairness, and completes only under strong fairness, that is only if its worker eventually wins a freed slot it keeps racing for; a reserved repair slot per server, or a repair that preempts an ordinary move in its own transaction, makes it complete under weak fairness, and ordinary moves still run under the reserve. Two classes only; slots, not bytes; the preempting transaction writes another partition's move record, so with leases it needs a protocol between the two workers, which is not modelled |
| A specification of the Placement controller (`design/tla/Placement.tla`): the policy (K replicas, up, not excluded, distinct zones), risk order, minimal repair, rebalance with a gap and an in-flight view | model-checked at 5 servers in 3 zones, 3 ranges, 2 replicas, 1 failure, 1 exclusion, 1 and 2 moves in flight: teams span zones, repair goes first and to the range with the fewest valid replicas, a repair keeps valid owners, every range meets the policy when that is possible, and the cluster goes quiet. Each rule's negative control fails: no zone rule (a repair picks two servers in one zone), no risk order (a rebalance starts while two ranges wait for repair), whole-team repair (a valid owner is dropped), a gap of one (one replica moves back and forth for ever), and two moves decided from committed counts (both pick the same light server and are undone for ever). Range counts, not bytes; one locality level; no capacity |
| Liveness proofs; Health, Split/Merge, Exclusion and Wiggle as controllers of the new design (today's mechanisms are modelled); more than two priority classes in the ledger | not started |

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
