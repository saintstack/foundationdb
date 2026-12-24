# TLA+ models of data distribution mechanisms

Most of these are small TLA+ models of mechanisms in today's data distributor, written to find design errors before building changes.
`Reconciler` (instantiated by `RC`) is different: a first specification of the reconciler core described in `design/dd-reconciler.md`.
It is small and covers only some of that document's operations (see "Reconciler" below). They are checked
with TLC, which explores every state within the bounds of each configuration. A pass means "no violation within those bounds", not a
proof. Read "Simplifications" before trusting a pass.

## Running

```
TLA2TOOLS=/path/to/tla2tools.jar ./check.sh              # every configuration, one verdict line each
TLA2TOOLS=/path/to/tla2tools.jar ./check.sh MC.cfg       # one configuration
java -cp tla2tools.jar tlc2.TLC -workers 1 -deadlock -config MC.cfg MC.tla
```

TLC binds a local port, which some sandboxes forbid. The module for `X.cfg` or `X_variant.cfg` is `X.tla`; `MC.tla` extends `DataMove.tla`.

## Specifications

| Module | Models | Properties |
|---|---|---|
| `DataMove` (instantiated by `MC`) | The shard-encoded data move protocol (start in chunks, fetch, finish, cancel, restart) across data distributor crashes. One DD at a time; each action is one transaction on the system keyspace. 3 servers, 3 moves, 2 chunks, up to 2 crashes. | Invariants `Consistent`, `DestIdMatch`, `SrcNonEmpty`, `DataSafe`, `OwnedByMove`, `CoveredByDest`; liveness `AllDone` |
| `Admission` | When a move's busyness slot is released, against how many moves are in flight; and a launcher that stops until woken | `InFlightWithinSlots` / `InFlightWithinStages`; liveness `Drains` |
| `FinishLock` | The order in which waiting moves are admitted to the finish stage (`fifo`, `priority`, `reserved`), with urgent, ordinary and restored clients | `NoOvertake`; progress for urgent and ordinary clients |
| `Starve` | Whether a restored (persisted) move can starve behind higher-priority work on one source server | `WithinCap`, `WithinCapPlusRestored`, `WithinCapPlusBudget`; liveness `RestoredLaunches`, `AllRestoredDone` |
| `WatchLifecycle` | Registration, break, move, split and merge of size watches in a push design for the shard tracker | `RegisteredWhenWatched`, `WatchOnOwner`, `RowsTile`; liveness `EventuallyHandled` |
| `Reconciler` (instantiated by `RC`; with a spare range and a split, by `RS`) | The reconciler core: observed placement and move records, a nondeterministic policy proposal per range, controller steps (start, fetch, finish, cancel, adopt after a crash), and an environment of server failures, exclusions, DD crashes and policy changes, with a progress potential for exclusions (I4). 3 servers, 2 ranges, 2 replicas each, budget 1, at most 1 failure, 1 exclusion, 1 crash and 2 proposals. | `DataAvailable`, `OwnersHaveData`, `FloorHeld`, `BudgetHeld`, `QuietWhenConverged`, `DoneMeansEmpty`, `NoSilentStall`; action property `PotentialOnlyRisesByEnvironment`; liveness `EventuallyConverged`, `ExclusionSettles` |
| `Removal` (instantiated by `RM`) | Removing a server: drain then remove, and the failed-server path that strips a server from every range without moving data, with a persisted lost-range record and a last-copy guard as switches. 4 servers, 2 ranges, 2 replicas, at most 1 failure, 1 exclusion and 2 operator marks. | `ListedIfOwner`, `OwnersHaveDataUnlessDeclared`; action property `NoLiveDataDestroyed`; liveness `ExcludedRemoved` |
| `SplitMerge` (instantiated by `SMG`) | Split and merge as the DD does them today: in-memory boundaries that write nothing persistent, a relocation of a run of atoms done chunk by chunk (write the destination, fetch, make it the replica set), and a DD crash that loses the in-memory boundaries and re-queues runs with a persisted destination. 4 servers, 3 atoms, 2 replicas, at most 2 split or merge operations, 2 moves, 1 crash and 1 failure. | `SrcHasData`, `FloorHeld`, `DataAvailable`, `DestCovered`; liveness `EventuallyClean` |
| `Wiggle` (instantiated by `WG`) | The control state machine of the perpetual storage wiggle (`DDTeamCollection.cpp`): the wiggled server, the future it waits on, the pause flag, the in-memory status of each server (none, wiggling, excluded), against operator exclusions and inclusions, health pauses and DD restarts; replacement recruitment. 3 servers, at most 2 operator actions, 3 pause toggles and 1 restart. | `ArmedImpliesDraining`; liveness `WiggleCompletes` |
| `ShardMove` (instantiated by `SMV`) | The shard-encoded move: start and finish one atom at a time with a data-move record (Prepare, Running, Deleting), the queue's cancel, a cleanup that works in passes, a DD crash, and recovery at DD start (adopt a valid record, clean up a Deleting one, cancel an invalid one). 4 servers, 2 atoms, 2 replicas, at most 2 moves, 1 crash, 1 failure, 1 cancel and 1 server removal. | `SrcHasData`, `FloorHeld`, `DataAvailable`, `RecordCoversDest`, `DestCovered`; liveness `EventuallyClean` |
| `ShardMoves` (instantiated by `SMVS`) | Several shard-encoded moves at once, each with its own data-move record, over 3 atoms: the record-based format for split and merge, where moves over disjoint runs run together and a new overlapping relocation cancels the old move and waits for its cleanup. Recovery handles each record once per round. 4 servers, 2 move ids, 2 replicas, 1 crash, 1 failure, 1 cancel. | `SrcHasData`, `FloorHeld`, `DataAvailable`, `RecordCoversDest`, `DestCovered`, `DisjointJobs`; liveness `EventuallyClean` |
| `Fencing` (instantiated by `FN`) | A stale data distributor and the lock that fences it: two DD generations, the old one left alive as a zombie, each with an in-memory plan of the move it is driving; two switchable safeguards, the lock check (`Fence`) and the persisted-move identity check (`MatchMove`). 3 servers, 1 range, 2 replicas, 2 generations, at most 1 death, 1 failure, 2 proposals and 3 moves. | `DataAvailable`, `OwnersHaveData`, `FloorHeld`, `BudgetHeld`, `NoStaleWrites`; liveness `EventuallyConverged` (assuming the lock holder stays alive) |
| `RegionChange` (instantiated by `RG`) | `usable_regions` between 1 and 2 and a failover: populate the second region, replace failed replicas, and the 2 to 1 shrink as one move to a primary team that drops every other source at the cutover; two regions of two servers, 2 ranges, 1 replica per region, 1 failure, 3 operator steps | `NoLiveDataDestroyed`, `NoFreshDataDestroyed` (an operator or DD step never takes a range from a live copy that missed no writes to none), `OwnersHaveData`; liveness `Shrunk` |
| `DDMode` (instantiated by `DM`) | The off switch, a `configure` and a snapshot against one range with a move in flight: the lock owner is written persistently and read by every placement transaction, the snapshot flag lives in memory and is read when a transaction begins; 3 servers, 1 failure, 3 operator steps | `NoOffWrites`, `NoSnapWrites`, `OwnersHaveData`, `NoLiveDataDestroyed`; liveness `MoveSettles` |
| `Partition` (instantiated by `PT`) | Key-range partitions driven by leased workers, and the per-server move budget they share: a lease that can expire under a live worker, a ledger charged in the same transaction as the move record, a dead worker's move finished or cancelled by the next holder. One move per partition, one replica, no split of partitions, no priorities | `ServerWithinCap`, `LedgerMatchesMoves`, `NoStaleWrites`; liveness `EventuallyDrained` |
| `PartitionBudget` (instantiated by `PB`) | Partitions on different workers sharing a server's move budget with no common launch order: ordinary partitions that move for ever (rebalance) and a repair partition that needs one move; protection by a reserved repair share (`Reserve`) or by repair preempting an ordinary move (`Preempt`); `WinsRaces` assumes strong fairness on the repair launch | `ServerWithinCap`, `OrdinaryWithinShare`; liveness `RepairCompletes` |
| `Placement` (instantiated by `PL`) | The Placement controller: the policy (K replicas on servers that are up, not excluded and in distinct zones), repair before rebalance with the fewest valid replicas first, repair that keeps valid owners, rebalance by one replica toward a server with at least `Gap` fewer ranges, and what rebalance counts for moves in flight (`LoadView`). Switches drop one rule at a time | `TypeOK`, `TeamsSpanZones`, `FloorRecorded`; action properties `RiskFirst`, `RepairKeepsValid`; liveness `EventuallyValid`, `EventuallyQuiet` |

## Verdicts

The seven `RG*` and `DM*` configurations were added later and have been run once, on the author's machine (macOS, TLC 2.19); they have not been reproduced on the second machine. Each was run again after its first counterexample was read and the model, not the mechanism, was found at fault (a precedence error in `Shrink`; a property that blamed the controller for a server failure; a cancel the code does not issue; liveness premises that let the operator undo the condition).

All 74 configurations in this directory were run again on a second machine (Linux, Java 11, the same TLC 2.19 jar, 12 runs in parallel with a 2 GB heap each, commit `389ff1b765`) and every verdict matches the table below: 40 violated, 34 pass. Six runs failed with parse errors when run in parallel and agreed when rerun alone. This is a reproduction by the author in another environment, not an independent review.


Reproduced with `check.sh` on 2026-12-10 (TLC 2.19, one worker, 900 s limit per configuration). A configuration marked "demonstrates" is
expected to fail: it keeps a failure mode in view or acts as a negative control.

| Configuration | Varies | Verdict |
|---|---|---|
| `MC.cfg` | persisted moves join the queue on restart (`adopt`), launch budget 1 | PASS |
| `MC_unpaced.cfg` | launch budget 3 | PASS |
| `MC_bypass.cfg` | all persisted moves launch at once on restart | PASS |
| `MC_drop.cfg` | on restart at most the launch budget launches and the rest are forgotten | VIOLATED (liveness): demonstrates that a forgotten persisted move never completes |
| `MC_nofetchcheck.cfg` | finish does not check that the destination has fetched | VIOLATED (`DataSafe`): negative control, shows the check is what keeps data safe |
| `MC_testonly_conflictclean.cfg` | a conflicting start cleans up the other move (a test workload's policy) | VIOLATED (liveness): demonstrates |
| `Admission_today.cfg` | slot released when the fetch completes | VIOLATED (`InFlightWithinSlots`): demonstrates that in flight can exceed the slot bound when finishes lag |
| `Admission_holdtillcomplete.cfg`, `Admission_staged.cfg` | slot held until the move completes; staged cap | PASS |
| `Admission_latched_nowake.cfg` | launcher latches on the finish cap and nothing wakes it | VIOLATED (liveness): demonstrates a lost wake-up |
| `Admission_latched_wake.cfg` | the same, with a wake-up | PASS |
| `FinishLock_fifo_overtake.cfg` | arrival order | VIOLATED (`NoOvertake`): demonstrates that an ordinary waiter can be admitted ahead of an urgent one |
| `FinishLock_fifo_progress.cfg` | arrival order, progress only | PASS |
| `FinishLock_priority_overtake.cfg` | urgent first | PASS |
| `FinishLock_priority_starve.cfg` | urgent first, with urgent clients re-requesting | VIOLATED (liveness): demonstrates that ordinary waiters can starve |
| `FinishLock_reserved.cfg` | permits reserved for ordinary clients | PASS |
| `FinishLock_restored_first.cfg`, `FinishLock_restored_first_reserved.cfg` | restored moves admitted first | PASS |
| `FinishLock_restored_last.cfg` | restored moves admitted last | VIOLATED (liveness): demonstrates that a restored move can be starved |
| `Starve_gate.cfg` | restored move admitted through the same gate as newer work | VIOLATED (`RestoredLaunches`): demonstrates starvation |
| `Starve_bypass.cfg` | restored move bypasses the source busyness check | PASS (the slot cap may be exceeded by one per restored move) |
| `Starve_bypass_strictcap.cfg` | the same, asserting the strict cap | VIOLATED (`WithinCap`): shows the price of the bypass |
| `Starve_ownbudget.cfg` | restored moves have their own budget | PASS |
| `WatchLifecycle.cfg`, `WatchLifecycle_r9.cfg` | 2 cells, 2 servers; one break, move, merge and split at most | PASS (131,960 distinct states in an earlier run; the registration cap of 9 gives the same count) |
| `WatchLifecycle_n3.cfg` | 3 cells | PASS (1,483,172 distinct states in an earlier run) |
| `WatchLifecycle_nogen.cfg` | drops are not matched by registration generation | VIOLATED (`RegisteredWhenWatched`): demonstrates that a stale drop deletes a newer registration |
| `WatchLifecycle_noimmediate.cfg` | no answer when a watch is registered on a range already over its maximum | VIOLATED (liveness): demonstrates that growth while unwatched is lost |
| `RC.cfg` | all safeguards on; the policy proposes any set of servers, valid or not | PASS |
| `RC_nocheckfetched.cfg` | finish does not require the targets to be up and hold the data | VIOLATED (`OwnersHaveData`): negative control |
| `RC_removefirst.cfg` | replicas are removed when a move starts, not when it finishes | VIOLATED (`FloorHeld`, reported first; the data-loss window is the same step): negative control |
| `RC_noadopt.cfg` | a restarted DD does not re-adopt persisted moves | VIOLATED (`NoSilentStall`, reported first; the stuck move has no driver and no reason): demonstrates a persisted move left with no driver |
| `RC_novalidate.cfg` | the core accepts any proposal | VIOLATED (`FloorHeld`): negative control, shows validation is what lets any policy be safe |
| `RC_twofailures.cfg` | up to 2 failures with 2 replicas per range | VIOLATED (`DataAvailable`): the assumption check; two replicas cannot survive two failures before repair |
| `RC_norecheckexcluded.cfg` | a move may finish onto a server excluded after the move started | VIOLATED (`PotentialOnlyRisesByEnvironment`): negative control, a controller step raised the exclusion potential |
| `RC_norepair_silent.cfg` | the policy never corrects an invalid proposal and the core reports no blocked reason | VIOLATED (`NoSilentStall`): an exclusion that cannot progress and says nothing |
| `RC_norepair_reported.cfg` | the policy never corrects an invalid proposal, but the core reports the reason | VIOLATED (temporal property `ExclusionSettles`): reporting is not progress; the contract is progress or a reported block, and this run has the block but the exclusion never completes, which is what the report is for |
| `RM.cfg` | drained check, last-copy guard and a persisted lost-range record all on | PASS |
| `RM_today.cfg` | today's behaviour: drained check on, no guard, no record | VIOLATED (`NoLiveDataDestroyed`): a server fails, the operator marks the other live replica of its range failed, and the failed-server removal drops the only live copy (4 states) |
| `RM_noguard.cfg` | no guard, record on | VIOLATED (`NoLiveDataDestroyed`): the record does not prevent destroying a live copy |
| `RM_norecord.cfg` | guard on, no record | VIOLATED (`OwnersHaveDataUnlessDeclared`): a range whose copies were all dead is assigned to a new team as an empty range with nothing saying so |
| `RM_nodraincheck.cfg` | a server can leave the server list while it still owns ranges | VIOLATED (`ListedIfOwner`): negative control |
| `RM_idealteam.cfg` | as `RM.cfg`, but the dropped range may only go to a healthy team (and the drop is refused when there is none) | PASS: the idealized choice the first version of the model used; it is kinder than the code, and only because it refuses the drop in the degraded case |
| `RM_team.cfg` | the code's team choice, invariant that a dropped range's team has a live server | VIOLATED (`EmptiedHasLiveOwner`): with fewer than K usable servers there is no healthy team, the fallback picks a team minus the failed server, and it can be a team whose only member is a dead, marked server (8 steps) |
| `RM_team_ideal.cfg` | the same invariant with the idealized choice | PASS, vacuously: with no healthy team the drop does not happen |
| `RM_team_live.cfg` | the code's team choice, liveness only | PASS: a range dropped onto a short or unhealthy team is repaired to K usable replicas whenever a live owner exists and enough servers remain |
| `RM_live.cfg` | no failures or marks, up to 2 exclusions | PASS: `ExcludedRemoved`, an excluded server is eventually removed (or too few servers remain) |
| `RG.cfg` | a survivor guard on `usable_regions=1` and on failover (the region that will be primary holds every range), copies from a region that stopped receiving writes are old | PASS |
| `RG_noguard.cfg` | today's code: no guard, same assumption | VIOLATED (`NoFreshDataDestroyed`): `usable_regions` 2 with the second region partly populated, a failover to it, then `usable_regions=1` makes the first region's copies old and the only fresh ones were not there. **Rests on an assumption that a later reading of the code contradicts** `(agent read, 2026-12-15)`: that servers outside the surviving region stop receiving writes and that a fetch from one returns old data. In the code a removed-region storage server that was caught up at the change keeps receiving its tags from the primary logs; one that was behind dies with `worker_removed`; a lagging source fails a fetch with `future_version`, so the destination retries and never receives old data. The log-router side was read as well `(agent read, 2026-12-15)`: the new tlogs pull the removed region's tags from re-recruited old log routers over the gap, and a server behind the new epoch's start version always throws `worker_removed` in `peekLocal`; no path was found where it stays alive and misses committed mutations. Not read: a 2 to 1 where the removed region was the old primary, and no simulation was run |
| `RG_nostale.cfg` | no guard, and servers of the dropped region stay current | PASS: the DD copies from the remote servers while it drains them, so the missing guard alone loses nothing |
| `RG_shrunk.cfg` | liveness: if `usable_regions` stays 1, enough primary servers stay usable and every range keeps a live copy, every range ends in the primary region | PASS |
| `DM.cfg` | the snapshot flag is also rechecked at commit (proposed) | PASS |
| `DM_today.cfg` | today's behaviour: the flag is read when the transaction begins | VIOLATED (`NoSnapWrites`): a placement transaction that began before the snapshot commits after it is set (the off switch and `configure` cannot do this, because the lock is read at commit: `NoOffWrites` holds). A later reading of the code `(agent read, 2026-12-15)` found no harm: a start only adds a destination, and a finish re-reads the flag after its destination is readable, which on the storage server follows a durable write, so every destination snapshot already has the data; restore replays the logs, whose pops the snapshot holds off. The guarantee written in `SnapTest.cpp:99-102` ("Data movement is not allowed while taking snapshot") can still be violated by the window |
| `DM_settles.cfg` | liveness: with the mode on, no snapshot, a live copy and a live destination, a move in flight is finished or cancelled, across off, on, configure and restarts | PASS |
| `PT.cfg` | 3 servers, 2 partitions, 2 workers, budget 1 per server, 1 crash, 1 live lease expiry, 3 proposals; fenced writes, shared ledger | PASS (45,979 distinct states, 117,195 generated; TLC 2.19, one worker; `(measured)`) |
| `PT_nofence.cfg` | a write commits if the worker ever held the partition | VIOLATED (`NoStaleWrites`): negative control; a worker whose lease expired proposes a move |
| `PT_localledger.cfg` | each worker counts only the moves it drives | VIOLATED (`ServerWithinCap`): negative control; two workers each fill the same two servers past the budget |
| `PB.cfg` | 3 servers, 1 repair and 2 ordinary partitions, budget 2 per server, 1 slot reserved for repair, weak fairness | PASS (225 distinct states) |
| `PB_preempt.cfg` | no reserve; a repair that does not fit cancels an ordinary move on the full server and starts in the same transaction | PASS (349 distinct states) |
| `PB_none.cfg` | no reserve, no preemption, weak fairness | VIOLATED (`RepairCompletes`): demonstrates; ordinary moves cycle and the server holding the repair's source is full whenever it would launch, so the repair never starts |
| `PB_none_winsraces.cfg` | as `PB_none`, with strong fairness on the repair launch | PASS: without protection repair completes only if the repair worker eventually wins a race it keeps entering |
| `PB_reserve_witness.cfg` | with the reserve, `NoOrdinaryMoves` as an invariant | VIOLATED: witness that ordinary moves still run under the reserve |
| `PL.cfg` | 5 servers in 3 zones, 3 ranges, K 2, 1 failure, 1 exclusion, 1 move at a time, all rules on | PASS (5,821 distinct states) |
| `PL_budget2.cfg` | 2 moves at a time, rebalance counts each moving range at its target | PASS (14,406 distinct states) |
| `PL_budget2_inbound.cfg` | 2 moves at a time, rebalance counts owners and targets (today's in-flight bytes to a team) | PASS |
| `PL_budget2_committed.cfg` | 2 moves at a time, rebalance counts committed owners only | VIOLATED (liveness): demonstrates; two moves pick the same light server, overshoot and are undone for ever |
| `PL_nolocality.cfg` | no zone rule in the policy | VIOLATED (`TeamsSpanZones`): negative control; a repair picks two servers in one zone |
| `PL_norisk.cfg` | no risk order | VIOLATED (`RiskFirst`): negative control; a rebalance starts while two ranges wait for repair |
| `PL_wholeteam.cfg` | a repair may replace the whole team | VIOLATED (`RepairKeepsValid`): negative control; a repair drops an owner that is still valid |
| `PL_gap1.cfg` | rebalance between servers whose counts differ by one | VIOLATED (liveness): demonstrates; one replica moves back and forth for ever |
| `SMG.cfg` | all safeguards on | PASS |
| `SMG_norequeue.cfg` | after a crash nothing re-queues a run with a persisted destination | VIOLATED (`DestCovered`): a half-started move leaves its destination behind, covered by no move |
| `SMG_nocheckfetched.cfg` | a chunk finishes without waiting for the destination to hold the data | VIOLATED (`SrcHasData`): negative control |
| `SMG_witness.cfg` | invariant that every in-memory boundary is persisted | VIOLATED (`MemBoundariesPersisted`): witness, a split exists in memory before anything persistent shows it |
| `SMG_live.cfg` | no failures | PASS: `EventuallyClean`, every destination is eventually cleared |
| `WG.cfg` | an operator inclusion of the wiggled server puts it back to WIGGLING (proposed) | PASS |
| `WG_today.cfg` | today's behaviour: an inclusion sets the status to NONE | VIOLATED (`ArmedImpliesDraining`): the server is wiggled, the operator excludes it (status overwritten) and includes it again (status NONE), and the wiggler waits on a server nothing is draining |
| `WG_today_live.cfg` | today's behaviour, liveness only | VIOLATED (`WiggleCompletes`): the same 6-step scenario, with the pause flag off and the operator quiet, never ends |
| `WG_ops4.cfg` | the proposed fix with up to four operator actions | PASS: the shared operator budget of two explored only one exclude and include pair |
| `WG_today_live_ops4.cfg` | today's behaviour, liveness only, four operator actions | VIOLATED (`WiggleCompletes`), as with two |
| `WG_noops.cfg` | today's behaviour with no operator actions | PASS: the wiggler alone, with pauses and a restart, always finishes |
| `SMV.cfg` | all safeguards on | PASS |
| `SMV_nocancelhealth.cfg` | the queue never cancels a move whose destination is unhealthy | VIOLATED (liveness `EventuallyClean`): a destination fails after its chunk is written and finish, which has no retry cap, waits for it for ever |
| `SMV_norecoverclean.cfg` | recovery does not finish the cleanup of a Deleting record | VIOLATED (`DestCovered`): a crash between two cleanup passes leaves a destination no job or cleanup owns |
| `SMV_redirect.cfg` | a retried start may use a different destination under the same move id | VIOLATED (liveness): the record's destination set is the union and no atom's destination equals it, so finish cannot pass its re-verify; with the default settings the code's retry loop reuses the move id, but reaching the state needs an earlier chunk's destination to be unlisted, which only failed-server removal does, and that restarts the DD; with the experimental physical-shard knob on (off by default) a retry gets a new id, a different situation that the model excludes |
| `SMVS.cfg` | all safeguards on | PASS |
| `SMVS_nocancelhealth.cfg` | the queue never cancels a move to an unhealthy destination | VIOLATED (liveness `EventuallyClean`): as in `SMV_nocancelhealth.cfg`; the trace was not read for this configuration |
| `SMVS_norecoverclean.cfg` | recovery does not finish the cleanup of a Deleting record | VIOLATED (`DestCovered`) |
| `SMVS_witness.cfg` | invariant that at most one move is active | VIOLATED (`AtMostOneJob`): witness that moves over disjoint runs do run together |
| `RC_noreplan.cfg` | a valid persisted move is never replaced: it finishes to its old target even if the policy now wants another | PASS: replanning is allowed by `RC.cfg`, not needed for safety or convergence |
| `RC_replan_witness.cfg` | invariant that no replan is ever enabled | VIOLATED (`NoReplanEnabled`): a reachability witness, shows `RC.cfg` does exercise `ReplanMove` |
| `RS.cfg` | `Reconciler` with one split (a spare range becomes live, inherits owners, data and proposal; its weight is divided), all safeguards on; 3 servers, 3 ranges of which 1 spare, weights 3 and 2, 1 failure, 1 crash, 2 proposals, 1 exclusion | PASS: every invariant, `EventuallyConverged`, `ExclusionSettles`, and `PotBytesOnlyRisesByEnvironment` |
| `RS_pot.cfg` | the same, safety invariants and `PotBytesOnlyRisesByEnvironment` only (faster) | PASS |
| `RS_count.cfg` | the same, but the progress measure is the replica count `Pot` that `RC.cfg` uses | VIOLATED (`PotentialOnlyRisesByEnvironment`): a split of a range with a replica on a failed server gives two ranges with a replica on it, and the count doubles with no failure. The weight-based `PotBytes` does not rise (`RS.cfg`) |
| `FN.cfg` | lock check and move identity check both on | PASS |
| `FN_nofence.cfg` | move identity check only | PASS: the identity check alone keeps a zombie from damaging a newer move |
| `FN_nomatch.cfg` | lock check only | PASS: the lock alone suffices too |
| `FN_neither.cfg` | neither | VIOLATED (`NoStaleWrites`): a zombie finishes or cancels a move that has since been replaced, wiping the newer move record |
| `FN_neither_nowitness.cfg` | neither, without the `NoStaleWrites` witness, at `MaxMoves = 3` | VIOLATED (liveness `EventuallyConverged`), but this is an artefact of the move bound: two stale cancels use up the three move ids, so no further move can start (the trace ends with `starts = 3`). Retracted as evidence of lost progress |
| `FN_neither_nowitness_m6.cfg` | the same at `MaxMoves = 6` | PASS: with neither safeguard the stale writes happen (`FN_neither`) but the system still converges and data stays safe, in this model |

## Reconciler

The `RC` rows in the table above are about the reconciler; the rest are about mechanisms of today's DD. `RC.cfg` passes
with a policy that may propose any set at all, which is the claim being tested: the core's validation, the add-before-remove order, the
fetched check and the re-adoption after a crash keep the safety invariants and let the system converge, for any proposal. Each
negative control removes exactly one safeguard and fails exactly where it should, which shows that the checks can fail.

What `Reconciler` covers from the operations catalogue in `design/dd-reconciler.md`: start, finish, cancel and resume of a move, a
policy that proposes, and exclusion progress (I4): `Pot` weights replicas on failed servers 100 times those on excluded servers, only a
failure or an exclusion may raise it, `Done(s)` means no owner or target on `s` and no data on it, and a controller with work left and
nothing it can do must name a reason. What it does not: split, merge, include, wiggle, per-server budgets, a stale second DD and the lock
that fences it, data written during a move, locality, and more than one fetch source. Passing is "no violation at these bounds":
three servers, two ranges, one failure, one exclusion, one crash, two proposals.

## Fencing

The `FN` rows show what the lock is worth in the model, not that the lock is needed: either safeguard alone passes, and with neither the only
failure is that a stale write happens (`NoStaleWrites`): a move record is finished or cancelled by a generation that no longer owns it. An earlier
version of this section said the controller also gets stuck; that came from the move bound and is retracted (`FN_neither_nowitness_m6.cfg`).
Data stays safe only because the model's Finish re-verifies the targets in the same atomic step as the write. In the real DD that verification and the commit are separate steps (wait for the destination, then
re-verify in the transaction), which is exactly the gap not modelled. Passing is again "no violation at these bounds": one range, three
servers, two generations.

## Removal

`Removal.tla` is separate from `Reconciler.tla`, so the proof there is untouched; the move lifecycle is one atomic step per replica. The team a dropped range is given follows `getRandomHealthyTeam` (`DDTeamCollection.cpp`, read by the author): a healthy team not containing the failed server if there is one; otherwise any team with another server, minus the failed server, so it can be short or unhealthy; otherwise nothing, and the code fails (the model refuses the step). A dropped range is repaired from its owners, which hold only the empty shard. The
code it follows (`removeKeysFromFailedServer`, `MoveKeys.cpp`, and the DD teardown that calls it) was read by the author; `RemoveStorageServer`
is modelled from the review of the operations table and has not been rechecked. `RM_today.cfg` is today's behaviour, and it is not a model of
a bug in the code: the drop of a range with no source is written on purpose (the code comment says "there could be data loss"). What the model
shows is the cost: one failure plus one operator mistake destroys a copy that was live, and nothing records the range as lost (the range carries an empty-range marker that a later move overwrites). The two
safeguards in `RM.cfg` (refuse to drop the last live copy; persist a lost-range record) are proposals, not code. The model does not cover
in-flight moves, because the code runs the removal after the DD has torn down its queue, nor the page-by-page sequence, nor a DD that dies
in the middle of it. A second review of the model against the code also lists these differences: the code strips destination lists and promotes
read-write destinations to sources before it drops a range; it handles move records and both shard formats; it removes one failed server per
DD generation and needs the DD enabled; the team it assigns can be short or unhealthy (now modelled, see `RM_team.cfg`); the
remove step also clears locality, tag, TSS and quarantine entries and waits and retries when the server still owns keys; the model's removal
requires an unhealthy server, a condition the code's tracker supplies and the removal function does not check. A third review adds: an empty team makes the code fail in the middle of a page (an internal error that aborts the teardown, not just a
step that is not enabled); the team's "healthy" flag is a cached one that may be stale at teardown; the model picks from any K-subset or (K-1)-subset of
listed servers where the code picks only from existing teams, which is sound for safety but not exact; and when the DD is disabled the removal is
skipped. None of these makes a configuration contradict the code. One more, from the code (`pickReadWriteServers`, `MoveKeys.cpp`): before a range is dropped,
a destination that is already readable on its server (a no-wait query that the storage server answers only for a readable shard, `storageserver.cpp`) is promoted
to a source; a half-fetched destination is not. The model has no destinations, so it cannot show that case, and where the code promotes a readable destination
it does better than the model's drop; the single-owner case that `RM_today.cfg` shows (no move in flight, since the teardown clears the queue first) is unaffected.

## Split and merge

`SplitMerge.tla` follows the code read by the author for the in-memory side (the tracker sends one relocation per child except a random one, and the
relocation wants new servers) and the review of the operations table for the rest. It is a model of the original format, where a move in flight is
only a destination on the shard. Its result is mostly a negative one, which is the point: split and merge have no persistent operation of their own,
so everything persistent about them is the move; the model adds only what a move over a run of chunks and a lost in-memory boundary can break.
`SplitMerge.tla` serialises: a split or merge happens only when no move is in flight, and each job is optional. In the code a split sends its relocations while others are in flight, and the launcher cancels overlapping in-flight moves and relaunches the uncovered remainders with new ids; in the original format cancellation does no cleanup and only the next start overwrites a stale destination, a case the model cannot reach. `SMG_live.cfg` has no failures, so the health cancel is not exercised. `ShardMoves.tla` does model overlap and cancellation for the record-based format but does not relaunch remainders. The model derives boundaries from values; the code writes the server-keys boundaries at the start of a move (coalescing each destination's range) and the
key-servers boundaries at start and finish, so a merge changes persistent boundaries earlier than the model's single "move" step shows, which
the model abstracts. Bounds are small (3 atoms) and a pass is "no violation within them". A real merge may also replace relocations already queued over its parts, and
the model has one job at a time, so it does not exercise that.

## Shard-encoded move

`ShardMove.tla` follows `startMoveShards` and `finishMoveShards` (`MoveKeys.cpp`), which the author read for the start path, the record, and the finish
re-verify against the record's destination set (`destUnchanged` and the call at line 2807). One atom is one chunk, so a move over two atoms has the
partial states the code has. The finish has no retry cap, and the model confirms what that costs: a destination that fails after its chunk is written
blocks the move until something outside it cancels, and the cancel is the queue's health check on the destination team. Cleanup in passes follows the
code's row-limited loop and its Deleting rewrite. Not modelled: conflicting destination ids and two records at once, the bulk-load task state in the
record, the original format, the lock, checkpoints, and the audit pre- and post-checks.

## Weak checks in `Reconciler.tla`

`QuietWhenConverged` cannot fail: its antecedent (owners equal the proposal, no move, a valid proposal) already falsifies the start, finish and cancel
guards it asserts are off, so it is a sanity check on the definitions, not evidence; it says nothing about adopt, replan, repair or fetch.
`NoSilentStall` checks that the case split in `BlockReason` covers every stuck state, not that a controller reports one. `RC_norepair_reported.cfg`
violates `ExclusionSettles`: when the policy never corrects an invalid proposal, reporting the block does not make the exclusion complete, so the
contract "progress or a reported block" is weaker than "the exclusion completes", and that is the result, not a pass.

## Several moves at once

`ShardMoves.tla` is `ShardMove.tla` with one record per move id, which is what a split (one relocation per child) and a merge (one for the whole run)
produce in the record-based format. The first version failed liveness with a trace in which recovery re-adopted a move the queue had already
cancelled: that was a flaw in the model (recovery handled the same record twice), fixed by recording which records a recovery round has handled, and
the passes and failures in the table are from the fixed model. Not modelled: conflicting destination ids written by different moves, bulk-load state,
server removals, and the original format (`SplitMerge.tla`).

## Wiggle

`Wiggle.tla` follows `perpetualStorageWiggler`, `excludeStorageServersForWiggle`, `includeStorageServersForWiggle` and `trackExcludedServers`
in `DDTeamCollection.cpp`, which the author read. The exclusion tracker leaves a WIGGLING address alone when an exclusion key goes away
(lines 2316-2323) but its second loop sets EXCLUDED on every excluded address (2325-2329), so an exclusion arriving while a server is wiggled
replaces the status, and removing that exclusion later sets it to NONE. The wiggler is still waiting on `onRemoved` for that server. A pause,
or a restart, makes it start the server again. The model has to represent that the drain takes long enough for an operator to change their
mind; in a real cluster a drain takes minutes to hours. Two earlier runs of this model failed liveness for reasons that were in the model, not the
code (a missing replacement recruit, then the last server being unremovable); they were fixed before the results above and the traces are
in the journal of the wiki. The stall needs the operator's exclusion to be on the exact address and port the wiggler marked: the code keeps one entry per
address form (address and port, address alone, and the secondary forms) and takes the worst status over the forms (`DDTeamCollection.cpp`, around 1565-1600),
while the wiggler marks only the address-and-port entry. An exclusion by address alone leaves that entry WIGGLING, so the server stays undesired and
the wiggle is not stuck. The model has one status per server and cannot express the other form, so its result is for the address-and-port form only.
The pause flag is a free variable: the health check's thresholds and hysteresis are not modelled. A second review
of the model against the code also lists what it leaves out: the health wait before a start, the rest gate and the age gate, the order of the
wiggle-id writes (the id is persisted before the wiggler adopts it, and erased before it is forgotten), the filters applied when the persisted
id is restored, the FAILED status, TSS handling and the stop signal; the model's own `wiggled` set, last-server guard and same-name recruit have no
counterpart in the code, and it treats a pause and a finish as independent steps where the code lets the finish win a race. `WG_noops.cfg` says
nothing about today's bug (it removes the operator actions); `WG.cfg` is a proposal, not the code.

## Proof

`ReconcilerProof.tla` is a TLAPS proof (351 obligations, all proved by `tlapm` 1.6.0-pre with its bundled Zenon and Z3) that `Reconciler.tla`
keeps `TypeOK`, `OwnersHaveData`, `FloorHeld`, `BudgetHeld` and `DataAvailable` in every reachable state: `Safety == Spec => [](...)`. It
does so by showing a single invariant `Inv` is true initially and preserved by every action (`StepInv`). Unlike a TLC pass, it holds for
any number of servers and ranges and any `K`, `Budget` and `MaxFailures`; check it with `tlapm ReconcilerProof.tla` (it runs `ps`, so
it needs an unrestricted shell on a sandboxed machine).

What it assumes, as `ASSUME`s in the module: the sets are finite; `K >= 1`, `Budget` and `MaxFailures` are naturals and `MaxFailures < K`
(fewer failures than replicas, the same assumption `RC_twofailures` shows is needed); each initial owner set has `K` servers; and
`ValidateProposals`, `CheckFetched` and `AddBeforeRemove` are on. `RC.cfg` satisfies all of them, so the assumptions are consistent with
the model TLC checks. `Adopt`, `RecheckExcluded`, `Replan`, `PolicyRepairs` and `ReportBlocked` are left free: the proof holds for each.

Liveness, one narrow piece: once the environment is used up (`Quiet`: no failures, exclusions or crashes left), a range whose move is ready to finish
(`CanFinish(r)`) stops moving. The proof is the weak-fairness rule WF1 for `Finish(r)`: `FinishLivePremises` proves its three premises (the step
preserves readiness or ends the move, the finish step ends it, and readiness implies the finish is enabled, including the `ENABLED` goal, which
`ExpandENABLED` handles). The last step, applying the rule, is not machine-checked: this `tlapm` declares the temporal rules but does not apply
them, and `PTL` cannot link `WF` to `ENABLED` (tried; only that step failed). It also needs weak fairness of `Finish(r)` for that one range, which
is stronger than the specification's fairness (`WF_vars(\E r : Finish(r))` does not force a particular range's finish); a proof of
`EventuallyConverged` itself would need a well-founded measure over the remaining starts, finishes and the bounded environment, and was not attempted.

What it does not cover: the rest of liveness (`EventuallyConverged`, `ExclusionSettles`), the exclusion properties (`PotentialOnlyRisesByEnvironment`,
`NoSilentStall`, `DoneMeansEmpty`), and any configuration with a safeguard off (TLC's negative controls fail there, which is the point of
them). The proof is about the specification, not the code: the distance between `Reconciler.tla` and the real DD is what the conformance
replay below samples.

## Conformance replay

`conformance/conform.py LOG` replays a recorded log of the full-DD harness through the actions of `Reconciler.tla` with TLC. The harness
(`DDFullHarness.cpp` on the repro branch, `DD_FULL_HARNESS_OPLOG=<file>`) records every event at its placement boundary: the initial
owners, exclusions, the start of a move, destination fetch complete, finish, cleanup of a move record, and a kill of the DD. The converter
maps a start to `Propose` then `Start` (or `Adopt` for a resumed move), fetch complete to `Fetch` for each new destination server, finish
to `Finish`, a cleanup to `Cancel` and a kill to `Crash`; `Conform.tla` steps the spec's own actions in that order, so a step the
specification does not allow leaves TLC with no successor and the position says which event. `Budget` is set to the most moves in flight in
the log. `oplog-restart-mid-drain.jsonl` is a recorded log of `RestartMidDrain` (12 servers, 60 shards, one exclusion, two kills; the
last run is cut off mid-drain); `python3 conform.py oplog-restart-mid-drain.jsonl` replays it.

| Run (shard location format) | Result |
|---|---|
| Records of moves in flight, with or without the shard tracker | all 101 steps replay: exclusion, proposals, starts, fetches, finishes, two crashes, and the re-adoption of every move in flight at a kill |
| Original format (a destination left on the shard), with or without the tracker | all 101 and 97 steps replay with `Replan`; without it the replay stops at the first resumed move. After a kill the DD starts a move on a shard that has a persisted destination and picks a different one (19 of 19 resumed moves in each run; the old destination held no excluded server), so the work already done toward the old destination is dropped. `ReplanMove` is the spec's step for it: a valid persisted move is cancelled when the policy wants a different valid set |
| Neither (nothing records a move in flight) | skipped: a kill loses the move, which the model does not cover |

The replay is a check that the spec is not contradicted by today's DD, not that the DD is correct: the first row says the spec's steps
cover what the record-based format does at this size, the second row says today's original format re-plans a valid persisted move after a restart, which the design document
asks for (restart is re-planning, a move can be superseded) and which the first version of the spec did not allow; the spec now does, behind
the `Replan` switch, and `RC.cfg` with it on passes every property. Two deletions from a
log, a fetched event and a kill, are rejected at the expected steps. What the harness cannot show: multi-shard moves (merges) are not
converted and are skipped, destinations are chosen by the real team collection over fake servers, nothing fails, and the budget in the
spec is taken from the log and not from an independent bound.

## Simplifications

`DataMove`: one DD at a time (no second, stale DD; the lock that fences it is not modelled); one chunk per transaction; destination
readiness is an atomic guard in the finish step, so the real wait-then-reverify gap is not modelled and neither is a destination that
loses fetched data while assigned; each move id is requested once, so a livelock that depends on the DD re-requesting a cancelled move
is not covered; checkpoints, bulk load, TSS and multi-region are omitted; the server-to-shard mapping is reduced to a boolean; a start
that hits a conflict with no persisted data-move record aborts without a tombstone (the code's behaviour there is not verified).
`Fencing`: the lock check and the write are one atomic step; other lock takers (the cluster controller, audits) are not modelled; move ids are distinct by construction and bounded; storage-side effects of a stale generation's requests are not modelled; one range, no exclusions. `FinishLock`: permit amounts above 1, cancellation, and the plan and commit steps are not modelled. `Admission` and `Starve` abstract the
queue to slots and streams. `WatchLifecycle`: messages from the DD to a server are not queued; a drop is a pending step that may be
applied after later registrations; notifications in flight are lost on a break; versions and other thresholds are not modelled.

## Code to model

| Model action | Code |
|---|---|
| `StartChunk`, `StartFinalize` | `startMoveShards` in `fdbserver/core/MoveKeys.cpp` |
| `Finish` | `finishMoveShards` and `reverifyShardsAndCommit` |
| `Clean`, `CleanNext`, `ConflictClean` | `cleanUpDataMoveCore`, and `cleanUpDataMoveBackground` (tombstone removal) |
| `Restart`, `Launch`, `Supersede`, `Valid` | `resumeFromDataMoves` and `DataMove::validateShard`; in the queue, `queueRelocation`, `launchQueuedWork`, `cancelDataMove` |
| `fetched`, `Fetch` | the wait for destination readiness, `waitForShardsDestServers` |
