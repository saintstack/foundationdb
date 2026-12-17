/*
 * DDQueueHarness.cpp
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2013-2026 Apple Inc. and the FoundationDB project authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// Scale harness for DDQueue: the real queue, busyness accounting and relocator run against a fake
// IDDTxnProcessor and a fake team provider. Data movement is a latency model: a fetch delay, after which
// the destination reports the data fetched, then a finish stage with limited capacity. With shardEncoded
// the fake persists a record per started move, and restartAt tears the queue down and brings up a new one
// that resumes the persisted moves, as a DD restart does.

#include <sys/resource.h>

#include <algorithm>
#include <iostream>
#include <map>
#include <memory>
#include <set>
#include <vector>

#include "DataDistribution.h"
#include "DataDistributionTeam.h"
#include "DDRelocationQueue.h"
#include "DDShadowPlanner.h"
#include "DDTxnProcessor.h"
#include "fdbserver/core/Knobs.h"
#include "fdbserver/core/MoveKeys.h"
#include "flow/CoroUtils.h"
#include "flow/UnitTest.h"
#include "flow/genericactors.h"

namespace {

struct HarnessParams {
	int numServers = 200;
	int teamSize = 3;
	int numMoves = 2000;
	int excludedServers = 10; // moves go to teams built only from servers at or after this index
	int destPool = 0; // if > 0, destinations come only from this many servers after the excluded ones
	int64_t shardBytes = 250000000;
	double fetchSeconds = 10.0; // mean time for a destination to fetch one shard
	int finishConcurrency = 15; // moves the finish stage commits at once
	double finishSeconds = 1.0; // service time of one finish commit
	double stormKnee = 0; // if > 0, a commit takes finishSeconds * (1 + waiting / stormKnee) (0 = no feedback)
	double timeoutSeconds = 40000.0;
	bool holdBusyness = false; // DD_HOLD_BUSYNESS_UNTIL_COMPLETE
	int maxFetchedUnfinished = 0; // DD_MAX_FETCHED_UNFINISHED
	bool shardEncoded = false; // persist a record per started move; required for restartAt
	bool physicalShard = false; // ENABLE_DD_PHYSICAL_SHARD
	bool restoredChecksSrc = false; // DD_TEST_RESTORED_MOVES_CHECK_SRC_BUSYNESS
	bool adoptRestored = false; // DD_ADOPT_RESTORED_MOVES_INTO_QUEUE
	int queueImpl = 0; // DD_RELOCATION_QUEUE_IMPLEMENTATION
	bool simpleTiers = true; // DD_SIMPLE_QUEUE_PRIORITY_TIERS
	bool capCountsAll = false; // DD_SIMPLE_QUEUE_CAP_COUNTS_ALL_MOVING
	int urgentFinishSlots = 0; // DD_SIMPLE_QUEUE_URGENT_FINISH_SLOTS
	bool priorityFinishLock = false; // DD_PRIORITY_ORDERED_FINISH_LOCK
	int supersedeAfterRestart = 0; // after a restart, ask again, urgently, for this many shards that have a persisted move
	int urgentMoves = 0; // > 0: the last urgentMoves shards are urgent repairs requested at urgentAt, the rest rebalances
	double urgentAt = 200;
	double urgentInterval = 0; // > 0: urgent repairs arrive one per interval instead of all at urgentAt, and the run
	                           // continues until every move is done
	double restartAt = 0; // > 0: replace the queue with a new one at this simulated time
	double replaceInterval = 30.0; // after a restart, how often cancelled shards are asked for again
	bool shadowPlanner = false; // compare a snapshot built from the fake's shards with the queue's view once a second
};

struct HarnessResult {
	int peakInFlight = 0;
	int peakFetchedUnfinished = 0;
	int peakQueued = 0;
	int completed = 0;
	double elapsed = 0;
	double sumInFlight = 0, sumFetchedUnfinished = 0; // summed over the samples taken while moves remain
	int samples = 0;
	int persistedAtRestart = 0;
	int completedAtRestart = 0;
	int cancelsAfterRestart = 0;
	int peakInFlightAfterRestart = 0;
	int resumedDone = 0; // shards that had a persisted move at the restart and are done by the end
	double resumedMeanLatency = 0, resumedMaxLatency = 0; // seconds from the restart to those shards finishing
	double elapsedAfterRestart = 0;
	int inFlightAt2s = 0, inFlightAt10s = 0; // relocators running 2 s and 10 s after the new queue starts
	int queuedAt2s = 0;
	int peakMoving = 0, peakMovingFetchedUnfinished = 0; // counted by the fake, so the same for any queue
	double urgentMeanLatency = 0, urgentMaxLatency = 0; // seconds from the urgent request to the move completing
	int ordinaryDoneAtUrgentEnd = 0; // ordinary moves finished when the last urgent move finished
	double ordinaryMaxFinishWait = 0; // longest any ordinary move waited for the finish stage
	int urgentCompleted = 0;
	int viewSamples = 0; // samples at which getRelocations was compared with the queue's own counters
	// Mismatches that persist into the next sample: a relocation whose actor finished but whose completion the queue has not yet
	// processed is counted by activeRelocations and not by the accessor for the moment between the two.
	int viewInFlightMismatches = 0, viewQueuedMismatches = 0;
	int plannerReadings = 0, plannerNeedRepair = 0, plannerAttended = 0, plannerMissed = 0, plannerLate = 0, plannerSpurious = 0;
};

Key shardKey(int i) {
	return Key(format("k%08d", i));
}

class FakeTeam final : public IDataDistributionTeam, public ReferenceCounted<FakeTeam> {
	std::vector<UID> ids;
	int64_t dataInFlight = 0;
	int64_t readInFlight = 0;
	bool healthy = true;
	int priority = 0;
	bool wrongConfiguration = false;

public:
	explicit FakeTeam(std::vector<UID> ids) : ids(std::move(ids)) {}

	std::vector<StorageServerInterface> getLastKnownServerInterfaces() const override { return {}; }
	int size() const override { return ids.size(); }
	std::vector<UID> const& getServerIDs() const override { return ids; }
	void addDataInFlightToTeam(int64_t delta) override { dataInFlight += delta; }
	void addReadInFlightToTeam(int64_t delta) override { readInFlight += delta; }
	int64_t getDataInFlightToTeam() const override { return dataInFlight; }
	Optional<int64_t> getLongestStorageQueueSize() const override { return Optional<int64_t>(); }
	Optional<int> getMaxOngoingBulkLoadTaskCount() const override { return Optional<int>(); }
	int64_t getLoadBytes(bool includeInFlight = true, double inflightPenalty = 1.0) const override {
		return includeInFlight ? dataInFlight : 0;
	}
	int64_t getReadInFlightToTeam() const override { return readInFlight; }
	double getReadLoad(bool includeInFlight = true, double inflightPenalty = 1.0) const override {
		return includeInFlight ? readInFlight : 0;
	}
	double getAverageCPU() const override { return 0; }
	bool hasLowerCpu(double cpuThreshold) const override { return true; }
	int64_t getMinAvailableSpace(bool includeInFlight = true) const override { return 1LL << 40; }
	double getMinAvailableSpaceRatio(bool includeInFlight = true) const override { return 0.9; }
	bool hasHealthyAvailableSpace(double minRatio) const override { return true; }
	Future<Void> updateStorageMetrics() override { return Void(); }
	void addref() const override { ReferenceCounted<FakeTeam>::addref(); }
	void delref() const override { ReferenceCounted<FakeTeam>::delref(); }
	bool isHealthy() const override { return healthy; }
	void setHealthy(bool h) override { healthy = h; }
	int getPriority() const override { return priority; }
	void setPriority(int p) override { priority = p; }
	bool isOptimal() const override { return true; }
	bool isWrongConfiguration() const override { return wrongConfiguration; }
	void setWrongConfiguration(bool w) override { wrongConfiguration = w; }
	void addServers(const std::vector<UID>& servers) override {}
	std::string getTeamID() const override { return ids.empty() ? "" : ids.front().shortString(); }
};

// A started shard-encoded move as it would sit in the dataMoves system keys.
struct PersistedMove {
	int shard;
	int srcTeam;
	int destTeam;
	double fetchDoneAt;
};

// Servers are numbered 0..numServers-1; team t is servers t .. t+teamSize-1 (mod numServers). Shard i starts on a
// team that contains at least one excluded server, so every move has somewhere to go.
struct FakeCluster : NonCopyable {
	HarnessParams p;
	std::vector<UID> servers;
	std::vector<Reference<FakeTeam>> teams;
	std::map<std::vector<UID>, int> teamBySortedIds;
	std::vector<int> shardTeam;
	std::vector<char> shardDone;
	std::vector<double> shardDoneAt;
	double ordinaryMaxFinishWait = 0;
	std::map<Key, int> shardIndex;
	std::map<UID, PersistedMove> persisted;
	std::set<int> cancelledShards;
	int completed = 0;
	int finishWaiting = 0;
	int moving = 0; // moves between the start of moveKeys and its end
	int movingFetchedUnfinished = 0; // moves whose fetch is done but whose finish is not
	int cleanUps = 0;
	bool restarted = false;
	DDQueue* liveQueue = nullptr;

	explicit FakeCluster(HarnessParams p) : p(p) {
		for (int s = 0; s < p.numServers; s++) {
			servers.push_back(UID(1000 + s, 1));
		}
		for (int t = 0; t < p.numServers; t++) {
			std::vector<UID> ids;
			for (int k = 0; k < p.teamSize; k++) {
				ids.push_back(servers[(t + k) % p.numServers]);
			}
			teams.push_back(makeReference<FakeTeam>(ids));
			std::sort(ids.begin(), ids.end());
			teamBySortedIds[ids] = t;
		}
		for (int i = 0; i < p.numMoves; i++) {
			shardTeam.push_back(i % std::max(1, p.excludedServers));
			shardDone.push_back(0);
			shardDoneAt.push_back(-1);
			shardIndex[shardKey(i)] = i;
		}
	}

	std::vector<UID> serversOf(int shard) const { return teams[shardTeam[shard]]->getServerIDs(); }

	int shardOf(KeyRangeRef range) const {
		auto it = shardIndex.find(range.begin);
		ASSERT(it != shardIndex.end());
		return it->second;
	}

	int teamIndexOf(std::vector<UID> ids) const {
		std::sort(ids.begin(), ids.end());
		auto it = teamBySortedIds.find(ids);
		return it == teamBySortedIds.end() ? -1 : it->second;
	}

	// A team made only of servers that are not excluded and that shares nothing with `avoid`.
	Reference<FakeTeam> pickDestination(std::vector<UID> const& avoid) const {
		int pool = p.destPool > 0 ? p.destPool : p.numServers - p.excludedServers;
		int span = pool - p.teamSize;
		ASSERT(span > 0);
		for (int tries = 0; tries < 1000; tries++) {
			int t = p.excludedServers + deterministicRandom()->randomInt(0, span);
			auto const& ids = teams[t]->getServerIDs();
			bool overlaps = false;
			for (auto const& id : ids) {
				overlaps = overlaps || std::find(avoid.begin(), avoid.end(), id) != avoid.end();
			}
			if (!overlaps) {
				return teams[t];
			}
		}
		return teams[p.excludedServers];
	}
};

struct WaitCounter {
	int* counter;
	explicit WaitCounter(int* counter) : counter(counter) { ++*counter; }
	~WaitCounter() { --*counter; }
};


class FakeTxnProcessor final : public IDDTxnProcessor {
	FakeCluster* cluster;
	FlowLock finishStage;

public:
	explicit FakeTxnProcessor(FakeCluster* cluster) : cluster(cluster), finishStage(cluster->p.finishConcurrency) {}

	Database context() const override {
		ASSERT(false); // only the bulk-load path still reaches this; the harness does not run it
		return Database();
	}

	Future<SourceServers> getSourceServersForRange(const KeyRangeRef range) override {
		SourceServers s;
		s.srcServers = cluster->serversOf(cluster->shardOf(range));
		s.completeSources = s.srcServers;
		return s;
	}

	Future<Void> moveKeys(const MoveKeysParams& params) override { return runMove(this, params); }

	Future<Void> cleanUpDataMove(UID dataMoveId,
	                             MoveKeysLock,
	                             FlowLock*,
	                             KeyRange,
	                             const DDEnabledState*,
	                             Optional<PromiseStream<Future<Void>>>) override {
		return runCleanUp(cluster, dataMoveId);
	}

	Future<std::pair<Optional<StorageMetrics>, int>> waitStorageMetrics(KeyRange const&,
	                                                                    StorageMetrics const&,
	                                                                    StorageMetrics const&,
	                                                                    StorageMetrics const&,
	                                                                    int,
	                                                                    int) const override {
		return Never();
	}
	Future<std::vector<Optional<StorageMetrics>>> getStorageMetricsBatch(std::vector<KeyRange> const& ranges,
	                                                                     int) const override {
		return std::vector<Optional<StorageMetrics>>(ranges.size());
	}
	Future<Standalone<VectorRef<KeyRef>>> splitStorageMetrics(KeyRange const&,
	                                                          StorageMetrics const&,
	                                                          StorageMetrics const&,
	                                                          Optional<int> const&) const override {
		return Never();
	}
	Future<Standalone<VectorRef<ReadHotRangeWithMetrics>>> getReadHotRanges(KeyRange const&) const override {
		return Never();
	}
	Future<HealthMetrics> getHealthMetrics(bool detailed = false) const override { return HealthMetrics(); }
	// "on" makes the background rebalancers skip, so only the injected moves run.
	Future<Optional<Value>> readRebalanceDDIgnoreKey() const override { return Optional<Value>("on"_sr); }
	Future<std::vector<ProcessData>> getWorkers() const override { return std::vector<ProcessData>(); }
	Future<Optional<HealthMetrics::StorageStats>> getStorageStats(const UID&, double) const override {
		return Optional<HealthMetrics::StorageStats>();
	}
	Future<Void> waitForAllDataRemoved(const UID&, const Version&, Reference<ShardsAffectedByTeamFailure>) const override {
		return Never();
	}
	Future<ServerWorkerInfos> getServerListAndProcessClasses() override { return Never(); }
	Future<Reference<InitialDataDistribution>> getInitialDataDistribution(const UID&,
	                                                                      const MoveKeysLock&,
	                                                                      const std::vector<Optional<Key>>&,
	                                                                      const DDEnabledState*,
	                                                                      SkipDDModeCheck,
	                                                                      const DatabaseConfiguration&) override {
		return Never();
	}
	Future<DatabaseConfiguration> getDatabaseConfiguration() const override { return Never(); }
	Future<Void> pollMoveKeysLock(const MoveKeysLock&, const DDEnabledState*) const override { return Never(); }
	Future<Void> removeKeysFromFailedServer(const UID&,
	                                        const std::vector<UID>&,
	                                        const MoveKeysLock&,
	                                        const DDEnabledState*) const override {
		return Never();
	}
	Future<Void> removeStorageServer(const UID&,
	                                 const Optional<UID>&,
	                                 const MoveKeysLock&,
	                                 const DDEnabledState*) const override {
		return Never();
	}

private:
	static Future<Void> runCleanUp(FakeCluster* c, UID dataMoveId) {
		c->cleanUps++;
		auto it = c->persisted.find(dataMoveId);
		if (it != c->persisted.end()) {
			c->cancelledShards.insert(it->second.shard);
			c->persisted.erase(it);
		}
		co_await delay(0.05);
	}

	static Future<Void> runMove(FakeTxnProcessor* self, MoveKeysParams params) {
		FakeCluster* c = self->cluster;
		KeyRange range = params.keys.present() ? params.keys.get() : params.ranges.get().front();
		int shard = c->shardOf(range);
		int destTeam = c->teamIndexOf(params.destinationTeam);

		WaitCounter moving(&c->moving);
		double fetchDoneAt = now() + c->p.fetchSeconds * (0.5 + deterministicRandom()->random01());
		bool persist = c->p.shardEncoded && params.dataMoveId.isValid() && params.dataMoveId != anonymousShardId;
		if (persist) {
			auto it = c->persisted.find(params.dataMoveId);
			if (it != c->persisted.end()) {
				fetchDoneAt = it->second.fetchDoneAt; // a resumed move: the storage servers kept fetching
			} else {
				c->persisted[params.dataMoveId] = PersistedMove{ shard, c->shardTeam[shard], destTeam, fetchDoneAt };
			}
		}
		co_await delay(std::max(0.0, fetchDoneAt - now()));
		params.dataMovementComplete.send(Void());
		WaitCounter fetchedUnfinished(&c->movingFetchedUnfinished);
		// The lock the queue chose is the finish policy under test; its capacity is DD_MOVE_KEYS_PARALLELISM.
		FlowLock* finishLock =
		    params.finishMoveKeysParallelismLock ? params.finishMoveKeysParallelismLock : &self->finishStage;

		{
			WaitCounter waiting(&c->finishWaiting);
			double waitStart = now();
			co_await finishLock->take(TaskPriority::DefaultYield, 1, params.finishPriority);
			if (shard < c->p.numMoves - c->p.urgentMoves) {
				c->ordinaryMaxFinishWait = std::max(c->ordinaryMaxFinishWait, now() - waitStart);
			}
		}
		FlowLock::Releaser releaser(*finishLock);
		double service = c->p.finishSeconds;
		if (c->p.stormKnee > 0) {
			service *= 1.0 + c->finishWaiting / c->p.stormKnee;
		}
		co_await delay(service);

		if (destTeam >= 0) {
			c->shardTeam[shard] = destTeam;
		}
		if (persist) {
			c->persisted.erase(params.dataMoveId);
		}
		if (!c->shardDone[shard]) {
			c->shardDone[shard] = 1;
			c->shardDoneAt[shard] = now();
			c->completed++;
		}
	}
};

Future<Void> serveTeamRequests(FakeCluster* cluster, FutureStream<GetTeamRequest> requests) {
	while (true) {
		GetTeamRequest req = co_await requests;
		Reference<FakeTeam> team;
		if (req.findTeamByServers) {
			int t = cluster->teamIndexOf(req.src);
			team = t >= 0 ? cluster->teams[t] : makeReference<FakeTeam>(req.src);
		} else {
			team = cluster->pickDestination(req.src);
		}
		req.reply.send(std::make_pair(Optional<Reference<IDataDistributionTeam>>(team), false));
	}
}

Future<Void> serveShardMetrics(FakeCluster* cluster, FutureStream<GetMetricsRequest> requests) {
	while (true) {
		GetMetricsRequest req = co_await requests;
		StorageMetrics m;
		m.bytes = cluster->p.shardBytes;
		req.reply.send(m);
	}
}

Future<Void> serveAverageShardBytes(FakeCluster* cluster, FutureStream<Promise<int64_t>> requests) {
	while (true) {
		Promise<int64_t> req = co_await requests;
		req.send(cluster->p.shardBytes);
	}
}

// The placement keys as the fake knows them: a shard that is not done sits on a team with an excluded server, a done one on a team
// without; the queue is the only thing that says a move is wanted.
ddstate::Snapshot snapshotOf(FakeCluster const& cluster) {
	ddstate::Snapshot snap;
	for (int i = 0; i < cluster.p.numServers; i++) {
		ddstate::ServerView v;
		v.id = cluster.servers[i];
		v.excluded = i < cluster.p.excludedServers;
		snap.servers.push_back(v);
	}
	for (int i = 0; i < cluster.p.numMoves; i++) {
		ddstate::ShardView sv;
		sv.range = KeyRangeRef(shardKey(i), shardKey(i + 1));
		sv.src = cluster.shardDone[i] ? cluster.teams[cluster.p.excludedServers]->getServerIDs() : cluster.serversOf(i);
		snap.shards.push_back(sv);
	}
	return snap;
}

Future<Void> sample(FakeCluster* cluster, HarnessResult* result) {
	bool viewInFlightDiffered = false, viewQueuedDiffered = false;
	ddshadow::ShadowPlanner planner;
	while (true) {
		co_await delay(1.0);
		result->peakMoving = std::max(result->peakMoving, cluster->moving);
		result->peakMovingFetchedUnfinished = std::max(result->peakMovingFetchedUnfinished, cluster->movingFetchedUnfinished);
		DDQueue* queue = cluster->liveQueue;
		if (queue == nullptr) {
			continue;
		}
		result->peakInFlight = std::max<int>(result->peakInFlight, queue->activeRelocations);
		result->peakFetchedUnfinished = std::max<int>(result->peakFetchedUnfinished, queue->fetchKeysComplete.size());
		result->peakQueued = std::max<int>(result->peakQueued, queue->queuedRelocations);
		int viewInFlight = 0, viewQueued = 0;
		for (auto const& e : queue->getRelocations(0)) {
			(e.inFlight ? viewInFlight : viewQueued)++;
		}
		result->viewSamples++;
		bool inFlightDiffers = viewInFlight != queue->activeRelocations;
		bool queuedDiffers = viewQueued != queue->queuedRelocations;
		result->viewInFlightMismatches += inFlightDiffers && viewInFlightDiffered;
		result->viewQueuedMismatches += queuedDiffers && viewQueuedDiffered;
		viewInFlightDiffered = inFlightDiffers;
		viewQueuedDiffered = queuedDiffers;
		if (cluster->p.shadowPlanner) {
			ddshadow::Report rep = planner.update(snapshotOf(*cluster), queue->getRelocations(0), now(), cluster->p.teamSize, 1e9);
			result->plannerReadings++;
			result->plannerNeedRepair += rep.needRepair;
			result->plannerAttended += rep.attended;
			result->plannerMissed += rep.missed;
			result->plannerLate += rep.late;
			result->plannerSpurious += rep.spurious;
		}
		if (cluster->restarted) {
			result->peakInFlightAfterRestart = std::max<int>(result->peakInFlightAfterRestart, queue->activeRelocations);
		}
		if (cluster->completed < cluster->p.numMoves) {
			result->sumInFlight += queue->activeRelocations;
			result->sumFetchedUnfinished += queue->fetchKeysComplete.size();
			result->samples++;
		}
	}
}

// One DD lifetime: a queue, the streams it uses, and the actors that serve it.
struct Incarnation : NonCopyable {
	UID ddId = deterministicRandom()->randomUniqueID();
	MoveKeysLock lock;
	PromiseStream<GetTeamRequest> getTeam;
	std::vector<TeamCollectionInterface> teamCollections;
	Reference<ShardsAffectedByTeamFailure> shardsAffected = makeReference<ShardsAffectedByTeamFailure>();
	PromiseStream<Promise<int64_t>> averageShardBytes;
	PromiseStream<RelocateShard> relocations;
	FutureStream<RelocateShard> relocationsIn = relocations.getFuture();
	PromiseStream<GetMetricsRequest> shardMetrics;
	PromiseStream<GetTopKMetricsRequest> topKMetrics;
	PromiseStream<Promise<int>> unhealthyCount;
	DDEnabledState ddEnabledState;
	Reference<AsyncVar<bool>> processingUnhealthy = makeReference<AsyncVar<bool>>(false);
	Reference<AsyncVar<bool>> processingWiggle = makeReference<AsyncVar<bool>>(false);
	Reference<IDDRelocationQueue> queue;
	std::vector<Future<Void>> actors;
	Future<Void> running;
	FakeCluster* cluster;

	Incarnation(FakeCluster* cluster, Reference<FakeTxnProcessor> txn) : cluster(cluster) {
		HarnessParams const& p = cluster->p;
		teamCollections.resize(1);
		teamCollections[0].getTeam = getTeam;
		auto physicalShards = makeReference<PhysicalShardCollection>(txn);
		auto bulkLoadTasks = makeReference<BulkLoadTaskCollection>(ddId);
		int teamSize = p.teamSize;
		int singleRegionTeamSize = p.teamSize;

		for (int i = 0; i < p.numMoves; i++) {
			if (cluster->shardDone[i]) {
				// Finished shards keep their current team.
			}
			KeyRange range(KeyRangeRef(shardKey(i), shardKey(i + 1)));
			shardsAffected->defineShard(range);
			shardsAffected->moveShard(range,
			                          std::vector<ShardsAffectedByTeamFailure::Team>{
			                              ShardsAffectedByTeamFailure::Team(cluster->serversOf(i), true) });
			shardsAffected->finishMove(range);
			if (p.physicalShard) {
				// What DD init does for each shard it finds: register it with a physical shard of its own.
				physicalShards->initPhysicalShardCollection(
				    range,
				    std::vector<ShardsAffectedByTeamFailure::Team>{ ShardsAffectedByTeamFailure::Team(
				        cluster->serversOf(i), true) },
				    1000000 + i,
				    0);
			}
		}

		DDQueueInitParams params{ ddId,
			                      lock,
			                      txn,
			                      teamCollections,
			                      shardsAffected,
			                      physicalShards,
			                      bulkLoadTasks,
			                      averageShardBytes,
			                      teamSize,
			                      singleRegionTeamSize,
			                      relocations,
			                      relocationsIn,
			                      shardMetrics,
			                      topKMetrics };
		queue = makeDDRelocationQueue(params);
		actors.push_back(serveTeamRequests(cluster, getTeam.getFuture()));
		actors.push_back(serveShardMetrics(cluster, shardMetrics.getFuture()));
		actors.push_back(serveAverageShardBytes(cluster, averageShardBytes.getFuture()));
		running = queue->run(processingUnhealthy, processingWiggle, unhealthyCount.getFuture(), &ddEnabledState);
		cluster->liveQueue = p.queueImpl == 0 ? static_cast<DDQueue*>(queue.getPtr()) : nullptr;
	}

	~Incarnation() { cluster->liveQueue = nullptr; }

	void requestMove(int shard, DataMovementReason reason = DataMovementReason::TEAM_UNHEALTHY) {
		relocations.send(
		    RelocateShard(KeyRangeRef(shardKey(shard), shardKey(shard + 1)), reason, RelocateReason::OTHER));
	}

	// What resumeFromDataMoves does with each persisted move: register it with the team-failure tracker, then
	// hand the queue a restored RelocateShard.
	void resume(UID dataMoveId, PersistedMove const& m) {
		KeyRange range(KeyRangeRef(shardKey(m.shard), shardKey(m.shard + 1)));
		std::vector<UID> src = cluster->teams[m.srcTeam]->getServerIDs();
		std::vector<UID> dest = cluster->teams[m.destTeam]->getServerIDs();
		DataMoveMetaData meta(dataMoveId, range);
		meta.setPhase(DataMoveMetaData::Running);
		meta.src.insert(src.begin(), src.end());
		meta.dest.insert(dest.begin(), dest.end());
		auto dataMove = std::make_shared<DataMove>(meta, true);
		dataMove->primarySrc = src;
		dataMove->primaryDest = dest;
		std::sort(dataMove->primarySrc.begin(), dataMove->primarySrc.end());
		std::sort(dataMove->primaryDest.begin(), dataMove->primaryDest.end());

		RelocateShard rs(range, DataMovementReason::RECOVER_MOVE, RelocateReason::OTHER);
		rs.dataMoveId = dataMoveId;
		rs.dataMove = dataMove;
		shardsAffected->moveShard(range, { ShardsAffectedByTeamFailure::Team(dataMove->primaryDest, true) });
		relocations.send(rs);
	}
};

// Placement asks again for shards whose resumed move was cancelled.
Future<Void> replaceCancelled(FakeCluster* cluster, Incarnation* inc) {
	while (true) {
		co_await delay(cluster->p.replaceInterval);
		std::set<int> again;
		again.swap(cluster->cancelledShards);
		for (int shard : again) {
			if (!cluster->shardDone[shard]) {
				inc->requestMove(shard);
			}
		}
	}
}

// The harness sets knobs for its run; later tests in the same process must see the values they started with.
struct KnobRestorer {
	ServerKnobs* knobs = const_cast<ServerKnobs*>(SERVER_KNOBS);
	int maxPipelineMoves = knobs->DD_MAX_PIPELINE_MOVES;
	bool shardEncoded = knobs->SHARD_ENCODE_LOCATION_METADATA;
	bool physicalShard = knobs->ENABLE_DD_PHYSICAL_SHARD;
	bool restoredChecksSrc = knobs->DD_TEST_RESTORED_MOVES_CHECK_SRC_BUSYNESS;
	bool adoptRestored = knobs->DD_ADOPT_RESTORED_MOVES_INTO_QUEUE;
	int queueImpl = knobs->DD_RELOCATION_QUEUE_IMPLEMENTATION;
	bool simpleTiers = knobs->DD_SIMPLE_QUEUE_PRIORITY_TIERS;
	bool capCountsAll = knobs->DD_SIMPLE_QUEUE_CAP_COUNTS_ALL_MOVING;
	int urgentFinishSlots = knobs->DD_SIMPLE_QUEUE_URGENT_FINISH_SLOTS;
	bool priorityFinishLock = knobs->DD_PRIORITY_ORDERED_FINISH_LOCK;
	int moveKeysParallelism = knobs->DD_MOVE_KEYS_PARALLELISM;
	int rebalanceParallelism = knobs->DD_REBALANCE_PARALLELISM;
	bool holdBusyness = knobs->DD_HOLD_BUSYNESS_UNTIL_COMPLETE;
	int maxFetchedUnfinished = knobs->DD_MAX_FETCHED_UNFINISHED;

	~KnobRestorer() {
		knobs->DD_MAX_PIPELINE_MOVES = maxPipelineMoves;
		knobs->SHARD_ENCODE_LOCATION_METADATA = shardEncoded;
		knobs->ENABLE_DD_PHYSICAL_SHARD = physicalShard;
		knobs->DD_TEST_RESTORED_MOVES_CHECK_SRC_BUSYNESS = restoredChecksSrc;
		knobs->DD_ADOPT_RESTORED_MOVES_INTO_QUEUE = adoptRestored;
		knobs->DD_RELOCATION_QUEUE_IMPLEMENTATION = queueImpl;
		knobs->DD_SIMPLE_QUEUE_PRIORITY_TIERS = simpleTiers;
		knobs->DD_SIMPLE_QUEUE_CAP_COUNTS_ALL_MOVING = capCountsAll;
		knobs->DD_SIMPLE_QUEUE_URGENT_FINISH_SLOTS = urgentFinishSlots;
		knobs->DD_PRIORITY_ORDERED_FINISH_LOCK = priorityFinishLock;
		knobs->DD_MOVE_KEYS_PARALLELISM = moveKeysParallelism;
		knobs->DD_REBALANCE_PARALLELISM = rebalanceParallelism;
		knobs->DD_HOLD_BUSYNESS_UNTIL_COMPLETE = holdBusyness;
		knobs->DD_MAX_FETCHED_UNFINISHED = maxFetchedUnfinished;
	}
};

Future<HarnessResult> runHarness(HarnessParams p) {
	KnobRestorer knobRestorer;
	if (getenv("DD_QUEUE_HARNESS_SCALE") != nullptr) {
		// The scale cases trace far more lines than flow allows a process by default.
		const_cast<FlowKnobs*>(FLOW_KNOBS)->MAX_TRACE_LINES = 1000000000;
	}
	const_cast<ServerKnobs*>(SERVER_KNOBS)->DD_MAX_PIPELINE_MOVES = std::numeric_limits<int>::max();
	const_cast<ServerKnobs*>(SERVER_KNOBS)->SHARD_ENCODE_LOCATION_METADATA = p.shardEncoded;
	const_cast<ServerKnobs*>(SERVER_KNOBS)->ENABLE_DD_PHYSICAL_SHARD = p.physicalShard;
	const_cast<ServerKnobs*>(SERVER_KNOBS)->DD_TEST_RESTORED_MOVES_CHECK_SRC_BUSYNESS = p.restoredChecksSrc;
	const_cast<ServerKnobs*>(SERVER_KNOBS)->DD_ADOPT_RESTORED_MOVES_INTO_QUEUE = p.adoptRestored;
	const_cast<ServerKnobs*>(SERVER_KNOBS)->DD_RELOCATION_QUEUE_IMPLEMENTATION = p.queueImpl;
	const_cast<ServerKnobs*>(SERVER_KNOBS)->DD_SIMPLE_QUEUE_PRIORITY_TIERS = p.simpleTiers;
	const_cast<ServerKnobs*>(SERVER_KNOBS)->DD_SIMPLE_QUEUE_CAP_COUNTS_ALL_MOVING = p.capCountsAll;
	const_cast<ServerKnobs*>(SERVER_KNOBS)->DD_SIMPLE_QUEUE_URGENT_FINISH_SLOTS = p.urgentFinishSlots;
	const_cast<ServerKnobs*>(SERVER_KNOBS)->DD_PRIORITY_ORDERED_FINISH_LOCK = p.priorityFinishLock;
	const_cast<ServerKnobs*>(SERVER_KNOBS)->DD_MOVE_KEYS_PARALLELISM = p.finishConcurrency;
	if (p.urgentMoves > 0) {
		// Thousands of queued rebalance-priority moves would otherwise park the background rebalancers on their
		// DataMoveLimitReached path, which polls at zero delay.
		const_cast<ServerKnobs*>(SERVER_KNOBS)->DD_REBALANCE_PARALLELISM = 1000000;
	}
	const_cast<ServerKnobs*>(SERVER_KNOBS)->DD_HOLD_BUSYNESS_UNTIL_COMPLETE = p.holdBusyness;
	const_cast<ServerKnobs*>(SERVER_KNOBS)->DD_MAX_FETCHED_UNFINISHED = p.maxFetchedUnfinished;

	FakeCluster cluster(p);
	Reference<FakeTxnProcessor> txn = makeReference<FakeTxnProcessor>(&cluster);
	HarnessResult result;
	Future<Void> sampler = sample(&cluster, &result);

	std::unique_ptr<Incarnation> inc = std::make_unique<Incarnation>(&cluster, txn);
	double start = now();
	const int lowMoves = p.numMoves - p.urgentMoves;
	for (int i = 0; i < lowMoves; i++) {
		inc->requestMove(i, p.urgentMoves > 0 ? DataMovementReason::REBALANCE_OVERUTILIZED_TEAM
		                                      : DataMovementReason::TEAM_UNHEALTHY);
	}

	if (p.restartAt > 0) {
		co_await delay(p.restartAt);
		// The DD dies: its queue and relocators vanish, the persisted moves and the fetching storage servers stay.
		inc.reset();
		co_await delay(1.0);
		cluster.restarted = true;
		result.completedAtRestart = cluster.completed;
		result.persistedAtRestart = cluster.persisted.size();
		int cleanUpsAtRestart = cluster.cleanUps;
		double restartedAt = now();

		inc = std::make_unique<Incarnation>(&cluster, txn);
		std::set<int> resumed;
		std::vector<std::pair<UID, PersistedMove>> toResume(cluster.persisted.begin(), cluster.persisted.end());
		for (auto const& [id, m] : toResume) {
			inc->resume(id, m);
			resumed.insert(m.shard);
		}
		for (int i = 0; i < p.numMoves; i++) {
			if (!cluster.shardDone[i] && !resumed.count(i)) {
				inc->requestMove(i);
			}
		}
		Future<Void> replacing = replaceCancelled(&cluster, inc.get());
		int superseding = 0;
		for (auto const& [id, m] : toResume) {
			if (superseding++ < p.supersedeAfterRestart) {
				inc->requestMove(m.shard, DataMovementReason::TEAM_1_LEFT);
			}
		}
		co_await delay(2.0);
		result.inFlightAt2s = cluster.liveQueue ? cluster.liveQueue->activeRelocations : cluster.moving;
		result.queuedAt2s = cluster.liveQueue ? cluster.liveQueue->queuedRelocations : 0;
		co_await delay(8.0);
		result.inFlightAt10s = cluster.liveQueue ? cluster.liveQueue->activeRelocations : cluster.moving;
		while (cluster.completed < p.numMoves && now() - start < p.timeoutSeconds) {
			co_await delay(5.0);
		}
		result.cancelsAfterRestart = cluster.cleanUps - cleanUpsAtRestart;
		for (auto const& [id, m] : toResume) {
			if (cluster.shardDone[m.shard] && cluster.shardDoneAt[m.shard] >= restartedAt) {
				double latency = cluster.shardDoneAt[m.shard] - restartedAt;
				result.resumedDone++;
				result.resumedMeanLatency += latency;
				result.resumedMaxLatency = std::max(result.resumedMaxLatency, latency);
			}
		}
		if (result.resumedDone > 0) {
			result.resumedMeanLatency /= result.resumedDone;
		}
		result.elapsedAfterRestart = now() - restartedAt;
	} else if (p.urgentMoves > 0) {
		co_await delay(p.urgentAt);
		std::vector<double> requestedAt(p.numMoves, now());
		for (int i = lowMoves; i < p.numMoves; i++) {
			requestedAt[i] = now();
			inc->requestMove(i, DataMovementReason::TEAM_1_LEFT);
			if (p.urgentInterval > 0) {
				co_await delay(p.urgentInterval);
			}
		}
		auto urgentDone = [&] {
			int n = 0;
			for (int i = lowMoves; i < p.numMoves; i++) {
				n += cluster.shardDone[i];
			}
			return n;
		};
		while (urgentDone() < p.urgentMoves && now() - start < p.timeoutSeconds) {
			co_await delay(1.0);
		}
		result.urgentCompleted = urgentDone();
		result.ordinaryDoneAtUrgentEnd = cluster.completed - result.urgentCompleted;
		while (p.urgentInterval > 0 && cluster.completed < p.numMoves && now() - start < p.timeoutSeconds) {
			co_await delay(5.0);
		}
		result.ordinaryMaxFinishWait = cluster.ordinaryMaxFinishWait;
		for (int i = lowMoves; i < p.numMoves; i++) {
			if (cluster.shardDone[i]) {
				double latency = cluster.shardDoneAt[i] - requestedAt[i];
				result.urgentMeanLatency += latency / p.urgentMoves;
				result.urgentMaxLatency = std::max(result.urgentMaxLatency, latency);
			}
		}
	} else {
		while (cluster.completed < p.numMoves && now() - start < p.timeoutSeconds) {
			co_await delay(5.0);
		}
	}
	result.completed = cluster.completed;
	result.elapsed = now() - start;
	co_return result;
}

void report(char const* name, HarnessParams const& p, HarnessResult const& r) {
	std::cout << name << ": servers=" << p.numServers << " moves=" << p.numMoves << " fetch=" << p.fetchSeconds
	          << "s impl=" << p.queueImpl << " hold=" << p.holdBusyness << " knee=" << p.stormKnee << " cap=" << p.maxFetchedUnfinished
	          << " finishConcurrency=" << p.finishConcurrency << " finish=" << p.finishSeconds << "s -> completed "
	          << r.completed << " in " << r.elapsed << " simulated s; peak moving (fake) " << r.peakMoving
	          << ", peak moving-fetched-unfinished (fake) " << r.peakMovingFetchedUnfinished << "; queue peak InFlight " << r.peakInFlight
	          << ", peak fetched-but-unfinished " << r.peakFetchedUnfinished << ", peak queued " << r.peakQueued
	          << ", mean InFlight " << (r.samples ? r.sumInFlight / r.samples : 0) << ", mean fetched-but-unfinished "
	          << (r.samples ? r.sumFetchedUnfinished / r.samples : 0);
	if (p.urgentMoves > 0) {
		std::cout << " | urgent: " << r.urgentCompleted << " of " << p.urgentMoves << " done, mean latency "
		          << r.urgentMeanLatency << "s, max " << r.urgentMaxLatency << "s";
		if (p.urgentInterval > 0) {
			std::cout << "; ordinary done when urgent finished " << r.ordinaryDoneAtUrgentEnd
			          << ", longest ordinary finish wait " << r.ordinaryMaxFinishWait << "s, all done in " << r.elapsed
			          << "s";
		}
	}
	if (p.restartAt > 0) {
		std::cout << " | restart at " << p.restartAt << "s: done " << r.completedAtRestart << ", persisted "
		          << r.persistedAtRestart << ", cancelled after restart " << r.cancelsAfterRestart
		          << ", InFlight at +2s " << r.inFlightAt2s << " (queued " << r.queuedAt2s << "), at +10s "
		          << r.inFlightAt10s << ", peak InFlight after " << r.peakInFlightAfterRestart << ", took "
		          << r.elapsedAfterRestart << "s more | resumed shards done " << r.resumedDone << " of "
		          << r.persistedAtRestart << ", mean " << r.resumedMeanLatency << "s, max " << r.resumedMaxLatency
		          << "s after the restart";
	}
	std::cout << "\n";
}

// The 4,000-server cases emit enough trace lines together to hit flow's per-process line cap, so they only run
// when DD_QUEUE_HARNESS_SCALE is set in the environment.
bool scaleCasesEnabled() {
	return getenv("DD_QUEUE_HARNESS_SCALE") != nullptr;
}

HarnessParams scaleParams(double finishSeconds, bool hold = false) {
	HarnessParams p;
	p.numServers = 4000;
	p.numMoves = 20000;
	p.excludedServers = 200;
	p.finishSeconds = finishSeconds;
	p.holdBusyness = hold;
	return p;
}

} // namespace

TEST_CASE("/DataDistribution/DDQueue/Harness/ShadowPlanner") {
	HarnessParams p;
	p.numServers = 60;
	p.numMoves = 200;
	p.excludedServers = 6;
	p.shadowPlanner = true;
	HarnessResult r = co_await runHarness(p);
	report("ShadowPlanner", p, r);
	ASSERT_EQ(r.completed, p.numMoves);
	ASSERT_GT(r.plannerReadings, 1);
	ASSERT_GT(r.plannerNeedRepair, 0);
	ASSERT_EQ(r.plannerAttended, r.plannerNeedRepair); // the queue holds a repair relocation for every shard the keys show unrepaired
	ASSERT_EQ(r.plannerMissed, 0);
	ASSERT_EQ(r.plannerLate, 0);
	ASSERT_EQ(r.plannerSpurious, 0);
}

TEST_CASE("/DataDistribution/DDQueue/Harness/Smoke") {
	HarnessParams p;
	p.numServers = 60;
	p.numMoves = 200;
	p.excludedServers = 6;
	HarnessResult r = co_await runHarness(p);
	report("Smoke", p, r);
	ASSERT_EQ(r.completed, p.numMoves);
	ASSERT_GT(r.viewSamples, 0);
	ASSERT_EQ(r.viewInFlightMismatches, 0);
	ASSERT_EQ(r.viewQueuedMismatches, 0);
}

TEST_CASE("/DataDistribution/DDQueue/Harness/Scale/HealthyFinish") {
	if (!scaleCasesEnabled()) {
		co_return;
	}
	HarnessParams p = scaleParams(0.2);
	HarnessResult r = co_await runHarness(p);
	report("Scale/HealthyFinish", p, r);
	ASSERT_EQ(r.completed, p.numMoves);
}

TEST_CASE("/DataDistribution/DDQueue/Harness/Scale/SlowFinish") {
	if (!scaleCasesEnabled()) {
		co_return;
	}
	HarnessParams p = scaleParams(5.0);
	HarnessResult r = co_await runHarness(p);
	report("Scale/SlowFinish", p, r);
	ASSERT_EQ(r.completed, p.numMoves);
}

TEST_CASE("/DataDistribution/DDQueue/Harness/Scale/HealthyFinishHold") {
	if (!scaleCasesEnabled()) {
		co_return;
	}
	HarnessParams p = scaleParams(0.2, true);
	HarnessResult r = co_await runHarness(p);
	report("Scale/HealthyFinishHold", p, r);
	ASSERT_EQ(r.completed, p.numMoves);
}

TEST_CASE("/DataDistribution/DDQueue/Harness/Scale/SlowFinishHold") {
	if (!scaleCasesEnabled()) {
		co_return;
	}
	HarnessParams p = scaleParams(5.0, true);
	HarnessResult r = co_await runHarness(p);
	report("Scale/SlowFinishHold", p, r);
	ASSERT_EQ(r.completed, p.numMoves);
}

// The finish stage slows as more moves wait for it, as the finish transaction did under load.
TEST_CASE("/DataDistribution/DDQueue/Harness/Scale/Storm") {
	if (!scaleCasesEnabled()) {
		co_return;
	}
	for (bool hold : { false, true }) {
		HarnessParams p = scaleParams(1.0, hold);
		p.stormKnee = 100;
		HarnessResult r = co_await runHarness(p);
		report(hold ? "Scale/Storm/Hold" : "Scale/Storm", p, r);
	}
}

// Staged variants under the storm: cap the fetched-but-unfinished pile, with and without holding slots.
TEST_CASE("/DataDistribution/DDQueue/Harness/Scale/StormCap") {
	if (!scaleCasesEnabled()) {
		co_return;
	}
	for (int variant = 0; variant < 4; variant++) {
		HarnessParams p = scaleParams(1.0, variant & 1);
		p.stormKnee = 100;
		p.maxFetchedUnfinished = variant < 2 ? 30 : 100;
		HarnessResult r = co_await runHarness(p);
		report("Scale/StormCap", p, r);
	}
}

// A shard-encoded run on a small cluster, with a DD restart part-way through.
TEST_CASE("/DataDistribution/DDQueue/Harness/Restart/Smoke") {
	HarnessParams p;
	p.numServers = 60;
	p.numMoves = 200;
	p.excludedServers = 6;
	p.shardEncoded = true;
	p.restartAt = 30;
	HarnessResult r = co_await runHarness(p);
	report("Restart/Smoke", p, r);
	ASSERT_EQ(r.completed, p.numMoves);
	ASSERT_EQ(r.viewInFlightMismatches, 0);
	ASSERT_EQ(r.viewQueuedMismatches, 0);
}

// A DD restart while the finish stage is slow: how many moves are persisted, and how many the new queue cancels.
TEST_CASE("/DataDistribution/DDQueue/Harness/Restart/Scale") {
	if (!scaleCasesEnabled()) {
		co_return;
	}
	for (int variant = 0; variant < 3; variant++) {
		HarnessParams p = scaleParams(5.0, variant >= 1);
		p.shardEncoded = true;
		p.destPool = 800;
		p.restartAt = 300;
		p.maxFetchedUnfinished = variant == 2 ? 30 : 0;
		HarnessResult r = co_await runHarness(p);
		report(variant == 0 ? "Restart/Scale/Today"
		                    : (variant == 1 ? "Restart/Scale/Hold" : "Restart/Scale/HoldCap30"),
		       p,
		       r);
	}
}

namespace {
HarnessParams restartParams(double finishSeconds, double knee, bool hold) {
	HarnessParams p = scaleParams(finishSeconds, hold);
	p.shardEncoded = true;
	p.destPool = 800;
	p.restartAt = 300;
	p.stormKnee = knee;
	return p;
}
} // namespace

// Restart while the finish stage slows under its own backlog.
TEST_CASE("/DataDistribution/DDQueue/Harness/Restart/Storm") {
	if (!scaleCasesEnabled()) {
		co_return;
	}
	for (int variant = 0; variant < 3; variant++) {
		HarnessParams p = restartParams(1.0, 100, variant >= 1);
		p.maxFetchedUnfinished = variant == 2 ? 30 : 0;
		HarnessResult r = co_await runHarness(p);
		report(variant == 0 ? "Restart/Storm/Today" : (variant == 1 ? "Restart/Storm/Hold" : "Restart/Storm/HoldCap30"),
		       p,
		       r);
	}
}

// Restart with the experimental physical-shard moves on, where an overloaded destination cancels a restored move.
TEST_CASE("/DataDistribution/DDQueue/Harness/Restart/Physical") {
	if (!scaleCasesEnabled()) {
		co_return;
	}
	for (int variant = 0; variant < 2; variant++) {
		HarnessParams p = restartParams(5.0, 0, variant == 1);
		p.physicalShard = true;
		HarnessResult r = co_await runHarness(p);
		report(variant == 0 ? "Restart/Physical/Today" : "Restart/Physical/Hold", p, r);
	}
}

// Restored moves are made to pass canLaunchSrc like any other move.
TEST_CASE("/DataDistribution/DDQueue/Harness/Restart/SrcCheck") {
	if (!scaleCasesEnabled()) {
		co_return;
	}
	HarnessParams p = restartParams(5.0, 0, true);
	p.restoredChecksSrc = true;
	HarnessResult r = co_await runHarness(p);
	report("Restart/SrcCheck/Hold", p, r);
}

// Restored moves adopted into the queue: they wait for busyness without being dropped.
TEST_CASE("/DataDistribution/DDQueue/Harness/Restart/Adopt") {
	if (!scaleCasesEnabled()) {
		co_return;
	}
	for (int variant = 0; variant < 3; variant++) {
		HarnessParams p = restartParams(variant == 2 ? 1.0 : 5.0, variant == 2 ? 100 : 0, variant >= 1);
		p.adoptRestored = true;
		p.maxFetchedUnfinished = variant == 2 ? 30 : 0;
		HarnessResult r = co_await runHarness(p);
		report(variant == 0 ? "Restart/Adopt/Today"
		                    : (variant == 1 ? "Restart/Adopt/Hold" : "Restart/Adopt/StormHoldCap30"),
		       p,
		       r);
	}
}

TEST_CASE("/DataDistribution/DDQueue/Harness/Restart/AdoptSmoke") {
	HarnessParams p;
	p.numServers = 60;
	p.numMoves = 200;
	p.excludedServers = 6;
	p.shardEncoded = true;
	p.restartAt = 30;
	p.adoptRestored = true;
	HarnessResult r = co_await runHarness(p);
	report("Restart/AdoptSmoke", p, r);
	ASSERT_EQ(r.completed, p.numMoves);
}

// How many restored moves start at once: the bypass against adopting them into the queue.
TEST_CASE("/DataDistribution/DDQueue/Harness/Restart/Burst") {
	if (!scaleCasesEnabled()) {
		co_return;
	}
	for (int variant = 0; variant < 4; variant++) {
		HarnessParams p = restartParams(5.0, 0, variant >= 2);
		p.adoptRestored = (variant & 1) != 0;
		HarnessResult r = co_await runHarness(p);
		report(variant == 0 ? "Restart/Burst/Today/Bypass"
		                    : (variant == 1 ? "Restart/Burst/Today/Adopt"
		                                    : (variant == 2 ? "Restart/Burst/Hold/Bypass" : "Restart/Burst/Hold/Adopt")),
		       p,
		       r);
	}
}

// Small, always-on cases for the knobs: every move must still complete.
TEST_CASE("/DataDistribution/DDQueue/Harness/HoldSmoke") {
	HarnessParams p;
	p.numServers = 60;
	p.numMoves = 200;
	p.excludedServers = 6;
	p.finishSeconds = 3.0;
	p.holdBusyness = true;
	HarnessResult r = co_await runHarness(p);
	report("HoldSmoke", p, r);
	ASSERT_EQ(r.completed, p.numMoves);
}

TEST_CASE("/DataDistribution/DDQueue/Harness/CapSmoke") {
	HarnessParams p;
	p.numServers = 60;
	p.numMoves = 200;
	p.excludedServers = 6;
	p.finishSeconds = 3.0;
	p.maxFetchedUnfinished = 5;
	HarnessResult r = co_await runHarness(p);
	report("CapSmoke", p, r);
	ASSERT_EQ(r.completed, p.numMoves);
}

// Memory of one placement structure at scale: ShardsAffectedByTeamFailure with N shards. Lower bound only: the
// real DD keeps several more copies of this state.
TEST_CASE("/DataDistribution/DDQueue/Harness/Footprint") {
	if (!scaleCasesEnabled()) {
		co_return;
	}
	const int numServers = 4000, teamSize = 3;
	const char* env = getenv("DD_QUEUE_HARNESS_SHARDS");
	const int numShards = env ? atoi(env) : 1500000;
	std::vector<std::vector<UID>> teams;
	for (int t = 0; t < numServers; t++) {
		std::vector<UID> ids;
		for (int k = 0; k < teamSize; k++) {
			ids.push_back(UID(1000 + (t + k) % numServers, 1));
		}
		std::sort(ids.begin(), ids.end());
		teams.push_back(ids);
	}
	auto maxRssBytes = [] {
		rusage u;
		getrusage(RUSAGE_SELF, &u);
		return static_cast<double>(u.ru_maxrss); // bytes on macOS
	};
	double before = maxRssBytes();
	double t0 = timer_monotonic();
	auto shards = makeReference<ShardsAffectedByTeamFailure>();
	for (int i = 0; i < numShards; i++) {
		KeyRange range(KeyRangeRef(shardKey(i), shardKey(i + 1)));
		shards->defineShard(range);
		shards->moveShard(
		    range, std::vector<ShardsAffectedByTeamFailure::Team>{ ShardsAffectedByTeamFailure::Team(teams[i % numServers], true) });
		shards->finishMove(range);
	}
	double after = maxRssBytes();
	std::cout << "Footprint: ShardsAffectedByTeamFailure with " << numShards << " shards over " << numServers
	          << " servers: peak RSS grew " << (after - before) / 1e6 << " MB = " << (after - before) / numShards
	          << " bytes per shard (key-range map plus team maps only), built in " << (timer_monotonic() - t0)
	          << " real s\n";
}

// The second queue implementation on small clusters: every move must still complete.
TEST_CASE("/DataDistribution/DDQueue/Harness/Impl/SimpleSmoke") {
	HarnessParams p;
	p.numServers = 60;
	p.numMoves = 200;
	p.excludedServers = 6;
	p.queueImpl = 1;
	HarnessResult r = co_await runHarness(p);
	report("Impl/SimpleSmoke", p, r);
	ASSERT_EQ(r.completed, p.numMoves);
}

TEST_CASE("/DataDistribution/DDQueue/Harness/Impl/SimpleRestartSmoke") {
	HarnessParams p;
	p.numServers = 60;
	p.numMoves = 200;
	p.excludedServers = 6;
	p.shardEncoded = true;
	p.restartAt = 30;
	p.queueImpl = 1;
	HarnessResult r = co_await runHarness(p);
	report("Impl/SimpleRestartSmoke", p, r);
	ASSERT_EQ(r.completed, p.numMoves);
}

// The two queue implementations on the same 4,000-server scenarios.
TEST_CASE("/DataDistribution/DDQueue/Harness/Impl/Compare") {
	if (!scaleCasesEnabled()) {
		co_return;
	}
	for (int scenario = 0; scenario < 3; scenario++) {
		for (int impl = 0; impl < 2; impl++) {
			HarnessParams p = scenario == 0 ? scaleParams(5.0) : scaleParams(1.0);
			p.queueImpl = impl;
			if (scenario >= 1) {
				p.stormKnee = 100;
			}
			if (scenario == 2) {
				p.shardEncoded = true;
				p.destPool = 800;
				p.restartAt = 300;
			}
			p.maxFetchedUnfinished = scenario >= 1 ? 30 : 0;
			p.holdBusyness = impl == 0 && scenario >= 1; // DDQueue gets its best configuration; the simple queue holds always
			p.adoptRestored = impl == 0;
			HarnessResult r = co_await runHarness(p);
			report(scenario == 0 ? "Impl/Compare/SlowFinish" : (scenario == 1 ? "Impl/Compare/Storm" : "Impl/Compare/StormRestart"), p, r);
		}
	}
}

// Starvation: low-priority rebalances fill every slot, then urgent repairs arrive. A priority-aware queue starts
// the repairs at once; a flat one makes them wait behind the rebalances.
TEST_CASE("/DataDistribution/DDQueue/Harness/Priority/Urgent") {
	if (!scaleCasesEnabled()) {
		co_return;
	}
	struct Variant {
		const char* name;
		int impl;
		bool tiers;
		bool hold;
	};
	for (Variant v : { Variant{ "DDQueue today", 0, true, false },
	                   Variant{ "DDQueue hold", 0, true, true },
	                   Variant{ "Simple tiers", 1, true, false },
	                   Variant{ "Simple flat", 1, false, false } }) {
		HarnessParams p = scaleParams(5.0, v.hold);
		p.numMoves = 10200;
		p.urgentMoves = 200;
		p.queueImpl = v.impl;
		p.simpleTiers = v.tiers;
		p.timeoutSeconds = 6000;
		HarnessResult r = co_await runHarness(p);
		report(v.name, p, r);
	}
}

// Why the simple queue is slower than DDQueue under finish feedback: sweep its cap on the fetched pile.
TEST_CASE("/DataDistribution/DDQueue/Harness/Impl/CapSweep") {
	if (!scaleCasesEnabled()) {
		co_return;
	}
	for (int cap : { 5, 10, 30, 100, 0 }) {
		HarnessParams p = scaleParams(1.0);
		p.stormKnee = 100;
		p.queueImpl = 1;
		p.maxFetchedUnfinished = cap;
		HarnessResult r = co_await runHarness(p);
		report("Impl/CapSweep/Simple", p, r);
	}
	for (int cap : { 5, 10, 100 }) {
		HarnessParams p = scaleParams(1.0, true);
		p.stormKnee = 100;
		p.adoptRestored = true;
		p.maxFetchedUnfinished = cap;
		HarnessResult r = co_await runHarness(p);
		report("Impl/CapSweep/DDQueue", p, r);
	}
}

// If the cap counted every launched move, not just the fetched ones, would the simple queue keep up with DDQueue?
TEST_CASE("/DataDistribution/DDQueue/Harness/Impl/CapAllSweep") {
	if (!scaleCasesEnabled()) {
		co_return;
	}
	for (int cap : { 30, 60, 100, 150, 200, 300 }) {
		HarnessParams p = scaleParams(1.0);
		p.stormKnee = 100;
		p.queueImpl = 1;
		p.capCountsAll = true;
		p.maxFetchedUnfinished = cap;
		HarnessResult r = co_await runHarness(p);
		report("Impl/CapAllSweep/Simple", p, r);
	}
}

// Physical-shard moves on, with the physical shard collection seeded the way DD init seeds it.
TEST_CASE("/DataDistribution/DDQueue/Harness/Physical/Smoke") {
	HarnessParams p;
	p.numServers = 60;
	p.numMoves = 200;
	p.excludedServers = 6;
	p.shardEncoded = true;
	p.physicalShard = true;
	HarnessResult r = co_await runHarness(p);
	report("Physical/Smoke", p, r);
	ASSERT_EQ(r.completed, p.numMoves);
}

TEST_CASE("/DataDistribution/DDQueue/Harness/Physical/RestartSmoke") {
	HarnessParams p;
	p.numServers = 60;
	p.numMoves = 200;
	p.excludedServers = 6;
	p.shardEncoded = true;
	p.physicalShard = true;
	p.restartAt = 30;
	HarnessResult r = co_await runHarness(p);
	report("Physical/RestartSmoke", p, r);
	ASSERT_EQ(r.completed, p.numMoves);
}

// A newer relocation for a shard whose restored move is still queued supersedes it: the restored move is cancelled with
// cleanup and the new request completes the shard. Every move must still complete.
TEST_CASE("/DataDistribution/DDQueue/Harness/Supersede/Smoke") {
	for (int impl = 0; impl < 2; impl++) {
		HarnessParams p;
		p.numServers = 24;
		p.numMoves = 300;
		p.excludedServers = 4;
		p.shardEncoded = true;
		p.restartAt = 30;
		p.supersedeAfterRestart = 40;
		p.queueImpl = impl;
		p.adoptRestored = impl == 0;
		HarnessResult r = co_await runHarness(p);
		report(impl == 0 ? "Supersede/Smoke/DDQueue" : "Supersede/Smoke/Simple", p, r);
		ASSERT_EQ(r.completed, p.numMoves);
		if (impl == 0) {
			ASSERT(r.cancelsAfterRestart > 0);
			ASSERT_GT(r.viewSamples, 0);
			ASSERT_EQ(r.viewInFlightMismatches, 0);
			ASSERT_EQ(r.viewQueuedMismatches, 0);
		}
	}
}

// The finish cap must not hold back urgent repairs.
TEST_CASE("/DataDistribution/DDQueue/Harness/Priority/UrgentCap") {
	if (!scaleCasesEnabled()) {
		co_return;
	}
	struct Variant {
		const char* name;
		int impl;
		bool hold;
		int cap;
	};
	for (Variant v : { Variant{ "DDQueue hold, no cap", 0, true, 0 },
	                   Variant{ "DDQueue hold, cap 30", 0, true, 30 },
	                   Variant{ "Simple, no cap", 1, false, 0 },
	                   Variant{ "Simple, cap 30", 1, false, 30 } }) {
		HarnessParams p = scaleParams(5.0, v.hold);
		p.numMoves = 10200;
		p.urgentMoves = 200;
		p.queueImpl = v.impl;
		p.maxFetchedUnfinished = v.cap;
		p.capCountsAll = v.impl == 1;
		p.timeoutSeconds = 6000;
		HarnessResult r = co_await runHarness(p);
		report(v.name, p, r);
	}
}

// Urgent moves finishing through a reserved lock, or ahead of the pile in a priority-ordered lock, instead of the FIFO
// lock shared with ordinary finishes.
TEST_CASE("/DataDistribution/DDQueue/Harness/Priority/UrgentFinishLock") {
	if (!scaleCasesEnabled()) {
		co_return;
	}
	struct Variant {
		const char* name;
		int impl;
		int cap;
		int urgentFinishSlots;
		bool priorityLock;
	};
	for (Variant v : { Variant{ "DDQueue today", 0, 0, 0, false },
	                   Variant{ "DDQueue, priority-ordered finish lock", 0, 0, 0, true },
	                   Variant{ "Simple, shared finish lock", 1, 0, 0, false },
	                   Variant{ "Simple, urgent finish slots 15", 1, 0, 15, false },
	                   Variant{ "Simple, priority-ordered finish lock", 1, 0, 0, true },
	                   Variant{ "Simple, cap 30, shared finish lock", 1, 30, 0, false },
	                   Variant{ "Simple, cap 30, urgent finish slots 15", 1, 30, 15, false },
	                   Variant{ "Simple, cap 30, priority-ordered finish lock", 1, 30, 0, true } }) {
		HarnessParams p = scaleParams(5.0, false);
		p.numMoves = 10200;
		p.urgentMoves = 200;
		p.queueImpl = v.impl;
		p.maxFetchedUnfinished = v.cap;
		p.capCountsAll = v.impl == 1;
		p.urgentFinishSlots = v.urgentFinishSlots;
		p.priorityFinishLock = v.priorityLock;
		p.timeoutSeconds = 6000;
		HarnessResult r = co_await runHarness(p);
		report(v.name, p, r);
	}
}

// A steady stream of urgent repairs, below and above the finish stage's capacity (15 slots / 5 s = 3 finishes/s).
// A priority-ordered finish lock must keep urgent latency bounded; ordinary moves may wait, but only while the stream
// lasts: every move must still complete once it ends.
TEST_CASE("/DataDistribution/DDQueue/Harness/Priority/UrgentStream") {
	if (!scaleCasesEnabled()) {
		co_return;
	}
	struct Variant {
		const char* name;
		int impl;
		bool priorityLock;
		double interval;
	};
	for (double interval : { 1.0, 0.34, 0.2 }) {
		for (Variant v : { Variant{ "DDQueue FIFO lock", 0, false, interval },
		                   Variant{ "DDQueue priority lock", 0, true, interval },
		                   Variant{ "Simple priority lock", 1, true, interval } }) {
			HarnessParams p = scaleParams(5.0, false);
			p.numMoves = 10600;
			p.urgentMoves = 600;
			p.urgentInterval = v.interval;
			p.queueImpl = v.impl;
			p.capCountsAll = v.impl == 1;
			p.priorityFinishLock = v.priorityLock;
			p.timeoutSeconds = 12000;
			HarnessResult r = co_await runHarness(p);
			std::string name = format("%s, urgent every %.2fs", v.name, v.interval);
			report(name.c_str(), p, r);
		}
	}
}

// Where restored moves finish. Everything else after a restart is requested at the unhealthy-team priority (a drain),
// above a restored move's own priority, so a finish lock ordered by that priority makes the oldest moves finish last.
TEST_CASE("/DataDistribution/DDQueue/Harness/Restart/FinishOrder") {
	if (!scaleCasesEnabled()) {
		co_return;
	}
	for (int variant = 0; variant < 2; variant++) {
		HarnessParams p = restartParams(5.0, 0, /*hold=*/true);
		p.adoptRestored = true;
		p.priorityFinishLock = variant == 1;
		HarnessResult r = co_await runHarness(p);
		report(variant == 0 ? "Restart/FinishOrder/Fifo" : "Restart/FinishOrder/Priority", p, r);
	}
}
