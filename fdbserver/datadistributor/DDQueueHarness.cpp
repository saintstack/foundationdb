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
// the destination reports the data fetched, then a finish stage with limited capacity.

#include <algorithm>
#include <iostream>
#include <map>
#include <vector>

#include "DataDistribution.h"
#include "DataDistributionTeam.h"
#include "DDRelocationQueue.h"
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
	int64_t shardBytes = 250000000;
	double fetchSeconds = 10.0; // mean time for a destination to fetch one shard
	int finishConcurrency = 15; // moves the finish stage commits at once
	double finishSeconds = 1.0; // service time of one finish commit
	double stormKnee = 0; // if > 0, a commit takes finishSeconds * (1 + waiting / stormKnee) (0 = no feedback)
	double timeoutSeconds = 40000.0;
	bool holdBusyness = false; // DD_HOLD_BUSYNESS_UNTIL_COMPLETE
	int maxFetchedUnfinished = 0; // DD_MAX_FETCHED_UNFINISHED
};

struct HarnessResult {
	int peakInFlight = 0;
	int peakFetchedUnfinished = 0;
	int peakQueued = 0;
	int completed = 0;
	double elapsed = 0;
	double sumInFlight = 0, sumFetchedUnfinished = 0; // summed over the samples taken while moves remain
	int samples = 0;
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

// Servers are numbered 0..numServers-1; team t is servers t .. t+teamSize-1 (mod numServers). Shard i starts on a
// team that contains at least one excluded server, so every move has somewhere to go.
struct FakeCluster : NonCopyable {
	HarnessParams p;
	std::vector<UID> servers;
	std::vector<Reference<FakeTeam>> teams;
	std::vector<int> shardTeam;
	std::map<Key, int> shardIndex;
	std::vector<StorageMetrics> shardMetrics;
	int completed = 0;
	int finishWaiting = 0;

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
		}
		for (int i = 0; i < p.numMoves; i++) {
			shardTeam.push_back(i % std::max(1, p.excludedServers));
			shardIndex[shardKey(i)] = i;
		}
	}

	std::vector<UID> serversOf(int shard) const { return teams[shardTeam[shard]]->getServerIDs(); }

	int shardOf(KeyRangeRef range) const {
		auto it = shardIndex.find(range.begin);
		ASSERT(it != shardIndex.end());
		return it->second;
	}

	// A team made only of servers that are not excluded and that shares nothing with `avoid`.
	Reference<FakeTeam> pickDestination(std::vector<UID> const& avoid) const {
		int span = p.numServers - p.excludedServers - p.teamSize;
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

class FakeTxnProcessor final : public IDDTxnProcessor {
	FakeCluster* cluster;
	FlowLock finishStage;

public:
	explicit FakeTxnProcessor(FakeCluster* cluster) : cluster(cluster), finishStage(cluster->p.finishConcurrency) {}

	Database context() const override {
		ASSERT(false); // only the shard-encoded and bulk-load paths reach this; the harness runs neither
		return Database();
	}

	Future<SourceServers> getSourceServersForRange(const KeyRangeRef range) override {
		SourceServers s;
		s.srcServers = cluster->serversOf(cluster->shardOf(range));
		s.completeSources = s.srcServers;
		return s;
	}

	Future<Void> moveKeys(const MoveKeysParams& params) override { return runMove(this, params); }

	Future<std::pair<Optional<StorageMetrics>, int>> waitStorageMetrics(KeyRange const&,
	                                                                    StorageMetrics const&,
	                                                                    StorageMetrics const&,
	                                                                    StorageMetrics const&,
	                                                                    int,
	                                                                    int) const override {
		return Never();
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
	static Future<Void> runMove(FakeTxnProcessor* self, MoveKeysParams params) {
		FakeCluster* c = self->cluster;
		KeyRange range = params.keys.present() ? params.keys.get() : params.ranges.get().front();
		co_await delay(c->p.fetchSeconds * (0.5 + deterministicRandom()->random01()));
		params.dataMovementComplete.send(Void());

		c->finishWaiting++;
		co_await self->finishStage.take();
		FlowLock::Releaser releaser(self->finishStage);
		c->finishWaiting--;
		double service = c->p.finishSeconds;
		if (c->p.stormKnee > 0) {
			service *= 1.0 + c->finishWaiting / c->p.stormKnee;
		}
		co_await delay(service);

		int shard = c->shardOf(range);
		for (int t = 0; t < c->teams.size(); t++) {
			if (c->teams[t]->getServerIDs() == params.destinationTeam) {
				c->shardTeam[shard] = t;
				break;
			}
		}
		c->completed++;
	}
};

Future<Void> serveTeamRequests(FakeCluster* cluster, FutureStream<GetTeamRequest> requests) {
	while (true) {
		GetTeamRequest req = co_await requests;
		std::vector<UID> avoid = req.src;
		Reference<FakeTeam> team = cluster->pickDestination(avoid);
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

Future<Void> sample(FakeCluster* cluster, DDQueue* queue, HarnessResult* result) {
	while (true) {
		co_await delay(1.0);
		result->peakInFlight = std::max<int>(result->peakInFlight, queue->activeRelocations);
		result->peakFetchedUnfinished = std::max<int>(result->peakFetchedUnfinished, queue->fetchKeysComplete.size());
		result->peakQueued = std::max<int>(result->peakQueued, queue->queuedRelocations);
		if (cluster->completed < cluster->p.numMoves) {
			result->sumInFlight += queue->activeRelocations;
			result->sumFetchedUnfinished += queue->fetchKeysComplete.size();
			result->samples++;
		}
	}
}

Future<HarnessResult> runHarness(HarnessParams p) {
	const_cast<ServerKnobs*>(SERVER_KNOBS)->DD_MAX_PIPELINE_MOVES = std::numeric_limits<int>::max();
	const_cast<ServerKnobs*>(SERVER_KNOBS)->SHARD_ENCODE_LOCATION_METADATA = false;
	const_cast<ServerKnobs*>(SERVER_KNOBS)->ENABLE_DD_PHYSICAL_SHARD = false;
	const_cast<ServerKnobs*>(SERVER_KNOBS)->DD_HOLD_BUSYNESS_UNTIL_COMPLETE = p.holdBusyness;
	const_cast<ServerKnobs*>(SERVER_KNOBS)->DD_MAX_FETCHED_UNFINISHED = p.maxFetchedUnfinished;

	FakeCluster cluster(p);
	Reference<FakeTxnProcessor> txn = makeReference<FakeTxnProcessor>(&cluster);

	UID ddId(7, 7);
	MoveKeysLock lock;
	PromiseStream<GetTeamRequest> getTeam;
	std::vector<TeamCollectionInterface> teamCollections(1);
	teamCollections[0].getTeam = getTeam;
	auto shardsAffected = makeReference<ShardsAffectedByTeamFailure>();
	auto physicalShards = makeReference<PhysicalShardCollection>(txn);
	auto bulkLoadTasks = makeReference<BulkLoadTaskCollection>(ddId);
	PromiseStream<Promise<int64_t>> averageShardBytes;
	PromiseStream<RelocateShard> relocations;
	FutureStream<RelocateShard> relocationsIn = relocations.getFuture();
	PromiseStream<GetMetricsRequest> shardMetrics;
	PromiseStream<GetTopKMetricsRequest> topKMetrics;
	int teamSize = p.teamSize;
	int singleRegionTeamSize = p.teamSize;

	for (int i = 0; i < p.numMoves; i++) {
		KeyRange range(KeyRangeRef(shardKey(i), shardKey(i + 1)));
		std::vector<ShardsAffectedByTeamFailure::Team> src = { ShardsAffectedByTeamFailure::Team(
			cluster.serversOf(i), true) };
		shardsAffected->defineShard(range);
		shardsAffected->moveShard(range, src);
		shardsAffected->finishMove(range);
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
	Reference<DDQueue> queue = makeReference<DDQueue>(params);
	DDEnabledState ddEnabledState;
	auto processingUnhealthy = makeReference<AsyncVar<bool>>(false);
	auto processingWiggle = makeReference<AsyncVar<bool>>(false);
	PromiseStream<Promise<int>> unhealthyCount;

	HarnessResult result;
	std::vector<Future<Void>> actors;
	actors.push_back(serveTeamRequests(&cluster, getTeam.getFuture()));
	actors.push_back(serveShardMetrics(&cluster, shardMetrics.getFuture()));
	actors.push_back(serveAverageShardBytes(&cluster, averageShardBytes.getFuture()));
	actors.push_back(sample(&cluster, queue.getPtr(), &result));
	Future<Void> running =
	    DDQueue::run(queue, processingUnhealthy, processingWiggle, unhealthyCount.getFuture(), &ddEnabledState);

	double start = now();
	for (int i = 0; i < p.numMoves; i++) {
		relocations.send(RelocateShard(
		    KeyRangeRef(shardKey(i), shardKey(i + 1)), DataMovementReason::TEAM_UNHEALTHY, RelocateReason::OTHER));
	}

	while (cluster.completed < p.numMoves && now() - start < p.timeoutSeconds) {
		auto r = co_await race(running, delay(5.0));
		if (r.index() == 0) {
			break;
		}
	}
	result.completed = cluster.completed;
	result.elapsed = now() - start;
	co_return result;
}

void report(char const* name, HarnessParams const& p, HarnessResult const& r) {
	std::cout << name << ": servers=" << p.numServers << " moves=" << p.numMoves << " fetch=" << p.fetchSeconds
	          << "s hold=" << p.holdBusyness << " knee=" << p.stormKnee << " cap=" << p.maxFetchedUnfinished << " finishConcurrency=" << p.finishConcurrency << " finish=" << p.finishSeconds << "s -> completed "
	          << r.completed << " in " << r.elapsed << " simulated s; peak InFlight " << r.peakInFlight
	          << ", peak fetched-but-unfinished " << r.peakFetchedUnfinished << ", peak queued " << r.peakQueued << ", mean InFlight " << (r.samples ? r.sumInFlight / r.samples : 0)
	          << ", mean fetched-but-unfinished " << (r.samples ? r.sumFetchedUnfinished / r.samples : 0)
	          << "\n";
}

} // namespace

TEST_CASE("/DataDistribution/DDQueue/Harness/Smoke") {
	HarnessParams p;
	p.numServers = 60;
	p.numMoves = 200;
	p.excludedServers = 6;
	HarnessResult r = co_await runHarness(p);
	report("Smoke", p, r);
	ASSERT_EQ(r.completed, p.numMoves);
}

namespace {
HarnessParams scaleParams(double finishSeconds, bool hold = false) {
	HarnessParams p;
	p.holdBusyness = hold;
	p.numServers = 4000;
	p.numMoves = 20000;
	p.excludedServers = 200;
	p.finishSeconds = finishSeconds;
	return p;
}
} // namespace

TEST_CASE("/DataDistribution/DDQueue/Harness/Scale/HealthyFinish") {
	HarnessParams p = scaleParams(0.2);
	HarnessResult r = co_await runHarness(p);
	report("Scale/HealthyFinish", p, r);
	ASSERT_EQ(r.completed, p.numMoves);
}

TEST_CASE("/DataDistribution/DDQueue/Harness/Scale/SlowFinish") {
	HarnessParams p = scaleParams(5.0);
	HarnessResult r = co_await runHarness(p);
	report("Scale/SlowFinish", p, r);
	ASSERT_EQ(r.completed, p.numMoves);
}

TEST_CASE("/DataDistribution/DDQueue/Harness/Scale/HealthyFinishHold") {
	HarnessParams p = scaleParams(0.2, true);
	HarnessResult r = co_await runHarness(p);
	report("Scale/HealthyFinishHold", p, r);
	ASSERT_EQ(r.completed, p.numMoves);
}

TEST_CASE("/DataDistribution/DDQueue/Harness/Scale/SlowFinishHold") {
	HarnessParams p = scaleParams(5.0, true);
	HarnessResult r = co_await runHarness(p);
	report("Scale/SlowFinishHold", p, r);
	ASSERT_EQ(r.completed, p.numMoves);
}

// The finish stage slows as more moves wait for it, as the finish transaction did under load.
TEST_CASE("/DataDistribution/DDQueue/Harness/Scale/Storm") {
	for (bool hold : { false, true }) {
		HarnessParams p = scaleParams(1.0, hold);
		p.stormKnee = 100;
		HarnessResult r = co_await runHarness(p);
		report(hold ? "Scale/Storm/Hold" : "Scale/Storm", p, r);
	}
}

// Staged variants under the storm: cap the fetched-but-unfinished pile, with and without holding slots.
TEST_CASE("/DataDistribution/DDQueue/Harness/Scale/StormCap") {
	for (int variant = 0; variant < 4; variant++) {
		HarnessParams p = scaleParams(1.0, variant & 1);
		p.stormKnee = 100;
		p.maxFetchedUnfinished = variant < 2 ? 30 : 100;
		HarnessResult r = co_await runHarness(p);
		report("Scale/StormCap", p, r);
	}
}
