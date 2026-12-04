/*
 * DDFullHarness.cpp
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

// Runs the real DDTeamCollection (and, as the harness grows, the real shard tracker and relocation queue) over fake
// storage servers and a database that never answers, so anything not faked parks instead of failing.

#include "DataDistribution.h"
#include "DataDistributionTeam.h"
#include "DDRelocationQueue.h"
#include "DDTeamCollection.h"
#include "DDTxnProcessor.h"
#include "fdbclient/DatabaseConfiguration.h"
#include "fdbclient/DatabaseContext.h"
#include "fdbclient/StorageServerInterface.h"
#include "fdbrpc/ReplicationPolicy.h"
#include "fdbserver/core/DDStateView.h"
#include "fdbserver/core/Knobs.h"
#include "fdbserver/core/ServerDBInfo.h"
#include "fdbserver/core/WaitFailure.h"
#include "flow/CoroUtils.h"
#include "flow/UnitTest.h"

namespace {

// One fake storage server: it answers the three requests the team collection sends to every server it tracks.
Future<Void> serveFakeServer(StorageServerInterface ssi) {
	Future<Void> failure = waitFailureServer(ssi.waitFailure.getFuture());
	FutureStream<GetStorageMetricsRequest> metrics = ssi.getStorageMetrics.getFuture();
	FutureStream<ReplyPromise<KeyValueStoreType>> storeType = ssi.getKeyValueStoreType.getFuture();
	while (true) {
		auto res = co_await race(failure, metrics, storeType);
		if (res.index() == 1) {
			GetStorageMetricsRequest req = std::get<1>(res);
			GetStorageMetricsReply reply;
			reply.available.bytes = 1e12;
			reply.capacity.bytes = 2e12;
			req.reply.send(reply);
		} else if (res.index() == 2) {
			std::get<2>(res).send(KeyValueStoreType(KeyValueStoreType::SSD_BTREE_V2));
		}
	}
}

StorageServerInterface makeFakeServer(int id, int zone) {
	StorageServerInterface ssi;
	ssi.uniqueID = UID(id, 0);
	ssi.locality.set("machineid"_sr, Standalone<StringRef>(format("m%d", id)));
	ssi.locality.set("zoneid"_sr, Standalone<StringRef>(format("z%d", zone)));
	ssi.locality.set("data_hall"_sr, "h0"_sr);
	ssi.initEndpoints();
	// The team collection identifies a server by the address of its getValue endpoint and marks all but one of the
	// servers that share an address undesired, so each fake server advertises its own. The other streams stay local.
	ssi.getValue = PublicRequestStream<GetValueRequest>(
	    Endpoint({ NetworkAddress(IPAddress(0x01010101 + id), 4500) }, UID(id, 1)));
	return ssi;
}

// The real team collection with a hook to set an exclusion directly. In production the exclusion set comes from
// ExclusionTracker, which reads the system keyspace through a Database.
class HarnessTeamCollection final : public DDTeamCollection {
public:
	using DDTeamCollection::DDTeamCollection;
	void setExcluded(const AddressExclusion& address) { excludedServers.set(address, Status::EXCLUDED); }
};

// Six fake servers in distinct zones and one three-server team that owns the whole keyspace.
struct Fixture {
	std::vector<StorageServerInterface> servers;
	std::vector<Future<Void>> serving;
	Reference<AsyncVar<bool>> zeroHealthyTeams = makeReference<AsyncVar<bool>>(true);
	PromiseStream<RelocateShard> relocations;
	Reference<ShardsAffectedByTeamFailure> shardsAffected = makeReference<ShardsAffectedByTeamFailure>();
	MoveKeysLock lock;
	Reference<HarnessTeamCollection> tc;
	Reference<AsyncVar<ServerDBInfo>> dbInfo = makeReference<AsyncVar<ServerDBInfo>>();
	TeamCollectionInterface tci;
	DDEnabledState ddEnabledState;
	std::vector<UID> team;
	Future<Void> running;

	Fixture() {
		Database database = DatabaseContext::create(
		    makeReference<AsyncVar<ClientDBInfo>>(), Never(), LocalityData(), EnableLocalityLoadBalance::False);
		auto txn = makeReference<DDTxnProcessor>(database);

		DatabaseConfiguration conf;
		conf.storageTeamSize = 3;
		conf.storagePolicy = makeReference<PolicyAcross>(3, "zoneid", makeReference<PolicyOne>());
		conf.usableRegions = 1;

		Reference<InitialDataDistribution> init = makeReference<InitialDataDistribution>();
		init->mode = 1;
		for (int i = 1; i <= 6; i++) {
			servers.push_back(makeFakeServer(i, i));
			serving.push_back(serveFakeServer(servers.back()));
			init->allServers.push_back(
			    { servers.back(), ProcessClass(ProcessClass::StorageClass, ProcessClass::CommandLineSource) });
		}
		team = { servers[0].id(), servers[1].id(), servers[2].id() };
		std::sort(team.begin(), team.end());
		init->primaryTeams.insert(team);
		DDShardInfo whole(allKeys.begin);
		whole.primarySrc = team;
		init->shards.push_back(whole);
		init->shards.push_back(DDShardInfo(allKeys.end));
		shardsAffected->defineShard(allKeys);
		shardsAffected->moveShard(allKeys, { ShardsAffectedByTeamFailure::Team(team, true) });

		tc = makeReference<HarnessTeamCollection>(
		    DDTeamCollectionInitParams{ txn,
		                                UID(1, 1),
		                                lock,
		                                relocations,
		                                shardsAffected,
		                                conf,
		                                {},
		                                {},
		                                Future<Void>(Void()),
		                                zeroHealthyTeams,
		                                IsPrimary::True,
		                                makeReference<AsyncVar<bool>>(false),
		                                makeReference<AsyncVar<bool>>(false),
		                                PromiseStream<GetMetricsRequest>(),
		                                Promise<UID>(),
		                                PromiseStream<Promise<int>>(),
		                                PromiseStream<Promise<int64_t>>(),
		                                PromiseStream<RebalanceStorageQueueRequest>(),
		                                makeReference<BulkLoadTaskCollection>(UID(1, 1)) });
		Reference<IAsyncListener<RequestStream<RecruitStorageRequest>>> recruitStorage =
		    IAsyncListener<RequestStream<RecruitStorageRequest>>::create(
		        dbInfo, [](auto const& info) { return info.clusterInterface.recruitStorage; });
		// The team tracker reaches the collections of the DD, itself included, through this list.
		tc->setPeers({ tc.getPtr() });
		running = tc->run(init, tci, recruitStorage, ddEnabledState);
	}

	// Stops the collection and lets its trackers unwind while the fixture is still whole.
	Future<Void> shutdown() {
		running.cancel();
		return delay(2.0);
	}

	Future<std::pair<Optional<Reference<IDataDistributionTeam>>, bool>> getTeam() {
		GetTeamRequest req(TeamSelect::ANY,
		                   PreferLowerDiskUtil::False,
		                   TeamMustHaveShards::False,
		                   PreferLowerReadUtil::False,
		                   PreferWithinShardLimit::False);
		tci.getTeam.send(req);
		return timeoutError(req.reply.getFuture(), 120.0);
	}
};

// Where every shard lives, and what moving it takes. The queue's moves are applied here, so the model is the cluster.
struct Placement {
	std::vector<Key> bounds; // shard i is [bounds[i], bounds[i + 1])
	std::vector<std::vector<UID>> owners; // sorted servers holding each shard
	double fetchSeconds = 4.0;
	double finishSeconds = 1.0;
	int moves = 0;
	std::map<int, int> movesStarted; // per shard, to see which one a drain leaves behind

	int numShards() const { return owners.size(); }
	KeyRange range(int shard) const { return KeyRangeRef(bounds[shard], bounds[shard + 1]); }
	int shardOf(KeyRangeRef r) const {
		for (int i = 0; i < numShards(); i++) {
			if (bounds[i] == r.begin) {
				return i;
			}
		}
		ASSERT(false);
		return -1;
	}
	int shardsOn(UID server) const {
		int n = 0;
		for (auto const& team : owners) {
			n += std::find(team.begin(), team.end(), server) != team.end();
		}
		return n;
	}
};

// The real transaction processor over a database that never answers, with the calls the queue makes answered from the
// placement model: where a shard is, and moving it.
class PlacementTxn final : public DDTxnProcessor {
	Placement* placement;

public:
	PlacementTxn(Database database, Placement* placement) : DDTxnProcessor(database), placement(placement) {}

	Future<SourceServers> getSourceServersForRange(const KeyRangeRef range) override {
		SourceServers s;
		s.srcServers = placement->owners[placement->shardOf(range)];
		s.completeSources = s.srcServers;
		return s;
	}

	Future<Void> moveKeys(const MoveKeysParams& params) override { return runMove(placement, params); }

	Future<Void> cleanUpDataMove(UID,
	                             MoveKeysLock,
	                             FlowLock*,
	                             KeyRange,
	                             const DDEnabledState*,
	                             Optional<PromiseStream<Future<Void>>>) override {
		return Void();
	}

	Future<HealthMetrics> getHealthMetrics(bool detailed = false) const override { return HealthMetrics(); }
	// "on" keeps the background rebalancers out, so only exclusion drives moves.
	Future<Optional<Value>> readRebalanceDDIgnoreKey() const override { return Optional<Value>("on"_sr); }

private:
	static Future<Void> runMove(Placement* p, MoveKeysParams params) {
		KeyRange range = params.keys.present() ? params.keys.get() : params.ranges.get().front();
		const int shard = p->shardOf(range);
		p->movesStarted[shard]++;
		co_await delay(p->fetchSeconds * (0.5 + deterministicRandom()->random01()));
		params.dataMovementComplete.send(Void());
		co_await delay(p->finishSeconds);
		std::vector<UID> dest = params.destinationTeam;
		std::sort(dest.begin(), dest.end());
		p->owners[shard] = dest;
		p->moves++;
	}
};

// The fake servers are always up. The failure monitor tracks liveness per address and nothing here runs a real
// transport, so say so repeatedly instead of letting the monitor's own bookkeeping declare them failed.
Future<Void> keepAvailable(std::vector<StorageServerInterface> servers) {
	IFailureMonitor& monitor = IFailureMonitor::failureMonitor();
	while (true) {
		for (auto const& ssi : servers) {
			monitor.setStatus(ssi.waitFailure.getEndpoint().getPrimaryAddress(), FailureStatus(false));
			monitor.setStatus(ssi.address(), FailureStatus(false));
		}
		co_await delay(1.0);
	}
}

Future<Void> serveFixedShardMetrics(FutureStream<GetMetricsRequest> requests) {
	while (true) {
		GetMetricsRequest req = co_await requests;
		StorageMetrics m;
		m.bytes = 1000000;
		req.reply.send(m);
	}
}

Future<Void> serveFixedAverageShardBytes(FutureStream<Promise<int64_t>> requests) {
	while (true) {
		Promise<int64_t> req = co_await requests;
		req.send(1000000);
	}
}

// The real team collection and the real relocation queue over fake servers: every server has its own zone, shards are
// held by consecutive-server teams, and exclusion is injected through the team collection.
struct DrainFixture {
	Placement placement;
	std::vector<StorageServerInterface> servers;
	std::vector<Future<Void>> actors;
	Reference<AsyncVar<bool>> zeroHealthyTeams = makeReference<AsyncVar<bool>>(true);
	PromiseStream<RelocateShard> relocations;
	FutureStream<RelocateShard> relocationsIn = relocations.getFuture();
	Reference<ShardsAffectedByTeamFailure> shardsAffected = makeReference<ShardsAffectedByTeamFailure>();
	MoveKeysLock lock;
	Reference<HarnessTeamCollection> tc;
	Reference<IDDRelocationQueue> queue;
	Reference<AsyncVar<ServerDBInfo>> dbInfo = makeReference<AsyncVar<ServerDBInfo>>();
	TeamCollectionInterface tci;
	DDEnabledState ddEnabledState;
	Reference<AsyncVar<bool>> processingUnhealthy = makeReference<AsyncVar<bool>>(false);
	Reference<AsyncVar<bool>> processingWiggle = makeReference<AsyncVar<bool>>(false);
	PromiseStream<GetMetricsRequest> shardMetrics;
	PromiseStream<GetTopKMetricsRequest> topKMetrics;
	PromiseStream<Promise<int64_t>> averageShardBytes;
	PromiseStream<Promise<int>> unhealthyCount;
	Future<Void> tcRunning, queueRunning;

	DrainFixture(int numServers, int numShards) {
		const UID ddId(2, 2);
		Database database = DatabaseContext::create(
		    makeReference<AsyncVar<ClientDBInfo>>(), Never(), LocalityData(), EnableLocalityLoadBalance::False);
		auto txn = makeReference<PlacementTxn>(database, &placement);

		DatabaseConfiguration conf;
		conf.storageTeamSize = 3;
		conf.storagePolicy = makeReference<PolicyAcross>(3, "zoneid", makeReference<PolicyOne>());
		conf.usableRegions = 1;

		Reference<InitialDataDistribution> init = makeReference<InitialDataDistribution>();
		init->mode = 1;
		for (int i = 1; i <= numServers; i++) {
			servers.push_back(makeFakeServer(i, i));
			actors.push_back(serveFakeServer(servers.back()));
			init->allServers.push_back(
			    { servers.back(), ProcessClass(ProcessClass::StorageClass, ProcessClass::CommandLineSource) });
		}

		placement.bounds.push_back(allKeys.begin);
		for (int i = 1; i < numShards; i++) {
			placement.bounds.push_back(Key(format("k%08d", i)));
		}
		placement.bounds.push_back(allKeys.end);
		for (int i = 0; i < numShards; i++) {
			std::vector<UID> team = { servers[i % numServers].id(),
				                      servers[(i + 1) % numServers].id(),
				                      servers[(i + 2) % numServers].id() };
			std::sort(team.begin(), team.end());
			placement.owners.push_back(team);
			init->primaryTeams.insert(team);
			DDShardInfo info(placement.bounds[i]);
			info.primarySrc = team;
			init->shards.push_back(info);
			shardsAffected->defineShard(placement.range(i));
			shardsAffected->moveShard(placement.range(i), { ShardsAffectedByTeamFailure::Team(team, true) });
			shardsAffected->finishMove(placement.range(i));
		}
		init->shards.push_back(DDShardInfo(allKeys.end));

		tc = makeReference<HarnessTeamCollection>(
		    DDTeamCollectionInitParams{ txn,
		                                ddId,
		                                lock,
		                                relocations,
		                                shardsAffected,
		                                conf,
		                                {},
		                                {},
		                                Future<Void>(Void()),
		                                zeroHealthyTeams,
		                                IsPrimary::True,
		                                processingUnhealthy,
		                                processingWiggle,
		                                shardMetrics,
		                                Promise<UID>(),
		                                unhealthyCount,
		                                averageShardBytes,
		                                PromiseStream<RebalanceStorageQueueRequest>(),
		                                makeReference<BulkLoadTaskCollection>(ddId) });
		tc->setPeers({ tc.getPtr() });
		tci.getTeam = PromiseStream<GetTeamRequest>();

		std::vector<TeamCollectionInterface> teamCollections(1);
		teamCollections[0] = tci;
		queue = makeDDRelocationQueue(DDQueueInitParams{ ddId,
		                                                 lock,
		                                                 txn,
		                                                 teamCollections,
		                                                 shardsAffected,
		                                                 makeReference<PhysicalShardCollection>(txn),
		                                                 makeReference<BulkLoadTaskCollection>(ddId),
		                                                 averageShardBytes,
		                                                 3,
		                                                 3,
		                                                 relocations,
		                                                 relocationsIn,
		                                                 shardMetrics,
		                                                 topKMetrics });
		actors.push_back(keepAvailable(servers));
		actors.push_back(serveFixedShardMetrics(shardMetrics.getFuture()));
		actors.push_back(serveFixedAverageShardBytes(averageShardBytes.getFuture()));
		queueRunning = queue->run(processingUnhealthy, processingWiggle, unhealthyCount.getFuture(), &ddEnabledState);

		Reference<IAsyncListener<RequestStream<RecruitStorageRequest>>> recruitStorage =
		    IAsyncListener<RequestStream<RecruitStorageRequest>>::create(
		        dbInfo, [](auto const& info) { return info.clusterInterface.recruitStorage; });
		tcRunning = tc->run(init, tci, recruitStorage, ddEnabledState);
	}

	// The placement as the state view sees the system keyspace, so the same conditions that check a real cluster check
	// the model.
	ddstate::Snapshot snapshot(std::vector<UID> const& excluded) const {
		ddstate::Snapshot snap;
		for (auto const& ssi : servers) {
			ddstate::ServerView view;
			view.id = ssi.id();
			view.address = ssi.address();
			view.excluded = std::find(excluded.begin(), excluded.end(), ssi.id()) != excluded.end();
			snap.servers.push_back(view);
		}
		for (int i = 0; i < placement.numShards(); i++) {
			ddstate::ShardView shard;
			shard.range = placement.range(i);
			shard.src = placement.owners[i];
			snap.shards.push_back(shard);
		}
		return snap;
	}

	Future<Void> shutdown() {
		queueRunning.cancel();
		tcRunning.cancel();
		return delay(2.0);
	}
};

} // namespace

// The first question for a full-DD mock: does the real team collection start over fakes, and can it answer a team
// request?
TEST_CASE("/DataDistribution/FullHarness/TeamCollectionStarts") {
	Fixture f;
	// The collection tracks its initial team within a few seconds; zeroHealthyTeams is not what gates getTeam.
	co_await delay(10.0);
	std::pair<Optional<Reference<IDataDistributionTeam>>, bool> reply = co_await f.getTeam();
	ASSERT(reply.first.present());
	ASSERT_EQ(reply.first.get()->size(), 3);
	ASSERT(!f.running.isReady());
	// A stable cluster asks for no relocation.
	co_await delay(30.0);
	ASSERT(!f.relocations.getFuture().isReady());
	co_await f.shutdown();
}

// Excluding a server of the team makes the real team collection ask for the shard to move.
TEST_CASE("/DataDistribution/FullHarness/ExcludeEmitsRelocation") {
	Fixture f;
	co_await delay(10.0);
	FutureStream<RelocateShard> relocations = f.relocations.getFuture();
	ASSERT(!relocations.isReady());

	const NetworkAddress address = f.servers[0].address();
	f.tc->setExcluded(AddressExclusion(address.ip, address.port));

	auto got = co_await race(relocations, delay(120.0));
	ASSERT_EQ(got.index(), 0);
	RelocateShard rs = std::get<0>(got);
	// An excluded server makes its team unhealthy, so the move is requested at the unhealthy-team priority.
	ASSERT_EQ(rs.priority, SERVER_KNOBS->PRIORITY_TEAM_UNHEALTHY);
	ASSERT(rs.keys == KeyRangeRef(allKeys.begin, allKeys.end));
	co_await f.shutdown();
}

// Excluding a server drains it: the real team collection asks for every shard it holds to move, the real queue picks a
// destination team from the real team collection and runs the move, and the shards end up elsewhere.
TEST_CASE("/DataDistribution/FullHarness/DrainExcludedServer") {
	DrainFixture f(12, 60);
	co_await delay(15.0);
	const UID excluded = f.servers[0].id();
	const int held = f.placement.shardsOn(excluded);
	ASSERT(held > 0);
	ASSERT_EQ(f.placement.moves, 0);

	const NetworkAddress address = f.servers[0].address();
	f.tc->setExcluded(AddressExclusion(address.ip, address.port));

	double drainStart = now();
	while (f.placement.shardsOn(excluded) > 0 && now() - drainStart < 900.0) {
		co_await delay(1.0);
	}
	std::cout << "drained " << held << " shards in " << now() - drainStart << " s with " << f.placement.moves
	          << " moves\n";
	ASSERT_EQ(f.placement.shardsOn(excluded), 0);
	std::map<ddstate::ConditionType, int> conditions =
	    ddstate::countByType(ddstate::evaluate(f.snapshot({ excluded }), /*expectedTeamSize=*/3));
	for (ddstate::ConditionType bad : { ddstate::ConditionType::NoSource,
	                                    ddstate::ConditionType::UnknownServer,
	                                    ddstate::ConditionType::UnderReplicated,
	                                    ddstate::ConditionType::OnExcludedServer,
	                                    ddstate::ConditionType::ExcludedDestination }) {
		ASSERT_EQ(conditions.count(bad), 0);
	}
	for (int i = 0; i < f.placement.numShards(); i++) {
		const auto& team = f.placement.owners[i];
		ASSERT(std::set<UID>(team.begin(), team.end()).size() == 3);
	}
	// Only shards that were on the excluded server needed to move.
	ASSERT(f.placement.moves >= held);
	co_await f.shutdown();
}

// The same drain at the sizes a real exclusion has, with the same invariants. Set DD_FULL_HARNESS_SCALE=1 to run it;
// DD_FULL_HARNESS_SERVERS, _SHARDS and _EXCLUDE choose the size (default 100 servers, 1500 shards, 1 excluded server).
// Excluded servers are spread evenly so that no team loses more than one replica.
TEST_CASE("/DataDistribution/FullHarness/DrainAtScale") {
	if (!getenv("DD_FULL_HARNESS_SCALE")) {
		co_return;
	}
	// A large cluster traces far more than the default per-process line cap allows.
	const_cast<FlowKnobs*>(FLOW_KNOBS)->MAX_TRACE_LINES = 100000000;
	auto envInt = [](const char* name, int fallback) { return getenv(name) ? atoi(getenv(name)) : fallback; };
	const int numServers = envInt("DD_FULL_HARNESS_SERVERS", 100);
	const int numShards = envInt("DD_FULL_HARNESS_SHARDS", 1500);
	const int numExcluded = envInt("DD_FULL_HARNESS_EXCLUDE", 1);

	const double wallStart = timer();
	DrainFixture f(numServers, numShards);
	co_await delay(30.0);
	const double builtAt = timer() - wallStart;

	std::vector<UID> excluded;
	int held = 0;
	for (int k = 0; k < numExcluded; k++) {
		const StorageServerInterface& ssi = f.servers[(static_cast<int64_t>(k) * numServers) / numExcluded];
		excluded.push_back(ssi.id());
		held += f.placement.shardsOn(ssi.id());
		f.tc->setExcluded(AddressExclusion(ssi.address().ip, ssi.address().port));
	}
	auto stillOnExcluded = [&]() {
		int n = 0;
		for (UID id : excluded) {
			n += f.placement.shardsOn(id);
		}
		return n;
	};
	const double drainStart = now();
	const double drainWallStart = timer();
	while (stillOnExcluded() > 0 && now() - drainStart < 20000.0) {
		co_await delay(1.0);
	}
	std::cout << numServers << " servers, " << numShards << " shards, " << numExcluded << " excluded: drained " << held
	          << " shards in " << now() - drainStart << " simulated s with " << f.placement.moves
	          << " moves; wall clock: team collection ready after " << builtAt << " s, drain "
	          << timer() - drainWallStart << " s\n";
	if (stillOnExcluded() > 0 && getenv("DD_FULL_HARNESS_KEEP_TRACE")) {
		// The runner erases its run directory on exit; park so the trace can be read.
		flushTraceFileVoid();
		co_await Future<Void>(Never());
	}
	ASSERT_EQ(stillOnExcluded(), 0);

	// Every excluded server is gone from the model, so the state view must show nothing that needs attention.
	ddstate::Snapshot snap = f.snapshot(excluded);
	std::map<ddstate::ConditionType, int> conditions = ddstate::countByType(ddstate::evaluate(snap, 3));
	ASSERT_EQ(conditions.count(ddstate::ConditionType::NoSource), 0);
	ASSERT_EQ(conditions.count(ddstate::ConditionType::UnknownServer), 0);
	ASSERT_EQ(conditions.count(ddstate::ConditionType::UnderReplicated), 0);
	ASSERT_EQ(conditions.count(ddstate::ConditionType::OnExcludedServer), 0);
	ASSERT_EQ(conditions.count(ddstate::ConditionType::ExcludedDestination), 0);
	for (const auto& team : f.placement.owners) {
		ASSERT(std::set<UID>(team.begin(), team.end()).size() == 3);
	}
	co_await f.shutdown();
}
