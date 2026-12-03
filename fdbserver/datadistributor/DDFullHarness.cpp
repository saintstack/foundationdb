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
#include "DDTeamCollection.h"
#include "DDTxnProcessor.h"
#include "fdbclient/DatabaseConfiguration.h"
#include "fdbclient/DatabaseContext.h"
#include "fdbclient/StorageServerInterface.h"
#include "fdbrpc/ReplicationPolicy.h"
#include "fdbserver/core/Knobs.h"
#include "fdbserver/core/ServerDBInfo.h"
#include "fdbserver/core/WaitFailure.h"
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
