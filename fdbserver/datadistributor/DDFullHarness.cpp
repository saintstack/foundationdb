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
#include "DDShardTracker.h"
#include "DDTeamCollection.h"
#include "DDTxnProcessor.h"
#include "fdbclient/DatabaseConfiguration.h"
#include "fdbclient/DatabaseContext.h"
#include "fdbclient/StorageServerInterface.h"
#include "fdbrpc/ReplicationPolicy.h"
#include "fdbserver/core/DDStateView.h"
#include "fdbserver/core/Knobs.h"
#include "fdbserver/core/ShardSizing.h"
#include "fdbserver/core/ServerDBInfo.h"
#include "fdbserver/core/WaitFailure.h"
#include "flow/CoroUtils.h"
#include "flow/SimpleCounter.h"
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
			// A server that never updates is declared stuck after DD_SS_STUCK_TIME_LIMIT and made undesired.
			if (!getenv("DD_FULL_HARNESS_STALE_METRICS")) {
				reply.lastUpdate = now();
			}
			req.reply.send(reply);
		} else if (res.index() == 2) {
			std::get<2>(res).send(KeyValueStoreType(KeyValueStoreType::SSD_BTREE_V2));
		}
	}
}

// Servers on one machine share its zone and IP address and differ by port, as the processes of one host do.
StorageServerInterface makeFakeServer(int id, int machine, int indexInMachine) {
	StorageServerInterface ssi;
	ssi.uniqueID = UID(id, 0);
	ssi.locality.set("machineid"_sr, Standalone<StringRef>(format("m%d", machine)));
	ssi.locality.set("zoneid"_sr, Standalone<StringRef>(format("z%d", machine)));
	ssi.locality.set("data_hall"_sr, "h0"_sr);
	ssi.initEndpoints();
	// The team collection identifies a server by the address of its getValue endpoint and marks all but one of the
	// servers that share an address undesired, so each fake server advertises its own. The other streams stay local.
	ssi.getValue = PublicRequestStream<GetValueRequest>(
	    Endpoint({ NetworkAddress(IPAddress(0x01010101 + machine), 4500 + indexInMachine) }, UID(id, 1)));
	return ssi;
}

// The real team collection with a hook to set an exclusion directly. In production the exclusion set comes from
// ExclusionTracker, which reads the system keyspace through a Database.
class HarnessTeamCollection final : public DDTeamCollection {
public:
	using DDTeamCollection::DDTeamCollection;
	void setExcluded(const AddressExclusion& address) { excludedServers.set(address, Status::EXCLUDED); }
	Future<Void> wiggle(UID id) { return excludeStorageServersForWiggle(id); }
	void includeWiggled() { includeStorageServersForWiggle(); }
	void applyExclusions(std::set<AddressExclusion> const& excluded) { applyTrackedExclusions(excluded, {}); }
	// NONE 0, WIGGLING 1, EXCLUDED 2, FAILED 3
	int statusOf(const AddressExclusion& address) { return static_cast<int>(excludedServers.get(address)); }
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
			servers.push_back(makeFakeServer(i, i, 0));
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
	int64_t shardBytes = 100000000; // inside the tracker's split and merge thresholds, so it asks for no moves
	double fetchSeconds = 4.0;
	double finishSeconds = 1.0;
	int moves = 0;
	int epoch = 0; // changes when the distributor is killed: a dead distributor's moves never complete
	// Batched size reads of shards from this one on fail, as when their servers do not answer.
	int unreadableFrom = std::numeric_limits<int>::max();
	mutable int batchReads = 0;

	// The data move records in the system keyspace: written when a move starts, cleared when it finishes, so a kill
	// leaves them for the next distributor to resume.
	struct PersistedMove {
		int shard; // the first shard of the move, which covers [shard, lastShard)
		int lastShard;
		std::vector<UID> dest;
		DataMoveMetaData::Phase phase = DataMoveMetaData::Running;
	};
	bool persistMoves = false;
	std::map<UID, PersistedMove> records; // the \xff/dataMoves/ entries, by data move id
	std::map<int, UID> destinationOf; // the data move id keyServers holds as a shard's destination
	std::set<UID> liveMoves; // moves of the current distributor that are still running
	// The original format: a move in flight is only a destination list on the shard in keyServers, tagged with
	// anonymousShardId, and no data move record exists.
	bool keyServersDestination = false;
	std::map<int, std::vector<UID>> inflightDestination; // by shard
	std::map<int, int> runningOnShard;
	int resumedMoves = 0; // moves started again under the id of a persisted record
	std::map<int, int> movesStarted; // per shard, to see which one a drain leaves behind
	std::map<int, int> completions; // per shard
	int cleanedUpMoves = 0; // records removed by a cancellation
	int anonymousCleanups = 0; // original-format destinations cleared by an encoded-format move

	// Shards i with i % smallPeriod < smallRun hold only smallBytes, so the tracker merges runs of them.
	int smallPeriod = 0;
	int smallRun = 0;
	int64_t smallBytes = 1000000;
	std::map<int, int> mergeMoves; // multi-shard moves completed, by number of shards they covered
	// Servers the test has excluded. A move may be placed on one in the moments after the exclusion, before the team
	// collection has marked it undesired; such a shard has to move again.
	std::set<UID> excludedServers;
	std::set<int> landedOnExcluded;

	// DD_FULL_HARNESS_OPLOG=<file> appends one JSON line per placement event: the trace a conformance replay checks
	// against design/tla/Reconciler.tla.
	FILE* opLog = getenv("DD_FULL_HARNESS_OPLOG") ? fopen(getenv("DD_FULL_HARNESS_OPLOG"), "a") : nullptr;
	static std::string uidList(std::vector<UID> const& ids) {
		std::string out = "[";
		for (UID id : ids) {
			out += format("%s\"%s\"", out.size() > 1 ? "," : "", id.toString().c_str());
		}
		return out + "]";
	}
	void logOp(const char* op, std::string const& fields) const {
		if (opLog) {
			fprintf(opLog, "{\"t\":%.3f,\"op\":\"%s\"%s}\n", now(), op, fields.c_str());
			fflush(opLog);
		}
	}
	void logInit() const {
		for (int i = 0; i < numShards(); i++) {
			logOp("init", format(",\"shard\":%d,\"owners\":%s", i, uidList(owners[i]).c_str()));
		}
	}
	void markExcluded(UID id) {
		excludedServers.insert(id);
		logOp("exclude", format(",\"server\":\"%s\"", id.toString().c_str()));
	}

	int numShards() const { return owners.size(); }
	KeyRange range(int shard) const { return KeyRangeRef(bounds[shard], bounds[shard + 1]); }
	KeyRange range(int first, int last) const { return KeyRangeRef(bounds[first], bounds[last]); }
	int shardOf(KeyRangeRef r) const {
		auto it = std::lower_bound(bounds.begin(), bounds.end(), r.begin);
		ASSERT(it != bounds.end() && *it == r.begin);
		return it - bounds.begin();
	}
	// The shards [first, last) a range covers; its ends are shard boundaries.
	std::pair<int, int> shardsIn(KeyRangeRef r) const {
		const int first = shardOf(r);
		auto it = std::lower_bound(bounds.begin(), bounds.end(), r.end);
		ASSERT(it != bounds.end() && *it == r.end);
		return { first, static_cast<int>(it - bounds.begin()) };
	}
	int64_t baseBytes(int shard) const {
		return smallPeriod > 0 && shard % smallPeriod < smallRun ? smallBytes : shardBytes;
	}
	int64_t bytesIn(int first, int last) const {
		int64_t bytes = static_cast<int64_t>(last - first) * shardBytes;
		if (smallPeriod > 0) {
			for (int i = first; i < last; i++) {
				if (i % smallPeriod < smallRun) {
					bytes += smallBytes - shardBytes;
				}
			}
		}
		for (auto it = bytesOverride.lower_bound(first); it != bytesOverride.end() && it->first < last; ++it) {
			bytes += it->second - baseBytes(it->first);
		}
		return bytes;
	}

	// A fake storage side for the size watches: it holds them, pushes a notice once when a watched range passes its
	// maximum (at once, if it already has), and forgets them all when the stream breaks.
	std::map<int, int64_t> bytesOverride; // shards whose size a test has set
	std::map<std::tuple<Key, Key, int64_t>, int64_t> watches; // (begin, end, generation) -> maximum
	PromiseStream<SizeWatchNotice> notices;
	Reference<AsyncVar<int>> watchEpoch = makeReference<AsyncVar<int>>(0);
	int64_t watchesAdded = 0, watchesDropped = 0, noticesPushed = 0, addCalls = 0, dropCalls = 0;
	mutable int64_t batchRanges = 0;

	void addWatches(std::vector<SizeWatch> const& added) {
		addCalls++;
		for (auto const& w : added) {
			watchesAdded++;
			auto [first, last] = shardsIn(w.range);
			if (bytesIn(first, last) > w.maxBytes) {
				noticesPushed++;
				notices.send(SizeWatchNotice{ w.range, w.generation });
			} else {
				watches[std::make_tuple(Key(w.range.begin), Key(w.range.end), w.generation)] = w.maxBytes;
			}
		}
	}
	void dropWatches(std::vector<std::pair<KeyRange, int64_t>> const& dropped) {
		dropCalls++;
		for (auto const& d : dropped) {
			watchesDropped += watches.erase(std::make_tuple(Key(d.first.begin), Key(d.first.end), d.second));
		}
	}
	void setShardBytes(int shard, int64_t bytes) {
		bytesOverride[shard] = bytes;
		for (auto it = watches.begin(); it != watches.end();) {
			const auto& [begin, end, generation] = it->first;
			if (begin <= bounds[shard] && bounds[shard] < end) {
				auto [first, last] = shardsIn(KeyRangeRef(begin, end));
				if (bytesIn(first, last) > it->second) {
					noticesPushed++;
					notices.send(SizeWatchNotice{ KeyRange(KeyRangeRef(begin, end)), generation });
					it = watches.erase(it);
					continue;
				}
			}
			++it;
		}
	}
	// The storage side loses its watches at once; the DD finds out later.
	void forgetWatches() { watches.clear(); }
	void announceBreak() { watchEpoch->set(watchEpoch->get() + 1); }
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
		auto [first, last] = placement->shardsIn(range);
		std::set<UID> all, complete(placement->owners[first].begin(), placement->owners[first].end());
		for (int i = first; i < last; i++) {
			all.insert(placement->owners[i].begin(), placement->owners[i].end());
			std::set<UID> next;
			for (UID id : placement->owners[i]) {
				if (complete.count(id)) {
					next.insert(id);
				}
			}
			complete = std::move(next);
		}
		s.srcServers.assign(all.begin(), all.end());
		s.completeSources.assign(complete.begin(), complete.end());
		return s;
	}

	Future<Void> moveKeys(const MoveKeysParams& params) override { return runMove(placement, params); }

	// A cancelled data move: its record goes and the shard stays where it was.
	Future<Void> cleanUpDataMove(UID dataMoveId,
	                             MoveKeysLock,
	                             FlowLock*,
	                             KeyRange,
	                             const DDEnabledState*,
	                             Optional<PromiseStream<Future<Void>>>) override {
		auto it = placement->records.find(dataMoveId);
		if (it != placement->records.end()) {
			for (int i = it->second.shard; i < it->second.lastShard; i++) {
				auto dest = placement->destinationOf.find(i);
				if (dest != placement->destinationOf.end() && dest->second == dataMoveId) {
					placement->destinationOf.erase(dest);
				}
			}
			placement->logOp("cleanup", format(",\"move\":\"%s\"", dataMoveId.toString().c_str()));
			placement->records.erase(it);
			placement->cleanedUpMoves++;
		}
		return Void();
	}

	// What a storage server answers the shard tracker: the shard's size once, then nothing until the size leaves the
	// bounds the tracker derived from it.
	Future<std::pair<Optional<StorageMetrics>, int>> waitStorageMetrics(KeyRange const& range,
	                                                                    StorageMetrics const& min,
	                                                                    StorageMetrics const& max,
	                                                                    StorageMetrics const&,
	                                                                    int,
	                                                                    int) const override {
		StorageMetrics m;
		auto [first, last] = placement->shardsIn(range);
		m.bytes = placement->bytesIn(first, last);
		if (!m.allLessOrEqual(max) || !min.allLessOrEqual(m)) {
			return std::make_pair(Optional<StorageMetrics>(m), 1);
		}
		return Never();
	}
	bool supportsSizeWatches() const override { return true; }
	void addSizeWatches(std::vector<SizeWatch> const& watches) override { placement->addWatches(watches); }
	void dropSizeWatches(std::vector<std::pair<KeyRange, int64_t>> const& dropped) override {
		placement->dropWatches(dropped);
	}
	FutureStream<SizeWatchNotice> sizeWatchNotices() override { return placement->notices.getFuture(); }
	Reference<AsyncVar<int>> sizeWatchEpoch() override { return placement->watchEpoch; }

	Future<std::vector<Optional<StorageMetrics>>> getStorageMetricsBatch(std::vector<KeyRange> const& ranges,
	                                                                     int) const override {
		std::vector<Optional<StorageMetrics>> results;
		results.reserve(ranges.size());
		placement->batchReads++;
		placement->batchRanges += ranges.size();
		for (auto const& range : ranges) {
			StorageMetrics m;
			auto [first, last] = placement->shardsIn(range);
			if (last > placement->unreadableFrom) {
				results.push_back(Optional<StorageMetrics>());
				continue;
			}
			m.bytes = placement->bytesIn(first, last);
			results.push_back(m);
		}
		return results;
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
	// "on" keeps the background rebalancers out, so only exclusion drives moves.
	Future<Optional<Value>> readRebalanceDDIgnoreKey() const override { return Optional<Value>("on"_sr); }

private:
	static Future<Void> runMove(Placement* p, MoveKeysParams params) {
		KeyRange range = params.keys.present() ? params.keys.get() : params.ranges.get().front();
		auto [first, last] = p->shardsIn(range);
		const int shard = first;
		p->movesStarted[shard]++;
		const int epoch = p->epoch;
		std::vector<UID> destination = params.destinationTeam;
		std::sort(destination.begin(), destination.end());
		struct LiveMove {
			Placement* p;
			UID id;
			int shard;
			~LiveMove() {
				p->liveMoves.erase(id);
				if (--p->runningOnShard[shard] == 0) {
					p->runningOnShard.erase(shard);
				}
			}
		} liveMove{ p, params.dataMoveId, shard };
		p->liveMoves.insert(params.dataMoveId);
		p->runningOnShard[shard]++;
		if (!p->persistMoves) {
			p->logOp("start",
			         format(",\"move\":\"%s\",\"first\":%d,\"last\":%d,\"dest\":%s,\"resumed\":%s",
			                params.dataMoveId.toString().c_str(),
			                first,
			                last,
			                Placement::uidList(destination).c_str(),
			                p->keyServersDestination && p->inflightDestination.count(shard) ? "true" : "false"));
		}
		if (p->keyServersDestination && !p->persistMoves) {
			if (p->inflightDestination.count(shard)) {
				p->resumedMoves++;
			}
			for (int i = first; i < last; i++) {
				p->inflightDestination[i] = destination;
			}
		}
		if (p->persistMoves) {
			for (int i = first; i < last; i++) {
				// startMoveShards finds a destination tagged anonymousShardId: it clears it and carries on.
				if (p->inflightDestination.erase(i)) {
					p->anonymousCleanups++;
				}
				auto current = p->destinationOf.find(i);
				if (current != p->destinationOf.end() && current->second != params.dataMoveId) {
					// startMoveShards finds another move's destination on the range.
					if (!params.cancelConflictingDataMoves) {
						throw movekeys_conflict();
					}
					const UID other = current->second;
					auto record = p->records.find(other);
					if (record != p->records.end()) {
						p->logOp("cleanup", format(",\"move\":\"%s\"", other.toString().c_str()));
						for (int j = record->second.shard; j < record->second.lastShard; j++) {
							p->destinationOf.erase(j);
						}
						p->records.erase(record);
					}
					p->destinationOf.erase(i);
					p->cleanedUpMoves++;
				}
			}
			if (p->records.count(params.dataMoveId)) {
				p->resumedMoves++;
			}
			p->logOp("start",
			         format(",\"move\":\"%s\",\"first\":%d,\"last\":%d,\"dest\":%s,\"resumed\":%s",
			                params.dataMoveId.toString().c_str(),
			                first,
			                last,
			                Placement::uidList(destination).c_str(),
			                p->records.count(params.dataMoveId) ? "true" : "false"));
			p->records[params.dataMoveId] = { first, last, destination };
			for (int i = first; i < last; i++) {
				p->destinationOf[i] = params.dataMoveId;
			}
		}
		co_await delay(p->fetchSeconds * (0.5 + deterministicRandom()->random01()));
		if (p->epoch != epoch) {
			p->liveMoves.erase(params.dataMoveId);
			co_await Future<Void>(Never());
		}
		p->logOp("fetched", format(",\"move\":\"%s\"", params.dataMoveId.toString().c_str()));
		params.dataMovementComplete.send(Void());
		co_await delay(p->finishSeconds);
		if (p->epoch != epoch) {
			p->liveMoves.erase(params.dataMoveId);
			co_await Future<Void>(Never());
		}
		const bool onExcluded = std::any_of(
		    destination.begin(), destination.end(), [&](UID id) { return p->excludedServers.count(id) > 0; });
		p->logOp("finish",
		         format(",\"move\":\"%s\",\"first\":%d,\"last\":%d,\"dest\":%s",
		                params.dataMoveId.toString().c_str(),
		                first,
		                last,
		                Placement::uidList(destination).c_str()));
		for (int i = first; i < last; i++) {
			p->owners[i] = destination;
			if (onExcluded) {
				p->landedOnExcluded.insert(i);
			}
			auto current = p->destinationOf.find(i);
			if (current != p->destinationOf.end() && current->second == params.dataMoveId) {
				p->destinationOf.erase(current);
			}
			p->inflightDestination.erase(i);
			p->completions[i]++;
		}
		p->records.erase(params.dataMoveId);
		if (last - first > 1) {
			p->mergeMoves[last - first]++;
		}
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

// A shard size the tracker leaves alone: above its merge threshold (a quarter of the maximum shard size) and below the
// maximum, where the maximum itself grows with the square root of the database size, which is what these shards add up
// to.
int64_t untouchedShardBytes(int numShards) {
	int64_t bytes = 100000000;
	for (int i = 0; i < 8; i++) {
		const int64_t maxSize = getMaxShardSize(static_cast<double>(numShards) * bytes);
		bytes = (maxSize / SERVER_KNOBS->SHARD_BYTES_RATIO + maxSize) / 2;
	}
	return bytes;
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

// When set, the fixture records the resident set size after each build stage so the memory of one placement copy can be
// read as the difference between two stages.
struct MemoryStage {
	std::string name;
	uint64_t resident;
	std::vector<std::pair<int, long long>> fastAllocatorInUse; // size class -> bytes taken from the OS and not free
	int64_t liveLargeObjects; // allocations above the fast allocator's largest class (coroutine frames, futures)
	int64_t liveLargeBytes;
};

int64_t simpleCounterValue(const char* name) {
	for (SimpleCounter<int64_t>* counter : SimpleCounter<int64_t>::getCounters()) {
		if (counter->name() == name) {
			return counter->get();
		}
	}
	return 0;
}

std::vector<MemoryStage>* memoryStages = nullptr;

MemoryStage takeMemoryStage(std::string name) {
	MemoryStage stage{
		std::move(name),
		getResidentMemoryUsage(),
		{},
		simpleCounterValue("/flow/fastalloc/newCalls") - simpleCounterValue("/flow/fastalloc/deleteCalls"),
		simpleCounterValue("/flow/fastalloc/newBytes") - simpleCounterValue("/flow/fastalloc/deleteBytes")
	};
	forEachFastAllocatorSize([&]<int Size>() {
		stage.fastAllocatorInUse.emplace_back(
		    Size, FastAllocator<Size>::getTotalMemory() - FastAllocator<Size>::getApproximateMemoryUnused());
	});
	return stage;
}

void markMemory(const char* stage) {
	if (memoryStages) {
		memoryStages->push_back(takeMemoryStage(stage));
	}
}

// One line per stage: resident growth since the previous stage, and the growth in small fast-allocator objects and in
// allocations above 256 B.
void printStageDeltas(std::vector<MemoryStage> const& stages) {
	for (size_t i = 1; i < stages.size(); i++) {
		double fast = 0;
		for (size_t c = 0; c < stages[i].fastAllocatorInUse.size(); c++) {
			fast += static_cast<double>(stages[i].fastAllocatorInUse[c].second -
			                            stages[i - 1].fastAllocatorInUse[c].second);
		}
		std::cout << "    " << stages[i].name << ": resident " << stages[i].resident / 1000000 << " MB ("
		          << (static_cast<double>(stages[i].resident) - static_cast<double>(stages[i - 1].resident)) / 1e6
		          << " MB), small objects " << fast / 1e6 << " MB, allocations over 256 B "
		          << static_cast<double>(stages[i].liveLargeObjects - stages[i - 1].liveLargeObjects) << " objects "
		          << static_cast<double>(stages[i].liveLargeBytes - stages[i - 1].liveLargeBytes) / 1e6 << " MB"
		          << std::endl;
	}
}

// The real team collection and the real relocation queue over fake servers: every server has its own zone, shards are
// held by consecutive-server teams, and exclusion is injected through the team collection.
struct DrainFixture {
	Placement placement;
	std::vector<StorageServerInterface> servers;
	std::vector<Future<Void>> actors; // the fake cluster, which outlives a restart of the distributor
	std::vector<Future<Void>> ddActors; // belong to the current distributor
	Reference<AsyncVar<bool>> zeroHealthyTeams;
	PromiseStream<RelocateShard> relocations;
	FutureStream<RelocateShard> relocationsIn;
	Reference<ShardsAffectedByTeamFailure> shardsAffected;
	MoveKeysLock lock;
	Reference<HarnessTeamCollection> tc;
	Reference<IDDRelocationQueue> queue;
	Reference<AsyncVar<ServerDBInfo>> dbInfo = makeReference<AsyncVar<ServerDBInfo>>();
	TeamCollectionInterface tci;
	DDEnabledState ddEnabledState;
	Reference<AsyncVar<bool>> processingUnhealthy;
	Reference<AsyncVar<bool>> processingWiggle;
	PromiseStream<GetMetricsRequest> shardMetrics;
	PromiseStream<GetTopKMetricsRequest> topKMetrics;
	PromiseStream<Promise<int64_t>> averageShardBytes;
	PromiseStream<Promise<int>> unhealthyCount;
	PromiseStream<GetMetricsListRequest> shardMetricsList;
	PromiseStream<RebalanceStorageQueueRequest> triggerStorageQueueRebalance;
	PromiseStream<BulkLoadShardRequest> triggerShardBulkLoading;
	Promise<Void> trackerReady;
	KeyRangeMap<ShardTrackedData> trackedShards;
	bool trackerCancelled = false;
	Reference<IDDShardTracker> tracker;
	Future<Void> tcRunning, queueRunning, trackerRunning;
	const bool withTracker;

	// serversPerMachine servers share each machine and zone; a team takes one server from each of three machines.
	DrainFixture(int numServers,
	             int numShards,
	             bool withTracker = false,
	             int serversPerMachine = 1,
	             bool persistMoves = false,
	             int smallPeriod = 0,
	             int smallRun = 0)
	  : withTracker(withTracker) {
		placement.persistMoves = persistMoves;
		placement.smallPeriod = smallPeriod;
		placement.smallRun = smallRun;
		ddEnabledState.setShardEncodeLocationMetadata(persistMoves || getenv("DD_FULL_HARNESS_SHARD_ENCODE"));
		markMemory("start");
		const int numMachines = (numServers + serversPerMachine - 1) / serversPerMachine;
		ASSERT(numMachines >= 3);
		for (int i = 0; i < numServers; i++) {
			servers.push_back(makeFakeServer(i + 1, i / serversPerMachine, i % serversPerMachine));
			actors.push_back(serveFakeServer(servers.back()));
		}
		actors.push_back(keepAvailable(servers));

		markMemory("fake servers");

		placement.shardBytes = untouchedShardBytes(numShards);
		placement.bounds.push_back(allKeys.begin);
		for (int i = 1; i < numShards; i++) {
			placement.bounds.push_back(Key(format("k%08d", i)));
		}
		placement.bounds.push_back(allKeys.end);
		placement.owners.reserve(numShards);
		for (int i = 0; i < numShards; i++) {
			const int slot = (i / numMachines) % serversPerMachine;
			auto serverOn = [&](int machine) {
				return std::min(numServers - 1, (machine % numMachines) * serversPerMachine + slot);
			};
			std::vector<UID> team = { servers[serverOn(i)].id(),
				                      servers[serverOn(i + 1)].id(),
				                      servers[serverOn(i + 2)].id() };
			std::sort(team.begin(), team.end());
			placement.owners.push_back(team);
		}
		placement.logInit();
		markMemory("fake keyspace (bounds, owners)");

		startDD();
	}

	// A distributor over the current placement, as a new one reads it from the system keyspace at startup. Exclusions
	// are known before the team collection starts.
	Future<Void> startDD(std::vector<UID> excluded = {}, bool resume = false) {
		if (getenv("DD_FULL_HARNESS_REACTION_DELAY")) {
			const_cast<ServerKnobs*>(SERVER_KNOBS)->INITIAL_FAILURE_REACTION_DELAY =
			    atof(getenv("DD_FULL_HARNESS_REACTION_DELAY"));
		}
		if (getenv("DD_FULL_HARNESS_CHECK_TEAM_DELAY")) {
			const_cast<ServerKnobs*>(SERVER_KNOBS)->CHECK_TEAM_DELAY = atof(getenv("DD_FULL_HARNESS_CHECK_TEAM_DELAY"));
		}
		if (getenv("DD_FULL_HARNESS_ADOPT")) {
			const_cast<ServerKnobs*>(SERVER_KNOBS)->DD_ADOPT_RESTORED_MOVES_INTO_QUEUE = true;
		}
		if (getenv("DD_FULL_HARNESS_HOLD")) {
			const_cast<ServerKnobs*>(SERVER_KNOBS)->DD_HOLD_BUSYNESS_UNTIL_COMPLETE = true;
			const_cast<ServerKnobs*>(SERVER_KNOBS)->DD_MAX_FETCHED_UNFINISHED = 30;
		}
		const UID ddId(2, 2);
		ddEnabledState.setShardEncodeLocationMetadata(placement.persistMoves || getenv("DD_FULL_HARNESS_SHARD_ENCODE"));
		const int numShards = placement.numShards();
		Database database = DatabaseContext::create(
		    makeReference<AsyncVar<ClientDBInfo>>(), Never(), LocalityData(), EnableLocalityLoadBalance::False);
		auto txn = makeReference<PlacementTxn>(database, &placement);

		DatabaseConfiguration conf;
		conf.storageTeamSize = 3;
		conf.storagePolicy = makeReference<PolicyAcross>(3, "zoneid", makeReference<PolicyOne>());
		conf.usableRegions = 1;

		zeroHealthyTeams = makeReference<AsyncVar<bool>>(true);
		relocations = PromiseStream<RelocateShard>();
		relocationsIn = relocations.getFuture();
		shardsAffected = makeReference<ShardsAffectedByTeamFailure>();
		lock = MoveKeysLock();
		processingUnhealthy = makeReference<AsyncVar<bool>>(false);
		processingWiggle = makeReference<AsyncVar<bool>>(false);
		shardMetrics = PromiseStream<GetMetricsRequest>();
		topKMetrics = PromiseStream<GetTopKMetricsRequest>();
		averageShardBytes = PromiseStream<Promise<int64_t>>();
		unhealthyCount = PromiseStream<Promise<int>>();
		shardMetricsList = PromiseStream<GetMetricsListRequest>();
		triggerStorageQueueRebalance = PromiseStream<RebalanceStorageQueueRequest>();
		triggerShardBulkLoading = PromiseStream<BulkLoadShardRequest>();
		trackerReady = Promise<Void>();
		trackedShards = KeyRangeMap<ShardTrackedData>();
		trackerCancelled = false;

		Reference<InitialDataDistribution> init = makeReference<InitialDataDistribution>();
		init->mode = 1;
		for (auto const& ssi : servers) {
			init->allServers.push_back(
			    { ssi, ProcessClass(ProcessClass::StorageClass, ProcessClass::CommandLineSource) });
		}
		init->shards.reserve(numShards + 1);
		for (int i = 0; i < numShards; i++) {
			init->primaryTeams.insert(placement.owners[i]);
			DDShardInfo info(placement.bounds[i]);
			info.primarySrc = placement.owners[i];
			auto destination = placement.destinationOf.find(i);
			if (destination != placement.destinationOf.end()) {
				// What getInitialDataDistribution() reads for a shard in the middle of a shard-encoded move.
				const Placement::PersistedMove& pm = placement.records.at(destination->second);
				info.hasDest = true;
				info.primaryDest = pm.dest;
				info.srcId = anonymousShardId;
				info.destId = destination->second;
				init->primaryTeams.insert(pm.dest);
			}
			auto inflight = placement.inflightDestination.find(i);
			if (inflight != placement.inflightDestination.end()) {
				// What getInitialDataDistribution() reads for a shard in the middle of an original-format move.
				info.hasDest = true;
				info.primaryDest = inflight->second;
				info.srcId = anonymousShardId;
				info.destId = anonymousShardId;
				init->primaryTeams.insert(inflight->second);
			}
			init->shards.push_back(info);
		}
		init->shards.push_back(DDShardInfo(allKeys.end));
		for (auto const& [id, pm] : placement.records) {
			const KeyRange moveRange = placement.range(pm.shard, pm.lastShard);
			DataMoveMetaData meta(id, moveRange);
			meta.setPhase(pm.phase);
			for (int i = pm.shard; i < pm.lastShard; i++) {
				meta.src.insert(placement.owners[i].begin(), placement.owners[i].end());
			}
			meta.dest.insert(pm.dest.begin(), pm.dest.end());
			auto dataMove = std::make_shared<DataMove>(meta, /*restore=*/true);
			dataMove->primarySrc.assign(meta.src.begin(), meta.src.end());
			dataMove->primaryDest = pm.dest;
			// The distributor checks the data move against every shard it covers.
			for (int i = pm.shard; i < pm.lastShard; i++) {
				dataMove->validateShard(init->shards[i], placement.range(i));
			}
			init->dataMoveMap.insert(moveRange, dataMove);
		}
		markMemory("initData");

		if (resume) {
			// The distributor defines its shards from the init data as it resumes them.
			co_await resumeRelocationsOverInitialData(init, shardsAffected, relocations, conf, placement.persistMoves);
		} else {
			for (int i = 0; i < numShards; i++) {
				shardsAffected->defineShard(placement.range(i));
				shardsAffected->moveShard(placement.range(i),
				                          { ShardsAffectedByTeamFailure::Team(placement.owners[i], true) });
				shardsAffected->finishMove(placement.range(i));
			}
		}
		markMemory("ShardsAffectedByTeamFailure");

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
		for (UID id : excluded) {
			for (auto const& ssi : servers) {
				if (ssi.id() == id) {
					tc->setExcluded(AddressExclusion(ssi.address().ip, ssi.address().port));
				}
			}
		}

		std::vector<TeamCollectionInterface> teamCollections(1);
		teamCollections[0] = tci;
		auto physicalShards = makeReference<PhysicalShardCollection>(txn);
		auto bulkLoadTasks = makeReference<BulkLoadTaskCollection>(ddId);
		queue = makeDDRelocationQueue(DDQueueInitParams{ ddId,
		                                                 lock,
		                                                 txn,
		                                                 teamCollections,
		                                                 shardsAffected,
		                                                 physicalShards,
		                                                 bulkLoadTasks,
		                                                 averageShardBytes,
		                                                 3,
		                                                 3,
		                                                 relocations,
		                                                 relocationsIn,
		                                                 shardMetrics,
		                                                 topKMetrics });
		if (!withTracker) {
			ddActors.push_back(serveFixedShardMetrics(shardMetrics.getFuture()));
			ddActors.push_back(serveFixedAverageShardBytes(averageShardBytes.getFuture()));
		}
		queueRunning = queue->run(processingUnhealthy, processingWiggle, unhealthyCount.getFuture(), &ddEnabledState);

		Reference<IAsyncListener<RequestStream<RecruitStorageRequest>>> recruitStorage =
		    IAsyncListener<RequestStream<RecruitStorageRequest>>::create(
		        dbInfo, [](auto const& info) { return info.clusterInterface.recruitStorage; });
		if (withTracker) {
			// The simulator randomises these knobs; the fixture sets them from the environment so a run never depends
			// on the seed's draw.
			auto* knobs = const_cast<ServerKnobs*>(SERVER_KNOBS);
			knobs->DD_LAZY_SHARD_TRACKER = getenv("DD_FULL_HARNESS_LAZY") != nullptr;
			knobs->DD_USABLE_REGION_SWEEP = getenv("DD_FULL_HARNESS_USABLE_SWEEP") != nullptr;
			knobs->DD_TRACK_METRICS_TABLE = getenv("DD_FULL_HARNESS_TABLE") != nullptr;
			knobs->DD_TRACKER_SWEEP_BATCH =
			    getenv("DD_FULL_HARNESS_SWEEP_BATCH") ? atoi(getenv("DD_FULL_HARNESS_SWEEP_BATCH")) : 1000;
			knobs->DD_TRACKER_SWEEP_INTERVAL =
			    getenv("DD_FULL_HARNESS_SWEEP_INTERVAL") ? atof(getenv("DD_FULL_HARNESS_SWEEP_INTERVAL")) : 1.0;
			// The real shard tracker serves the queue's and the team collection's metrics requests itself. It
			// signals readiness through trackerReady once it has sized the initial shards.
			tracker = makeDDShardTracker(DataDistributionTrackerInitParams{
			    .db = txn,
			    .distributorId = ddId,
			    .readyToStart = trackerReady,
			    .output = relocations,
			    .shardsAffectedByTeamFailure = shardsAffected,
			    .physicalShardCollection = physicalShards,
			    .bulkLoadTaskCollection = bulkLoadTasks,
			    .anyZeroHealthyTeams = zeroHealthyTeams,
			    .shards = &trackedShards,
			    .trackerCancelled = &trackerCancelled,
			    .usableRegions = 1,
			    .shardEncodeLocationMetadata = ddEnabledState.shardEncodeLocationMetadata() });
			trackerRunning = tracker->run(init,
			                              shardMetrics.getFuture(),
			                              topKMetrics.getFuture(),
			                              shardMetricsList.getFuture(),
			                              averageShardBytes.getFuture(),
			                              triggerStorageQueueRebalance.getFuture(),
			                              triggerShardBulkLoading.getFuture());
		}
		tcRunning = tc->run(init, tci, recruitStorage, ddEnabledState);
		markMemory("distributor launched");
	}

	// Kills the distributor: every one of its actors is cancelled and its structures are dropped. Moves in flight are
	// abandoned where they are; the placement keeps whatever had been applied.
	Future<Void> stopDD() {
		placement.logOp("kill", "");
		placement.epoch++;
		trackerCancelled = true;
		queueRunning.cancel();
		trackerRunning.cancel();
		tcRunning.cancel();
		ddActors.clear();
		co_await delay(2.0);
		tracker = Reference<IDDShardTracker>();
		queue = Reference<IDDRelocationQueue>();
		tc = Reference<HarnessTeamCollection>();
		trackedShards = KeyRangeMap<ShardTrackedData>();
		shardsAffected = Reference<ShardsAffectedByTeamFailure>();
		tcRunning = Future<Void>();
		queueRunning = Future<Void>();
		trackerRunning = Future<Void>();
		placement.epoch++;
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
		trackerRunning.cancel();
		tcRunning.cancel();
		return delay(2.0);
	}
};

struct RestartScenario {
	int restarts = 1;
	// Data move records survive a kill and the next distributor resumes them. Without them the new distributor learns
	// the remaining work from the exclusions alone: moves in flight at the kill are abandoned and the shards they
	// covered are found on excluded servers again.
	bool persist = false;
	// The original format: the destination of a move in flight stays on the shard in keyServers, with no record, and
	// the next distributor resumes the shard from it.
	bool keyServersDestination = false;
	// Switch the shard location format at every restart, starting from the format `persist` selects: the new
	// distributor finds in-flight moves written in the other format.
	bool switchFormat = false;
	// Shards i with i % smallPeriod < smallRun are tiny, so the real tracker merges runs of them: multi-shard moves.
	int smallPeriod = 0;
	int smallRun = 0;
	// Share of the records at a kill that the dead distributor had already marked cancelled (Deleting).
	double cancelledShare = 0;
	// Exclude, while the distributor is down, a server that a record at the kill is moving a shard to.
	bool excludeDestinationAfterKill = false;
	bool verbose = false;
};

// Drains the excluded servers, killing the distributor and starting a new one over the same placement after each
// share of the work.
Future<Void> drainWithRestarts(int numServers,
                               int numShards,
                               int numExcluded,
                               int perMachine,
                               bool withTracker,
                               RestartScenario scenario) {
	const int restarts = scenario.restarts;
	const bool persist = scenario.persist;
	const bool verbose = scenario.verbose;
	const double wallStart = timer();
	DrainFixture f(numServers, numShards, withTracker, perMachine, persist, scenario.smallPeriod, scenario.smallRun);
	f.placement.keyServersDestination = scenario.keyServersDestination || scenario.switchFormat;
	f.placement.logOp("mode",
	                  format(",\"persist\":%s,\"keyServers\":%s",
	                         persist ? "true" : "false",
	                         f.placement.keyServersDestination ? "true" : "false"));
	co_await delay(30.0);

	std::vector<UID> excluded;
	int held = 0;
	for (int k = 0; k < numExcluded; k++) {
		const StorageServerInterface& ssi = f.servers[(static_cast<int64_t>(k) * numServers) / numExcluded];
		excluded.push_back(ssi.id());
		f.placement.markExcluded(ssi.id());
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
	for (int r = 0; r <= restarts; r++) {
		const int target = r < restarts ? held * (r + 1) / (restarts + 1) : held;
		while (f.placement.moves < target && now() - drainStart < 20000.0) {
			co_await delay(1.0);
		}
		if (r == restarts || stillOnExcluded() == 0) {
			break;
		}
		const int movesBefore = f.placement.moves;
		const size_t persistedAtKill = f.placement.records.size() + f.placement.inflightDestination.size();
		const uint64_t rssBefore = getResidentMemoryUsage();
		std::vector<MemoryStage> restartStages;
		const bool traceMemory = verbose && getenv("DD_FULL_HARNESS_MEMORY");
		if (traceMemory) {
			restartStages.push_back(takeMemoryStage("before the kill"));
		}
		co_await f.stopDD();
		if (traceMemory) {
			restartStages.push_back(takeMemoryStage("after the kill"));
		}
		const uint64_t rssStopped = getResidentMemoryUsage();
		int markedCancelled = 0;
		if (persist && scenario.cancelledShare > 0) {
			for (auto& [id, pm] : f.placement.records) {
				if (deterministicRandom()->random01() < scenario.cancelledShare) {
					pm.phase = DataMoveMetaData::Deleting;
					markedCancelled++;
				}
			}
		}
		if (persist && scenario.excludeDestinationAfterKill) {
			for (auto const& [id, pm] : f.placement.records) {
				auto fresh = std::find_if(pm.dest.begin(), pm.dest.end(), [&](UID id) {
					return std::find(excluded.begin(), excluded.end(), id) == excluded.end();
				});
				if (fresh != pm.dest.end()) {
					excluded.push_back(*fresh);
					f.placement.markExcluded(*fresh);
					break;
				}
			}
		}
		const double restartAt = now();
		const double restartWall = timer();
		if (scenario.switchFormat) {
			f.placement.persistMoves = !f.placement.persistMoves;
		}
		if (traceMemory) {
			memoryStages = &restartStages;
		}
		co_await f.startDD(excluded, /*resume=*/persist || scenario.keyServersDestination || scenario.switchFormat);
		memoryStages = nullptr;
		while (f.placement.moves == movesBefore && now() - restartAt < 3600.0) {
			co_await delay(0.5);
		}
		if (traceMemory) {
			restartStages.push_back(takeMemoryStage("first move done"));
		}
		const uint64_t rssResumed = getResidentMemoryUsage();
		if (verbose) {
			std::cout << "  restart " << r + 1 << " at " << movesBefore << " of " << held << " moves, "
			          << persistedAtKill << " persisted (" << markedCancelled << " cancelled, " << excluded.size()
			          << " servers excluded): first move " << now() - restartAt << " sim s (" << timer() - restartWall
			          << " s wall) after the new start; resident " << rssBefore / 1000000 << " MB before, "
			          << rssStopped / 1000000 << " MB after the kill, " << rssResumed / 1000000 << " MB after resuming"
			          << std::endl;
			if (traceMemory) {
				printStageDeltas(restartStages);
			}
		}
		ASSERT_GT(f.placement.moves, movesBefore);
	}
	while (stillOnExcluded() > 0 && now() - drainStart < 20000.0) {
		co_await delay(1.0);
	}
	ASSERT_EQ(stillOnExcluded(), 0);
	co_await delay(60.0);

	int starts = 0;
	for (auto const& [shard, count] : f.placement.movesStarted) {
		starts += count;
	}
	if (verbose) {
		std::cout << numServers << " servers, " << numShards << " shards, " << numExcluded << " excluded, " << restarts
		          << " restart(s)" << (withTracker ? ", real shard tracker" : "") << ": drained " << held
		          << " shards in " << now() - drainStart << " simulated s, wall " << timer() - wallStart << " s; "
		          << f.placement.moves << " moves completed, " << starts - f.placement.moves
		          << " started and abandoned, " << f.placement.resumedMoves << " resumed from a persisted record, "
		          << f.placement.anonymousCleanups << " original-format destinations cleared by an encoded move"
		          << std::endl;
	}
	int movedTwice = 0, movedAgainAfterExcluded = 0;
	for (auto const& [shard, count] : f.placement.completions) {
		if (count > 1) {
			(f.placement.landedOnExcluded.count(shard) ? movedAgainAfterExcluded : movedTwice)++;
		}
	}
	if (verbose) {
		std::cout << "  " << f.placement.cleanedUpMoves << " persisted moves cancelled and cleaned up, " << movedTwice
		          << " shards moved more than once, " << movedAgainAfterExcluded
		          << " more because the first move landed on an excluded server" << std::endl;
	}
	const bool merging = scenario.smallPeriod > 0;
	if (merging) {
		// Merge moves are moves too, and a restart repeats merges whose result the keyServers entries do not show.
		ASSERT_GE(f.placement.moves, held);
	} else if (scenario.excludeDestinationAfterKill) {
		// The resumed move may land on a server excluded in the meantime; that shard moves again.
		ASSERT_GE(f.placement.moves, held);
	} else {
		// A shard moves off an excluded server once; a move killed with the distributor is redone, never completed
		// twice.
		const int landedAndMoved = movedAgainAfterExcluded;
		if (f.placement.moves != held + landedAndMoved || movedTwice != 0) {
			std::cout << "  UNEXPECTED: persist=" << persist
			          << " keyServersDestination=" << scenario.keyServersDestination
			          << " switchFormat=" << scenario.switchFormat << " tracker=" << withTracker
			          << " moves=" << f.placement.moves << " held=" << held << " movedTwice=" << movedTwice
			          << " started=" << starts << std::endl;
			int shown = 0;
			for (auto const& [shard, count] : f.placement.completions) {
				if (shown < 8 && (count > 1 || f.placement.owners[shard].empty())) {
					std::cout << "    shard " << shard << " completions " << count << std::endl;
					shown++;
				}
			}
			if (getenv("DD_FULL_HARNESS_KEEP_TRACE")) {
				flushTraceFileVoid();
				co_await Future<Void>(Never());
			}
		}
		ASSERT_EQ(f.placement.moves, held + landedAndMoved);
		ASSERT_EQ(movedTwice, 0);
	}
	ASSERT_GE(starts, held);
	if (merging) {
		int shardsInMerges = 0;
		for (auto const& [shards, count] : f.placement.mergeMoves) {
			shardsInMerges += shards * count;
		}
		int trackedRanges = 0, inconsistent = 0;
		for (auto it = f.trackedShards.ranges().begin(); it != f.trackedShards.ranges().end(); ++it) {
			trackedRanges++;
			auto [first, last] = f.placement.shardsIn(it.range());
			bool running = false;
			for (int i = first; i < last; i++) {
				running = running || f.placement.runningOnShard.count(i);
				if (f.placement.owners[i] != f.placement.owners[first]) {
					inconsistent += !running;
					break;
				}
			}
		}
		if (verbose) {
			std::cout << "  merges: " << f.placement.mergeMoves.size() << " distinct sizes, " << shardsInMerges
			          << " shards moved as part of a multi-shard move; tracker holds " << trackedRanges
			          << " ranges for " << numShards << " shards, " << inconsistent
			          << " of them spanning shards on different teams with no move running" << std::endl;
		}
		ASSERT(!f.placement.mergeMoves.empty());
		ASSERT_EQ(inconsistent, 0);
	}
	// No data move record is left behind, apart from those of moves still running when the drain is declared done: the
	// team collection keeps sending relocations for healthy teams.
	int orphans = 0;
	for (auto const& [id, pm] : f.placement.records) {
		if (f.placement.liveMoves.count(id)) {
			continue;
		}
		if (orphans++ < 5 && verbose) {
			const int shard = pm.shard;
			auto moveStarts = f.placement.movesStarted.find(shard);
			auto done = f.placement.completions.find(shard);
			std::cout << "  record left: shard " << shard << " move " << id.shortString() << " phase " << pm.phase
			          << " dest " << describe(pm.dest) << " owners " << describe(f.placement.owners[shard])
			          << " starts " << (moveStarts == f.placement.movesStarted.end() ? 0 : moveStarts->second)
			          << " completions " << (done == f.placement.completions.end() ? 0 : done->second) << std::endl;
		}
	}
	if (verbose) {
		std::cout << "  " << f.placement.records.size() << " records, " << f.placement.liveMoves.size()
		          << " moves running, " << orphans << " records of no running move" << std::endl;
	}
	ASSERT_EQ(orphans, 0);
	int orphanDestinations = 0;
	for (auto const& [shard, dest] : f.placement.inflightDestination) {
		orphanDestinations += f.placement.runningOnShard.count(shard) == 0;
	}
	if (verbose) {
		std::cout << "  " << f.placement.inflightDestination.size() << " destinations left in keyServers, "
		          << orphanDestinations << " of a move that is not running" << std::endl;
	}
	ASSERT_EQ(orphanDestinations, 0);

	std::map<ddstate::ConditionType, int> conditions =
	    ddstate::countByType(ddstate::evaluate(f.snapshot(excluded), /*expectedTeamSize=*/3));
	for (ddstate::ConditionType bad : { ddstate::ConditionType::NoSource,
	                                    ddstate::ConditionType::UnknownServer,
	                                    ddstate::ConditionType::UnderReplicated,
	                                    ddstate::ConditionType::OnExcludedServer,
	                                    ddstate::ConditionType::ExcludedDestination }) {
		ASSERT_EQ(conditions.count(bad), 0);
	}
	for (const auto& team : f.placement.owners) {
		ASSERT(std::set<UID>(team.begin(), team.end()).size() == 3);
	}
	co_await f.shutdown();
}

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

// The real shard tracker joins: it sizes every shard through the fake storage servers' answers and serves the queue's
// and the team collection's metrics requests. At a size inside its thresholds it must ask for no moves of its own, so
// the drain moves exactly the shards that were on the excluded server.
// The wiggler marks the server it is draining WIGGLING and waits for the server to leave the server list. An operator
// exclusion on the same address and port replaces that status, and removing the exclusion again sets it to NONE, which
// leaves the wiggler waiting on a server that nothing drains. With DD_WIGGLE_RESTORE_AFTER_INCLUDE the status goes back
// to WIGGLING while the wiggler is still armed on the server. An exclusion by address alone is a different entry and does
// not touch the wiggler's.
TEST_CASE("/DataDistribution/FullHarness/WiggleStatusAfterExclusionRemoved") {
	DrainFixture f(12, 60);
	co_await delay(15.0);
	ServerKnobs* knobs = const_cast<ServerKnobs*>(SERVER_KNOBS);
	for (bool restore : { false, true }) {
		knobs->DD_WIGGLE_RESTORE_AFTER_INCLUDE = restore;
		const StorageServerInterface& ssi = f.servers[restore ? 1 : 0];
		const AddressExclusion address(ssi.address().ip, ssi.address().port);
		Future<Void> armed = f.tc->wiggle(ssi.id());
		ASSERT(!armed.isReady());
		ASSERT_EQ(f.tc->statusOf(address), 1);
		f.tc->applyExclusions({ address });
		ASSERT_EQ(f.tc->statusOf(address), 2);
		f.tc->applyExclusions({});
		std::cout << "restore=" << restore << ": status after the exclusion is removed: " << f.tc->statusOf(address)
		          << "\n";
		ASSERT_EQ(f.tc->statusOf(address), restore ? 1 : 0);
		// A pause or a finish includes the wiggled servers again; after that a removed exclusion must not bring WIGGLING back.
		f.tc->includeWiggled();
		ASSERT_EQ(f.tc->statusOf(address), 0);
		f.tc->applyExclusions({ address });
		f.tc->applyExclusions({});
		ASSERT_EQ(f.tc->statusOf(address), 0);
	}
	knobs->DD_WIGGLE_RESTORE_AFTER_INCLUDE = false;

	const StorageServerInterface& other = f.servers[2];
	const AddressExclusion address(other.address().ip, other.address().port);
	const AddressExclusion ipOnly(other.address().ip);
	Future<Void> armed = f.tc->wiggle(other.id());
	ASSERT_EQ(f.tc->statusOf(address), 1);
	f.tc->applyExclusions({ ipOnly });
	ASSERT_EQ(f.tc->statusOf(address), 1);
	f.tc->applyExclusions({});
	ASSERT_EQ(f.tc->statusOf(address), 1);
	f.tc->includeWiggled();
	co_await f.shutdown();
}

TEST_CASE("/DataDistribution/FullHarness/DrainExcludedServerWithTracker") {
	DrainFixture f(12, 60, /*withTracker=*/true);
	co_await delay(30.0);
	const UID excluded = f.servers[0].id();
	const int held = f.placement.shardsOn(excluded);
	ASSERT(held > 0);
	ASSERT_EQ(f.placement.moves, 0);
	ASSERT(!f.trackerRunning.isReady());

	const NetworkAddress address = f.servers[0].address();
	f.tc->setExcluded(AddressExclusion(address.ip, address.port));
	const double drainStart = now();
	while (f.placement.shardsOn(excluded) > 0 && now() - drainStart < 900.0) {
		co_await delay(1.0);
	}
	ASSERT_EQ(f.placement.shardsOn(excluded), 0);
	// Give a stray merge or split time to show up before counting.
	co_await delay(60.0);
	ASSERT_EQ(f.placement.moves, held);
	ASSERT(!f.trackerRunning.isReady());

	std::map<ddstate::ConditionType, int> conditions =
	    ddstate::countByType(ddstate::evaluate(f.snapshot({ excluded }), /*expectedTeamSize=*/3));
	for (ddstate::ConditionType bad : { ddstate::ConditionType::NoSource,
	                                    ddstate::ConditionType::UnknownServer,
	                                    ddstate::ConditionType::UnderReplicated,
	                                    ddstate::ConditionType::OnExcludedServer,
	                                    ddstate::ConditionType::ExcludedDestination }) {
		ASSERT_EQ(conditions.count(bad), 0);
	}
	co_await f.shutdown();
}

// The same drain at the sizes a real exclusion has, with the same invariants. Set DD_FULL_HARNESS_SCALE=1 to run it;
// DD_FULL_HARNESS_SERVERS, _SHARDS and _EXCLUDE choose the size, _TRACKER=1 adds the real shard tracker, _PER_MACHINE
// sets servers per machine (default 100 servers, 1500 shards, 1 excluded server). Excluded servers are spread evenly so
// that no team loses more than one replica. With hundreds of machines a seed can abort on a trace buffer overflow: the
// team collection's simulation-only branch that builds every possible machine team is drawn 10% of the time.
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
	const bool withTracker = envInt("DD_FULL_HARNESS_TRACKER", 0) != 0;
	const int perMachine = envInt("DD_FULL_HARNESS_PER_MACHINE", 1);

	const double wallStart = timer();
	std::vector<MemoryStage> stages;
	if (getenv("DD_FULL_HARNESS_MEMORY")) {
		memoryStages = &stages;
	}
	DrainFixture f(numServers, numShards, withTracker, perMachine);
	memoryStages = nullptr;
	co_await delay(30.0);
	if (!stages.empty()) {
		stages.push_back(
		    takeMemoryStage(std::string("team collection, queue") + (withTracker ? ", tracker" : "") + " running"));
	}
	const double builtAt = timer() - wallStart;
	std::cout << "fixture built and warmed up: wall " << builtAt << " s, shard size "
	          << f.placement.shardBytes / 1000000 << " MB" << std::endl;

	std::vector<UID> excluded;
	int held = 0;
	for (int k = 0; k < numExcluded; k++) {
		const StorageServerInterface& ssi = f.servers[(static_cast<int64_t>(k) * numServers) / numExcluded];
		excluded.push_back(ssi.id());
		held += f.placement.shardsOn(ssi.id());
		f.tc->setExcluded(AddressExclusion(ssi.address().ip, ssi.address().port));
	}
	std::set<int> heldShards;
	for (int i = 0; i < f.placement.numShards(); i++) {
		for (UID id : excluded) {
			if (std::find(f.placement.owners[i].begin(), f.placement.owners[i].end(), id) !=
			    f.placement.owners[i].end()) {
				heldShards.insert(i);
				break;
			}
		}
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
	double lastReport = drainStart;
	while (stillOnExcluded() > 0 && now() - drainStart < 20000.0) {
		co_await delay(1.0);
		if (now() - lastReport >= 20.0) {
			lastReport = now();
			std::cout << "  +" << now() - drainStart << " sim s, wall " << timer() - drainWallStart << " s: moves "
			          << f.placement.moves << " of " << held << ", still on excluded " << stillOnExcluded()
			          << std::endl;
		}
	}
	std::cout << numServers << " servers, " << numShards << " shards, " << numExcluded << " excluded, " << perMachine
	          << " per machine" << (withTracker ? ", real shard tracker" : "") << ": drained " << held << " shards in "
	          << now() - drainStart << " simulated s with " << f.placement.moves
	          << " moves; wall clock: team collection ready after " << builtAt << " s, drain "
	          << timer() - drainWallStart << " s\n";
	if (stillOnExcluded() > 0 && getenv("DD_FULL_HARNESS_KEEP_TRACE")) {
		// The runner erases its run directory on exit; park so the trace can be read.
		flushTraceFileVoid();
		co_await Future<Void>(Never());
	}
	ASSERT_EQ(stillOnExcluded(), 0);
	{
		// Which shards the moves were for.
		int heldOnce = 0, heldMore = 0, otherShards = 0, otherMoves = 0;
		std::vector<int> examples;
		for (auto const& [shard, count] : f.placement.completions) {
			if (heldShards.count(shard)) {
				(count == 1 ? heldOnce : heldMore)++;
			} else {
				otherShards++;
				otherMoves += count;
				if (examples.size() < 5) {
					examples.push_back(shard);
				}
			}
		}
		std::cout << "  moves by shard: " << heldOnce << " shards on an excluded server moved once, " << heldMore
		          << " more than once; " << otherShards << " shards not on an excluded server moved (" << otherMoves
		          << " moves)" << std::endl;
		for (int shard : examples) {
			std::cout << "    shard " << shard << " owners now " << describe(f.placement.owners[shard]) << " starts "
			          << f.placement.movesStarted[shard] << std::endl;
		}
		if (otherShards > 0 && getenv("DD_FULL_HARNESS_KEEP_TRACE")) {
			flushTraceFileVoid();
			co_await Future<Void>(Never());
		}
	}
	if (!stages.empty()) {
		co_await delay(60.0);
		stages.push_back(takeMemoryStage("after drain"));
		for (size_t i = 1; i < stages.size(); i++) {
			const double deltaBytes =
			    static_cast<double>(stages[i].resident) - static_cast<double>(stages[i - 1].resident);
			std::cout << "  memory: " << stages[i].name << ": " << stages[i].resident / 1000000 << " MB, +"
			          << deltaBytes / 1000000 << " MB, " << deltaBytes / numShards << " B/shard" << std::endl;
			double fastBytes = 0;
			for (size_t c = 0; c < stages[i].fastAllocatorInUse.size(); c++) {
				const double d = static_cast<double>(stages[i].fastAllocatorInUse[c].second -
				                                     stages[i - 1].fastAllocatorInUse[c].second);
				fastBytes += d;
				if (std::abs(d) >= 1e6) {
					std::cout << "    fast allocator " << stages[i].fastAllocatorInUse[c].first
					          << " B class: " << d / numShards << " B/shard\n";
				}
			}
			std::cout << "    fast allocator total " << fastBytes / numShards << " B/shard, other (malloc, stacks) "
			          << (deltaBytes - fastBytes) / numShards << " B/shard; allocations above 256 B: "
			          << static_cast<double>(stages[i].liveLargeObjects - stages[i - 1].liveLargeObjects) / numShards
			          << " per shard, "
			          << static_cast<double>(stages[i].liveLargeBytes - stages[i - 1].liveLargeBytes) / numShards
			          << " B/shard" << std::endl;
		}
	}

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

// Killing the distributor mid-drain loses nothing and moves no shard twice, with and without the real shard tracker.
TEST_CASE("/DataDistribution/FullHarness/RestartMidDrain") {
	for (bool persist : { false, true }) {
		for (bool withTracker : { false, true }) {
			RestartScenario scenario;
			scenario.restarts = 2;
			scenario.persist = persist;
			co_await drainWithRestarts(12, 60, 1, 1, withTracker, scenario);
		}
	}
	// The original format, which almost every cluster runs.
	for (bool withTracker : { false, true }) {
		RestartScenario scenario;
		scenario.restarts = 2;
		scenario.keyServersDestination = true;
		co_await drainWithRestarts(12, 60, 1, 1, withTracker, scenario);
	}
}

// The shard location format changes while moves are in flight, in both directions and back: moves written by the old
// format are cleared or cancelled by the new one, none is lost, none is done twice, and no record or destination is
// left.
TEST_CASE("/DataDistribution/FullHarness/RestartMidDrainFormatSwitch") {
	for (bool startEncoded : { false, true }) {
		for (bool withTracker : { false, true }) {
			RestartScenario scenario;
			scenario.restarts = 2;
			scenario.persist = startEncoded;
			scenario.switchFormat = true;
			co_await drainWithRestarts(12, 60, 1, 1, withTracker, scenario);
		}
	}
}

// The tracker merges runs of tiny shards: multi-shard moves, with a persisted record covering several shards, killed in
// flight and resumed, in both formats.
TEST_CASE("/DataDistribution/FullHarness/RestartMidDrainWithMerges") {
	for (bool persist : { false, true }) {
		RestartScenario scenario;
		scenario.restarts = 2;
		scenario.persist = persist;
		scenario.keyServersDestination = !persist;
		scenario.smallPeriod = 10;
		scenario.smallRun = 4;
		scenario.verbose = getenv("DD_FULL_HARNESS_VERBOSE") != nullptr;
		co_await drainWithRestarts(12, 300, 1, 1, /*withTracker=*/true, scenario);
	}
}

// The same with shard sizes tracked from the sweep: the tracker still merges the tiny shards, from sizes it reads
// periodically, and the restarts and persisted multi-shard moves behave the same.
TEST_CASE("/DataDistribution/FullHarness/RestartMidDrainWithMergesFromSweep") {
	setenv("DD_FULL_HARNESS_TABLE", "1", 1);
	setenv("DD_FULL_HARNESS_SWEEP_INTERVAL", "0.5", 1);
	for (bool persist : { false, true }) {
		RestartScenario scenario;
		scenario.restarts = 2;
		scenario.persist = persist;
		scenario.keyServersDestination = !persist;
		scenario.smallPeriod = 10;
		scenario.smallRun = 4;
		co_await drainWithRestarts(12, 300, 1, 1, /*withTracker=*/true, scenario);
	}
	unsetenv("DD_FULL_HARNESS_TABLE");
	unsetenv("DD_FULL_HARNESS_SWEEP_INTERVAL");
}

// Records the dead distributor had marked cancelled are cleaned up and their shards moved by the exclusion path; a
// record whose destination was excluded while the distributor was down is still resumed, and that shard moves again.
TEST_CASE("/DataDistribution/FullHarness/RestartMidDrainPersistedEdgeCases") {
	for (bool withTracker : { false, true }) {
		RestartScenario scenario;
		scenario.restarts = 2;
		scenario.persist = true;
		scenario.cancelledShare = 0.5;
		co_await drainWithRestarts(12, 60, 1, 1, withTracker, scenario);
		scenario.cancelledShare = 1.0;
		co_await drainWithRestarts(12, 60, 1, 1, withTracker, scenario);
		scenario.cancelledShare = 0;
		scenario.excludeDestinationAfterKill = true;
		co_await drainWithRestarts(12, 60, 1, 1, withTracker, scenario);
	}
}

// The shard tracker alone, with two usable regions and shards that have a team in one: each shard is asked for exactly
// one populate-region relocation, from a per-shard actor or from the sweep.
Future<std::set<Key>> populateRegionRequests(int numShards, bool sweep) {
	auto* knobs = const_cast<ServerKnobs*>(SERVER_KNOBS);
	const bool savedSweep = knobs->DD_USABLE_REGION_SWEEP;
	knobs->DD_USABLE_REGION_SWEEP = sweep;

	Placement placement;
	placement.shardBytes = untouchedShardBytes(numShards);
	placement.bounds.push_back(allKeys.begin);
	for (int i = 1; i < numShards; i++) {
		placement.bounds.push_back(Key(format("k%08d", i)));
	}
	placement.bounds.push_back(allKeys.end);
	const std::vector<UID> team = { UID(1, 0), UID(2, 0), UID(3, 0) };
	for (int i = 0; i < numShards; i++) {
		placement.owners.push_back(team);
	}

	const UID ddId(3, 3);
	Database database = DatabaseContext::create(
	    makeReference<AsyncVar<ClientDBInfo>>(), Never(), LocalityData(), EnableLocalityLoadBalance::False);
	auto txn = makeReference<PlacementTxn>(database, &placement);
	Reference<InitialDataDistribution> init = makeReference<InitialDataDistribution>();
	init->mode = 1;
	auto shardsAffected = makeReference<ShardsAffectedByTeamFailure>();
	for (int i = 0; i < numShards; i++) {
		DDShardInfo info(placement.bounds[i]);
		info.primarySrc = team;
		init->shards.push_back(info);
		shardsAffected->defineShard(placement.range(i));
		shardsAffected->moveShard(placement.range(i), { ShardsAffectedByTeamFailure::Team(team, true) });
		shardsAffected->finishMove(placement.range(i));
	}
	init->shards.push_back(DDShardInfo(allKeys.end));
	init->primaryTeams.insert(team);

	PromiseStream<RelocateShard> relocations;
	FutureStream<RelocateShard> relocationsIn = relocations.getFuture();
	PromiseStream<GetMetricsRequest> shardMetrics;
	PromiseStream<GetTopKMetricsRequest> topKMetrics;
	PromiseStream<Promise<int64_t>> averageShardBytes;
	PromiseStream<GetMetricsListRequest> shardMetricsList;
	PromiseStream<RebalanceStorageQueueRequest> triggerStorageQueueRebalance;
	PromiseStream<BulkLoadShardRequest> triggerShardBulkLoading;
	Promise<Void> trackerReady;
	KeyRangeMap<ShardTrackedData> trackedShards;
	bool trackerCancelled = false;
	auto zeroHealthyTeams = makeReference<AsyncVar<bool>>(false);
	Reference<IDDShardTracker> tracker = makeDDShardTracker(
	    DataDistributionTrackerInitParams{ .db = txn,
	                                       .distributorId = ddId,
	                                       .readyToStart = trackerReady,
	                                       .output = relocations,
	                                       .shardsAffectedByTeamFailure = shardsAffected,
	                                       .physicalShardCollection = makeReference<PhysicalShardCollection>(txn),
	                                       .bulkLoadTaskCollection = makeReference<BulkLoadTaskCollection>(ddId),
	                                       .anyZeroHealthyTeams = zeroHealthyTeams,
	                                       .shards = &trackedShards,
	                                       .trackerCancelled = &trackerCancelled,
	                                       .usableRegions = 2,
	                                       .shardEncodeLocationMetadata = true });
	Future<Void> running = tracker->run(init,
	                                    shardMetrics.getFuture(),
	                                    topKMetrics.getFuture(),
	                                    shardMetricsList.getFuture(),
	                                    averageShardBytes.getFuture(),
	                                    triggerStorageQueueRebalance.getFuture(),
	                                    triggerShardBulkLoading.getFuture());

	std::set<Key> asked;
	int requests = 0;
	// Every shard is checked within shards / rate seconds, plus a margin.
	const double deadline = now() + numShards / SERVER_KNOBS->DD_SHARD_USABLE_REGION_CHECK_RATE + 60.0;
	while (now() < deadline) {
		while (relocationsIn.isReady()) {
			RelocateShard rs = relocationsIn.pop();
			if (rs.moveReason == DataMovementReason::POPULATE_REGION) {
				asked.insert(rs.keys.begin);
				requests++;
			}
		}
		co_await delay(1.0);
	}
	running.cancel();
	co_await delay(2.0);
	knobs->DD_USABLE_REGION_SWEEP = savedSweep;
	ASSERT_EQ(requests, static_cast<int>(asked.size()));
	co_return asked;
}

TEST_CASE("/DataDistribution/FullHarness/UsableRegionSweep") {
	const int numShards = 150;
	std::set<Key> perShard = co_await populateRegionRequests(numShards, /*sweep=*/false);
	std::set<Key> swept = co_await populateRegionRequests(numShards, /*sweep=*/true);
	ASSERT_EQ(static_cast<int>(perShard.size()), numShards);
	ASSERT(swept == perShard);
}

// Sizes the sweep cannot read are not made up: those shards stay without a size, so nothing is split or merged on a
// guess, the retries back off, and once the reads work every shard has its real size.
TEST_CASE("/DataDistribution/FullHarness/SweepUnreadableShards") {
	const int numShards = 20;
	const int readable = 10;
	auto* knobs = const_cast<ServerKnobs*>(SERVER_KNOBS);
	const bool savedTable = knobs->DD_TRACK_METRICS_TABLE;
	const bool savedPhysical = knobs->ENABLE_DD_PHYSICAL_SHARD;
	knobs->DD_TRACK_METRICS_TABLE = true;
	knobs->ENABLE_DD_PHYSICAL_SHARD = false;

	Placement placement;
	placement.shardBytes = untouchedShardBytes(numShards);
	placement.unreadableFrom = readable;
	placement.bounds.push_back(allKeys.begin);
	for (int i = 1; i < numShards; i++) {
		placement.bounds.push_back(Key(format("k%08d", i)));
	}
	placement.bounds.push_back(allKeys.end);
	const std::vector<UID> team = { UID(1, 0), UID(2, 0), UID(3, 0) };
	for (int i = 0; i < numShards; i++) {
		placement.owners.push_back(team);
	}

	const UID ddId(3, 3);
	Database database = DatabaseContext::create(
	    makeReference<AsyncVar<ClientDBInfo>>(), Never(), LocalityData(), EnableLocalityLoadBalance::False);
	auto txn = makeReference<PlacementTxn>(database, &placement);
	Reference<InitialDataDistribution> init = makeReference<InitialDataDistribution>();
	init->mode = 1;
	auto shardsAffected = makeReference<ShardsAffectedByTeamFailure>();
	for (int i = 0; i < numShards; i++) {
		DDShardInfo info(placement.bounds[i]);
		info.primarySrc = team;
		init->shards.push_back(info);
		shardsAffected->defineShard(placement.range(i));
		shardsAffected->moveShard(placement.range(i), { ShardsAffectedByTeamFailure::Team(team, true) });
		shardsAffected->finishMove(placement.range(i));
	}
	init->shards.push_back(DDShardInfo(allKeys.end));
	init->primaryTeams.insert(team);

	PromiseStream<RelocateShard> relocations;
	FutureStream<RelocateShard> relocationsIn = relocations.getFuture();
	PromiseStream<GetMetricsRequest> shardMetrics;
	PromiseStream<GetTopKMetricsRequest> topKMetrics;
	PromiseStream<Promise<int64_t>> averageShardBytes;
	PromiseStream<GetMetricsListRequest> shardMetricsList;
	PromiseStream<RebalanceStorageQueueRequest> triggerStorageQueueRebalance;
	PromiseStream<BulkLoadShardRequest> triggerShardBulkLoading;
	Promise<Void> trackerReady;
	KeyRangeMap<ShardTrackedData> trackedShards;
	bool trackerCancelled = false;
	auto zeroHealthyTeams = makeReference<AsyncVar<bool>>(false);
	Reference<IDDShardTracker> tracker = makeDDShardTracker(
	    DataDistributionTrackerInitParams{ .db = txn,
	                                       .distributorId = ddId,
	                                       .readyToStart = trackerReady,
	                                       .output = relocations,
	                                       .shardsAffectedByTeamFailure = shardsAffected,
	                                       .physicalShardCollection = makeReference<PhysicalShardCollection>(txn),
	                                       .bulkLoadTaskCollection = makeReference<BulkLoadTaskCollection>(ddId),
	                                       .anyZeroHealthyTeams = zeroHealthyTeams,
	                                       .shards = &trackedShards,
	                                       .trackerCancelled = &trackerCancelled,
	                                       .usableRegions = 1,
	                                       .shardEncodeLocationMetadata = false });
	Future<Void> running = tracker->run(init,
	                                    shardMetrics.getFuture(),
	                                    topKMetrics.getFuture(),
	                                    shardMetricsList.getFuture(),
	                                    averageShardBytes.getFuture(),
	                                    triggerStorageQueueRebalance.getFuture(),
	                                    triggerShardBulkLoading.getFuture());

	auto sized = [&](int shard) {
		auto const& stats = trackedShards[placement.bounds[shard]].stats;
		return stats.isValid() && stats->get().present();
	};
	auto sizedShards = [&]() {
		int n = 0;
		for (int i = 0; i < numShards; i++) {
			n += sized(i);
		}
		return n;
	};

	co_await delay(60.0);
	ASSERT_EQ(sizedShards(), readable);
	for (int i = 0; i < readable; i++) {
		ASSERT_EQ(trackedShards[placement.bounds[i]].stats->get().get().metrics.bytes, placement.shardBytes);
	}
	ASSERT(!relocationsIn.isReady());
	// One pass per DD_TRACKER_SWEEP_INTERVAL would be 60 passes; backing off doubles the wait up to 30 s.
	ASSERT_LT(placement.batchReads, 12);

	placement.unreadableFrom = std::numeric_limits<int>::max();
	co_await delay(70.0);
	ASSERT_EQ(sizedShards(), numShards);
	for (int i = 0; i < numShards; i++) {
		ASSERT_EQ(trackedShards[placement.bounds[i]].stats->get().get().metrics.bytes, placement.shardBytes);
	}
	ASSERT(!relocationsIn.isReady());

	trackerCancelled = true;
	running.cancel();
	co_await delay(2.0);
	knobs->DD_TRACK_METRICS_TABLE = savedTable;
	knobs->ENABLE_DD_PHYSICAL_SHARD = savedPhysical;
}

// A shard created after the tracker is ready, as by a split, is sized at once and not when the sweep next comes round
// to it (the relocation queue waits for that size before it moves the shard).
TEST_CASE("/DataDistribution/FullHarness/SweepSizesNewShardsAtOnce") {
	const int numShards = 20;
	auto* knobs = const_cast<ServerKnobs*>(SERVER_KNOBS);
	const bool savedTable = knobs->DD_TRACK_METRICS_TABLE;
	const bool savedPhysical = knobs->ENABLE_DD_PHYSICAL_SHARD;
	const double savedInterval = knobs->DD_TRACKER_SWEEP_INTERVAL;
	knobs->DD_TRACKER_SWEEP_INTERVAL = 1000.0;
	knobs->DD_TRACK_METRICS_TABLE = true;
	knobs->ENABLE_DD_PHYSICAL_SHARD = false;

	Placement placement;
	placement.shardBytes = untouchedShardBytes(numShards);
	placement.bounds.push_back(allKeys.begin);
	for (int i = 1; i < numShards; i++) {
		placement.bounds.push_back(Key(format("k%08d", i)));
	}
	placement.bounds.push_back(allKeys.end);
	const std::vector<UID> team = { UID(1, 0), UID(2, 0), UID(3, 0) };
	for (int i = 0; i < numShards; i++) {
		placement.owners.push_back(team);
	}

	const UID ddId(3, 3);
	Database database = DatabaseContext::create(
	    makeReference<AsyncVar<ClientDBInfo>>(), Never(), LocalityData(), EnableLocalityLoadBalance::False);
	auto txn = makeReference<PlacementTxn>(database, &placement);
	Reference<InitialDataDistribution> init = makeReference<InitialDataDistribution>();
	init->mode = 1;
	auto shardsAffected = makeReference<ShardsAffectedByTeamFailure>();
	for (int i = 0; i < numShards; i++) {
		DDShardInfo info(placement.bounds[i]);
		info.primarySrc = team;
		init->shards.push_back(info);
		shardsAffected->defineShard(placement.range(i));
		shardsAffected->moveShard(placement.range(i), { ShardsAffectedByTeamFailure::Team(team, true) });
		shardsAffected->finishMove(placement.range(i));
	}
	init->shards.push_back(DDShardInfo(allKeys.end));
	init->primaryTeams.insert(team);

	PromiseStream<RelocateShard> relocations;
	FutureStream<RelocateShard> relocationsIn = relocations.getFuture();
	PromiseStream<GetMetricsRequest> shardMetrics;
	PromiseStream<GetTopKMetricsRequest> topKMetrics;
	PromiseStream<Promise<int64_t>> averageShardBytes;
	PromiseStream<GetMetricsListRequest> shardMetricsList;
	PromiseStream<RebalanceStorageQueueRequest> triggerStorageQueueRebalance;
	PromiseStream<BulkLoadShardRequest> triggerShardBulkLoading;
	Promise<Void> trackerReady;
	KeyRangeMap<ShardTrackedData> trackedShards;
	bool trackerCancelled = false;
	auto zeroHealthyTeams = makeReference<AsyncVar<bool>>(false);
	Reference<IDDShardTracker> tracker = makeDDShardTracker(
	    DataDistributionTrackerInitParams{ .db = txn,
	                                       .distributorId = ddId,
	                                       .readyToStart = trackerReady,
	                                       .output = relocations,
	                                       .shardsAffectedByTeamFailure = shardsAffected,
	                                       .physicalShardCollection = makeReference<PhysicalShardCollection>(txn),
	                                       .bulkLoadTaskCollection = makeReference<BulkLoadTaskCollection>(ddId),
	                                       .anyZeroHealthyTeams = zeroHealthyTeams,
	                                       .shards = &trackedShards,
	                                       .trackerCancelled = &trackerCancelled,
	                                       .usableRegions = 1,
	                                       .shardEncodeLocationMetadata = false });
	Future<Void> running = tracker->run(init,
	                                    shardMetrics.getFuture(),
	                                    topKMetrics.getFuture(),
	                                    shardMetricsList.getFuture(),
	                                    averageShardBytes.getFuture(),
	                                    triggerStorageQueueRebalance.getFuture(),
	                                    triggerShardBulkLoading.getFuture());

	auto sized = [&](int shard) {
		auto const& stats = trackedShards[placement.bounds[shard]].stats;
		return stats.isValid() && stats->get().present();
	};
	auto sizedShards = [&]() {
		int n = 0;
		for (int i = 0; i < numShards; i++) {
			n += sized(i);
		}
		return n;
	};

	co_await delay(30.0);
	ASSERT_EQ(sizedShards(), numShards);

	// Replace a shard's tracking as a split does, with the sweep not due for 1000 s.
	const int created = 7;
	trackedShards[placement.bounds[created]].stats->set(Optional<ShardMetrics>());
	shardsAffected->restartShardTracker.send(placement.range(created));
	co_await delay(1.0);
	ASSERT(sized(created));
	ASSERT_EQ(trackedShards[placement.bounds[created]].stats->get().get().metrics.bytes, placement.shardBytes);
	ASSERT(!relocationsIn.isReady());

	trackerCancelled = true;
	running.cancel();
	co_await delay(2.0);
	knobs->DD_TRACK_METRICS_TABLE = savedTable;
	knobs->ENABLE_DD_PHYSICAL_SHARD = savedPhysical;
	knobs->DD_TRACKER_SWEEP_INTERVAL = savedInterval;
}

// The shard tracker alone over `numShards` shards on one team, sized by the fake storage side of PlacementTxn.
struct TrackerAlone {
	Placement placement;
	Reference<PlacementTxn> txn;
	Reference<ShardsAffectedByTeamFailure> shardsAffected = makeReference<ShardsAffectedByTeamFailure>();
	PromiseStream<RelocateShard> relocations;
	FutureStream<RelocateShard> relocationsIn = relocations.getFuture();
	PromiseStream<GetMetricsRequest> shardMetrics;
	PromiseStream<GetTopKMetricsRequest> topKMetrics;
	PromiseStream<Promise<int64_t>> averageShardBytes;
	PromiseStream<GetMetricsListRequest> shardMetricsList;
	PromiseStream<RebalanceStorageQueueRequest> triggerStorageQueueRebalance;
	PromiseStream<BulkLoadShardRequest> triggerShardBulkLoading;
	Promise<Void> trackerReady;
	KeyRangeMap<ShardTrackedData> trackedShards;
	bool trackerCancelled = false;
	Reference<AsyncVar<bool>> zeroHealthyTeams = makeReference<AsyncVar<bool>>(false);
	Reference<IDDShardTracker> tracker;
	Future<Void> running;
	int numShards;

	explicit TrackerAlone(int numShards) : numShards(numShards) {
		placement.shardBytes = untouchedShardBytes(numShards);
		placement.bounds.push_back(allKeys.begin);
		for (int i = 1; i < numShards; i++) {
			placement.bounds.push_back(Key(format("k%08d", i)));
		}
		placement.bounds.push_back(allKeys.end);
		const std::vector<UID> team = { UID(1, 0), UID(2, 0), UID(3, 0) };
		for (int i = 0; i < numShards; i++) {
			placement.owners.push_back(team);
		}
		const UID ddId(3, 3);
		Database database = DatabaseContext::create(
		    makeReference<AsyncVar<ClientDBInfo>>(), Never(), LocalityData(), EnableLocalityLoadBalance::False);
		txn = makeReference<PlacementTxn>(database, &placement);
		Reference<InitialDataDistribution> init = makeReference<InitialDataDistribution>();
		init->mode = 1;
		for (int i = 0; i < numShards; i++) {
			DDShardInfo info(placement.bounds[i]);
			info.primarySrc = team;
			init->shards.push_back(info);
			shardsAffected->defineShard(placement.range(i));
			shardsAffected->moveShard(placement.range(i), { ShardsAffectedByTeamFailure::Team(team, true) });
			shardsAffected->finishMove(placement.range(i));
		}
		init->shards.push_back(DDShardInfo(allKeys.end));
		init->primaryTeams.insert(team);
		tracker = makeDDShardTracker(
		    DataDistributionTrackerInitParams{ .db = txn,
		                                       .distributorId = ddId,
		                                       .readyToStart = trackerReady,
		                                       .output = relocations,
		                                       .shardsAffectedByTeamFailure = shardsAffected,
		                                       .physicalShardCollection = makeReference<PhysicalShardCollection>(txn),
		                                       .bulkLoadTaskCollection = makeReference<BulkLoadTaskCollection>(ddId),
		                                       .anyZeroHealthyTeams = zeroHealthyTeams,
		                                       .shards = &trackedShards,
		                                       .trackerCancelled = &trackerCancelled,
		                                       .usableRegions = 1,
		                                       .shardEncodeLocationMetadata = false });
		running = tracker->run(init,
		                       shardMetrics.getFuture(),
		                       topKMetrics.getFuture(),
		                       shardMetricsList.getFuture(),
		                       averageShardBytes.getFuture(),
		                       triggerStorageQueueRebalance.getFuture(),
		                       triggerShardBulkLoading.getFuture());
	}
	bool sized(int shard) {
		auto const& stats = trackedShards[placement.bounds[shard]].stats;
		return stats.isValid() && stats->get().present();
	}
	int64_t sizeOf(int shard) { return trackedShards[placement.bounds[shard]].stats->get().get().metrics.bytes; }
	int sizedShards() {
		int n = 0;
		for (int i = 0; i < numShards; i++) {
			n += sized(i);
		}
		return n;
	}
	int watchesOn(int shard) {
		int n = 0;
		for (auto const& w : placement.watches) {
			n += std::get<0>(w.first) == placement.bounds[shard];
		}
		return n;
	}
	Future<Void> stop() {
		trackerCancelled = true;
		running.cancel();
		return delay(2.0);
	}
};

// The storage side pushes a shard that grows past its maximum size: with the sweep not due for 1000 s, the tracker
// still sees the growth within a second, registrations survive a broken stream (a shard that grew while unwatched is
// answered at registration), and a replaced shard is watched once, under its new registration.
TEST_CASE("/DataDistribution/FullHarness/SizeWatchStream") {
	auto* knobs = const_cast<ServerKnobs*>(SERVER_KNOBS);
	const bool savedTable = knobs->DD_TRACK_METRICS_TABLE, savedUrgent = knobs->DD_TRACKER_URGENT_WATCH;
	const bool savedPhysical = knobs->ENABLE_DD_PHYSICAL_SHARD;
	const double savedInterval = knobs->DD_TRACKER_SWEEP_INTERVAL;
	knobs->DD_TRACK_METRICS_TABLE = true;
	knobs->DD_TRACKER_URGENT_WATCH = true;
	knobs->ENABLE_DD_PHYSICAL_SHARD = false;
	knobs->DD_TRACKER_SWEEP_INTERVAL = 1000.0;

	const int numShards = 50;
	TrackerAlone f(numShards);
	co_await delay(30.0);
	ASSERT_EQ(f.sizedShards(), numShards);
	ASSERT_EQ(static_cast<int>(f.placement.watches.size()), numShards);
	const int64_t grown = 3 * f.placement.shardBytes;

	f.placement.setShardBytes(7, grown);
	co_await delay(1.0);
	ASSERT_EQ(f.sizeOf(7), grown);
	ASSERT_EQ(static_cast<int>(f.placement.watches.size()), numShards - 1); // over its maximum: not watched again

	f.placement.forgetWatches();
	f.placement.setShardBytes(11, grown); // grows while no watch exists, before the DD has noticed
	co_await delay(1.0);
	ASSERT_EQ(static_cast<int>(f.placement.watches.size()), 0);
	f.placement.announceBreak();
	co_await delay(10.0);
	ASSERT_EQ(f.sizeOf(11), grown);
	ASSERT_EQ(static_cast<int>(f.placement.watches.size()), numShards - 2);

	const int64_t dropsBefore = f.placement.watchesDropped;
	f.shardsAffected->restartShardTracker.send(f.placement.range(5));
	co_await delay(3.0);
	ASSERT_EQ(f.watchesOn(5), 1);
	ASSERT_EQ(f.placement.watchesDropped, dropsBefore + 1);
	ASSERT_EQ(static_cast<int>(f.placement.watches.size()), numShards - 2);

	co_await f.stop();
	knobs->DD_TRACK_METRICS_TABLE = savedTable;
	knobs->DD_TRACKER_URGENT_WATCH = savedUrgent;
	knobs->ENABLE_DD_PHYSICAL_SHARD = savedPhysical;
	knobs->DD_TRACKER_SWEEP_INTERVAL = savedInterval;
}

// How long it takes the tracker to see a shard grow, and what it costs in requests, with the sweep alone and with the
// watch stream plus a slow sweep. DD_FULL_HARNESS_WATCH_SHARDS sets the number of shards (default 2000).
Future<Void> measureGrowthDetection(int numShards, bool stream, double sweepInterval) {
	auto* knobs = const_cast<ServerKnobs*>(SERVER_KNOBS);
	const bool savedTable = knobs->DD_TRACK_METRICS_TABLE, savedUrgent = knobs->DD_TRACKER_URGENT_WATCH;
	const bool savedPhysical = knobs->ENABLE_DD_PHYSICAL_SHARD;
	const double savedInterval = knobs->DD_TRACKER_SWEEP_INTERVAL;
	knobs->DD_TRACK_METRICS_TABLE = true;
	knobs->DD_TRACKER_URGENT_WATCH = stream;
	knobs->ENABLE_DD_PHYSICAL_SHARD = false;
	knobs->DD_TRACKER_SWEEP_INTERVAL = sweepInterval;

	TrackerAlone f(numShards);
	const double started = now();
	while (f.sizedShards() < numShards && now() - started < 3600.0) {
		co_await delay(5.0);
	}
	ASSERT_EQ(f.sizedShards(), numShards);
	co_await delay(60.0); // registrations settle
	const double windowStart = now();
	const int64_t reads0 = f.placement.batchReads, ranges0 = f.placement.batchRanges, adds0 = f.placement.addCalls;
	const int64_t notices0 = f.placement.noticesPushed;

	const int growths = 40;
	const int64_t grown = 3 * f.placement.shardBytes;
	std::map<int, double> grewAt;
	std::vector<double> latencies;
	for (int g = 0; g < growths; g++) {
		int shard = deterministicRandom()->randomInt(0, numShards);
		while (grewAt.contains(shard)) {
			shard = deterministicRandom()->randomInt(0, numShards);
		}
		grewAt[shard] = now();
		f.placement.setShardBytes(shard, grown);
		const double until = now() + 3.0;
		while (now() < until) {
			co_await delay(0.05);
			for (auto it = grewAt.begin(); it != grewAt.end();) {
				if (f.sizeOf(it->first) == grown) {
					latencies.push_back(now() - it->second);
					it = grewAt.erase(it);
				} else {
					++it;
				}
			}
		}
	}
	// The ones the sweep had not reached yet.
	const double waitUntil = now() + 2.0 * (numShards / std::max(1, SERVER_KNOBS->DD_TRACKER_SWEEP_BATCH) + 2) *
	                                     std::max(1.0, sweepInterval);
	while (!grewAt.empty() && now() < waitUntil) {
		co_await delay(0.5);
		for (auto it = grewAt.begin(); it != grewAt.end();) {
			if (f.sizeOf(it->first) == grown) {
				latencies.push_back(now() - it->second);
				it = grewAt.erase(it);
			} else {
				++it;
			}
		}
	}
	const double windowSeconds = now() - windowStart;
	std::sort(latencies.begin(), latencies.end());
	auto pct = [&](double p) {
		return latencies.empty() ? -1.0 : latencies[std::min(latencies.size() - 1, size_t(p * latencies.size()))];
	};
	std::cout << (stream ? "stream" : "sweep ") << " shards=" << numShards << " sweepInterval=" << sweepInterval
	          << ": seen " << latencies.size() << "/" << growths << " latency p50=" << pct(0.5) << " p99=" << pct(0.99)
	          << " max=" << pct(1.0) << " s; in " << windowSeconds << " s: metric read calls "
	          << (f.placement.batchReads - reads0) << ", ranges read " << (f.placement.batchRanges - ranges0)
	          << ", watch add calls " << (f.placement.addCalls - adds0) << ", notices "
	          << (f.placement.noticesPushed - notices0) << std::endl;
	if (stream) {
		ASSERT_EQ(latencies.size(), static_cast<size_t>(growths));
		ASSERT_LT(pct(1.0), 3.0);
	}
	co_await f.stop();
	knobs->DD_TRACK_METRICS_TABLE = savedTable;
	knobs->DD_TRACKER_URGENT_WATCH = savedUrgent;
	knobs->ENABLE_DD_PHYSICAL_SHARD = savedPhysical;
	knobs->DD_TRACKER_SWEEP_INTERVAL = savedInterval;
}

TEST_CASE("/DataDistribution/FullHarness/SizeWatchLatency") {
	const int numShards = getenv("DD_FULL_HARNESS_WATCH_SHARDS") ? atoi(getenv("DD_FULL_HARNESS_WATCH_SHARDS")) : 2000;
	if (getenv("DD_FULL_HARNESS_WATCH_SHARDS")) {
		const_cast<FlowKnobs*>(FLOW_KNOBS)->MAX_TRACE_LINES = 100000000;
	}
	co_await measureGrowthDetection(numShards, /*stream=*/false, /*sweepInterval=*/1.0);
	co_await measureGrowthDetection(numShards, /*stream=*/true, /*sweepInterval=*/30.0);
}

// The same at the sizes of DrainAtScale (same switches), plus DD_FULL_HARNESS_RESTARTS (default 1). Prints the time to
// the first completed move after each restart and the resident memory around it.
TEST_CASE("/DataDistribution/FullHarness/RestartMidDrainAtScale") {
	if (!getenv("DD_FULL_HARNESS_SCALE")) {
		co_return;
	}
	const_cast<FlowKnobs*>(FLOW_KNOBS)->MAX_TRACE_LINES = 100000000;
	auto envInt = [](const char* name, int fallback) { return getenv(name) ? atoi(getenv(name)) : fallback; };
	RestartScenario scenario;
	scenario.restarts = envInt("DD_FULL_HARNESS_RESTARTS", 1);
	scenario.persist = envInt("DD_FULL_HARNESS_PERSIST", 0) != 0;
	scenario.keyServersDestination = envInt("DD_FULL_HARNESS_KEYSERVERS_DEST", 0) != 0;
	scenario.switchFormat = envInt("DD_FULL_HARNESS_SWITCH_FORMAT", 0) != 0;
	scenario.smallPeriod = envInt("DD_FULL_HARNESS_SMALL_PERIOD", 0);
	scenario.smallRun = envInt("DD_FULL_HARNESS_SMALL_RUN", 0);
	scenario.cancelledShare = envInt("DD_FULL_HARNESS_CANCEL_PERCENT", 0) / 100.0;
	scenario.excludeDestinationAfterKill = envInt("DD_FULL_HARNESS_EXCLUDE_DEST", 0) != 0;
	scenario.verbose = true;
	co_await drainWithRestarts(envInt("DD_FULL_HARNESS_SERVERS", 100),
	                           envInt("DD_FULL_HARNESS_SHARDS", 1500),
	                           envInt("DD_FULL_HARNESS_EXCLUDE", 1),
	                           envInt("DD_FULL_HARNESS_PER_MACHINE", 1),
	                           envInt("DD_FULL_HARNESS_TRACKER", 0) != 0,
	                           scenario);
}
