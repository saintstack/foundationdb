/*
 * DDRelocationQueueSimple.cpp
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

// An experimental second implementation of IDDRelocationQueue, chosen with DD_RELOCATION_QUEUE_IMPLEMENTATION = 1.
//
// Differences from DDQueue, by design:
//  - A move holds one slot on one source server and on each destination server until it COMPLETES, not when its
//    fetch ends, so the number of moves in flight is bounded by slot capacity.
//  - The launch decision is level triggered: it is re-evaluated on every enqueue and completion and once a
//    second, and never depends on a latched flag.
//  - DD_MAX_FETCHED_UNFINISHED bounds the moves that are fetched but not complete.
//  - A restored move (one with a persisted DataMove) is queued like any other.
//
// Priority: launches go in priority order, and slot capacity is tiered like DDQueue's busyness ledger (a move
// counts only slots held by moves of its own or a higher tier), so an urgent repair is not starved by low-priority
// work that already holds every slot. Not implemented, so this must not run in a real DD: cancelling or preempting an
// in-flight relocation, splitting a queued range, bulk load, physical shards, background rebalancing, and
// re-queueing on destination failure beyond a plain retry.

#include <algorithm>
#include <array>
#include <map>
#include <set>
#include <tuple>
#include <vector>

#include "DataDistribution.h"
#include "DataDistributionTeam.h"
#include "DDRelocationQueue.h"
#include "DDTxnProcessor.h"
#include "fdbserver/core/Knobs.h"
#include "fdbserver/core/MoveKeys.h"
#include "flow/ActorCollection.h"
#include "flow/CoroUtils.h"
#include "flow/genericactors.h"

namespace {

struct Entry {
	UID id;
	KeyRange keys;
	int priority = 0;
	double startTime = 0;
	double notBefore = 0;
	DataMovementReason moveReason = DataMovementReason::INVALID;
	std::vector<UID> src;
	bool srcKnown = false;
	bool launching = false;
	UID chargedSrc; // the one source server whose slot this move holds while it runs
	int bin = 0; // priority tier: a move only competes for slots with moves of the same or a higher tier
	std::vector<Future<Void>> blockers; // cleanups of superseded restored moves that must finish before this launches
	std::shared_ptr<DataMove> restored;
};

class SimpleRelocationQueue final : public IDDRelocationQueue {
public:
	explicit SimpleRelocationQueue(DDQueueInitParams const& p)
	  : distributorId(p.id), lock(p.lock), txn(p.db), teamCollections(p.teamCollections),
	    shardsAffected(p.shardsAffectedByTeamFailure), input(p.relocationConsumer),
	    startMoveKeysLock(SERVER_KNOBS->DD_MOVE_KEYS_PARALLELISM),
	    finishMoveKeysLock(SERVER_KNOBS->DD_MOVE_KEYS_PARALLELISM),
	    cleanUpDataMoveLock(SERVER_KNOBS->DD_MOVE_KEYS_PARALLELISM),
	    urgentFinishLock(SERVER_KNOBS->DD_SIMPLE_QUEUE_URGENT_FINISH_SLOTS) {}

	int getUnhealthyRelocationCount() const override {
		int n = 0;
		for (auto const& [id, e] : entries) {
			n += RelocateData::isHealthPriority(e.priority) ? 1 : 0;
		}
		return n;
	}

	std::vector<QueuedRelocation> getRelocations(int minPriority) override { return {}; }

	Reference<AsyncVar<bool>> getPipelineFull() const override { return pipelineFull; }

	Future<Void> run(Reference<AsyncVar<bool>> processingUnhealthy,
	                 Reference<AsyncVar<bool>> processingWiggle,
	                 FutureStream<Promise<int>> getUnhealthyRelocationCount,
	                 const DDEnabledState* ddEnabledStateIn) override {
		ddEnabledState = ddEnabledStateIn;
		return runAll(Reference<SimpleRelocationQueue>::addRef(this), processingUnhealthy, getUnhealthyRelocationCount);
	}

private:
	UID distributorId;
	MoveKeysLock lock;
	Reference<IDDTxnProcessor> txn;
	std::vector<TeamCollectionInterface> teamCollections;
	Reference<ShardsAffectedByTeamFailure> shardsAffected;
	FutureStream<RelocateShard> input;
	const DDEnabledState* ddEnabledState = nullptr;
	FlowLock startMoveKeysLock, finishMoveKeysLock, cleanUpDataMoveLock, urgentFinishLock;

	// Urgent moves finish through their own lock so they never queue behind a pile of ordinary finishes.
	FlowLock* finishLockFor(int priority) {
		bool urgent =
		    SERVER_KNOBS->DD_SIMPLE_QUEUE_URGENT_FINISH_SLOTS > 0 && priority >= SERVER_KNOBS->PRIORITY_TEAM_UNHEALTHY;
		return urgent ? &urgentFinishLock : &finishMoveKeysLock;
	}
	Reference<AsyncVar<bool>> pipelineFull = makeReference<AsyncVar<bool>>(false);

	std::map<UID, Entry> entries; // every request that has not completed
	std::map<Key, UID> byBegin; // range begin -> entry, to find overlapping requests
	std::set<std::tuple<int, double, UID>> order; // (-priority, startTime, id): launch order
	static constexpr int kBins = 10;
	using Used = std::map<UID, std::array<int, kBins>>;
	Used srcUsed, destUsed; // slots held per server and priority tier

	static int binOf(int priority) {
		return SERVER_KNOBS->DD_SIMPLE_QUEUE_PRIORITY_TIERS ? std::min(kBins - 1, priority / 100) : 0;
	}
	// Slots held on `id` by moves of tier `bin` or higher: an urgent move is not blocked by low-priority work.
	static int heldAtOrAbove(Used const& used, UID const& id, int bin) {
		auto it = used.find(id);
		int n = 0;
		if (it != used.end()) {
			for (int b = bin; b < kBins; b++) {
				n += it->second[b];
			}
		}
		return n;
	}
	int fetchedUnfinished = 0;
	int moving = 0; // placed and not yet complete
	AsyncTrigger wake;
	PromiseStream<Future<Void>> addActor;

	void erase(UID id) {
		auto it = entries.find(id);
		if (it == entries.end()) {
			return;
		}
		order.erase({ -it->second.priority, it->second.startTime, id });
		auto b = byBegin.find(it->second.keys.begin);
		if (b != byBegin.end() && b->second == id) {
			byBegin.erase(b);
		}
		entries.erase(it);
	}

	bool overlapsLaunching(KeyRangeRef keys, UID self) const {
		for (auto it = byBegin.lower_bound(keys.begin); it != byBegin.end() && it->first < keys.end; ++it) {
			Entry const& e = entries.at(it->second);
			if (it->second != self && e.launching) {
				return true;
			}
		}
		// An earlier range can extend into `keys`.
		auto it = byBegin.lower_bound(keys.begin);
		if (it != byBegin.begin()) {
			--it;
			Entry const& e = entries.at(it->second);
			if (it->second != self && e.launching && e.keys.end > keys.begin) {
				return true;
			}
		}
		return false;
	}

	void enqueue(RelocateShard const& rs) {
		if (rs.cancelled) {
			return;
		}
		Entry e;
		e.id = deterministicRandom()->randomUniqueID();
		e.keys = rs.keys;
		e.priority = rs.priority;
		e.startTime = now();
		e.moveReason = rs.moveReason;

		// Queued requests wholly inside the new range are replaced by it, keeping their age and priority. A restored
		// move owns a persisted data move that needs cleanup, so it is superseded below instead.
		std::vector<UID> replaced;
		for (auto it = byBegin.lower_bound(e.keys.begin); it != byBegin.end() && it->first < e.keys.end; ++it) {
			Entry const& old = entries.at(it->second);
			if (!old.launching && !old.restored && e.keys.contains(old.keys)) {
				replaced.push_back(it->second);
			}
		}
		for (UID id : replaced) {
			Entry const& old = entries.at(id);
			e.startTime = std::min(e.startTime, old.startTime);
			e.priority = std::max(e.priority, old.priority);
			erase(id);
		}

		if (!rs.isRestore()) {
			// A newer request cancels an overlapping restored move that has not launched, and waits for its cleanup.
			std::vector<UID> superseded;
			for (auto const& [begin, id] : byBegin) {
				if (begin >= e.keys.end) {
					break;
				}
				Entry const& old = entries.at(id);
				if (old.restored && !old.launching && old.keys.end > e.keys.begin) {
					superseded.push_back(id);
				}
			}
			for (UID id : superseded) {
				Future<Void> cleanup = txn->cleanUpDataMove(entries.at(id).restored->meta.id,
				                                            lock,
				                                            &cleanUpDataMoveLock,
				                                            entries.at(id).restored->meta.ranges.front(),
				                                            ddEnabledState,
				                                            Optional<PromiseStream<Future<Void>>>());
				e.blockers.push_back(cleanup);
				addActor.send(wakeWhenDone(this, cleanup));
				erase(id);
			}
		}

		if (rs.isRestore()) {
			e.restored = rs.dataMove;
			e.src.assign(rs.dataMove->meta.src.begin(), rs.dataMove->meta.src.end());
			e.srcKnown = true;
		}
		UID id = e.id;
		bool needSources = !e.srcKnown;
		order.insert({ -e.priority, e.startTime, id });
		byBegin[e.keys.begin] = id;
		entries[id] = std::move(e);
		if (needSources) {
			addActor.send(fetchSources(this, id));
		}
		wake.trigger();
	}

	static Future<Void> wakeWhenDone(SimpleRelocationQueue* self, Future<Void> f) {
		Error error;
		try {
			co_await f;
		} catch (Error& e) {
			error = e;
		}
		if (error.isValid() && error.code() == error_code_actor_cancelled) {
			throw error;
		}
		self->wake.trigger();
	}

	static Future<Void> fetchSources(SimpleRelocationQueue* self, UID id) {
		KeyRange keys = self->entries.at(id).keys;
		IDDTxnProcessor::SourceServers s = co_await self->txn->getSourceServersForRange(keys);
		auto it = self->entries.find(id);
		if (it != self->entries.end()) {
			it->second.src = std::move(s.srcServers);
			it->second.srcKnown = true;
			self->wake.trigger();
		}
	}

	// Starts every queued move whose source servers have a free slot. Safe to call at any time.
	void launchPass() {
		const int fetchCap = SERVER_KNOBS->DD_MAX_FETCHED_UNFINISHED;
		const int srcCap = SERVER_KNOBS->RELOCATION_PARALLELISM_PER_SOURCE_SERVER;
		const double t = now();
		for (auto const& key : order) {
			const int pile = SERVER_KNOBS->DD_SIMPLE_QUEUE_CAP_COUNTS_ALL_MOVING ? moving : fetchedUnfinished;
			Entry& e = entries.at(std::get<2>(key));
			// Urgent repairs and restored moves are never held back by the cap.
			if (fetchCap > 0 && pile >= fetchCap && !e.restored && e.priority < SERVER_KNOBS->PRIORITY_TEAM_UNHEALTHY) {
				continue;
			}
			if (e.launching || !e.srcKnown || e.notBefore > t || e.src.empty()) {
				continue;
			}
			bool blocked = false;
			for (Future<Void> const& cleanup : e.blockers) {
				blocked = blocked || !cleanup.isReady();
			}
			if (blocked) {
				continue;
			}
			// A fetch reads from one replica, so the move holds a slot on the least busy source only.
			const int bin = binOf(e.priority);
			UID best = e.src.front();
			int bestUsed = heldAtOrAbove(srcUsed, best, bin);
			for (UID const& s : e.src) {
				int held = heldAtOrAbove(srcUsed, s, bin);
				if (held < bestUsed) {
					best = s;
					bestUsed = held;
				}
			}
			// A restored move already holds its destination assignment, so slots never defer it: at priority 110 it
			// would starve behind newer work on the same servers.
			if ((bestUsed >= srcCap && !e.restored) || overlapsLaunching(e.keys, e.id)) {
				continue;
			}
			e.launching = true;
			e.chargedSrc = best;
			e.bin = bin;
			srcUsed[best][bin]++;
			addActor.send(runMove(this, e.id));
		}
	}

	bool destinationHasRoom(std::vector<UID> const& ids, int bin) const {
		const int destCap = SERVER_KNOBS->RELOCATION_PARALLELISM_PER_DEST_SERVER;
		for (UID const& d : ids) {
			if (heldAtOrAbove(destUsed, d, bin) >= destCap) {
				return false;
			}
		}
		return true;
	}

	static Future<Void> runMove(SimpleRelocationQueue* self, UID id) {
		Entry e = self->entries.at(id);
		const bool shardEncoded = self->ddEnabledState->shardEncodeLocationMetadata();
		std::vector<UID> destIds;
		bool placed = false;
		bool counted = false;
		bool succeeded = false;
		Error error;

		try {
			GetTeamRequest req = e.restored ? GetTeamRequest(e.restored->primaryDest)
			                                : GetTeamRequest(TeamSelect::ANY,
			                                                 PreferLowerDiskUtil::False,
			                                                 TeamMustHaveShards::False,
			                                                 PreferLowerReadUtil::False,
			                                                 PreferWithinShardLimit::False);
			req.keys = e.keys;
			if (!e.restored) {
				req.src = e.src;
				req.completeSources = e.src;
			}
			std::pair<Optional<Reference<IDataDistributionTeam>>, bool> best =
			    co_await brokenPromiseToNever(self->teamCollections[0].getTeam.getReply(req));

			if (best.first.present() && best.first.get()->isHealthy() &&
			    (e.restored || self->destinationHasRoom(best.first.get()->getServerIDs(), e.bin))) {
				destIds = best.first.get()->getServerIDs();
				placed = true;
				self->moving++;
				for (UID const& d : destIds) {
					self->destUsed[d][e.bin]++;
				}
				std::vector<ShardsAffectedByTeamFailure::Team> destTeams{ ShardsAffectedByTeamFailure::Team(destIds,
					                                                                                        true) };
				if (!e.restored) {
					self->shardsAffected->moveShard(e.keys, destTeams);
				}

				UID moveId = anonymousShardId;
				if (shardEncoded) {
					moveId = e.restored ? e.restored->meta.id
					                    : newDataMoveId(deterministicRandom()->randomUInt64(),
					                                    AssignEmptyRange::False,
					                                    DataMoveType::LOGICAL,
					                                    e.moveReason);
				}
				Promise<Void> fetched;
				MoveKeysParams params = shardEncoded ? MoveKeysParams(moveId,
				                                                      std::vector<KeyRange>{ e.keys },
				                                                      destIds,
				                                                      destIds,
				                                                      self->lock,
				                                                      fetched,
				                                                      &self->startMoveKeysLock,
				                                                      self->finishLockFor(e.priority),
				                                                      false,
				                                                      e.id,
				                                                      self->ddEnabledState,
				                                                      CancelConflictingDataMoves::False,
				                                                      Optional<BulkLoadTaskState>())
				                                     : MoveKeysParams(moveId,
				                                                      e.keys,
				                                                      destIds,
				                                                      destIds,
				                                                      self->lock,
				                                                      fetched,
				                                                      &self->startMoveKeysLock,
				                                                      self->finishLockFor(e.priority),
				                                                      false,
				                                                      e.id,
				                                                      self->ddEnabledState,
				                                                      CancelConflictingDataMoves::False,
				                                                      Optional<BulkLoadTaskState>());
				params.finishPriority = finishLockPriority(e.restored != nullptr, e.priority);
				Future<Void> moving = self->txn->moveKeys(params);
				Future<Void> fetchedFuture = fetched.getFuture();
				while (true) {
					auto r = co_await race(moving, fetchedFuture);
					if (r.index() == 0) {
						break;
					}
					if (!counted) {
						counted = true;
						self->fetchedUnfinished++;
					}
					fetchedFuture = Never();
				}
				succeeded = true;
			}
		} catch (Error& err) {
			error = err;
		}

		if (counted) {
			self->fetchedUnfinished--;
		}
		if (placed) {
			self->moving--;
			for (UID const& d : destIds) {
				self->destUsed[d][e.bin]--;
			}
			if (succeeded) {
				self->shardsAffected->finishMove(e.keys);
			} else {
				self->shardsAffected->cancelMove(e.keys,
				                                 { ShardsAffectedByTeamFailure::Team(destIds, true) },
				                                 { ShardsAffectedByTeamFailure::Team(e.src, true) });
			}
		}
		self->srcUsed[e.chargedSrc][e.bin]--;
		if (error.isValid() && error.code() == error_code_actor_cancelled) {
			throw error;
		}
		if (succeeded) {
			self->erase(id);
		} else {
			auto it = self->entries.find(id);
			if (it != self->entries.end()) {
				it->second.launching = false;
				it->second.notBefore = now() + 1.0;
			}
		}
		self->wake.trigger();
	}

	static Future<Void> intake(SimpleRelocationQueue* self) {
		while (true) {
			RelocateShard rs = co_await self->input;
			self->enqueue(rs);
		}
	}

	static Future<Void> scheduler(SimpleRelocationQueue* self, Reference<AsyncVar<bool>> processingUnhealthy) {
		while (true) {
			self->launchPass();
			processingUnhealthy->set(self->getUnhealthyRelocationCount() > 0);
			co_await (self->wake.onTrigger() || delay(1.0));
		}
	}

	static Future<Void> answerUnhealthyCount(SimpleRelocationQueue* self, FutureStream<Promise<int>> requests) {
		while (true) {
			Promise<int> req = co_await requests;
			req.send(self->getUnhealthyRelocationCount());
		}
	}

	static Future<Void> runAll(Reference<SimpleRelocationQueue> self,
	                           Reference<AsyncVar<bool>> processingUnhealthy,
	                           FutureStream<Promise<int>> unhealthyRequests) {
		Future<Void> movers = actorCollection(self->addActor.getFuture());
		co_await (intake(self.getPtr()) || scheduler(self.getPtr(), processingUnhealthy) ||
		          answerUnhealthyCount(self.getPtr(), unhealthyRequests) || movers);
	}
};

} // namespace

Reference<IDDRelocationQueue> makeDDSimpleRelocationQueue(DDQueueInitParams const& params) {
	return makeReference<SimpleRelocationQueue>(params);
}
