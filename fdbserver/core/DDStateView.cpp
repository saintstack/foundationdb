/*
 * DDStateView.cpp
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

#include "fdbserver/core/DDStateView.h"

#include <algorithm>
#include <set>

#include "fdbclient/FDBOptions.g.h"
#include "fdbclient/KeyRangeMap.h"
#include "fdbclient/StorageServerInterface.h"
#include "fdbclient/SystemData.h"
#include "fdbserver/core/Knobs.h"
#include "flow/UnitTest.h"

namespace ddstate {

const char* toString(ConditionType t) {
	switch (t) {
	case ConditionType::NoSource:
		return "NoSource";
	case ConditionType::UnknownServer:
		return "UnknownServer";
	case ConditionType::UnderReplicated:
		return "UnderReplicated";
	case ConditionType::OnExcludedServer:
		return "OnExcludedServer";
	case ConditionType::ExcludedDestination:
		return "ExcludedDestination";
	case ConditionType::Moving:
		return "Moving";
	case ConditionType::MoveWithoutDataMove:
		return "MoveWithoutDataMove";
	case ConditionType::DataMoveUnreferenced:
		return "DataMoveUnreferenced";
	case ConditionType::DataMoveDeleting:
		return "DataMoveDeleting";
	}
	return "Unknown";
}

namespace {

bool isRealDataMoveId(const UID& id) {
	return id.isValid() && id != anonymousShardId;
}

std::string rangeString(const KeyRange& range) {
	return range.begin.printable() + " - " + range.end.printable();
}

} // namespace

std::vector<Condition> evaluate(const Snapshot& snapshot, int expectedTeamSize) {
	std::vector<Condition> out;
	std::map<UID, const ServerView*> servers;
	for (const ServerView& s : snapshot.servers) {
		servers[s.id] = &s;
	}
	std::set<UID> dataMoveIds;
	for (const DataMoveView& m : snapshot.dataMoves) {
		dataMoveIds.insert(m.id);
	}
	auto isDown = [&](const UID& id) {
		auto it = servers.find(id);
		return it != servers.end() && (it->second->excluded || it->second->failed);
	};

	std::set<UID> referencedMoves;
	for (const ShardView& shard : snapshot.shards) {
		const std::string subject = rangeString(shard.range);
		if (shard.src.empty()) {
			out.push_back({ ConditionType::NoSource, subject, "" });
		} else if (expectedTeamSize > 0 && static_cast<int>(shard.src.size()) < expectedTeamSize) {
			out.push_back({ ConditionType::UnderReplicated,
			                subject,
			                format("%d of %d replicas", static_cast<int>(shard.src.size()), expectedTeamSize) });
		}
		for (const UID& id : shard.src) {
			if (!servers.count(id)) {
				out.push_back({ ConditionType::UnknownServer, subject, "source " + id.toString() });
			} else if (isDown(id)) {
				out.push_back({ ConditionType::OnExcludedServer, subject, id.toString() });
			}
		}
		for (const UID& id : shard.dest) {
			if (!servers.count(id)) {
				out.push_back({ ConditionType::UnknownServer, subject, "destination " + id.toString() });
			} else if (isDown(id)) {
				out.push_back({ ConditionType::ExcludedDestination, subject, id.toString() });
			}
		}
		if (!shard.dest.empty()) {
			out.push_back({ ConditionType::Moving, subject, "" });
			if (isRealDataMoveId(shard.destId)) {
				referencedMoves.insert(shard.destId);
				if (!dataMoveIds.count(shard.destId)) {
					out.push_back({ ConditionType::MoveWithoutDataMove, subject, shard.destId.toString() });
				}
			}
		}
	}

	for (const DataMoveView& move : snapshot.dataMoves) {
		const std::string subject = move.id.toString();
		if (move.phase == DataMoveMetaData::Deleting) {
			out.push_back({ ConditionType::DataMoveDeleting, subject, "" });
		} else if (!referencedMoves.count(move.id)) {
			out.push_back({ ConditionType::DataMoveUnreferenced, subject, "" });
		}
		for (const UID& id : move.src) {
			if (!servers.count(id)) {
				out.push_back({ ConditionType::UnknownServer, subject, "data move source " + id.toString() });
			}
		}
		for (const UID& id : move.dest) {
			if (!servers.count(id)) {
				out.push_back({ ConditionType::UnknownServer, subject, "data move destination " + id.toString() });
			}
		}
	}
	return out;
}

std::map<ConditionType, int> countByType(const std::vector<Condition>& conditions) {
	std::map<ConditionType, int> counts;
	for (const Condition& c : conditions) {
		counts[c.type]++;
	}
	return counts;
}

std::vector<ExclusionProgress> exclusionProgress(const Snapshot& snapshot) {
	std::vector<ExclusionProgress> out;
	for (const ServerView& server : snapshot.servers) {
		if (!server.excluded && !server.failed) {
			continue;
		}
		ExclusionProgress p;
		p.server = server.id;
		p.address = server.address;
		p.failed = server.failed;
		for (const ShardView& shard : snapshot.shards) {
			if (std::find(shard.src.begin(), shard.src.end(), server.id) == shard.src.end()) {
				continue;
			}
			p.shardsOnServer++;
			const bool leaving =
			    !shard.dest.empty() && std::find(shard.dest.begin(), shard.dest.end(), server.id) == shard.dest.end();
			(leaving ? p.shardsMovingOff : p.shardsNotMoving)++;
		}
		for (const DataMoveView& move : snapshot.dataMoves) {
			if (move.phase == DataMoveMetaData::Deleting) {
				continue;
			}
			if (std::find(move.src.begin(), move.src.end(), server.id) != move.src.end() ||
			    std::find(move.dest.begin(), move.dest.end(), server.id) != move.dest.end()) {
				p.dataMovesTouching++;
			}
		}
		out.push_back(p);
	}
	return out;
}

const char* toString(BlockedReason r) {
	switch (r) {
	case BlockedReason::None:
		return "None";
	case BlockedReason::NotEnoughServers:
		return "NotEnoughServers";
	case BlockedReason::NoMoveInFlight:
		return "NoMoveInFlight";
	}
	return "Unknown";
}

int64_t exclusionPotential(const Snapshot& snapshot) {
	std::map<UID, const ServerView*> byId;
	for (const ServerView& server : snapshot.servers) {
		byId[server.id] = &server;
	}
	int64_t potential = 0;
	for (const ShardView& shard : snapshot.shards) {
		for (const UID& id : shard.src) {
			auto it = byId.find(id);
			if (it == byId.end()) {
				continue;
			}
			if (it->second->failed) {
				potential += 100;
			} else if (it->second->excluded) {
				potential += 1;
			}
		}
	}
	return potential;
}

BlockedReason blockedReason(const Snapshot& snapshot, int expectedTeamSize) {
	if (exclusionPotential(snapshot) == 0) {
		return BlockedReason::None;
	}
	if (expectedTeamSize > 0) {
		int usable = 0;
		for (const ServerView& server : snapshot.servers) {
			usable += !server.excluded && !server.failed && !server.tss;
		}
		if (usable < expectedTeamSize) {
			return BlockedReason::NotEnoughServers;
		}
	}
	for (const ExclusionProgress& p : exclusionProgress(snapshot)) {
		if (p.shardsOnServer > 0 && p.shardsMovingOff == 0) {
			return BlockedReason::NoMoveInFlight;
		}
	}
	return BlockedReason::None;
}

ExclusionProgressTracker::Reading ExclusionProgressTracker::update(const Snapshot& snapshot,
                                                                   int expectedTeamSize,
                                                                   int stallReadings) {
	Reading r;
	r.potential = exclusionPotential(snapshot);
	r.reason = blockedReason(snapshot, expectedTeamSize);
	if (r.potential == 0) {
		reset();
	} else {
		flat = (last >= 0 && r.potential == last) ? flat + 1 : 0;
		last = r.potential;
		noMove = r.reason == BlockedReason::NoMoveInFlight ? noMove + 1 : 0;
	}
	r.flatReadings = flat;
	r.noMoveReadings = noMove;
	r.stalled = r.potential > 0 && (flat >= stallReadings || noMove >= stallReadings);
	return r;
}

void ExclusionProgressTracker::reset() {
	last = -1;
	flat = 0;
	noMove = 0;
}

std::string describe(const Snapshot& snapshot, int expectedTeamSize) {
	std::vector<Condition> conditions = evaluate(snapshot, expectedTeamSize);
	std::map<ConditionType, int> counts = countByType(conditions);
	std::string out = format("shards=%d servers=%d dataMoves=%d readVersions=[%lld,%lld]%s\n",
	                         static_cast<int>(snapshot.shards.size()),
	                         static_cast<int>(snapshot.servers.size()),
	                         static_cast<int>(snapshot.dataMoves.size()),
	                         static_cast<long long>(snapshot.readVersionBegin),
	                         static_cast<long long>(snapshot.readVersionEnd),
	                         snapshot.localityExclusionsPresent ? " (locality exclusions present, not resolved)" : "");
	out += "conditions:";
	for (ConditionType t : { ConditionType::NoSource,
	                         ConditionType::UnknownServer,
	                         ConditionType::UnderReplicated,
	                         ConditionType::OnExcludedServer,
	                         ConditionType::ExcludedDestination,
	                         ConditionType::Moving,
	                         ConditionType::MoveWithoutDataMove,
	                         ConditionType::DataMoveUnreferenced,
	                         ConditionType::DataMoveDeleting }) {
		auto it = counts.find(t);
		out += format(" %s=%d", toString(t), it == counts.end() ? 0 : it->second);
	}
	out += "\n";
	out += format("exclusionPotential=%lld blocked=%s\n",
	              static_cast<long long>(exclusionPotential(snapshot)),
	              toString(blockedReason(snapshot, expectedTeamSize)));
	for (const ExclusionProgress& p : exclusionProgress(snapshot)) {
		out += format("%s %s (%s): onServer=%d movingOff=%d notMoving=%d dataMoves=%d%s\n",
		              p.failed ? "failed" : "excluded",
		              p.address.toString().c_str(),
		              p.server.toString().c_str(),
		              p.shardsOnServer,
		              p.shardsMovingOff,
		              p.shardsNotMoving,
		              p.dataMovesTouching,
		              p.shardsOnServer > 0 && p.shardsMovingOff == 0 ? "  nothing is moving off this server" : "");
	}
	return out;
}

Future<std::string> exclusionFingerprint(Database cx) {
	Transaction tr(cx);
	while (true) {
		Error err;
		try {
			tr.setOption(FDBTransactionOptions::READ_SYSTEM_KEYS);
			tr.setOption(FDBTransactionOptions::READ_LOCK_AWARE);
			std::string fingerprint;
			for (const KeyRangeRef& range :
			     { excludedServersKeys, failedServersKeys, excludedLocalityKeys, failedLocalityKeys }) {
				RangeResult rows = co_await tr.getRange(range, CLIENT_KNOBS->TOO_MANY);
				for (const auto& kv : rows) {
					fingerprint += kv.key.toString() + "\n";
				}
			}
			co_return fingerprint;
		} catch (Error& e) {
			err = e;
		}
		co_await tr.onError(err);
	}
}

Future<Snapshot> readSnapshot(Database cx) {
	Snapshot snapshot;
	std::vector<AddressExclusion> excluded, failed;
	auto note = [&](Version v) {
		if (snapshot.readVersionBegin == invalidVersion || v < snapshot.readVersionBegin) {
			snapshot.readVersionBegin = v;
		}
		snapshot.readVersionEnd = std::max(snapshot.readVersionEnd, v);
	};

	{
		Transaction tr(cx);
		while (true) {
			Error err;
			try {
				tr.setOption(FDBTransactionOptions::READ_SYSTEM_KEYS);
				tr.setOption(FDBTransactionOptions::READ_LOCK_AWARE);
				RangeResult serverList = co_await tr.getRange(serverListKeys, CLIENT_KNOBS->TOO_MANY);
				RangeResult excludedRows = co_await tr.getRange(excludedServersKeys, CLIENT_KNOBS->TOO_MANY);
				RangeResult failedRows = co_await tr.getRange(failedServersKeys, CLIENT_KNOBS->TOO_MANY);
				RangeResult excludedLocality = co_await tr.getRange(excludedLocalityKeys, 1);
				RangeResult failedLocality = co_await tr.getRange(failedLocalityKeys, 1);
				RangeResult dataMoveRows = co_await tr.getRange(dataMoveKeys, CLIENT_KNOBS->TOO_MANY);
				note(co_await tr.getReadVersion());

				snapshot.servers.clear();
				snapshot.dataMoves.clear();
				excluded.clear();
				failed.clear();
				for (const auto& kv : excludedRows) {
					excluded.push_back(decodeExcludedServersKey(kv.key));
				}
				for (const auto& kv : failedRows) {
					failed.push_back(decodeFailedServersKey(kv.key));
				}
				snapshot.localityExclusionsPresent = !excludedLocality.empty() || !failedLocality.empty();
				for (const auto& kv : serverList) {
					StorageServerInterface ssi = decodeServerListValue(kv.value);
					ServerView view;
					view.id = ssi.id();
					view.address = ssi.address();
					view.tss = ssi.isTss();
					for (const auto& e : excluded) {
						view.excluded = view.excluded || e.excludes(view.address);
					}
					for (const auto& e : failed) {
						view.failed = view.failed || e.excludes(view.address);
					}
					snapshot.servers.push_back(view);
				}
				for (const auto& kv : dataMoveRows) {
					DataMoveMetaData meta = decodeDataMoveValue(kv.value);
					DataMoveView view;
					view.id = meta.id;
					view.phase = meta.getPhase();
					view.ranges = meta.ranges;
					view.src.assign(meta.src.begin(), meta.src.end());
					view.dest.assign(meta.dest.begin(), meta.dest.end());
					snapshot.dataMoves.push_back(view);
				}
				break;
			} catch (Error& e) {
				err = e;
			}
			co_await tr.onError(err);
		}
	}

	Key begin = allKeys.begin;
	while (begin < allKeys.end) {
		Transaction tr(cx);
		while (true) {
			Error err;
			try {
				tr.setOption(FDBTransactionOptions::READ_SYSTEM_KEYS);
				tr.setOption(FDBTransactionOptions::READ_LOCK_AWARE);
				RangeResult tagMap = co_await tr.getRange(serverTagKeys, CLIENT_KNOBS->TOO_MANY);
				RangeResult rows = co_await krmGetRanges(&tr,
				                                         keyServersPrefix,
				                                         KeyRangeRef(begin, allKeys.end),
				                                         SERVER_KNOBS->MOVE_KEYS_KRM_LIMIT,
				                                         SERVER_KNOBS->MOVE_KEYS_KRM_LIMIT_BYTES);
				note(co_await tr.getReadVersion());
				ASSERT_GT(rows.size(), 0);
				for (int i = 0; i + 1 < rows.size(); i++) {
					ShardView shard;
					decodeKeyServersValue(
					    tagMap, rows[i].value, shard.src, shard.dest, shard.srcId, shard.destId, false);
					shard.range = KeyRangeRef(rows[i].key, rows[i + 1].key);
					snapshot.shards.push_back(shard);
				}
				begin = rows.end()[-1].key;
				break;
			} catch (Error& e) {
				err = e;
			}
			co_await tr.onError(err);
		}
	}
	co_return snapshot;
}

} // namespace ddstate

namespace {

ddstate::ServerView server(int n, bool excluded = false, bool failed = false) {
	ddstate::ServerView s;
	s.id = UID(n, n);
	s.address = NetworkAddress(IPAddress(0x0a000000u + n), 4500);
	s.excluded = excluded;
	s.failed = failed;
	return s;
}

ddstate::ShardView shard(const char* begin, const char* end, std::vector<int> src, std::vector<int> dest = {}) {
	ddstate::ShardView s;
	s.range = KeyRangeRef(StringRef(begin), StringRef(end));
	for (int n : src) {
		s.src.push_back(UID(n, n));
	}
	for (int n : dest) {
		s.dest.push_back(UID(n, n));
	}
	return s;
}

} // namespace

TEST_CASE("/fdbserver/DDStateView/exclusionProgress") {
	ddstate::Snapshot snap;
	snap.servers = { server(1), server(2), server(3), server(4, /*excluded=*/true) };
	snap.shards = { shard("a", "b", { 1, 2, 4 }), // on the excluded server, not moving
		            shard("b", "c", { 1, 3, 4 }, { 1, 2, 3 }), // on it and moving off
		            shard("c", "d", { 1, 2, 3 }) }; // not on it
	std::vector<ddstate::ExclusionProgress> p = ddstate::exclusionProgress(snap);
	ASSERT_EQ(p.size(), 1);
	ASSERT_EQ(p[0].server, UID(4, 4));
	ASSERT_EQ(p[0].shardsOnServer, 2);
	ASSERT_EQ(p[0].shardsMovingOff, 1);
	ASSERT_EQ(p[0].shardsNotMoving, 1);

	std::map<ddstate::ConditionType, int> counts = ddstate::countByType(ddstate::evaluate(snap));
	ASSERT_EQ(counts[ddstate::ConditionType::OnExcludedServer], 2);
	ASSERT_EQ(counts[ddstate::ConditionType::Moving], 1);
	ASSERT_EQ(counts.count(ddstate::ConditionType::NoSource), 0);

	// Once the last shard has left, the potential is zero.
	snap.shards = { shard("a", "b", { 1, 2, 3 }), shard("b", "d", { 1, 2, 3 }) };
	p = ddstate::exclusionProgress(snap);
	ASSERT_EQ(p[0].shardsOnServer, 0);
	return Void();
}

TEST_CASE("/fdbserver/DDStateView/potentialAndBlocked") {
	ddstate::Snapshot snap;
	snap.servers = { server(1), server(2), server(3), server(4, /*excluded=*/true), server(5) };
	snap.servers[4].failed = true;
	snap.shards = { shard("a", "b", { 1, 2, 4 }), // one replica on the excluded server
		            shard("b", "c", { 1, 5, 3 }), // one replica on the failed server
		            shard("c", "d", { 1, 2, 3 }) };
	ASSERT_EQ(ddstate::exclusionPotential(snap), 101);
	// Neither shard has a destination: a hint that nothing is moving.
	ASSERT(ddstate::blockedReason(snap, 3) == ddstate::BlockedReason::NoMoveInFlight);
	// Three servers are usable; a team of four cannot be built from them.
	ASSERT(ddstate::blockedReason(snap, 4) == ddstate::BlockedReason::NotEnoughServers);
	// With both on their way off, nothing is blocked.
	snap.shards[0].dest = { UID(1, 1), UID(2, 2), UID(3, 3) };
	snap.shards[1].dest = { UID(1, 1), UID(2, 2), UID(3, 3) };
	ASSERT(ddstate::blockedReason(snap, 3) == ddstate::BlockedReason::None);
	ASSERT(ddstate::describe(snap, 3).find("exclusionPotential=101 blocked=None") != std::string::npos);
	// A server that is both excluded and failed counts once, as failed.
	snap.servers[3].failed = true;
	ASSERT_EQ(ddstate::exclusionPotential(snap), 200);
	// Done: no shard names an excluded or failed server, and no reason is given however large the team.
	snap.shards = { shard("a", "d", { 1, 2, 3 }) };
	ASSERT_EQ(ddstate::exclusionPotential(snap), 0);
	ASSERT(ddstate::blockedReason(snap, 99) == ddstate::BlockedReason::None);
	return Void();
}

TEST_CASE("/fdbserver/DDStateView/exclusionProgressTracker") {
	ddstate::Snapshot snap;
	snap.servers = { server(1), server(2), server(3), server(4, /*excluded=*/true) };
	// Both shards on the excluded server are on their way off, so only the flat count can stall here.
	snap.shards = { shard("a", "b", { 1, 2, 4 }, { 1, 2, 3 }),
		            shard("b", "c", { 1, 3, 4 }, { 1, 2, 3 }),
		            shard("c", "d", { 1, 2, 3 }) };
	ddstate::ExclusionProgressTracker tracker;
	// The first reading has nothing to compare with; equal readings count; two flat readings reach a limit of two.
	ddstate::ExclusionProgressTracker::Reading r = tracker.update(snap, 3, 2);
	ASSERT_EQ(r.potential, 2);
	ASSERT_EQ(r.flatReadings, 0);
	ASSERT(!r.stalled);
	r = tracker.update(snap, 3, 2);
	ASSERT_EQ(r.flatReadings, 1);
	ASSERT(!r.stalled);
	r = tracker.update(snap, 3, 2);
	ASSERT_EQ(r.flatReadings, 2);
	ASSERT(r.stalled);
	ASSERT_EQ(r.noMoveReadings, 0);
	ASSERT(r.reason == ddstate::BlockedReason::None);
	// A fall is progress: the count starts again.
	snap.shards[0] = shard("a", "b", { 1, 2, 3 });
	r = tracker.update(snap, 3, 2);
	ASSERT_EQ(r.potential, 1);
	ASSERT_EQ(r.flatReadings, 0);
	ASSERT(!r.stalled);
	// A rise is new work, not a stall.
	snap.shards[0] = shard("a", "b", { 1, 2, 4 });
	r = tracker.update(snap, 3, 2);
	ASSERT_EQ(r.potential, 2);
	ASSERT_EQ(r.flatReadings, 0);
	// Done: zero potential is never stalled and resets the count.
	snap.shards = { shard("a", "d", { 1, 2, 3 }) };
	r = tracker.update(snap, 3, 2);
	ASSERT_EQ(r.potential, 0);
	ASSERT(!r.stalled);
	ASSERT(r.reason == ddstate::BlockedReason::None);
	snap.shards = { shard("a", "b", { 1, 2, 4 }), shard("b", "d", { 1, 2, 3 }) };
	r = tracker.update(snap, 3, 2);
	ASSERT_EQ(r.flatReadings, 0);

	// Splits make the potential jitter, so it is never flat; nothing leaving the server is still a stall.
	tracker.reset();
	snap.shards = { shard("a", "b", { 1, 2, 4 }), shard("b", "d", { 1, 2, 3 }) };
	r = tracker.update(snap, 3, 2);
	ASSERT_EQ(r.noMoveReadings, 1);
	ASSERT(!r.stalled);
	snap.shards = { shard("a", "b", { 1, 2, 4 }), shard("b", "c", { 1, 3, 4 }), shard("c", "d", { 1, 2, 3 }) };
	r = tracker.update(snap, 3, 2);
	ASSERT_EQ(r.flatReadings, 0);
	ASSERT_EQ(r.noMoveReadings, 2);
	ASSERT(r.stalled);
	// A shard on its way off the server ends the stall even though the potential did not change.
	snap.shards[0].dest = { UID(1, 1), UID(2, 2), UID(3, 3) };
	snap.shards[1].dest = { UID(1, 1), UID(2, 2), UID(3, 3) };
	r = tracker.update(snap, 3, 2);
	ASSERT_EQ(r.noMoveReadings, 0);
	ASSERT(!r.stalled);
	return Void();
}

TEST_CASE("/fdbserver/DDStateView/faults") {
	ddstate::Snapshot snap;
	snap.servers = { server(1), server(2), server(3, /*excluded=*/true) };
	snap.shards = { shard("a", "b", {}), // no source
		            shard("b", "c", { 1, 9 }), // unknown source
		            shard("c", "d", { 1 }), // under-replicated for a team of 2
		            shard("d", "e", { 1, 2 }, { 2, 3 }) }; // excluded destination
	snap.shards[3].destId = UID(7, 7);
	ddstate::DataMoveView orphan;
	orphan.id = UID(8, 8);
	orphan.phase = DataMoveMetaData::Running;
	ddstate::DataMoveView deleting;
	deleting.id = UID(9, 9);
	deleting.phase = DataMoveMetaData::Deleting;
	snap.dataMoves = { orphan, deleting };

	std::map<ddstate::ConditionType, int> counts =
	    ddstate::countByType(ddstate::evaluate(snap, /*expectedTeamSize=*/2));
	ASSERT_EQ(counts[ddstate::ConditionType::NoSource], 1);
	ASSERT_EQ(counts[ddstate::ConditionType::UnknownServer], 1);
	ASSERT_EQ(counts[ddstate::ConditionType::UnderReplicated], 1);
	ASSERT_EQ(counts[ddstate::ConditionType::ExcludedDestination], 1);
	ASSERT_EQ(counts[ddstate::ConditionType::MoveWithoutDataMove], 1);
	ASSERT_EQ(counts[ddstate::ConditionType::DataMoveUnreferenced], 1);
	ASSERT_EQ(counts[ddstate::ConditionType::DataMoveDeleting], 1);
	ASSERT_EQ(ddstate::countByType(ddstate::evaluate(snap)).count(ddstate::ConditionType::UnderReplicated), 0);

	// A shard naming a persisted data move is not a fault.
	snap.dataMoves[0].id = UID(7, 7);
	counts = ddstate::countByType(ddstate::evaluate(snap, 2));
	ASSERT_EQ(counts.count(ddstate::ConditionType::MoveWithoutDataMove), 0);
	ASSERT_EQ(counts.count(ddstate::ConditionType::DataMoveUnreferenced), 0);
	return Void();
}

TEST_CASE("/fdbserver/DDStateView/describe") {
	ddstate::Snapshot snap;
	snap.servers = { server(1), server(2, /*excluded=*/true) };
	snap.shards = { shard("a", "b", { 1, 2 }) };
	std::string text = ddstate::describe(snap);
	ASSERT(text.find("shards=1 servers=2 dataMoves=0") != std::string::npos);
	ASSERT(text.find("OnExcludedServer=1") != std::string::npos);
	ASSERT(text.find("nothing is moving off this server") != std::string::npos);
	return Void();
}
