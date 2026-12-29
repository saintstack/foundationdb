/*
 * DDShadowPlanner.cpp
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

#include <algorithm>
#include <cstring>
#include <limits>

#include "DDShadowPlanner.h"
#include "fdbserver/core/Knobs.h"
#include "flow/UnitTest.h"

namespace ddshadow {

const char* toString(Kind k) {
	switch (k) {
	case Kind::Missed:
		return "Missed";
	case Kind::Late:
		return "Late";
	case Kind::Spurious:
		return "Spurious";
	}
	return "Unknown";
}

bool isRepairEntry(const QueuedRelocation& e) {
	if (e.priority == SERVER_KNOBS->PRIORITY_TEAM_FAILED) {
		return true;
	}
	return e.healthPriority >= 0 && e.healthPriority != SERVER_KNOBS->PRIORITY_TEAM_HEALTHY &&
	       e.healthPriority != SERVER_KNOBS->PRIORITY_TEAM_REDUNDANT &&
	       e.healthPriority != SERVER_KNOBS->PRIORITY_PERPETUAL_STORAGE_WIGGLE;
}

std::vector<Disagreement> repairsToIssue(const Report& report, int max, bool immediate) {
	std::vector<Disagreement> needs;
	if (immediate) {
		needs = report.unattended;
	} else {
		for (const Disagreement& d : report.disagreements) {
			if (d.kind == Kind::Missed) {
				needs.push_back(d);
			}
		}
	}
	std::stable_sort(needs.begin(), needs.end(), [](const Disagreement& a, const Disagreement& b) {
		return a.liveSources < b.liveSources;
	});
	if (needs.size() > static_cast<size_t>(std::max(max, 0))) {
		needs.resize(std::max(max, 0));
	}
	return needs;
}

int repairPriority(const Disagreement& need, int expectedTeamSize) {
	if (need.liveSources >= expectedTeamSize) {
		return need.reason == "OnWrongConfiguration" ? SERVER_KNOBS->PRIORITY_TEAM_UNHEALTHY
		                                             : SERVER_KNOBS->PRIORITY_TEAM_CONTAINS_UNDESIRED_SERVER;
	}
	if (need.liveSources <= 0) {
		return SERVER_KNOBS->PRIORITY_TEAM_0_LEFT;
	}
	if (need.liveSources == 1) {
		return SERVER_KNOBS->PRIORITY_TEAM_1_LEFT;
	}
	if (need.liveSources == 2) {
		return SERVER_KNOBS->PRIORITY_TEAM_2_LEFT;
	}
	return SERVER_KNOBS->PRIORITY_TEAM_UNHEALTHY;
}

namespace {

bool intersects(KeyRangeRef a, KeyRangeRef b) {
	return a.begin < b.end && b.begin < a.end;
}

// `ranges` are disjoint and in key order, so their ends are in key order too.
bool anyIntersect(const std::vector<std::pair<Key, Key>>& ranges, KeyRangeRef r) {
	auto it = std::lower_bound(
	    ranges.begin(), ranges.end(), r.begin, [](const std::pair<Key, Key>& x, const KeyRef& begin) { return x.second <= begin; });
	return it != ranges.end() && it->first < r.end;
}

} // namespace

void ShadowPlanner::reset() {
	seen.clear();
	previousQueue.clear();
	previousExplained.clear();
	readingsDone = 0;
}

Report ShadowPlanner::update(const ddstate::Snapshot& snapshot,
                             const std::vector<QueuedRelocation>& queue,
                             double now,
                             int expectedTeamSize,
                             double lateSeconds,
                             const ServerConditions& conditions) {
	Report rep;
	rep.shards = snapshot.shards.size();
	rep.queueEntries = queue.size();

	std::map<UID, const ddstate::ServerView*> servers;
	for (const ddstate::ServerView& s : snapshot.servers) {
		servers[s.id] = &s;
	}
	auto reasonFor = [&](const ddstate::ShardView& shard) -> std::string {
		if (shard.src.empty()) {
			return "NoSource";
		}
		if (expectedTeamSize > 0 && static_cast<int>(shard.src.size()) < expectedTeamSize) {
			return "UnderReplicated";
		}
		for (const UID& id : shard.src) {
			auto it = servers.find(id);
			if (it == servers.end()) {
				return "UnknownSource";
			}
			if (it->second->excluded || it->second->failed) {
				return "OnExcludedServer";
			}
			if (conditions.failed.contains(id)) {
				return "OnFailedServer";
			}
			if (conditions.wrongConfiguration.contains(id)) {
				return "OnWrongConfiguration";
			}
			if (conditions.undesired.contains(id)) {
				return "OnUndesiredServer";
			}
		}
		return "";
	};
	auto liveSources = [&](const ddstate::ShardView& shard) {
		int live = 0;
		for (const UID& id : shard.src) {
			auto it = servers.find(id);
			live += it != servers.end() && !it->second->failed && !conditions.failed.contains(id);
		}
		return live;
	};

	std::map<Key, Seen> nowSeen;
	std::vector<std::pair<Key, Key>> explained;
	std::vector<const ddstate::ShardView*> needing;
	for (const ddstate::ShardView& shard : snapshot.shards) {
		if (!shard.dest.empty()) {
			rep.moving++;
			explained.emplace_back(Key(shard.range.begin), Key(shard.range.end));
			continue;
		}
		std::string reason = reasonFor(shard);
		if (reason.empty()) {
			continue;
		}
		rep.needRepair++;
		explained.emplace_back(Key(shard.range.begin), Key(shard.range.end));
		Seen s;
		s.end = Key(shard.range.end);
		s.reason = reason;
		s.firstSeen = now;
		s.readings = 1;
		auto prev = seen.find(Key(shard.range.begin));
		if (prev != seen.end() && prev->second.end == shard.range.end) {
			s.firstSeen = prev->second.firstSeen;
			s.readings = prev->second.readings + 1;
		}
		nowSeen[Key(shard.range.begin)] = s;
		needing.push_back(&shard);
	}

	for (const QueuedRelocation& e : queue) {
		rep.repairEntries += isRepairEntry(e);
	}

	for (const ddstate::ShardView* shard : needing) {
		const Seen& s = nowSeen[Key(shard->range.begin)];
		bool covered = false;
		bool coveredNow = false;
		double earliest = std::numeric_limits<double>::max();
		const std::vector<QueuedRelocation>* held[] = { &queue, &previousQueue };
		for (const std::vector<QueuedRelocation>* q : held) {
			for (const QueuedRelocation& e : *q) {
				if (isRepairEntry(e) && intersects(e.keys, shard->range)) {
					covered = true;
					coveredNow |= q == &queue;
					earliest = std::min(earliest, e.startTime);
				}
			}
		}
		if (!coveredNow) {
			rep.unattended.push_back(
			    { Kind::Missed, shard->range, s.reason, now - s.firstSeen, -1, -1, liveSources(*shard) });
		}
		if (covered) {
			rep.attended++;
			if (earliest - s.firstSeen > lateSeconds) {
				rep.late++;
				rep.disagreements.push_back({ Kind::Late, shard->range, s.reason, earliest - s.firstSeen, -1, -1 });
			}
		} else if (s.readings >= 2 && now - s.firstSeen > lateSeconds) {
			rep.missed++;
			rep.disagreements.push_back(
			    { Kind::Missed, shard->range, s.reason, now - s.firstSeen, -1, -1, liveSources(*shard) });
		}
	}

	if (readingsDone >= 1) {
		auto heldBefore = [&](KeyRangeRef keys) {
			return std::any_of(previousQueue.begin(), previousQueue.end(), [&](const QueuedRelocation& p) {
				return isRepairEntry(p) && intersects(p.keys, keys);
			});
		};
		for (const QueuedRelocation& e : queue) {
			if (isRepairEntry(e) && heldBefore(e.keys) && !anyIntersect(explained, e.keys) &&
			    !anyIntersect(previousExplained, e.keys)) {
				rep.spurious++;
				rep.disagreements.push_back({ Kind::Spurious, e.keys, "Healthy", now - e.startTime, e.priority, e.healthPriority });
			}
		}
	}

	seen = std::move(nowSeen);
	previousQueue = queue;
	previousExplained = std::move(explained);
	readingsDone++;
	return rep;
}

namespace {

KeyRangeRef rangeOf(const char* begin, const char* end) {
	return KeyRangeRef(StringRef(reinterpret_cast<const uint8_t*>(begin), strlen(begin)),
	                   StringRef(reinterpret_cast<const uint8_t*>(end), strlen(end)));
}

ddstate::ServerView server(int n, bool excluded = false) {
	ddstate::ServerView s;
	s.id = UID(n, 1);
	s.excluded = excluded;
	return s;
}

ddstate::ShardView shard(const char* begin, const char* end, std::vector<int> src, std::vector<int> dest = {}) {
	ddstate::ShardView v;
	v.range = rangeOf(begin, end);
	for (int n : src) {
		v.src.push_back(UID(n, 1));
	}
	for (int n : dest) {
		v.dest.push_back(UID(n, 1));
	}
	return v;
}

QueuedRelocation entry(const char* begin, const char* end, int healthPriority, double startTime) {
	QueuedRelocation e;
	e.keys = rangeOf(begin, end);
	e.priority = healthPriority;
	e.healthPriority = healthPriority;
	e.startTime = startTime;
	return e;
}

// Three servers (3 excluded); a: healthy, b: a source on the excluded server, c: only one source (two expected), d: healthy.
ddstate::Snapshot sampleSnapshot() {
	ddstate::Snapshot snap;
	snap.servers = { server(1), server(2), server(3, true) };
	snap.shards = { shard("a", "b", { 1, 2 }), shard("b", "c", { 1, 3 }), shard("c", "d", { 1 }), shard("d", "e", { 1, 2 }) };
	return snap;
}

} // namespace

TEST_CASE("/fdbserver/DDShadowPlanner/missed") {
	ShadowPlanner planner;
	ddstate::Snapshot snap = sampleSnapshot();
	Report first = planner.update(snap, {}, 100, 2, 120);
	ASSERT_EQ(first.shards, 4);
	ASSERT_EQ(first.needRepair, 2);
	ASSERT_EQ(first.missed, 0); // one reading is not enough
	// Acting on one reading: both needs are unattended at once, the one with fewer live sources first.
	std::vector<Disagreement> now = repairsToIssue(first, 10, true);
	ASSERT_EQ(static_cast<int>(now.size()), 2);
	ASSERT(now[0].range == KeyRangeRef("c"_sr, "d"_sr) && now[0].liveSources == 1);
	ASSERT(now[1].range == KeyRangeRef("b"_sr, "c"_sr) && now[1].liveSources == 2);
	Report covered = ShadowPlanner().update(
	    snap, { entry("b", "d", SERVER_KNOBS->PRIORITY_TEAM_UNHEALTHY, 99) }, 100, 2, 120);
	ASSERT(covered.unattended.empty());
	Report soon = planner.update(snap, {}, 120, 2, 120);
	ASSERT_EQ(soon.missed, 0); // the DD is given 120 s to react
	Report later = planner.update(snap, {}, 230, 2, 120);
	ASSERT_EQ(later.missed, 2);
	ASSERT_EQ(later.attended, 0);
	ASSERT_EQ(static_cast<int>(later.disagreements.size()), 2);
	ASSERT(later.disagreements[0].reason == "OnExcludedServer");
	ASSERT(later.disagreements[1].reason == "UnderReplicated");
	ASSERT(later.disagreements[0].ageSeconds == 130);
	return Void();
}

TEST_CASE("/fdbserver/DDShadowPlanner/attendedAndLate") {
	ShadowPlanner planner;
	ddstate::Snapshot snap = sampleSnapshot();
	const int unhealthy = SERVER_KNOBS->PRIORITY_TEAM_UNHEALTHY;
	planner.update(snap, {}, 100, 2, 120);
	// b: queued 10 s after the need was first seen; c: queued 500 s after.
	Report r = planner.update(snap, { entry("b", "c", unhealthy, 110), entry("c", "d", unhealthy, 600) }, 620, 2, 120);
	ASSERT_EQ(r.attended, 2);
	ASSERT_EQ(r.missed, 0);
	ASSERT_EQ(r.late, 1);
	ASSERT_EQ(static_cast<int>(r.disagreements.size()), 1);
	ASSERT(r.disagreements[0].kind == Kind::Late);
	ASSERT(r.disagreements[0].range == KeyRangeRef("c"_sr, "d"_sr));
	ASSERT(r.disagreements[0].ageSeconds == 500);
	return Void();
}

TEST_CASE("/fdbserver/DDShadowPlanner/spurious") {
	ShadowPlanner planner;
	ddstate::Snapshot snap = sampleSnapshot();
	snap.shards.push_back(shard("e", "f", { 1, 2 }, { 3 })); // moving
	const int unhealthy = SERVER_KNOBS->PRIORITY_TEAM_UNHEALTHY;
	std::vector<QueuedRelocation> queue = { entry("a", "b", unhealthy, 90), // healthy shard
		                                    entry("e", "f", unhealthy, 90), // shard with a destination: explained
		                                    entry("d", "e", SERVER_KNOBS->PRIORITY_TEAM_REDUNDANT, 90) }; // not a repair
	Report first = planner.update(snap, queue, 100, 2, 120);
	ASSERT_EQ(first.spurious, 0); // needs a previous reading
	Report second = planner.update(snap, queue, 120, 2, 120);
	ASSERT_EQ(second.spurious, 1);
	ASSERT_EQ(second.missed, 0); // b and c have been uncovered for only 20 s
	ASSERT_EQ(second.repairEntries, 2);
	ASSERT(second.disagreements.back().kind == Kind::Spurious);
	ASSERT(second.disagreements.back().range == KeyRangeRef("a"_sr, "b"_sr));
	// An entry seen in one reading only, as during a team-collection teardown, is not evidence.
	ShadowPlanner fresh;
	fresh.update(snap, {}, 100, 2, 120);
	Report once = fresh.update(snap, { entry("a", "b", unhealthy, 119) }, 120, 2, 120);
	ASSERT_EQ(once.spurious, 0);
	return Void();
}

TEST_CASE("/fdbserver/DDShadowPlanner/failedByTheDD") {
	ShadowPlanner planner;
	ddstate::Snapshot snap = sampleSnapshot();
	snap.servers[2].excluded = false; // the keys show no problem at all
	snap.shards[1] = shard("b", "c", { 1, 2 });
	ServerConditions failed;
	failed.failed = { UID(2, 1) }; // but the DD's failure monitor lost server 2
	const int unhealthy = SERVER_KNOBS->PRIORITY_TEAM_UNHEALTHY;
	// Without the DD's view the queued repairs are spurious.
	std::vector<QueuedRelocation> queue = { entry("a", "b", unhealthy, 90) };
	planner.update(snap, queue, 100, 2, 120);
	Report blind = planner.update(snap, queue, 120, 2, 120);
	ASSERT_EQ(blind.needRepair, 1); // [c,d) is under-replicated
	ASSERT_EQ(blind.spurious, 1);
	// With it, every shard that has server 2 as a source needs repair and the queued entry attends it.
	ShadowPlanner informed;
	informed.update(snap, queue, 100, 2, 120, failed);
	Report r = informed.update(snap, queue, 120, 2, 120, failed);
	ASSERT_EQ(r.needRepair, 4); // [a,b), [b,c), [c,d) under-replicated, [d,e)
	ASSERT_EQ(r.attended, 1);
	ASSERT_EQ(r.spurious, 0);
	Report later = informed.update(snap, queue, 300, 2, 120, failed);
	ASSERT_EQ(later.missed, 3); // the others have no repair queued after 200 s
	return Void();
}

TEST_CASE("/fdbserver/DDShadowPlanner/repairsInRiskOrder") {
	ShadowPlanner planner;
	ddstate::Snapshot snap = sampleSnapshot();
	snap.shards.push_back(shard("e", "f", { 4 })); // its only source was marked failed by the operator
	ddstate::ServerView marked = server(4);
	marked.failed = true;
	snap.servers.push_back(marked);
	planner.update(snap, {}, 100, 2, 120);
	Report r = planner.update(snap, {}, 230, 2, 120);
	ASSERT_EQ(r.missed, 3);
	std::vector<Disagreement> all = repairsToIssue(r, 10);
	ASSERT_EQ(static_cast<int>(all.size()), 3);
	ASSERT(all[0].range == KeyRangeRef("e"_sr, "f"_sr) && all[0].liveSources == 0);
	ASSERT(all[1].range == KeyRangeRef("c"_sr, "d"_sr) && all[1].liveSources == 1);
	ASSERT(all[2].range == KeyRangeRef("b"_sr, "c"_sr) && all[2].liveSources == 2); // an excluded source is live
	ASSERT_EQ(static_cast<int>(repairsToIssue(r, 1).size()), 1);
	ASSERT(repairsToIssue(r, 0).empty());
	auto need = [](int live, const char* reason) {
		Disagreement d{ Kind::Missed, KeyRange(), reason };
		d.liveSources = live;
		return d;
	};
	ASSERT_EQ(repairPriority(need(0, "OnFailedServer"), 2), SERVER_KNOBS->PRIORITY_TEAM_0_LEFT);
	ASSERT_EQ(repairPriority(need(1, "OnFailedServer"), 2), SERVER_KNOBS->PRIORITY_TEAM_1_LEFT);
	ASSERT_EQ(repairPriority(need(2, "UnderReplicated"), 3), SERVER_KNOBS->PRIORITY_TEAM_2_LEFT);
	ASSERT_EQ(repairPriority(need(3, "UnderReplicated"), 4), SERVER_KNOBS->PRIORITY_TEAM_UNHEALTHY);
	ASSERT_EQ(repairPriority(need(2, "OnExcludedServer"), 2), SERVER_KNOBS->PRIORITY_TEAM_CONTAINS_UNDESIRED_SERVER);
	ASSERT_EQ(repairPriority(need(2, "OnUndesiredServer"), 2), SERVER_KNOBS->PRIORITY_TEAM_CONTAINS_UNDESIRED_SERVER);
	ASSERT_EQ(repairPriority(need(2, "OnWrongConfiguration"), 2), SERVER_KNOBS->PRIORITY_TEAM_UNHEALTHY);
	return Void();
}

TEST_CASE("/fdbserver/DDShadowPlanner/undesiredByTheDD") {
	ddstate::Snapshot snap = sampleSnapshot();
	snap.servers[2].excluded = false; // nothing in the keys
	snap.shards[2] = shard("c", "d", { 1, 2 });
	const int undesired = SERVER_KNOBS->PRIORITY_TEAM_CONTAINS_UNDESIRED_SERVER;
	std::vector<QueuedRelocation> queue = { entry("b", "c", undesired, 90) }; // the DD drains server 3
	ServerConditions conditions;
	conditions.undesired = { UID(3, 1) };
	ShadowPlanner planner;
	planner.update(snap, queue, 100, 2, 120, conditions);
	Report r = planner.update(snap, queue, 120, 2, 120, conditions);
	ASSERT_EQ(r.needRepair, 1);
	ASSERT_EQ(r.attended, 1);
	ASSERT_EQ(r.spurious, 0);
	// A server being wiggled is in no list, so its drain is neither a need nor, being a wiggle entry, a repair.
	ShadowPlanner wiggle;
	std::vector<QueuedRelocation> wiggleQueue = { entry("b", "c", SERVER_KNOBS->PRIORITY_PERPETUAL_STORAGE_WIGGLE, 90) };
	wiggle.update(snap, wiggleQueue, 100, 2, 120);
	Report w = wiggle.update(snap, wiggleQueue, 300, 2, 120);
	ASSERT_EQ(w.needRepair, 0);
	ASSERT_EQ(w.spurious, 0);
	ASSERT_EQ(w.missed, 0);
	return Void();
}

TEST_CASE("/fdbserver/DDShadowPlanner/boundariesChange") {
	ShadowPlanner planner;
	ddstate::Snapshot snap = sampleSnapshot();
	planner.update(snap, {}, 100, 2, 120);
	// The shard [b,c) is split in two between readings: the need is new, so it is not Missed yet.
	snap.shards[1] = shard("b", "bm", { 1, 3 });
	snap.shards.insert(snap.shards.begin() + 2, shard("bm", "c", { 1, 3 }));
	Report r = planner.update(snap, {}, 300, 2, 120);
	ASSERT_EQ(r.needRepair, 3);
	ASSERT_EQ(r.missed, 1); // only [c,d), whose range did not change
	return Void();
}

} // namespace ddshadow
