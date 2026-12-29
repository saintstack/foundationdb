/*
 * DDShadowPlanner.h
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

#ifndef FDBSERVER_DATADISTRIBUTOR_DDSHADOWPLANNER_H
#define FDBSERVER_DATADISTRIBUTOR_DDSHADOWPLANNER_H
#pragma once

#include <map>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "DDRelocationQueue.h"
#include "fdbserver/core/DDStateView.h"

// Compares what the placement keys say needs repair with the relocations the queue holds, over two successive readings, and
// reports the differences. The comparison issues nothing; the caller may repair what it reports as Missed.
//
// A shard needs repair when it has no destination and lists no source, fewer sources than a team, a source that is not in the server
// list, or a source on an excluded or failed server. The DD's own view of its servers (failed, wrong configuration, undesired) is an
// input, because the keys do not show it. Still invisible: a team that breaks the replication policy, and the wiggle, which is not a
// repair, so the queue's work for a bad team looks spurious.
namespace ddshadow {

// Servers the DD moves data off for reasons the keys do not show.
struct ServerConditions {
	std::set<UID> failed; // no longer holds the data
	std::set<UID> wrongConfiguration; // holds the data; the team tracker treats its teams as unhealthy
	std::set<UID> undesired; // holds the data
	bool operator==(const ServerConditions&) const = default;
};

enum class Kind {
	Missed, // needs repair in two successive readings, for longer than the DD's grace, and no repair relocation covers it
	Late, // a repair relocation covers it, but was queued long after the planner first saw the need
	Spurious, // a repair relocation held in two successive readings for a range the keys show healthy and not moving in both
};
const char* toString(Kind k);

struct Disagreement {
	Kind kind;
	KeyRange range;
	std::string reason; // NoSource, UnderReplicated, UnknownSource, OnExcludedServer, OnFailedServer, OnWrongConfiguration,
	                    // OnUndesiredServer; Healthy for Spurious
	double ageSeconds = 0; // Missed: since the planner first saw the need; Late: queue time minus that; Spurious: the entry's age
	int priority = -1;
	int healthPriority = -1;
	int liveSources = -1; // Missed: sources in the server list and not failed; an excluded source still holds the data
};

struct Report {
	int shards = 0;
	int needRepair = 0; // shards with a repair condition and no destination
	int moving = 0; // shards with a destination
	int attended = 0; // of needRepair, covered by a repair relocation in this or the previous reading
	int missed = 0;
	int late = 0;
	int spurious = 0;
	int queueEntries = 0;
	int repairEntries = 0;
	std::vector<Disagreement> disagreements;
	// Every need that no repair entry in this reading's queue covers, whatever its age: what to repair when acting on one reading.
	std::vector<Disagreement> unattended;
};

// True for a relocation that is a repair: a health priority other than healthy, redundant and wiggle, or the failed-team priority.
bool isRepairEntry(const QueuedRelocation& e);

// The needs to repair, fewest live sources first, at most `max`: the Missed ones, or with `immediate` every unattended one.
std::vector<Disagreement> repairsToIssue(const Report& report, int max, bool immediate = false);

// The priority the team tracker gives the team of a Missed need: by replicas left when fewer live sources than a team, else
// unhealthy for a source in the wrong configuration and the undesired-server priority otherwise (an excluded or undesired source).
int repairPriority(const Disagreement& need, int expectedTeamSize);

class ShadowPlanner {
public:
	Report update(const ddstate::Snapshot& snapshot,
	              const std::vector<QueuedRelocation>& queue,
	              double now,
	              int expectedTeamSize,
	              double lateSeconds,
	              const ServerConditions& conditions = {});
	void reset();

private:
	struct Seen {
		Key end;
		std::string reason;
		double firstSeen = 0;
		int readings = 0;
	};
	std::map<Key, Seen> seen; // by shard begin key
	std::vector<QueuedRelocation> previousQueue;
	std::vector<std::pair<Key, Key>> previousExplained; // shards that needed repair or were moving, in key order
	int readingsDone = 0;
};

} // namespace ddshadow

#endif
