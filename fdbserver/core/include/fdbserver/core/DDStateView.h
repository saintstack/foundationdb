/*
 * DDStateView.h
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

#ifndef FDBSERVER_CORE_DDSTATEVIEW_H
#define FDBSERVER_CORE_DDSTATEVIEW_H
#pragma once

#include <map>
#include <string>
#include <vector>

#include "fdbclient/NativeAPI.h"
#include "fdbclient/StorageCheckpoint.h"
#include "flow/flow.h"

// A read-only, typed view of the data distribution state that is stored in the system keyspace: where each shard
// lives, which servers exist and are excluded, and which data moves are persisted. It is computed on demand from the
// keys and never from the data distributor's memory, so it can be used to check the distributor from outside, and it
// takes no lock and writes nothing.
//
// Limits: the keyServers scan is paged, one transaction per page, so a snapshot is not one consistent version
// (`readVersionBegin` and `readVersionEnd` bracket it). Only address exclusions are read; locality exclusions are
// reported through `localityExclusionsPresent` but not resolved to servers. Sizes are not read, so progress is counted
// in shards, not bytes.
namespace ddstate {

struct ServerView {
	UID id;
	NetworkAddress address;
	bool excluded = false; // matched by an exclusion address
	bool failed = false; // matched by a failed-server address
	bool tss = false;
};

struct ShardView {
	KeyRange range;
	std::vector<UID> src;
	std::vector<UID> dest; // empty unless the shard is being moved
	UID srcId; // data move ids from shard-encoded metadata; UID() for tag-based metadata
	UID destId;
};

struct DataMoveView {
	UID id;
	int phase = DataMoveMetaData::InvalidPhase;
	std::vector<KeyRange> ranges;
	std::vector<UID> src;
	std::vector<UID> dest;
};

struct Snapshot {
	Version readVersionBegin = invalidVersion;
	Version readVersionEnd = invalidVersion;
	bool localityExclusionsPresent = false;
	std::vector<ServerView> servers;
	std::vector<ShardView> shards; // in key order, covering the keyspace
	std::vector<DataMoveView> dataMoves;
};

enum class ConditionType {
	NoSource, // a shard lists no source server: its data is unreachable through the metadata
	UnknownServer, // a shard or data move names a server that is not in the server list
	UnderReplicated, // fewer sources than the expected team size
	OnExcludedServer, // a source is excluded or failed (progress, not a fault)
	ExcludedDestination, // a destination is excluded or failed: placement should never choose one
	Moving, // the shard has a destination
	MoveWithoutDataMove, // a shard-encoded destination names a data move that is not persisted
	DataMoveUnreferenced, // a persisted data move that no shard names as its destination
	DataMoveDeleting, // a cancelled data move whose cleanup has not finished
};

const char* toString(ConditionType t);

struct Condition {
	ConditionType type;
	std::string subject; // a key range, server id or data move id
	std::string detail;
};

// Exclusion progress for one excluded or failed server, counted in shards.
struct ExclusionProgress {
	UID server;
	NetworkAddress address;
	bool failed = false;
	int shardsOnServer = 0; // shards that still list the server as a source: the potential, zero when done
	int shardsMovingOff = 0; // of those, shards that already have a destination without the server
	int shardsNotMoving = 0; // the rest: nothing in the metadata says they are being moved
	int dataMovesTouching = 0; // persisted data moves that name the server as source or destination
};

// Why an exclusion cannot finish, as far as one snapshot shows it. A snapshot cannot tell a stalled move from one that has not
// started yet, so NoMoveInFlight is a hint to look again, not a verdict: a stall is the same answer in successive snapshots.
enum class BlockedReason {
	None,
	NotEnoughServers, // fewer servers are neither excluded nor failed nor testing servers than a team needs
	NoMoveInFlight, // a server still holds shards and none of them has a destination without it
};

const char* toString(BlockedReason r);

// `expectedTeamSize` of 0 skips the UnderReplicated check.
std::vector<Condition> evaluate(const Snapshot& snapshot, int expectedTeamSize = 0);
std::map<ConditionType, int> countByType(const std::vector<Condition>& conditions);
std::vector<ExclusionProgress> exclusionProgress(const Snapshot& snapshot);

// The progress measure of design/dd-reconciler.md for exclusions, counted in shards: every source replica on a failed server
// weighs 100 and every source replica on a server that is excluded and not failed weighs 1. It is zero when no excluded or
// failed server is a source of any shard. A failed server here is one the operator marked failed, not one detected down.
int64_t exclusionPotential(const Snapshot& snapshot);

// None when the potential is zero or nothing in the snapshot blocks it. `expectedTeamSize` of 0 skips the NotEnoughServers check.
BlockedReason blockedReason(const Snapshot& snapshot, int expectedTeamSize = 0);

// A short human-readable report: totals, a count per condition type, and one line per excluded server.
std::string describe(const Snapshot& snapshot, int expectedTeamSize = 0);

// Counts successive readings that show no progress, in two ways. flatReadings: the potential is positive and equal to the previous
// one (a fall, a rise or zero starts the count again). noMoveReadings: the potential is positive and no shard with an excluded or
// failed source has a destination without it; this does not depend on the potential being steady, which it is not while shards are
// still splitting. A reading is stalled when either count reaches the limit.
struct ExclusionProgressTracker {
	struct Reading {
		int64_t potential = 0;
		BlockedReason reason = BlockedReason::None;
		int flatReadings = 0; // successive readings with the same positive potential
		int noMoveReadings = 0; // successive readings with the potential positive and nothing moving off
		bool stalled = false; // either count has reached the limit
	};
	Reading update(const Snapshot& snapshot, int expectedTeamSize, int stallReadings);
	void reset();

private:
	int64_t last = -1;
	int flat = 0;
	int noMove = 0;
};

// One small transaction: the keys of every excluded or failed server and locality joined into one string; empty when there is
// none. Lets a periodic reader skip the shard scan when nothing is excluded or the set has not changed.
Future<std::string> exclusionFingerprint(Database cx);

// Reads the snapshot from the system keyspace. Takes no lock and writes nothing.
Future<Snapshot> readSnapshot(Database cx);

} // namespace ddstate

#endif
