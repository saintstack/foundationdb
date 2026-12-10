/*
 * DDRestartMovesWorkload.cpp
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

#include "fdbclient/FDBOptions.g.h"
#include "fdbclient/ManagementAPI.h"
#include "fdbclient/NativeAPI.h"
#include "fdbclient/StorageCheckpoint.h"
#include "fdbclient/SystemData.h"
#include "fdbrpc/simulator.h"
#include "fdbserver/core/DDStateView.h"
#include "fdbserver/core/MoveKeys.h"
#include "fdbserver/core/TesterInterface.h"
#include "fdbserver/tester/workloads.h"

// Forces a data distributor restart while persisted data moves exist, then checks that none is stranded: a stranded
// move would keep the excluded server from ever draining, or leave its persisted data move behind.
//
// The excluded server makes the distributor start many moves at once; once enough are persisted the workload takes
// the move keys lock, which makes the running distributor quit. The next one resumes the persisted moves.
struct DDRestartMovesWorkload : TestWorkload {
	static constexpr auto NAME = "DDRestartMoves";

	bool enabled;
	double startDelay;
	int minPersistedMoves;
	double waitForMovesSeconds;
	int restarts;
	double drainTimeout;
	bool ok = true;

	explicit DDRestartMovesWorkload(WorkloadContext const& wcx) : TestWorkload(wcx) {
		enabled = !clientId && g_network->isSimulated();
		startDelay = getOption(options, "startDelay"_sr, 20.0);
		minPersistedMoves = getOption(options, "minPersistedMoves"_sr, 3);
		waitForMovesSeconds = getOption(options, "waitForMovesSeconds"_sr, 120.0);
		restarts = getOption(options, "restarts"_sr, 1);
		drainTimeout = getOption(options, "drainTimeout"_sr, 1500.0);
		if (g_network->isSimulated()) {
			fdbSimulationPolicyState().allowLogSetKills = false;
		}
	}

	void disableFailureInjectionWorkloads(std::set<std::string>& out) const override {
		// Machine kills and reboots would restart the distributor on their own and hide what is being tested.
		out.insert("all");
	}

	Future<Void> setup(Database const& cx) override { return Void(); }

	Future<Void> start(Database const& cx) override {
		if (!enabled) {
			return Void();
		}
		return workloadMain(cx);
	}

	Future<bool> check(Database const& cx) override { return ok; }

	void getMetrics(std::vector<PerfMetric>&) override {}

	// Moves that a distributor started and has not finished, so a new distributor has to resume them.
	Future<std::set<UID>> readPersistedMoves(Database cx) {
		Transaction tr(cx);
		while (true) {
			Error err;
			try {
				tr.setOption(FDBTransactionOptions::READ_SYSTEM_KEYS);
				tr.setOption(FDBTransactionOptions::LOCK_AWARE);
				RangeResult moves = co_await tr.getRange(dataMoveKeys, CLIENT_KNOBS->TOO_MANY);
				std::set<UID> ids;
				for (auto const& kv : moves) {
					DataMoveMetaData meta = decodeDataMoveValue(kv.value);
					if (meta.getPhase() != DataMoveMetaData::Deleting) {
						ids.insert(decodeDataMoveKey(kv.key));
					}
				}
				co_return ids;
			} catch (Error& e) {
				err = e;
			}
			co_await tr.onError(err);
		}
	}

	// A storage server that can go away without taking a log or the cluster with it.
	Future<Optional<AddressExclusion>> pickServerToExclude(Database cx) {
		std::set<AddressExclusion> servers;
		Transaction tr(cx);
		while (true) {
			Error err;
			try {
				servers.clear();
				tr.setOption(FDBTransactionOptions::READ_SYSTEM_KEYS);
				tr.setOption(FDBTransactionOptions::LOCK_AWARE);
				std::vector<std::pair<StorageServerInterface, ProcessClass>> results =
				    co_await NativeAPI::getServerListAndProcessClasses(&tr);
				for (auto& [ssi, p] : results) {
					if (!g_simulator->isProtectedAddress(ssi.address())) {
						servers.insert(AddressExclusion(ssi.address().ip, ssi.address().port));
					}
				}
				Optional<Standalone<StringRef>> value = co_await tr.get(logsKey);
				ASSERT(value.present());
				for (auto const& log : decodeLogsValue(value.get()).first) {
					servers.erase(AddressExclusion(log.second.ip, log.second.port));
				}
				break;
			} catch (Error& e) {
				err = e;
			}
			co_await tr.onError(err);
		}
		if (servers.empty()) {
			co_return Optional<AddressExclusion>();
		}
		co_return *std::next(servers.begin(), deterministicRandom()->randomInt(0, servers.size()));
	}

	// Samples the typed state view while the server drains: the view must cover the keyspace without gaps, no shard may
	// lose all its sources, and the excluded server's shard count is traced so the drain can be followed.
	Future<Void> sampleStateView(Database cx, UID excludedId) {
		while (true) {
			ddstate::Snapshot snap = co_await ddstate::readSnapshot(cx);
			std::map<ddstate::ConditionType, int> counts = ddstate::countByType(ddstate::evaluate(snap));
			int onServer = 0;
			bool contiguous = !snap.shards.empty() && snap.shards.front().range.begin == allKeys.begin &&
			                  snap.shards.back().range.end == allKeys.end;
			for (size_t i = 0; i < snap.shards.size(); i++) {
				const auto& src = snap.shards[i].src;
				onServer += std::find(src.begin(), src.end(), excludedId) != src.end();
				contiguous = contiguous && (i == 0 || snap.shards[i - 1].range.end == snap.shards[i].range.begin);
			}
			TraceEvent("DDStateViewSample")
			    .detail("Shards", snap.shards.size())
			    .detail("OnExcludedServer", onServer)
			    .detail("Moving", counts[ddstate::ConditionType::Moving])
			    .detail("DataMoves", snap.dataMoves.size())
			    .detail("NoSource", counts[ddstate::ConditionType::NoSource])
			    .detail("Contiguous", contiguous);
			if (!contiguous || counts[ddstate::ConditionType::NoSource] > 0) {
				ok = false;
				TraceEvent(SevError, "DDStateViewInvariantBroken")
				    .detail("Contiguous", contiguous)
				    .detail("NoSource", counts[ddstate::ConditionType::NoSource]);
			}
			co_await delay(2.0);
		}
	}

	Future<Optional<UID>> excludedServerId(Database cx, AddressExclusion exclusion) {
		ddstate::Snapshot snap = co_await ddstate::readSnapshot(cx);
		for (const auto& server : snap.servers) {
			if (exclusion.excludes(server.address)) {
				co_return server.id;
			}
		}
		co_return Optional<UID>();
	}

	Future<Void> workloadMain(Database cx) {
		co_await delay(startDelay);
		Optional<AddressExclusion> server = co_await pickServerToExclude(cx);
		if (!server.present()) {
			TraceEvent("DDRestartMovesQuitEarly").detail("Reason", "NoEligibleServer");
			co_return;
		}
		std::vector<AddressExclusion> exclusion{ server.get() };
		Optional<UID> excludedId = co_await excludedServerId(cx, server.get());
		co_await excludeServers(cx, exclusion);
		Future<Void> sampler = excludedId.present() ? sampleStateView(cx, excludedId.get()) : Future<Void>(Never());

		std::set<UID> persisted;
		double deadline = now() + waitForMovesSeconds;
		while (now() < deadline) {
			persisted = co_await readPersistedMoves(cx);
			if (persisted.size() >= static_cast<size_t>(minPersistedMoves)) {
				break;
			}
			co_await delay(0.1);
		}
		TraceEvent("DDRestartMovesPersisted")
		    .detail("Server", server.get().toString())
		    .detail("PersistedMoves", persisted.size())
		    .detail("Enough", persisted.size() >= static_cast<size_t>(minPersistedMoves));

		for (int i = 0; i < restarts; i++) {
			co_await takeMoveKeysLock(cx, UID());
			TraceEvent("DDRestartMovesLockTaken").detail("Restart", i);
			if (i + 1 < restarts) {
				co_await delay(deterministicRandom()->random01() * 10.0);
			}
		}

		co_await drain(cx, exclusion, persisted);
		if (excludedId.present()) {
			ddstate::Snapshot snap = co_await ddstate::readSnapshot(cx);
			int stillOnServer = 0;
			for (const auto& shard : snap.shards) {
				stillOnServer += std::find(shard.src.begin(), shard.src.end(), excludedId.get()) != shard.src.end();
			}
			TraceEvent("DDStateViewFinal").detail("ShardsStillOnExcludedServer", stillOnServer);
			if (stillOnServer > 0) {
				ok = false;
				TraceEvent(SevError, "DDStateViewPotentialNotZero").detail("Shards", stillOnServer);
			}
		}
		co_await includeServers(cx, std::vector<AddressExclusion>(1));
	}

	Future<Void> drain(Database cx, std::vector<AddressExclusion> exclusion, std::set<UID> persisted) {
		std::set<NetworkAddress> inProgress;
		try {
			inProgress = co_await timeoutError(checkForExcludingServers(cx, exclusion, true), drainTimeout);
		} catch (Error& e) {
			if (e.code() != error_code_timed_out) {
				throw;
			}
			inProgress.insert(NetworkAddress());
		}
		if (!inProgress.empty()) {
			ok = false;
			TraceEvent(SevError, "DDRestartMovesExcludeStuck").detail("Server", exclusion[0].toString());
			co_return;
		}

		// Exclusion finished, so every move is done or cancelled; only cleanup of persisted entries is left.
		double deadline = now() + 60.0;
		std::set<UID> left;
		while (true) {
			std::set<UID> current = co_await readPersistedMoves(cx);
			left.clear();
			std::set_intersection(
			    persisted.begin(), persisted.end(), current.begin(), current.end(), std::inserter(left, left.end()));
			if (left.empty()) {
				break;
			}
			if (now() > deadline) {
				ok = false;
				TraceEvent(SevError, "DDRestartMovesStranded")
				    .detail("Stranded", left.size())
				    .detail("FirstDataMoveID", *left.begin());
				co_return;
			}
			co_await delay(1.0);
		}
		TraceEvent("DDRestartMovesDrained").detail("PersistedAtRestart", persisted.size());
	}
};

WorkloadFactory<DDRestartMovesWorkload> DDRestartMovesWorkloadFactory;
