#!/usr/bin/env python3
"""Replays a harness op log (DD_FULL_HARNESS_OPLOG) through design/tla/Reconciler.tla with TLC.

Usage: conform.py OPLOG [--keep DIR]

The log is converted to a Trace in ConformData.tla, Conform.tla steps Reconciler's actions in log order, and TLC reports either that
the whole trace was replayed or the first event the specification does not allow. Needs TLA2TOOLS or ~/.cache/tlaplus/tla2tools.jar.
"""
import json, os, re, shutil, subprocess, sys, tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
TLA = os.path.dirname(HERE)
JAR = os.environ.get("TLA2TOOLS", os.path.expanduser("~/.cache/tlaplus/tla2tools.jar"))


def s(x):
    return '"%s"' % x


def tset(xs):
    return "{" + ", ".join(s(x) for x in xs) + "}"


def runs(path):
    """The log holds one run per fixture; a run starts at the first init after another event."""
    out, cur, prev = [], [], None
    for l in open(path):
        if not l.strip():
            continue
        e = json.loads(l)
        if e["op"] == "init" and prev not in (None, "init"):
            out.append(cur)
            cur = []
        cur.append(e)
        prev = e["op"]
    if cur:
        out.append(cur)
    return out


def convert(events):
    names = {}

    def srv(u):
        if u not in names:
            names[u] = "s%d" % (len(names) + 1)
        return names[u]

    owners, has, want, moves, ptarget = {}, {}, {}, {}, {}
    initial = {}
    trace, src = [], []
    active = max_active = 0
    unsupported = 0

    def emit(i, **kw):
        trace.append(kw)
        src.append(i)

    for i, e in enumerate(events):
        op = e["op"]
        if op == "init":
            r = "r%d" % e["shard"]
            owners[r] = sorted(srv(u) for u in e["owners"])
            initial[r] = list(owners[r])
            has[r] = set(owners[r])
            want[r] = set(owners[r])
        elif op == "exclude":
            emit(i, a="Exclude", s=srv(e["server"]))
        elif op == "start":
            if e["last"] - e["first"] != 1:
                unsupported += 1
                continue
            r = "r%d" % e["first"]
            dest = set(srv(u) for u in e["dest"])
            if r in ptarget and not (e["resumed"] and ptarget[r] == dest):
                # a new move over a persisted destination replaces it (original format: no cleanup event precedes it)
                if want[r] != dest:
                    want[r] = dest
                    emit(i, a="Propose", r=r, t=sorted(dest))
                emit(i, a="Replan", r=r)
                has[r] = has[r] & set(owners[r])
                active -= 1
                del ptarget[r]
            moves[e["move"]] = (r, dest)
            if r in ptarget:
                emit(i, a="Adopt", r=r)
            else:
                ptarget[r] = dest
                if want[r] != dest:
                    want[r] = dest
                    emit(i, a="Propose", r=r, t=sorted(dest))
                emit(i, a="Start", r=r)
                active += 1
                max_active = max(max_active, active)
        elif op == "fetched":
            if e["move"] in moves:
                r, dest = moves[e["move"]]
                for x in sorted(dest - has[r]):
                    emit(i, a="Fetch", s=x, r=r)
                    has[r].add(x)
        elif op == "finish":
            if e["move"] in moves:
                r, dest = moves.pop(e["move"])
                ptarget.pop(r, None)
                emit(i, a="Finish", r=r)
                owners[r] = sorted(dest)
                has[r] = set(dest)
                active -= 1
        elif op == "cleanup":
            if e["move"] in moves:
                r, dest = moves.pop(e["move"])
                ptarget.pop(r, None)
                emit(i, a="Cancel", r=r)
                has[r] = has[r] & set(owners[r])
                active -= 1
        elif op == "kill":
            emit(i, a="Crash")
    if unsupported:
        print("note: %d multi-shard moves skipped (merges are not modelled)" % unsupported)
    return events, trace, src, initial, names, max(max_active, 1)


def render(owners, names, trace):
    servers = sorted(names.values(), key=lambda x: int(x[1:]))
    ranges = sorted(owners, key=lambda x: int(x[1:]))

    def rec(t):
        parts = []
        for k, v in t.items():
            parts.append("%s |-> %s" % (k, tset(v) if isinstance(v, (list, set)) else s(v)))
        return "[" + ", ".join(parts) + "]"

    out = ["---- MODULE ConformData ----", "EXTENDS TLC, Sequences"]
    out.append("CServers == " + tset(servers))
    out.append("CRanges == " + tset(ranges))
    out.append("DInit == " + " @@ ".join("(%s :> %s)" % (s(r), tset(owners[r])) for r in ranges))
    out.append("CSpare == {}")
    out.append("CWeight == [r \\in CRanges |-> 1]")
    out.append("Trace == <<" + ",\n  ".join(rec(t) for t in trace) + ">>")
    out.append("====")
    return "\n".join(out) + "\n"


CFG = """SPECIFICATION CSpec
CONSTANTS
    Servers <- CServers
    Ranges <- CRanges
    InitOwners <- DInit
    SpareRanges <- CSpare
    MaxSplits = 0
    InitWeight <- CWeight
    K = 3
    Budget = %d
    MaxFailures = 0
    MaxCrashes = 100000
    MaxProposals = 1000000
    MaxExcludes = 1000000
    ValidateProposals = TRUE
    CheckFetched = TRUE
    AddBeforeRemove = TRUE
    Adopt = TRUE
    RecheckExcluded = TRUE
    PolicyRepairs = TRUE
    ReportBlocked = TRUE
    Replan = TRUE
INVARIANTS TypeOK DataAvailable OwnersHaveData FloorHeld BudgetHeld NotReplayed
"""


def replay(events, keep):
    mode = next((e for e in events if e["op"] == "mode"), None)
    persisted = any(e["op"] == "start" for e in events) if mode is None else mode["persist"] or mode["keyServers"]
    if not persisted:
        print("skipped: this shard location format keeps no record of a move in flight, so a kill loses it (outside the model)")
        return 0
    events, trace, src, owners, names, budget = convert(events)
    work = keep or tempfile.mkdtemp(prefix="conform.")
    os.makedirs(work, exist_ok=True)
    shutil.copy(os.path.join(TLA, "Reconciler.tla"), work)
    shutil.copy(os.path.join(HERE, "Conform.tla"), work)
    open(os.path.join(work, "ConformData.tla"), "w").write(render(owners, names, trace))
    open(os.path.join(work, "Conform.cfg"), "w").write(CFG % budget)
    print("%d log events, %d trace steps, %d servers, %d ranges, budget %d (the most moves in flight in the log)"
          % (len(events), len(trace), len(names), len(owners), budget))
    out = subprocess.run(["java", "-XX:+UseParallelGC", "-cp", JAR, "tlc2.TLC", "-workers", "1", "-metadir",
                          os.path.join(work, "meta"), "-config", "Conform.cfg", "Conform.tla"],
                         cwd=work, capture_output=True, text=True).stdout
    open(os.path.join(work, "tlc.out"), "w").write(out)
    poss = [int(m) for m in re.findall(r"pos = (\d+)", out)]
    last = poss[-1] if poss else 0
    if "Invariant NotReplayed is violated" in out:
        print("REPLAYED: every one of the %d steps is an allowed step of Reconciler.tla" % len(trace))
        rc = 0
    elif "Deadlock reached" in out or re.search(r"Invariant \w+ is violated", out):
        why = re.search(r"Invariant (\w+) is violated", out)
        step = last if "Deadlock reached" in out else last - 1
        print("MISMATCH at step %d of %d: %s" % (step, len(trace), ("invariant " + why.group(1)) if why else "no allowed step"))
        if 1 <= step <= len(trace):
            print("  step :", json.dumps(trace[step - 1]))
            print("  event:", json.dumps(events[src[step - 1]]))
        rc = 1
    else:
        print("ERROR: unexpected TLC output; see", os.path.join(work, "tlc.out"))
        print(out[-600:])
        rc = 2
    if not keep:
        shutil.rmtree(work, ignore_errors=True)
    return rc


def main():
    args = sys.argv[1:]
    keep = None
    if "--keep" in args:
        i = args.index("--keep")
        keep = args[i + 1]
        del args[i:i + 2]
    rcs = []
    for n, events in enumerate(runs(args[0])):
        print("== run %d" % (n + 1))
        rcs.append(replay(events, keep and "%s.%d" % (keep, n + 1)))
    sys.exit(max(rcs) if rcs else 2)


if __name__ == "__main__":
    main()
