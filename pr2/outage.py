#!/usr/bin/env python3
"""Run ONE real rebalance_disk execution while one broker stops responding, and report how Cruise Control tracked it.

BUGS-TO-FIX "NEW / Backend 1": Cruise Control marked intra-broker movements DEAD ("the destination disk is down")
when a describeReplicaLogDirs request got no answer in time -- on a large production cluster, every time it lost its
connection to Kafka -- while Kafka went on and finished them, and it then started more movements on those brokers
than the concurrency allows.

The outage is a `docker pause` of one broker: its TCP connections stay open and it answers nothing, so every
request to it times out, which is what a lost connection looks like to Cruise Control. Pauses stay under the broker
session timeout (9 s), so the controller never fences the broker -- it stays in the metadata, as during the real
outages. The paused broker must not be the KRaft quorum leader (checked).

    pr2/outage.py <label> track [--broker 2] [--cycles 6] [--pause 6] [--gap 4] [--at-mb 15]
        pause the broker in cycles during the execution and let it finish
    pr2/outage.py <label> stop [--broker 2] [--pause 8] [--stop-after 1] [--at-mb 15]
        pause the broker once, stop the execution during the pause, and unpause

Writes pr2/runs/<label>.json and prints the report. The broker is ALWAYS unpaused on exit.
"""
import argparse
import atexit
import glob
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import stopexec as S  # noqa: E402  (reuses its CC / host-scan / kafka-log-dirs helpers)

LAB = S.LAB
CC = S.CC
CONCURRENCY = 1      # concurrent_intra_broker_partition_movements of the request: a second move on a broker shows a false DEAD
paused = set()


def docker(*args):
    return subprocess.run(["docker", *args], capture_output=True, text=True, timeout=60, stdin=subprocess.DEVNULL)


def pause(broker):
    docker("pause", f"cclab-kafka{broker}")
    paused.add(broker)


def unpause(broker):
    docker("unpause", f"cclab-kafka{broker}")
    paused.discard(broker)


def unpause_all(*_):
    for b in list(paused):
        unpause(b)


def quorum_leader():
    r = subprocess.run(["docker", "compose", "exec", "-T", "kafka3", "/opt/kafka/bin/kafka-metadata-quorum.sh",
                        "--bootstrap-server", "kafka3:9092", "describe", "--status"],
                       cwd=LAB, capture_output=True, text=True, timeout=60, stdin=subprocess.DEVNULL)
    m = re.search(r"LeaderId:\s+(\d+)", r.stdout)
    return int(m.group(1)) if m else None


TASK_RE = re.compile(r"INTRA_BROKER_REPLICA_ACTION\((\d+)\), \{([^,]+),")


def log_events(since):
    """The lines of this run that matter, from the CC log and the files it rotated into (it rotates within minutes)."""
    out = {"killed": [], "deadAtSubmission": [], "noResponse": 0, "noResponseOnExecute": 0, "skipCancel": [],
           "reexecuted": 0, "lines": []}
    lines = []
    for path in glob.glob(S.CC_LOG + "*"):
        try:
            with open(path, errors="replace") as f:
                lines += [ln for ln in f if ln[1:24] >= since]
        except OSError:
            pass
    lines.sort(key=lambda ln: ln[1:24])
    for line in (ln.rstrip("\n") for ln in lines):
        if "Killing execution for task" in line:
            m = TASK_RE.search(line)
            reason = line.split(" because ", 1)[1].split(" (com.")[0] if " because " in line else "?"
            out["killed"].append({"broker": int(m.group(1)), "tp": m.group(2), "reason": reason, "at": line[1:24]} if m else line)
        elif "mark task dead" in line:
            m = TASK_RE.search(line)
            out["deadAtSubmission"].append({"broker": int(m.group(1)), "tp": m.group(2), "at": line[1:24]} if m else line)
        elif "Skip cancelling task" in line:
            m = TASK_RE.search(line)
            out["skipCancel"].append({"broker": int(m.group(1)), "tp": m.group(2)} if m else line)
        elif "No response in" in line and "fetching logdir information" in line:
            out["noResponse"] += 1
        elif "Encounter exception" in line and "fetching logdir information" in line:
            out["noResponse"] += 1           # the build before the fix logs a failed lookup this way
        elif "No response in time when trying to execute task" in line:
            out["noResponseOnExecute"] += 1
        elif "Reexecuting tasks" in line:
            out["reexecuted"] += 1
        if any(k in line for k in ("Killing execution", "mark task dead", "Skip cancelling", "No response in",
                                   "Finished tasks", "intra-broker partition movements", "Reexecuting",
                                   "fetching logdir information", "Waiting for the rollback")):
            out["lines"].append(line[:400])
    return out


def main(argv):
    ap = argparse.ArgumentParser()
    ap.add_argument("label")
    ap.add_argument("mode", choices=["track", "stop"])
    ap.add_argument("--broker", type=int, default=2)
    ap.add_argument("--cycles", type=int, default=10)
    ap.add_argument("--pause", type=float, default=None, help="seconds per pause (track 6, stop 8)")
    ap.add_argument("--gap", type=float, default=4.0, help="track: seconds between pauses")
    ap.add_argument("--stop-after", type=float, default=1.0, help="stop: seconds into the pause to stop")
    ap.add_argument("--at-mb", type=float, default=50.0, help="start once a future replica on the broker holds this")
    ap.add_argument("--settle", type=int, default=30)
    ap.add_argument("--timeout", type=int, default=2400)
    args = ap.parse_args(argv)
    pause_s = args.pause if args.pause is not None else (6.0 if args.mode == "track" else 8.0)
    B = args.broker

    atexit.register(unpause_all)
    signal.signal(signal.SIGINT, lambda *a: (unpause_all(), sys.exit(130)))
    signal.signal(signal.SIGTERM, lambda *a: (unpause_all(), sys.exit(143)))

    if S.executor_state(verbose=False).get("state") != "NO_TASK_IN_PROGRESS":
        print("FATAL: the executor is busy -- refusing to start")
        return 1
    leader = quorum_leader()
    if leader == B:
        print(f"FATAL: broker {B} is the KRaft quorum leader; pause another broker (--broker)")
        return 1
    build = open(os.path.join(LAB, "cc", ".running-build")).read().strip().replace("\t", " ")
    print(f"label  : {args.label}   mode: {args.mode}   build on :9090: {build}")
    print(f"outage : docker pause cclab-kafka{B}, {pause_s:g} s" +
          (f" x {args.cycles}, {args.gap:g} s apart" if args.mode == "track" else f", stop {args.stop_after:g} s into it") +
          f", once a future replica on broker {B} holds {args.at_mb:g} MB  (quorum leader: {leader})")
    if S.host_scan("-future"):
        print("FATAL: future replicas exist before the run -- reset the lab first")
        return 1
    before = S.kafka_log_dirs()
    if "error" in before:
        print(f"FATAL: kafka-log-dirs failed: {before['error']}")
        return 1
    before_place = S.placement(before)
    log_since = time.strftime("%Y-%m-%d %H:%M:%S,000")

    query = f"rebalance?rebalance_disk=true&dryrun=false&json=true&concurrent_intra_broker_partition_movements={CONCURRENCY}"
    print(f"request: POST {query}")
    threading.Thread(target=lambda: S.post(f"{CC}/{query}"), daemon=True).start()

    t0 = time.time()
    outage = {"started": None, "ended": None, "pauses": [], "stopAt": None}
    in_flight_at_stop = []

    def run_outage():
        outage["started"] = round(time.time() - t0, 1)
        if args.mode == "track":
            for _ in range(args.cycles):
                p0 = time.time() - t0
                pause(B)
                time.sleep(pause_s)
                unpause(B)
                outage["pauses"].append([round(p0, 1), round(time.time() - t0, 1)])
                time.sleep(args.gap)
        else:
            p0 = time.time() - t0
            pause(B)
            time.sleep(args.stop_after)
            in_flight_at_stop.extend(sorted(tp for (b, tp) in S.host_scan("-future") if b == B))
            st, body, _ = S.post(f"{CC}/stop_proposal_execution?json=true", timeout=30)
            outage["stopAt"] = [round(time.time() - t0, 1), st]
            time.sleep(max(0.0, pause_s - args.stop_after))
            unpause(B)
            outage["pauses"].append([round(p0, 1), round(time.time() - t0, 1)])
        outage["ended"] = round(time.time() - t0, 1)

    outage_thread = None
    max_futures = {b: 0 for b in S.BROKERS}
    max_dead, seen_execution, idle_at, last_shape = 0, False, None, None
    futures_seen = {}           # (broker, tp) -> [first t, last t, max MB, dest logdir]
    while time.time() - t0 < args.timeout:
        now = round(time.time() - t0, 1)
        st = S.executor_state()
        state = st.get("state", "?")
        fut = S.host_scan("-future")
        for b in S.BROKERS:
            max_futures[b] = max(max_futures[b], sum(1 for (fb, _) in fut if fb == b))
        for (b, tp), (ld, sz) in fut.items():
            rec = futures_seen.setdefault(f"{b}:{tp}", [now, now, 0.0, ld])
            rec[1] = now
            rec[2] = max(rec[2], round(sz / S.MB, 1))
        n_dead = len(st.get("deadIntraBrokerPartitionMovement") or [])
        max_dead = max(max_dead, n_dead)
        if state in S.TASK_IN_PROGRESS_STATES:
            seen_execution = True
        if outage_thread is None and any(b == B and sz / S.MB >= args.at_mb for (b, _), (_, sz) in fut.items()):
            outage_thread = threading.Thread(target=run_outage, daemon=True)
            outage_thread.start()
        shape = (state, tuple(sorted(fut)), n_dead, len(st.get("completedIntraBrokerPartitionMovement") or []),
                 tuple(sorted(paused)))
        if shape != last_shape:
            last_shape = shape
            per_broker = " ".join(f"b{b}:{sum(1 for (fb, _) in fut if fb == b)}" for b in S.BROKERS)
            print(f"  t={now:6.1f}s {state:<46s} futures {per_broker}  done/dead "
                  f"{len(st.get('completedIntraBrokerPartitionMovement') or [])}/{n_dead}"
                  f"{'   [broker %d PAUSED]' % B if paused else ''}", flush=True)
        outage_done = outage_thread is not None and not outage_thread.is_alive()
        if seen_execution and state == "NO_TASK_IN_PROGRESS" and (outage_done or outage_thread is None):
            if idle_at is None:
                idle_at = now
            if not fut and now - idle_at >= args.settle:
                break
            if now - idle_at >= args.settle * 10:
                break
        time.sleep(0.5)
    unpause_all()

    after = S.kafka_log_dirs()
    after_place = S.placement(after)
    ev = log_events(log_since)

    def fate(b, tp):
        src, dst = before_place.get((b, tp)), after_place.get((b, tp))
        return {"from": src, "to": dst, "moved": src != dst}

    dead = ev["killed"] + [dict(d, reason="dead at submission") for d in ev["deadAtSubmission"] if isinstance(d, dict)]
    for d in dead:
        if isinstance(d, dict):
            d.update(fate(d["broker"], d["tp"]))
            d["futureSeen"] = futures_seen.get(f"{d['broker']}:{d['tp']}")
    report = {
        "label": args.label, "mode": args.mode, "build": build, "broker": B, "pause_s": pause_s, "outage": outage,
        "maxConcurrentFuturesByBroker": max_futures, "concurrencyLimit": CONCURRENCY,
        "maxDeadInState": max_dead, "dead": dead, "logdirLookupsWithoutResponse": ev["noResponse"],
        "executeWithoutResponse": ev["noResponseOnExecute"], "reexecuted": ev["reexecuted"],
        "skipCancel": ev["skipCancel"], "inFlightAtStop": in_flight_at_stop,
        "inFlightAtStopFate": {tp: fate(B, tp) for tp in in_flight_at_stop},
        "futuresLeft": sorted(f"{b}:{tp}" for (b, tp) in S.host_scan("-future")),
        "futuresSeen": futures_seen, "idleAt": idle_at, "logLines": ev["lines"],
    }
    os.makedirs(os.path.join(LAB, "pr2", "runs"), exist_ok=True)
    with open(os.path.join(LAB, "pr2", "runs", f"{args.label}.json"), "w") as f:
        json.dump(report, f, indent=1, default=str)

    S.hr() if hasattr(S, "hr") else print("-" * 66)
    print(f"RESULT {args.label}  ({build})")
    print(f"  outage           : {len(outage['pauses'])} pause(s) of broker {B}: {outage['pauses']}"
          + (f"; stop at {outage['stopAt']}" if outage["stopAt"] else ""))
    print(f"  lookups w/o reply: {ev['noResponse']}   sends w/o reply: {ev['noResponseOnExecute']}   re-sends: {ev['reexecuted']}")
    print(f"  DEAD tasks       : {len(dead)}")
    for d in dead:
        if isinstance(d, dict):
            print(f"     b{d['broker']} {d['tp']:<24s} {d['reason'][:60]:<60s} -> replica {d['from']} -> {d['to']}"
                  f"{'  (MOVED ANYWAY)' if d['moved'] else ''}")
    print(f"  max futures/broker: {max_futures}  (limit {CONCURRENCY})"
          + ("  <-- LIMIT EXCEEDED" if max(max_futures.values()) > CONCURRENCY else ""))
    if args.mode == "stop":
        print(f"  in flight at stop : {in_flight_at_stop}")
        for tp, fa in report["inFlightAtStopFate"].items():
            print(f"     {tp:<24s} {fa['from']} -> {fa['to']}  {'FINISHED BY KAFKA (not rolled back)' if fa['moved'] else 'rolled back'}")
        print(f"  skip-cancel lines : {len(ev['skipCancel'])}")
    print(f"  futures left      : {report['futuresLeft'] or 'none'}")
    print(f"  executor idle at  : t={idle_at}s")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    finally:
        unpause_all()
