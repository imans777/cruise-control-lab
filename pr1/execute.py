#!/usr/bin/env python3
"""Run ONE real disk rebalance and record which broker was moving data when.

This is the only way to test PR #1's second half. `rebalance_disk_broker_by_broker`
changes nothing about the plan -- the proposals, the data volume and the resulting
layout are identical with and without it -- it changes only the ORDER the executor
hands the intra-broker tasks out in. So the measurement has to be a time series
taken during a dryrun=false execution, and the thing measured is

    the set of brokers with intra-broker tasks IN_PROGRESS, sampled every second

read from /state?substates=executor&verbose=true, where every intra-broker task
carries its own brokerId (ExecutionTask.getJsonStructure puts BROKER_ID on
INTRA_BROKER_REPLICA_ACTION only). Parallel execution shows up to
num.concurrent.intra.broker.partition.movements in flight on EVERY broker at once;
broker by broker shows one broker at a time and never two.

    pr1/execute.py <label> [--broker-by-broker] [--scope 2,3] [--progress-ms N]
                           [--poll 1.0] [--timeout 1800] [--extra k=v]

Writes <PR dir>/runs/exec/<label>.json (raw samples + verdict) and prints the
timeline. The POST happens EXACTLY ONCE: Cruise Control's async protocol invites
you to re-send the request with the User-Task-ID header to collect the result, and
for dryrun=false that starts a SECOND EXECUTION once the first task id is no longer
recognised (measured on this rig on 2026-10-13 -- see HARNESS.md). So this script
posts in a background thread and then watches the EXECUTOR, never the endpoint.
"""
import argparse
import json
import os
import re
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CC = "http://localhost:9090/kafkacruisecontrol"
CC_LOG = os.path.join(LAB, "logs", "kafkacruisecontrol.log")
# The log line ExecutionTaskManager.activeBrokerForIntraBrokerMovements() writes
# when the active broker changes. It is this PR's own INFO line and the only place
# Cruise Control says out loud which broker it decided to run next.
ACTIVE_BROKER_LINE = re.compile(r"Executing intra-broker replica movements of broker (\d+)")
# "User task <uuid>: 2/6 (33.33%) intra-broker partition movements completed. 1114/3342 MB ..."
# One of these per progress tick that finished something. This is the one record of
# the last step: ExecutorState clears its completed map when the execution ends, so
# the final step is missing from the samples but present here.
PROGRESS_LINE = re.compile(r"\[[\d-]+ (\d\d:\d\d:\d\d),\d+\].*?(\d+)/(\d+) \([\d.]+%\) intra-broker partition movements completed")
TASK_IN_PROGRESS_STATES = {
    "INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS",
    "INTRA_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS",
    "LEADER_MOVEMENT_TASK_IN_PROGRESS",
    "STARTING_EXECUTION",
    "STOPPING_EXECUTION",
}


def get(url, timeout=30):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return r.status, r.read().decode("utf-8", "replace")


def post(url, timeout=180, task_id=None):
    req = urllib.request.Request(url, method="POST", data=b"")
    if task_id:
        req.add_header("User-Task-ID", task_id)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read().decode("utf-8", "replace"), dict(r.headers)
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace"), dict(e.headers)


def executor_state(verbose=True):
    url = f"{CC}/state?substates=executor&json=true" + ("&verbose=true" if verbose else "")
    try:
        _, body = get(url, timeout=20)
        return json.loads(body)["ExecutorState"]
    except Exception as e:                                  # noqa: BLE001
        return {"state": "UNREACHABLE", "error": repr(e)}


def dryrun_false_tasks():
    """How many dryrun=false user tasks Cruise Control has seen. Must grow by exactly 1."""
    try:
        _, body = get(f"{CC}/user_tasks?json=true", timeout=20)
        return sum(1 for t in json.loads(body).get("userTasks", []) if "dryrun=false" in t.get("RequestURL", ""))
    except Exception:                                       # noqa: BLE001
        return -1


def tasks_by_broker(state, key):
    """{brokerId: [topic-partition, ...]} for one of the verbose task-detail lists."""
    out = {}
    for t in state.get(key) or []:
        broker = t.get("brokerId")
        tp = t.get("proposal", {}).get("topicPartition", {})
        name = f"{tp.get('topic')}-{tp.get('partition')}"
        out.setdefault(broker, []).append(name)
    return out


def main(argv):
    ap = argparse.ArgumentParser(add_help=True)
    ap.add_argument("label")
    ap.add_argument("--broker-by-broker", action="store_true",
                    help="add rebalance_disk_broker_by_broker=true (PR #1 only)")
    ap.add_argument("--scope", default="", help="destination_broker_ids, e.g. 2,3")
    ap.add_argument("--progress-ms", type=int, default=0,
                    help="execution_progress_check_interval_ms for this request only")
    ap.add_argument("--poll", type=float, default=1.0)
    ap.add_argument("--timeout", type=int, default=1800)
    ap.add_argument("--stall", type=int, default=600,
                    help="give up if nothing finishes for this many seconds")
    ap.add_argument("--extra", default="", help="extra query parameters, verbatim")
    ap.add_argument("--fail", default="",
                    help="inject a failure once a task is IN_PROGRESS on the named broker: "
                         "disk:<broker>:<dN> chmod 000 that log dir, or broker:<id> stop that broker. "
                         "Restore with ./faildisk.sh restore / docker compose start kafka<id>.")
    ap.add_argument("--live", action="store_true",
                    help="print progress while it runs, not only the report at the end "
                         "(useful with ./throttle.sh, where a run takes minutes)")
    args = ap.parse_args(argv)

    query = "rebalance?rebalance_disk=true&dryrun=false&verbose=true&json=true"
    if args.broker_by_broker:
        query += "&rebalance_disk_broker_by_broker=true"
    if args.scope:
        query += f"&destination_broker_ids={args.scope}"
    if args.progress_ms:
        query += f"&execution_progress_check_interval_ms={args.progress_ms}"
    if args.extra:
        query += "&" + args.extra.lstrip("&")
    url = f"{CC}/{query}"

    state0 = executor_state(verbose=False)
    if state0.get("state") != "NO_TASK_IN_PROGRESS":
        print(f"FATAL: executor is {state0.get('state')}, not NO_TASK_IN_PROGRESS -- refusing to start")
        return 1

    build = "unknown"
    try:
        build = open(os.path.join(LAB, "cc", ".running-build")).read().strip().replace("\t", " ")
    except OSError:
        pass
    log_offset = os.path.getsize(CC_LOG) if os.path.exists(CC_LOG) else 0
    tasks_before = dryrun_false_tasks()

    print(f"build serving :9090 : {build}")
    print(f"request             : POST {query}")
    print(f"log offset           : {log_offset}   (streamed from here afterwards, never truncated)")

    result = {}

    def do_post():
        # The one and only POST of this execution.
        status, body, headers = post(url)
        result["status"] = status
        result["body"] = body
        result["task_id"] = headers.get("User-Task-ID")

    t0 = time.time()
    poster = threading.Thread(target=do_post, daemon=True)
    poster.start()

    samples = []
    injected = [None, []]
    live_last = [None]
    seen_execution = False
    last_finished = 0
    last_progress_at = t0
    while True:
        now = time.time()
        st = executor_state()
        state = st.get("state", "?")
        inprog = tasks_by_broker(st, "inProgressIntraBrokerPartitionMovement")
        pending = tasks_by_broker(st, "pendingIntraBrokerPartitionMovement")
        done = tasks_by_broker(st, "completedIntraBrokerPartitionMovement")
        deadt = tasks_by_broker(st, "deadIntraBrokerPartitionMovement")
        aborting = tasks_by_broker(st, "abortingIntraBrokerPartitionMovement")
        aborted = tasks_by_broker(st, "abortedIntraBrokerPartitionMovement")
        finished = st.get("numFinishedIntraBrokerPartitionMovements") or 0
        samples.append({
            "t": round(now - t0, 2),
            "state": state,
            "inProgressByBroker": {str(k): v for k, v in inprog.items()},
            "pendingByBroker": {str(k): len(v) for k, v in pending.items()},
            "completedByBroker": {str(k): len(v) for k, v in done.items()},
            "deadByBroker": {str(k): v for k, v in deadt.items()},
            "abortingByBroker": {str(k): v for k, v in aborting.items()},
            "abortedByBroker": {str(k): v for k, v in aborted.items()},
            "numFinished": finished,
            "numTotal": st.get("numTotalIntraBrokerPartitionMovements"),
            "finishedMB": st.get("finishedIntraBrokerDataMovement"),
            "totalMB": st.get("totalIntraBrokerDataToMove"),
            "maxConcurrencyPerBroker": st.get("maximumConcurrentIntraBrokerPartitionMovementsPerBroker"),
        })
        # Inject the failure the moment a task is actually in flight on the target
        # broker. Doing it on a timer instead would race the progress tick and
        # sometimes land before the move starts or after it finished.
        if args.fail and not injected[0] and inprog:
            spec = args.fail.split(":")
            target = spec[1]
            # tasks_by_broker keys are the ints ExecutionTask.getJsonStructure puts in
            # brokerId, while the --fail spec is text. Compare as text, or the trigger
            # silently never fires and the run looks like a clean control.
            inprog_by_name = {str(k): v for k, v in inprog.items()}
            if target in inprog_by_name:
                injected[0] = round(now - t0, 1)
                injected[1] = sorted(inprog_by_name.get(target, []))
                if spec[0] == "disk":
                    path = os.path.join(LAB, "b%s" % target, spec[2])
                    os.chmod(path, 0o000)
                    with open(os.path.join(LAB, ".failed-disks"), "a") as fh:
                        fh.write("%s %s\n" % (target, spec[2]))
                    print("    >>> t=%.1fs INJECT: chmod 000 %s  (in flight on b%s: %s)"
                          % (injected[0], path, target, ", ".join(injected[1])), flush=True)
                elif spec[0] == "broker":
                    subprocess.run(["docker", "compose", "stop", "kafka%s" % target],
                                   cwd=LAB, capture_output=True, text=True)
                    print("    >>> t=%.1fs INJECT: stopped kafka%s  (in flight: %s)"
                          % (injected[0], target, ", ".join(injected[1])), flush=True)
                else:
                    print("    (unknown --fail kind %r, nothing injected)" % spec[0])
        if args.live:
            # One line per change, not per sample: at a 1 s poll and an 11 minute
            # run that is the difference between a readable log and 660 lines.
            shape = (state, tuple(sorted((b, len(v)) for b, v in inprog.items())),
                     finished, samples[-1]["finishedMB"])
            if shape != live_last[0]:
                live_last[0] = shape
                flight = ", ".join("b%s:%d" % (b, len(v)) for b, v in sorted(inprog.items())) or "-"
                print("    t=%6.1fs  %-46s in flight %-14s done %s/%s  %s/%s MB"
                      % (samples[-1]["t"], state, flight, finished,
                         samples[-1]["numTotal"], samples[-1]["finishedMB"], samples[-1]["totalMB"]),
                      flush=True)
        if state in TASK_IN_PROGRESS_STATES:
            seen_execution = True
        if finished != last_finished or inprog:
            last_progress_at = now
            last_finished = finished
        if seen_execution and state == "NO_TASK_IN_PROGRESS":
            break
        if now - t0 > args.timeout:
            print(f"\nTIMEOUT after {args.timeout}s in state {state}")
            break
        if seen_execution and now - last_progress_at > args.stall:
            print(f"\nSTALLED: nothing finished for {args.stall}s in state {state}")
            print("  (this is what a parked Kafka 3.7.2 future replica looks like; stop it with")
            print("   curl -X POST '%s/stop_proposal_execution')" % CC)
            break
        if not seen_execution and not poster.is_alive() and result.get("status", 200) >= 300:
            break                                    # the request was refused; nothing will execute
        time.sleep(args.poll)

    wall = time.time() - t0
    poster.join(timeout=5)
    tasks_after = dryrun_false_tasks()

    # --- the log slice this execution wrote -------------------------------------
    log_lines = []
    if os.path.exists(CC_LOG):
        with open(CC_LOG, "rb") as fh:
            fh.seek(log_offset)
            chunk = fh.read().decode("utf-8", "replace")
        for line in chunk.splitlines():
            if ACTIVE_BROKER_LINE.search(line) or "ntra-broker partition movements" in line \
               or "Execution finished" in line or "Starting execution" in line \
               or "Killing execution for task" in line or "Dead:" in line \
               or "offline" in line.lower() and "logdir" in line.lower():
                log_lines.append(line.strip())
    active_sequence = [int(m.group(1)) for line in log_lines for m in [ACTIVE_BROKER_LINE.search(line)] if m]
    progress_steps = [(m.group(1), int(m.group(2)), int(m.group(3)))
                      for line in log_lines for m in [PROGRESS_LINE.search(line)] if m]

    # --- verdict ------------------------------------------------------------------
    # NOT read off the IN_PROGRESS set, which is usually empty here. ExecutorState is
    # a snapshot the Executor refreshes once per execution.progress.check.interval.ms,
    # and an alterReplicaLogDirs of a 550 MB replica on this cluster finishes well
    # inside one 10 s tick -- so a task is PENDING in the snapshot taken at tick N and
    # COMPLETED in the one taken at tick N+1, and no snapshot ever catches it in
    # flight. (Cut the tick below the duration of a move and IN_PROGRESS does appear;
    # that is what the --progress-ms scenario is for.)
    #
    # What IS unambiguous is the per-broker pending/completed split, which moves in
    # discrete steps at the ticks. So the question "did two brokers move data at the
    # same time?" is answered by: did any single step complete tasks on more than one
    # broker?
    events = []          # (t, {broker: tasks completed in this step}, totalFinished)
    prev_done = {}
    for s in samples:
        done = {b: n for b, n in s["completedByBroker"].items()}
        if s["state"] == "NO_TASK_IN_PROGRESS" and not done:
            continue                      # the snapshot is cleared once the execution ends
        grew = {b: n - prev_done.get(b, 0) for b, n in done.items() if n > prev_done.get(b, 0)}
        if grew:
            events.append((s["t"], grew, s["numFinished"]))
        prev_done = done

    per_broker = {}
    for s in samples:
        for b, tps in s["inProgressByBroker"].items():
            v = per_broker.setdefault(b, {"inFlightFirst": s["t"], "inFlightLast": s["t"], "inFlightSamples": 0,
                                          "maxInFlight": 0, "tasks": set()})
            v["inFlightFirst"] = min(v["inFlightFirst"], s["t"])
            v["inFlightLast"] = max(v["inFlightLast"], s["t"])
            v["inFlightSamples"] += 1
            v["maxInFlight"] = max(v["maxInFlight"], len(tps))
            v["tasks"].update(tps)
    # When did each broker still owe work, and when did its last task complete?
    owed, finished_at = {}, {}
    for s in samples:
        for b, n in s["pendingByBroker"].items():
            if n:
                o = owed.setdefault(b, [s["t"], s["t"]])
                o[1] = s["t"]
    for t, grew, _ in events:
        for b in grew:
            finished_at[b] = t

    multi = [(t, sorted(g)) for t, g, _ in events if len(g) > 1]
    max_brokers_per_step = max((len(g) for _, g, _ in events), default=0)
    max_brokers_in_flight = max((len(s["inProgressByBroker"]) for s in samples), default=0)
    log_steps = len(progress_steps)
    serial = (max_brokers_in_flight <= 1 and max_brokers_per_step <= 1
              and (len(events) > 1 or log_steps > 1) and len(set(active_sequence)) > 1)
    gaps = [round(events[i][0] - events[i - 1][0], 1) for i in range(1, len(events))]

    verdict = {
        "label": args.label,
        "build": build,
        "query": query,
        "httpStatus": result.get("status"),
        "taskId": result.get("task_id"),
        "wallSeconds": round(wall, 1),
        "dryrunFalseTasksBefore": tasks_before,
        "dryrunFalseTasksAfter": tasks_after,
        "completionSteps": [{"t": t, "brokers": g, "totalFinished": n} for t, g, n in events],
        "stepGapsSeconds": gaps,
        "maxBrokersPerStep": max_brokers_per_step,
        "maxBrokersInFlight": max_brokers_in_flight,
        "serial": serial,
        "owedWorkWindow": {b: {"from": v[0], "to": v[1]} for b, v in sorted(owed.items())},
        "lastTaskCompletedAt": dict(sorted(finished_at.items())),
        "inFlightByBroker": {b: {"first": v["inFlightFirst"], "last": v["inFlightLast"],
                                 "samples": v["inFlightSamples"], "maxInFlight": v["maxInFlight"],
                                 "tasks": sorted(v["tasks"])}
                             for b, v in sorted(per_broker.items())},
        "injectedAt": injected[0],
        "injectedWhileInFlight": injected[1],
        "failSpec": args.fail or None,
        "activeBrokerSequence": active_sequence,
        "progressStepsFromLog": progress_steps,
        "activeBrokerLog": log_lines,
    }

    out_dir = os.path.join(LAB, f"pr{os.environ.get('PR', '1')}", "runs", "exec")
    os.makedirs(out_dir, exist_ok=True)
    out = os.path.join(out_dir, f"{args.label}.json")
    with open(out, "w") as fh:
        json.dump({"verdict": verdict, "samples": samples, "response": result.get("body", "")[:200000]}, fh, indent=1)

    print()
    print(f"HTTP {result.get('status')}  task {result.get('task_id')}  wall {wall:.0f}s")
    if result.get("status", 500) >= 300:
        print("  response:", (result.get("body") or "")[:400])
    print(f"dryrun=false user tasks: {tasks_before} -> {tasks_after}"
          f"  ({'OK, exactly one execution' if tasks_after - tasks_before == 1 else 'WRONG -- expected +1'})")
    total = next((s["numTotal"] for s in reversed(samples) if s["numTotal"]), None)
    totmb = next((s["totalMB"] for s in reversed(samples) if s["totalMB"]), None)
    conc = next((s["maxConcurrencyPerBroker"] for s in samples if s["maxConcurrencyPerBroker"]), None)
    print(f"intra-broker tasks: {total}   data: {totmb} MB   concurrency/broker: {conc}")
    print()
    print(timeline(samples, events))
    print()
    print("  completion steps (each is one execution progress tick):")
    for t, grew, n in events:
        who = ", ".join(f"broker {b}: {d} task(s)" for b, d in sorted(grew.items()))
        print(f"    t={t:>6.1f}s  {who:<44} total finished {n}")
    if gaps:
        print(f"  gaps between steps: {gaps} s")
    for b, v in verdict["owedWorkWindow"].items():
        done_at = verdict["lastTaskCompletedAt"].get(b)
        print(f"  broker {b}: owed work from {v['from']:>5.1f}s to {v['to']:>5.1f}s, "
              f"last task completed at {done_at if done_at is None else f'{done_at:.1f}s'}")
    for b, v in verdict["inFlightByBroker"].items():
        print(f"  broker {b}: seen IN_PROGRESS {v['first']:.0f}s..{v['last']:.0f}s "
              f"({v['samples']} samples, max {v['maxInFlight']} at once): {', '.join(v['tasks'])}")
    print()
    dead_seen = {}
    for smp in samples:
        for b, tps in (smp.get("deadByBroker") or {}).items():
            dead_seen.setdefault(b, set()).update(tps)
    if injected[0] is not None:
        print("  INJECTED at t=%.1fs while in flight: %s" % (injected[0], ", ".join(injected[1]) or "-"))
    if dead_seen:
        for b, tps in sorted(dead_seen.items()):
            print("  broker %s: tasks marked DEAD: %s" % (b, ", ".join(sorted(tps))))
    elif injected[0] is not None:
        print("  no task was ever reported DEAD")
    if progress_steps:
        print("  the executor's own progress ticks: "
              + ", ".join(f"{ts} {n}/{tot}" for ts, n, tot in progress_steps))
    if active_sequence:
        print(f"  active broker, in the order the executor chose it: {active_sequence}")
    print()
    print(f"  MAX BROKERS COMPLETING IN ONE STEP: {max_brokers_per_step}"
          f"   max seen in flight at once: {max_brokers_in_flight}")
    if max_brokers_in_flight > 1:
        worst = max(samples, key=lambda s: len(s["inProgressByBroker"]))
        print(f"  => PARALLEL: at t={worst['t']}s brokers {sorted(worst['inProgressByBroker'])} "
              f"were all moving data, {sum(len(v) for v in worst['inProgressByBroker'].values())} tasks in flight")
    elif serial:
        print("  => SERIAL: never two brokers at once; every step completed tasks on exactly "
              f"one broker, {max(len(events), log_steps)} steps, active broker order {active_sequence}")
    elif max_brokers_per_step > 1:
        print(f"  => PARALLEL: step at t={multi[0][0]}s completed tasks on brokers {multi[0][1]} at once")
    else:
        print("  => INCONCLUSIVE: fewer than two completion steps were observed. "
              "Either the plan had moves on only one broker, or every move completed "
              "inside a single progress tick -- rerun with --progress-ms below the "
              "duration of one move.")
    if not any(s["inProgressByBroker"] for s in samples):
        print("  note: IN_PROGRESS was empty in every snapshot -- ExecutorState only refreshes")
        print("        once per progress tick and each move finished inside one tick.")
    for line in log_lines:
        print("  log| " + line[:160])
    print(f"\nsaved -> {out}")
    return 0


def timeline(samples, events=(), width=100):
    """One row per broker: '-' owes work, '>' a task caught in flight, '#' a task of
    this broker completed in this step, '=' all its work is done."""
    if not samples:
        return "(no samples)"
    brokers = sorted({b for s in samples
                      for b in list(s["pendingByBroker"]) + list(s["inProgressByBroker"])
                      + list(s["completedByBroker"])})
    if not brokers:
        return "(no intra-broker task was ever planned)"
    span = samples[-1]["t"] or 1
    bucket = max(span / width, 0.001)
    cols = int(span / bucket) + 1
    rows = {b: ["."] * cols for b in brokers}
    for s in samples:
        c = min(int(s["t"] / bucket), cols - 1)
        for b in brokers:
            if b in s["inProgressByBroker"]:
                rows[b][c] = ">"
            elif s["pendingByBroker"].get(b):
                if rows[b][c] == ".":
                    rows[b][c] = "-"
            elif s["completedByBroker"].get(b) and rows[b][c] == ".":
                rows[b][c] = "="
    for t, grew, _ in events:
        c = min(int(t / bucket), cols - 1)
        for b in grew:
            rows[b][c] = "#"
    out = [f"  timeline: 1 column = {bucket:.1f}s    '-' owes work   '>' in flight   "
           f"'#' tasks completed here   '=' done"]
    for b in brokers:
        out.append(f"  b{b} |" + "".join(rows[b]) + "|")
    ticks = ["  t  |"]
    for c in range(cols):
        ticks.append("|" if c % 10 == 0 else " ")
    out.append("".join(ticks) + f"   0s .. {span:.0f}s")
    return "\n".join(out)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
