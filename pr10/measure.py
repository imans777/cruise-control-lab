#!/usr/bin/env python3
"""One cell of the PR #10 A/B: N dry runs against whatever build serves :9090.

    python3 pr10/measure.py [runs]

What it records per run, and why each is the right number to look at:

  optimizationTimeMs   OptimizationResult prints a per-goal duration --
                       "[  6002 ms] Stats for IntraBrokerDiskUsageDistributionGoal(VIOLATED)"
                       -- taken by GoalOptimizer around goal.optimize() alone. That is
                       the measurement, NOT request wall time: the request is async
                       (poll granularity) and the process also runs a background
                       inter-broker precompute thread, so neither curl timing nor
                       process CPU is attributable to the goal under test.
  swapTimeouts         the goal's own DEBUG give-up lines, one per disk that spun for
                       the full PER_DISK_SWAP_TIMEOUT_MS (500 ms) without a feasible
                       swap. This is the busy loop, counted directly. Collected from
                       the byte offset the log had before the request, so concurrent
                       background work cannot inflate it.
  intraMoves           how much the goal actually achieved for that time.

The build is read from the running process's classpath and the threshold from the
merged properties file, never from an argument: a cell labelled by hand is how an
A/B silently compares a build against itself (HARNESS.md, "Always check which
build answered").
"""
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request

LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CC = "http://localhost:9090/kafkacruisecontrol"
LOG = os.path.join(LAB, "logs", "kafkacruisecontrol.log")
QUERY = "rebalance?rebalance_disk=true&dryrun=true&verbose=true"
GOAL = "IntraBrokerDiskUsageDistributionGoal"


def running_build():
    """The worktree whose build output is on the live classpath."""
    ps = subprocess.run(["ps", "-eo", "command="], capture_output=True, text=True).stdout
    for line in ps.splitlines():
        if "KafkaCruiseControlMain" in line and "grep" not in line:
            m = re.search(r"/([^/]+)/cruise-control/build/", line)
            if m:
                return m.group(1)
    return None


def running_config():
    """(disk.balance.threshold, capacity file) actually in force, from the merged file.

    The capacity file is part of the cell's identity, not a detail: pr10 has three
    of them (the lab's uniform one, capacity-swap.json, capacity-manydisks.json) and
    a cell labelled only by build and threshold is ambiguous between them. That is
    not hypothetical -- two runs recorded as "base / 1.4" were the uniform file and
    the swap file, and they differ by 5500 ms and 8 proposals.
    """
    path = os.path.join(LAB, "cc", "cruisecontrol-lab.properties")
    thr = cap = None
    for ln in open(path):                      # last definition wins, as in java.util.Properties
        if ln.startswith("disk.balance.threshold="):
            thr = ln.split("=", 1)[1].strip()
        elif ln.startswith("capacity.config.file="):
            cap = os.path.basename(ln.split("=", 1)[1].strip())
    return thr, cap


def ask():
    """POST the dry run, collecting the async result with the task id. dryrun only.

    Terminal is decided by the HTTP STATUS -- 202 while the task runs, 200 when the
    result is ready -- never by grepping the body. Cruise Control's plaintext
    progress report for this endpoint looks like

        Rebalance:
        (   25 ms) - (100.0%) PENDING: Operation enqueued, waiting to be executed.
        ( 9960 ms) - (  0.0%) OPTIMIZING IntraBrokerDiskUsageDistributionGoal: ...

    and contains neither "in progress" nor a JSON "progress" key, so a body test
    accepts it as the answer. That is what it did: scenario 5's base run was
    recorded as "no result" while the goal was in fact still working, and finished
    in 36 s according to CC's own log. (ask.sh has the same hole for this format.)

    4 minutes of budget, because the many-disks variant spends ~36 s inside the
    goal on the base build and requests queue on the cluster-model lock.
    """
    req = urllib.request.Request(f"{CC}/{QUERY}", method="POST")
    with urllib.request.urlopen(req, timeout=300) as r:
        body, task, status = r.read().decode(), r.headers.get("User-Task-ID"), r.status
    for _ in range(120):
        if status != 202:
            return body
        time.sleep(2)
        req = urllib.request.Request(f"{CC}/{QUERY}", method="POST", headers={"User-Task-ID": task})
        with urllib.request.urlopen(req, timeout=300) as r:
            body, status = r.read().decode(), r.status
    return body


def parse(body):
    goals, times = {}, {}
    for ms, name, status in re.findall(r"\[\s*(\d+) ms\] Stats for (\w+)\((.*?)\):", body):
        goals[name], times[name] = status, int(ms)
    moves = re.search(r"(\d+) intra-broker replica\((\d+) MB\) moves", body)
    return {
        "status": goals.get(GOAL),
        "optimizationTimeMs": times.get(GOAL),
        "capacityGoalMs": times.get("IntraBrokerDiskCapacityGoal"),
        "intraMoves": int(moves.group(1)) if moves else None,
        "intraMovesMB": int(moves.group(2)) if moves else None,
        "proposals": sorted(set(re.findall(r"\{(\S+?), oldLeader", body))),
    }


def main(runs):
    build, (thr, cap) = running_build(), running_config()
    if not build:
        print("FATAL: no Cruise Control is running. Start one with pr10/cc.sh"); return 1
    side = {"cc-pr10": "pr", "cc-pr10-base": "base", "cc-pr10-c1": "c1",
            "cc-ea-lab": "pr"}.get(build)  # cc-ea-lab: experiment-all serving as the PR side
    if not side:
        print(f"FATAL: :9090 is served by {build}, which is not a PR #10 build."); return 1
    # Wait for the model here rather than in the caller. Every restart pays the
    # ~75 s warm-up again (NoopSampleStore), and a shell `for ... && break` loop
    # around model_ready.py is easy to get subtly wrong -- one did exit early and
    # left this script optimising a model with numMonitoredWindows=0.
    ready = os.path.join(LAB, "plan", "model_ready.py")
    for attempt in range(61):                                    # up to ~10 minutes
        if subprocess.run([sys.executable, ready, "23"],
                          capture_output=attempt % 6 != 0).returncode == 0:
            break
        time.sleep(10)
    else:
        print("FATAL: cluster model never became ready."); return 1

    # The capacity file is part of the directory name, so the three capacity
    # variants cannot overwrite each other's results.
    tag = "" if cap == "capacity-jbod.json" else "-" + cap.replace("capacity-", "").replace(".json", "")
    out = os.path.join(LAB, "pr10", "runs", f"{side}-thr{thr}{tag}")
    os.makedirs(out, exist_ok=True)
    print(f"build={build} ({side})  disk.balance.threshold={thr}  capacity={cap}  runs={runs}")
    rows = []
    for i in range(1, runs + 1):
        mark = os.path.getsize(LOG) if os.path.exists(LOG) else 0
        t0 = time.time()
        body = ask()
        wall = time.time() - t0
        # Only what this request wrote, STREAMED: never truncate the live log to
        # get a clean slice -- log4j keeps the file open at its own offset, so a
        # truncation leaves a sparse file and silently loses the lines written
        # before it. And never read the slice whole: under
        # pr10/log4j2-trace.properties one run can write hundreds of MB.
        timeouts, kept = [], []
        with open(LOG, errors="replace") as f:
            f.seek(mark)
            for ln in f:
                m = re.search(r"Swap load (out|in) timeout for (disk|source replica) (\S+?)\.", ln)
                if m:
                    timeouts.append(m.groups())
                if "legit and self-satisfied" in ln or "Finished optimization for" in ln:
                    kept.append(ln)
        new = "".join(kept)
        row = parse(body)
        row.update(run=i, wallSec=round(wall, 2), swapTimeouts=len(timeouts),
                   swapTimeoutDirections=dict((d, [x[0] for x in timeouts].count(d))
                                              for d in sorted({x[0] for x in timeouts})))
        if row["optimizationTimeMs"] is None:
            open(os.path.join(out, f"run{i}.txt"), "w").write(body)
            print(f"  run {i}: no result -- the response is not an optimization result. "
                  f"First line: {body.splitlines()[0][:120] if body.strip() else '(empty)'}")
            print(f"  saved to {out}/run{i}.txt")
            return 1
        rows.append(row)
        open(os.path.join(out, f"run{i}.txt"), "w").write(body)
        open(os.path.join(out, f"run{i}.log"), "w").write(new)
        print(f"  run {i}: {GOAL} {row['status']:<9} {row['optimizationTimeMs']:>6} ms"
              f"  swapTimeouts={row['swapTimeouts']:<3} {row['swapTimeoutDirections']}"
              f"  intraMoves={row['intraMoves']} ({row['intraMovesMB']} MB)  wall={row['wallSec']}s")
    ms = sorted(r["optimizationTimeMs"] for r in rows)
    summary = {"build": build, "side": side, "threshold": thr, "capacityFile": cap, "runs": rows,
               "goalMs": {"min": ms[0], "median": ms[len(ms) // 2], "max": ms[-1]}}
    json.dump(summary, open(os.path.join(out, "summary.json"), "w"), indent=2)
    print(f"  {GOAL} ms: min={ms[0]} median={ms[len(ms) // 2]} max={ms[-1]}   -> {out}/summary.json")
    return 0


if __name__ == "__main__":
    sys.exit(main(int(sys.argv[1]) if len(sys.argv) > 1 else 5))
