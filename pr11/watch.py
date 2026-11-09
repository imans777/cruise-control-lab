#!/usr/bin/env python3
"""Watch an execution of lab-pr11-* from Kafka's side, and fire one trigger at the right moment.

  ./pr11/watch.py --topics 'lab-pr11-a' --tag s3-pr [--timeout 900]
                  [--on first-reassign|step2|adding2 --after <s> --run '<shell cmd>']

Merges, once a second: pr11/LabReassign.java (Admin: replicas, adding, removing, ISR, leader --
from the HOST, no JVM inside the measured broker), the host size of every b*/d*/<topic>-<p> dir,
and /state?substates=executor. Ends when the executor is idle and nothing is reassigning (after
having seen something), or at --timeout. Writes runs/watch-<tag>.jsonl and prints, per partition:

  the DISTINCT replica sets in order   [1] -> [1,2] -> [1,2,3]   (PR: one replica per step)
  max |adding|                         1 on the PR, 2 on base -- the headline number
  max (replicas - ISR)                 how many replicas were catching up at once
  step windows and gaps                when each add started and joined ISR

Triggers fire ONCE:
  first-reassign  any matching partition has a non-empty adding list
  step2           a partition already holds a completed earlier step and is adding one more
                  (|replicas| == 3 and |adding| == 1) -- PR #11's second step
  adding2         a partition adds two at once (base)
"""
import argparse
import json
import os
import re
import subprocess
import sys
import threading
import time
import urllib.request

LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BUILDS = os.environ.get("BUILDS_DIR", os.path.join(LAB, "builds"))
CC = "http://localhost:9090/kafkacruisecontrol"
JAVA = os.environ.get("JAVA", "java")   # lib.sh exports it
CP = f"{BUILDS}/cc-pr11/cruise-control/build/dependant-libs/*"


def exec_state():
    try:
        with urllib.request.urlopen(f"{CC}/state?substates=executor&json=true", timeout=5) as r:
            e = json.load(r)["ExecutorState"]
            return e.get("state"), e.get("numTotalPartitionMovements"), e.get("numFinishedPartitionMovements")
    except Exception:
        return "UNREACHABLE", None, None


def dir_sizes(rx):
    out = {}
    for b in ("b1", "b2", "b3"):
        for d in ("d1", "d2", "d3", "d4"):
            base = os.path.join(LAB, b, d)
            try:
                for e in os.scandir(base):
                    m = re.match(r"(.+-\d+)(\.[0-9a-f]+-(future|delete))?$", e.name)
                    if e.is_dir() and m and rx.fullmatch(m.group(1).rsplit("-", 1)[0]):
                        tot = sum(f.stat().st_size for f in os.scandir(e.path) if f.is_file())
                        out[f"{b}/{d}/{e.name}"] = round(tot / 1048576, 1)
            except FileNotFoundError:
                pass
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topics", required=True)
    ap.add_argument("--tag", required=True)
    ap.add_argument("--timeout", type=float, default=900)
    ap.add_argument("--on")
    ap.add_argument("--after", type=float, default=0)
    ap.add_argument("--run")
    a = ap.parse_args()
    rx = re.compile(a.topics)
    os.makedirs(os.path.join(LAB, "pr11", "runs"), exist_ok=True)
    log = open(os.path.join(LAB, "pr11", "runs", f"watch-{a.tag}.jsonl"), "w")
    poll = subprocess.Popen([JAVA, "-cp", CP, os.path.join(LAB, "pr11", "LabReassign.java"),
                             "localhost:19092,localhost:19093,localhost:19094", a.topics, "1000"],
                            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
    latest = {}
    def reader():
        for line in poll.stdout:
            try:
                d = json.loads(line)
                if "p" in d:
                    latest["kafka"] = d
            except ValueError:
                pass
    threading.Thread(target=reader, daemon=True).start()

    t0, seen, quiet, fired, armed_at = time.time(), False, 0, False, None
    hist = {}          # tp -> list of distinct (replicas tuple)
    maxadd, maxcatch, windows = {}, {}, {}
    while time.time() - t0 < a.timeout:
        time.sleep(1)
        k = latest.get("kafka")
        st, tot, fin = exec_state()
        rec = {"t": round(time.time() - t0, 1), "exec": st, "tasks": [fin, tot], "kafka": k["p"] if k else None,
               "dirs": dir_sizes(rx)}
        log.write(json.dumps(rec) + "\n"); log.flush()
        busy = False
        if k:
            for tp, v in k["p"].items():
                reps = tuple(v["r"])
                if not hist.get(tp) or hist[tp][-1] != reps:
                    hist.setdefault(tp, []).append(reps)
                maxadd[tp] = max(maxadd.get(tp, 0), len(v["add"]))
                maxcatch[tp] = max(maxcatch.get(tp, 0), len(set(v["r"]) - set(v["isr"])))
                if v["add"]:
                    busy = True
                    windows.setdefault(tp, []).append((rec["t"], tuple(v["add"])))
                cond = {"first-reassign": bool(v["add"]),
                        "step2": len(v["r"]) == 3 and len(v["add"]) == 1 and len(hist.get(tp, [])) >= 3,
                        "adding2": len(v["add"]) >= 2}.get(a.on, False)
                if a.on and not fired and armed_at is None and cond:
                    armed_at = time.time()
                    print(f"  trigger '{a.on}' armed at +{rec['t']}s on {tp} {v}", flush=True)
        if armed_at is not None and not fired and time.time() - armed_at >= a.after:
            fired = True
            print(f"  FIRE at +{round(time.time() - t0, 1)}s: {a.run}  (executor {st})", flush=True)
            r = subprocess.run(a.run, shell=True, cwd=LAB, capture_output=True, text=True)
            print("    -> " + (r.stdout + r.stderr).strip()[:200], flush=True)
        if busy or st not in ("NO_TASK_IN_PROGRESS", "UNREACHABLE"):
            seen, quiet = True, 0
        elif seen:
            quiet += 1
            if quiet >= 4:
                break
    poll.terminate()
    print(f"  watched {round(time.time() - t0)}s; per partition:")
    for tp in sorted(hist):
        seq = " -> ".join("[" + ",".join(map(str, r)) + "]" for r in hist[tp])
        adds = []
        for t, add in windows.get(tp, []):
            if not adds or adds[-1][2] != add:
                adds.append([t, t, add])
            else:
                adds[-1][1] = t
        steps = "  ".join(f"+{s}s..+{e}s add{list(x)}" for s, e, x in adds)
        print(f"    {tp:18} {seq:32} max|adding|={maxadd.get(tp, 0)} max catching up={maxcatch.get(tp, 0)}   {steps}")


if __name__ == "__main__":
    main()
