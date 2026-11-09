#!/usr/bin/env python3
"""Watch one execution of lab-pr9-* from Kafka's side, and stop it once the scenario is decided.

  ./pr9/watch.py --tag <tag> [--max 240] [--stop-after-done <tp>:<s>] [--stop-after-start <tp>:<s>] [--ready <file>]

Merges, once a second, pr11/LabReassign.java (Admin, from the HOST: replicas, adding, ISR) and
/state's executor state, and prints one line per EVENT, in seconds since the watch started (run.sh
POSTs the execution right after --ready appears):

  +3.0s   lab-pr9-cool-0 STARTED  adding [1, 3]
  +41.0s  lab-pr9-cool-0 b3 joined ISR
  +44.0s  lab-pr9-cool-0 DONE     replicas [2, 1, 3]

It POSTs stop_proposal_execution ONCE: --max seconds after the first movement started, or <s>
seconds after <tp> is DONE / STARTED, whichever comes first, and ends when the executor is idle again.
A reassignment whose new replicas are gone when it leaves Kafka's list is CANCELLED (the stop), not DONE.
Writes pr9/runs/watch-<tag>.jsonl (every tick) and pr9/runs/watch-<tag>.txt (the events).
"""
import argparse, json, os, subprocess, sys, threading, time, urllib.request
LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BUILDS = os.environ.get("BUILDS_DIR", os.path.join(LAB, "builds"))
CC = "http://localhost:9090/kafkacruisecontrol"
JAVA = os.environ.get("JAVA", "java")   # lib.sh exports it
CP = f"{BUILDS}/cc-pr13-pr9/cruise-control/build/dependant-libs/*"

def executor():
    try:
        with urllib.request.urlopen(f"{CC}/state?substates=executor&json=true", timeout=5) as r:
            e = json.load(r)["ExecutorState"]
        return e["state"], e.get("numFinishedPartitionMovements"), e.get("numTotalPartitionMovements")
    except Exception:
        return "UNREACHABLE", None, None

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tag", required=True)
    ap.add_argument("--max", type=float, default=240)
    ap.add_argument("--stop-after-done")
    ap.add_argument("--stop-after-start")
    ap.add_argument("--ready")
    a = ap.parse_args()
    stop_tp, stop_s = a.stop_after_done.rsplit(":", 1) if a.stop_after_done else (None, None)
    start_tp, start_s = a.stop_after_start.rsplit(":", 1) if a.stop_after_start else (None, None)
    os.makedirs(os.path.join(LAB, "pr9", "runs"), exist_ok=True)
    jl = open(os.path.join(LAB, "pr9", "runs", f"watch-{a.tag}.jsonl"), "w")
    txt = open(os.path.join(LAB, "pr9", "runs", f"watch-{a.tag}.txt"), "w")
    poll = subprocess.Popen([JAVA, "-cp", CP, os.path.join(LAB, "pr11", "LabReassign.java"),
                             "localhost:19092,localhost:19093,localhost:19094", "lab-pr9-.*", "1000"],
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
    while "kafka" not in latest:
        time.sleep(0.2)
    t0 = time.time()
    if a.ready:
        open(a.ready, "w").close()

    def event(msg):
        line = f"  +{time.time() - t0:6.1f}s  {msg}"
        print(line, flush=True); txt.write(line + "\n"); txt.flush()

    prev, first_start, done_at, started_at, stop_sent, last_exec = {}, None, {}, {}, False, None
    while True:
        time.sleep(1)
        st, fin, tot = executor()
        k = latest["kafka"]["p"]
        jl.write(json.dumps({"t": round(time.time() - t0, 1), "exec": [st, fin, tot], "kafka": k}) + "\n"); jl.flush()
        if st != last_exec:
            event(f"executor {st}" + (f"  ({fin}/{tot} partition movements finished)" if tot is not None else ""))
            last_exec = st
        for tp, v in sorted(k.items()):
            p = prev.get(tp, {"add": [], "isr": v["isr"]})
            if v["add"] and not p["add"]:
                event(f"{tp} STARTED  adding {v['add']}  (replicas {v['r']}, ISR {v['isr']})")
                first_start = first_start or time.time()
                started_at[tp] = time.time()
            for b in v["add"]:
                if b in v["isr"] and b not in p["isr"]:
                    event(f"{tp} b{b} joined ISR")
            if p["add"] and not v["add"]:
                if set(p["add"]) <= set(v["r"]):
                    event(f"{tp} DONE     replicas {v['r']}, ISR {v['isr']}")
                    done_at[tp] = time.time()
                else:
                    event(f"{tp} CANCELLED  back to replicas {v['r']} (new replicas {p['add']} never joined ISR)")
            prev[tp] = v
        now = time.time()
        if not stop_sent and first_start is not None:
            why = None
            if now - first_start >= a.max:
                why = f"{a.max:.0f} s after the first movement started"
            elif stop_tp in done_at and now - done_at[stop_tp] >= float(stop_s):
                why = f"{stop_s} s after {stop_tp} was DONE"
            elif start_tp in started_at and now - started_at[start_tp] >= float(start_s):
                why = f"{start_s} s after {start_tp} STARTED"
            if why:
                req = urllib.request.Request(f"{CC}/stop_proposal_execution?json=true", method="POST")
                try:
                    code = urllib.request.urlopen(req, timeout=30).status
                except Exception as e:
                    code = e
                event(f"STOP requested ({why}): HTTP {code}")
                stop_sent = True
        if first_start is None and now - t0 > 90:
            event("nothing started within 90 s -- giving up"); break
        if stop_sent and st == "NO_TASK_IN_PROGRESS":
            break
    poll.kill()
    snap = latest["kafka"]["p"]
    event("final: " + "; ".join(f"{tp} R={v['r']} ISR={v['isr']} adding={v['add']}" for tp, v in sorted(snap.items())))

if __name__ == "__main__":
    sys.exit(main())
