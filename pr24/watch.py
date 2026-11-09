#!/usr/bin/env python3
"""Sample PR #24's JMX sensors next to /state while something runs, then check the invariants.

  ./pr24/watch.py --tag s3-pr [--every 1000] [--timeout 900] [--idle-stop] [--intra]
      runs pr24/jmx/Pr24Jmx.java watch <every> in the background, samples /state every 2 s, and
      stops when the executor has been idle 10 s after having been busy (--idle-stop), or at --timeout.
  ./pr24/watch.py --check <tag> [--intra]      re-check a saved run

Checks (exec):
  total    the first non-zero total-MB stays constant until the reset
  sum      finished + in-execution + remaining == total in every busy sample (1 straddle allowed per task)
  start    the implied start (sample time - duration-ms) is constant to within 1.5 s
  reset    every new gauge reads 0 at the first sample in which /state is NO_TASK_IN_PROGRESS
  remain   remaining-MB > 0 while /state still lists pending tasks (the idle-stop poisoning shows HERE)
"""
import argparse
import json
import os
import signal
import subprocess
import sys
import threading
import time
import urllib.request

LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
JAVA = os.environ.get("JAVA", "java")   # lib.sh exports it
CC = "http://localhost:9090/kafkacruisecontrol"


def state():
    try:
        with urllib.request.urlopen(f"{CC}/state?substates=executor,anomaly_detector&json=true", timeout=5) as r:
            d = json.load(r)
        e = d["ExecutorState"]
        return {"state": e.get("state"), "pending": e.get("numPendingPartitionMovements"),
                "inprog": e.get("numInProgressPartitionMovements"), "total": e.get("totalDataToMove"),
                "finished": e.get("finishedDataMovement"), "intraTotal": e.get("totalIntraBrokerDataToMove"),
                "intraPending": e.get("numPendingIntraBrokerPartitionMovements"),
                "sh": d.get("AnomalyDetectorState", {}).get("ongoingSelfHealingAnomaly")}
    except Exception:
        return {"state": "UNREACHABLE"}


def run(a):
    out = os.path.join(LAB, "pr24", "runs", f"watch-{a.tag}")
    os.makedirs(os.path.dirname(out), exist_ok=True)
    jmx = subprocess.Popen([JAVA, "-cp", os.path.join(LAB, "pr24", "jmx"), "Pr24Jmx", "watch", str(a.every)],
                           stdout=open(out + ".jmx.tsv", "w"), stderr=subprocess.DEVNULL)
    st = open(out + ".state.jsonl", "w")
    t0, busy, idle_since = time.time(), False, None
    # a scenario stops the watch with SIGTERM: turn it into SystemExit so the JMX child is always stopped
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    try:
        loop(a, st, t0)
    finally:
        jmx.terminate()
    check(a.tag, a.intra)


def loop(a, st, t0):
    busy, idle_since = False, None
    while time.time() - t0 < a.timeout:
        s = state(); s["t"] = int(time.time() * 1000)
        st.write(json.dumps(s) + "\n"); st.flush()
        if s["state"] not in ("NO_TASK_IN_PROGRESS", "UNREACHABLE"):
            busy, idle_since = True, None
        elif busy and a.idle_stop:
            idle_since = idle_since or time.time()
            if time.time() - idle_since > 10:
                break
        time.sleep(2)


def check(tag, intra):
    base = os.path.join(LAB, "pr24", "runs", f"watch-{tag}")
    rows = [l.rstrip("\n").split("\t") for l in open(base + ".jmx.tsv")]
    if not rows:
        print("  no JMX samples"); return
    hdr, data = rows[0], [r for r in rows[1:] if len(r) == len(rows[0])]
    if not data or data[0][1] == "-":
        print("  the PR #24 MBeans do not exist on this build ('-')"); return
    states = [json.loads(l) for l in open(base + ".state.jsonl")]
    k = "intra" if intra else "inter"
    col = {n: i for i, n in enumerate(hdr)}
    num = lambda r, n: float(r[col[n]]) if r[col[n]] not in ("-", "") else 0.0
    st_at = lambda t: min(states, key=lambda s: abs(s["t"] - t))["state"] if states else "?"
    totals = sorted({num(r, f"{k}.total") for r in data if num(r, f"{k}.total") > 0})
    sums_bad = [r for r in data if num(r, f"{k}.total") > 0 and abs(num(r, f"{k}.finished") + num(r, f"{k}.in-execution") + num(r, f"{k}.remaining") - num(r, f"{k}.total")) > 1]
    starts = [int(r[0]) - num(r, "dur") for r in data if num(r, "dur") > 0]
    busy_pending = [r for r in data if num(r, f"{k}.total") > 0 and num(r, "pending" if not intra else "intra.pending") > 0]
    zero_remain_while_pending = [r for r in data if num(r, f"{k}.total") > 0 and num(r, f"{k}.remaining") == 0
                                 and any(s.get("pending" if not intra else "intraPending") for s in states if abs(s["t"] - int(r[0])) < 1500)]
    idle_nonzero = [r for r in data if st_at(int(r[0])) == "NO_TASK_IN_PROGRESS" and (num(r, "dur") > 0 or num(r, f"{k}.total") > 0)]
    print(f"  samples {len(data)}; {k} total-MB values seen {totals}  -> {'PASS constant' if len(totals) <= 1 else 'CHANGED'}")
    print(f"  finished+in-exec+remaining==total: {len(sums_bad)} violating sample(s) -> {'PASS' if len(sums_bad) <= 3 else 'FAIL'}")
    if starts:
        print(f"  implied start spread {(max(starts) - min(starts)) / 1000:.1f}s -> {'PASS' if max(starts) - min(starts) < 1500 else 'FAIL'}; "
              f"max duration {max(num(r, 'dur') for r in data) / 1000:.1f}s")
    print(f"  non-zero gauge while /state idle: {len(idle_nonzero)} sample(s) -> {'PASS' if len(idle_nonzero) <= 1 else 'FAIL'}")
    print(f"  remaining-MB==0 while /state lists pending tasks: {len(zero_remain_while_pending)} of {len(busy_pending)} busy samples with pending")
    peak = max(data, key=lambda r: num(r, f"{k}.total"))
    print("  peak sample: " + "  ".join(f"{n}={peak[col[n]]}" for n in ("dur", f"{k}.total", f"{k}.finished", f"{k}.in-execution", f"{k}.remaining", "pending", "dead", "stopped", "stoppedByUser")))
    for t in ("topic_anomaly", "goal_violation", "broker_failure", "disk_failure"):
        vals = {(r[col[f"{t}.started"]], r[col[f"{t}.ended"]]) for r in data}
        durmax = max(num(r, f"{t}.dur") for r in data)
        if vals != {("0", "0")} or durmax:
            print(f"  {t}: (started, ended) seen {sorted(vals)}, max ongoing duration {durmax / 1000:.1f}s")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--tag"); ap.add_argument("--every", type=int, default=1000)
    ap.add_argument("--timeout", type=float, default=900); ap.add_argument("--idle-stop", action="store_true")
    ap.add_argument("--intra", action="store_true"); ap.add_argument("--check")
    a = ap.parse_args()
    check(a.check, a.intra) if a.check else run(a)
