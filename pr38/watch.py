#!/usr/bin/env python3
"""Watch an execution of lab-pr38-x from Kafka's side and count the movements on every logdir, once a second.

  ./pr38/watch.py --tag <tag> [--timeout 900]

A movement is in flight while Kafka lists the partition with adding replicas. It reads from the logdir of the
partition's leader replica, and writes to the logdir of each adding replica once Kafka has created it (seen from the
host, in b<broker>/d<n>/lab-pr38-x-<p>). Prints the most movements seen on any one logdir at once (the headline:
2+ without the limit, 1 with num.concurrent.partition.movements.per.logdir=1), per logdir, and the timeline.
Writes runs/watch-<tag>.jsonl.
"""
import argparse, collections, glob, json, os, re, subprocess, threading, time, urllib.request
LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BUILDS = os.environ.get("BUILDS_DIR", os.path.join(LAB, "builds"))
CC = "http://localhost:9090/kafkacruisecontrol"
JAVA = os.environ.get("JAVA", "java")   # lib.sh exports it
CP = f"{BUILDS}/cc-f4/cruise-control/build/dependant-libs/*"
T = "lab-pr38-x"
def exec_state():
    try:
        with urllib.request.urlopen(f"{CC}/state?substates=executor&json=true", timeout=5) as r:
            return json.load(r)["ExecutorState"].get("state")
    except Exception:
        return "UNREACHABLE"
def dirs():
    out = {}
    for p in glob.glob(os.path.join(LAB, "b*", "d*", f"{T}-*")):
        m = re.match(rf".*/b(\d)/(d\d)/{T}-(\d+)$", p)
        if m:
            out[(int(m.group(1)), f"{T}-{m.group(3)}")] = m.group(2)
    return out
def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--tag", required=True); ap.add_argument("--timeout", type=float, default=900)
    a = ap.parse_args()
    log = open(os.path.join(LAB, "pr38", "runs", f"watch-{a.tag}.jsonl"), "w")
    poll = subprocess.Popen([JAVA, "-cp", CP, os.path.join(LAB, "pr11", "LabReassign.java"),
                             "localhost:19092,localhost:19093,localhost:19094", T, "1000"],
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
    t0, seen, quiet = time.time(), False, 0
    peak = collections.Counter()        # (broker, logdir) -> most movements at once
    peak_inflight, timeline = 0, []
    while time.time() - t0 < a.timeout:
        time.sleep(1)
        k = latest.get("kafka")
        st = exec_state()
        where = dirs()
        count = collections.Counter()
        inflight = []
        if k:
            for tp, v in k["p"].items():
                if not v["add"]:
                    continue
                inflight.append(tp)
                src = where.get((v["l"], tp))
                if src:
                    count[(v["l"], src)] += 1
                for b in v["add"]:
                    d = where.get((b, tp))
                    if d:
                        count[(b, d)] += 1
        for key, n in count.items():
            peak[key] = max(peak[key], n)
        peak_inflight = max(peak_inflight, len(inflight))
        t = round(time.time() - t0, 1)
        log.write(json.dumps({"t": t, "exec": st, "inflight": sorted(inflight),
                              "count": {f"b{b}:{d}": n for (b, d), n in count.items()}}) + "\n"); log.flush()
        timeline.append((t, len(inflight), max(count.values()) if count else 0))
        if inflight:
            seen, quiet = True, 0
        elif seen and st == "NO_TASK_IN_PROGRESS":
            quiet += 1
            if quiet >= 3:
                break
    poll.kill()
    busy = [(t, n, m) for t, n, m in timeline if n]
    dur = (busy[-1][0] - busy[0][0]) if busy else 0
    print(f"  movements in flight at once (Kafka): peak {peak_inflight}; reassigning for {dur:.0f} s")
    print(f"  MOST MOVEMENTS ON ONE LOGDIR AT ONCE: {max(peak.values()) if peak else 0}")
    for b in (1, 2, 3):
        row = "  ".join(f"{d}={peak.get((b, d), 0)}" for d in ("d1", "d2", "d3", "d4"))
        print(f"    broker {b} peak per logdir: {row}")
    samples = [f"{t:.0f}s:{n}/{m}" for t, n, m in busy[::max(1, len(busy) // 12)]]
    print(f"  timeline (t: in flight / most on one logdir): {' '.join(samples)}")
    print(f"  logdirs of the new replicas: {dict(sorted(collections.Counter(d for (b, tp), d in dirs().items() if b != 1).items()))}")
if __name__ == "__main__":
    main()
