#!/usr/bin/env python3
"""Sample the executor state while an execution runs, next to the ground truth.

PR #29's whole claim is that /state now reports how much of an in-flight
partition movement has actually been moved. The only way to check that on a real
cluster is to read the same number from Kafka itself at the same moment:

  * intra-broker: the FUTURE replica's size on the moving broker
    (kafka-log-dirs --describe, isFuture=true) is literally what has been copied
    so far, and the current replica's size is the total.
  * inter-broker: the replica's size on each destination broker, against the
    leader's size.

So each poll prints one row of the executor-state summary fields, and -v adds a
row per in-progress task with the per-task fields and the matching ground truth.

  ./pr29/watch.py                      poll until the executor goes idle
  ./pr29/watch.py -v                   per-task detail and ground truth
  ./pr29/watch.py -v --csv out.csv     also write the rows to a csv
  ./pr29/watch.py --jmx                also sample the two executor metrics
  ./pr29/watch.py --every 3 --for 600  poll every 3s, give up after 600s

Works against the base build too: fields PR #29 adds are simply missing there and
print as '-', which is the A/B.
"""
import argparse
import json
import os
import subprocess
import sys
import time
import urllib.request

LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CC = "http://localhost:9090/kafkacruisecontrol"
MB = 1024.0 * 1024.0


def get_state():
    url = f"{CC}/state?substates=executor&verbose=true&json=true"
    with urllib.request.urlopen(url, timeout=15) as r:
        return json.load(r)["ExecutorState"]


def log_dirs():
    """{(broker, partition, isFuture): size_bytes} straight from Kafka."""
    out = subprocess.run(
        ["docker", "compose", "exec", "-T", "kafka1",
         "/opt/kafka/bin/kafka-log-dirs.sh", "--describe",
         "--bootstrap-server", "kafka1:9092"],
        cwd=LAB, capture_output=True, text=True, timeout=60).stdout
    line = next((l for l in out.splitlines() if l.startswith("{")), None)
    if not line:
        return {}
    sizes = {}
    for b in json.loads(line)["brokers"]:
        for d in b["logDirs"]:
            for p in d["partitions"]:
                sizes[(b["broker"], p["partition"], bool(p.get("isFuture")))] = p["size"]
    return sizes


def jmx(port="9099"):
    classes = os.path.join(LAB, "pr29", "jmx")
    java_home = os.environ.get("JAVA_HOME", "")   # empty: javac/java from PATH
    src = os.path.join(classes, "LabJmx.java")
    cls = os.path.join(classes, "LabJmx.class")
    if not os.path.exists(cls) or os.path.getmtime(src) > os.path.getmtime(cls):
        subprocess.run([os.path.join(java_home, "bin", "javac") if java_home else "javac", "-d", classes, src], check=True)
    out = subprocess.run([os.path.join(java_home, "bin", "java") if java_home else "java", "-cp", classes, "LabJmx", port, "Executor"],
                         capture_output=True, text=True, timeout=60).stdout
    vals = {}
    for row in out.splitlines():
        f = row.split("\t")
        if len(f) == 3:
            vals[f"{f[0]}.{f[1]}"] = f[2]
    return vals


def fmt(v, spec="{}"):
    return "-" if v is None else spec.format(v)


def task_rows(st, kind, sizes):
    # The INTER-broker keys drop the "InterBroker" infix -- ExecutorState names them
    # inProgressPartitionMovement / finishedDataMovement / totalDataToMove, from
    # before intra-broker movements existed. Getting this wrong reads as "no tasks".
    key = "inProgressIntraBrokerPartitionMovement" if kind == "intra" else "inProgressPartitionMovement"
    rows = []
    for t in st.get(key, []):
        prop = t.get("proposal", {})
        tpj = prop.get("topicPartition", {})
        tp = f"{tpj.get('topic')}-{tpj.get('partition')}"
        broker = t.get("brokerId")
        truth = ""
        if sizes:
            if kind == "intra":
                fut = sizes.get((broker, tp, True))
                cur = sizes.get((broker, tp, False))
                truth = "future=%s/%s MB" % (fmt(None if fut is None else round(fut / MB)),
                                             fmt(None if cur is None else round(cur / MB)))
            else:
                dests = [b for b in prop.get("newReplicas", []) if b not in prop.get("oldReplicas", [])]
                got = [sizes.get((d, tp, False)) for d in dests]
                truth = "dest=%s MB" % ",".join(fmt(None if g is None else round(g / MB)) for g in got)
        age = ""
        if t.get("dataMovementProgressUpdateTimeMs"):
            age = "upd=%.0fs ago" % ((time.time() * 1000 - t["dataMovementProgressUpdateTimeMs"]) / 1000.0)
        rows.append("      %-10s b%-3s %5s/%-5s MB  %8s MB/s  %-12s %s" % (
            tp, fmt(broker), fmt(t.get("movedDataInMB")), fmt(t.get("totalDataToMoveInMB")),
            fmt(t.get("dataMovementRateInMBPerSec"), "{:.3f}"), age, truth))
    return rows


def main():
    sys.stdout.reconfigure(line_buffering=True)
    ap = argparse.ArgumentParser()
    ap.add_argument("-v", "--verbose", action="store_true", help="per-task fields and ground truth")
    ap.add_argument("--every", type=float, default=5.0)
    ap.add_argument("--for", dest="limit", type=float, default=1800.0)
    ap.add_argument("--csv")
    ap.add_argument("--jmx", action="store_true")
    ap.add_argument("--truth", action="store_true", default=None,
                    help="read kafka-log-dirs each poll (default: on with -v)")
    a = ap.parse_args()
    if a.truth is None:
        a.truth = a.verbose

    csv = open(a.csv, "w") if a.csv else None
    if csv:
        csv.write("t,state,intra_inprog,intra_moved,intra_finished,intra_total,intra_rate,intra_eta_ms,"
                  "inter_inprog,inter_moved,inter_finished,inter_total,inter_rate,inter_eta_ms,truth_future_mb\n")
    print("  t   state                        intra: inprog  moved/finished/total MB   rate MB/s    eta"
          "   | futures MB")
    t0 = time.time()
    idle_seen = 0
    while time.time() - t0 < a.limit:
        try:
            st = get_state()
        except Exception as e:                                  # CC restarting, or a 500
            print("  %3.0f  state unavailable: %s" % (time.time() - t0, e))
            time.sleep(a.every)
            continue
        sizes = log_dirs() if a.truth else {}
        fut_mb = round(sum(v for (b, p, f), v in sizes.items() if f) / MB) if sizes else None
        state = st.get("state")
        intra_inprog = len(st.get("inProgressIntraBrokerPartitionMovement", []))
        inter_inprog = len(st.get("inProgressPartitionMovement", []))
        kind = "intra" if (intra_inprog or st.get("numTotalIntraBrokerPartitionMovements")) else "inter"
        pre = "" if kind == "intra" else ""
        moved = st.get("inProgressIntraBrokerMovedData" if kind == "intra" else "inProgressMovedData")
        fin = st.get("finishedIntraBrokerDataMovement" if kind == "intra" else "finishedDataMovement")
        tot = st.get("totalIntraBrokerDataToMove" if kind == "intra" else "totalDataToMove")
        rate = st.get("inProgressIntraBrokerDataMovementRate" if kind == "intra" else "inProgressDataMovementRate")
        eta = st.get("estimatedIntraBrokerRemainingTimeMs" if kind == "intra" else "estimatedRemainingTimeMs")
        inprog = intra_inprog if kind == "intra" else inter_inprog
        print("  %3.0f  %-28s %6s  %5s/%5s/%5s   %9s  %6s  | %s" % (
            time.time() - t0, state, inprog, fmt(moved), fmt(fin), fmt(tot),
            fmt(rate, "{:.3f}"), fmt(None if eta is None else round(eta / 1000.0), "{}s"), fmt(fut_mb)))
        if a.verbose:
            for row in task_rows(st, kind, sizes):
                print(row)
        if a.jmx:
            try:
                m = jmx()
                print("      jmx  %s" % "  ".join(f"{k.split('.')[-2]}.{k.split('.')[-1]}={v}"
                                                  for k, v in sorted(m.items())
                                                  if k.endswith(("Count", "Value", "MeanRate"))))
            except Exception as e:
                print("      jmx unavailable: %s" % e)
        if csv:
            csv.write(",".join(str(x) for x in [
                round(time.time() - t0, 1), state, intra_inprog,
                st.get("inProgressIntraBrokerMovedData", ""), st.get("finishedIntraBrokerDataMovement", ""),
                st.get("totalIntraBrokerDataToMove", ""), st.get("inProgressIntraBrokerDataMovementRate", ""),
                st.get("estimatedIntraBrokerRemainingTimeMs", ""), inter_inprog,
                st.get("inProgressMovedData", ""), st.get("finishedDataMovement", ""),
                st.get("totalDataToMove", ""), st.get("inProgressDataMovementRate", ""),
                st.get("estimatedRemainingTimeMs", ""), fut_mb if fut_mb is not None else ""]) + "\n")
            csv.flush()
        if state == "NO_TASK_IN_PROGRESS":
            idle_seen += 1
            if idle_seen >= 2:
                print("  executor idle.")
                break
        else:
            idle_seen = 0
        time.sleep(a.every)
    if csv:
        csv.close()


if __name__ == "__main__":
    sys.exit(main())
