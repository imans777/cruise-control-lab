#!/usr/bin/env python3
"""Make broker 1's d3 hold ONLY the scratch replicas scenario 8 fails, and put everything back.

  ./pr5/evac.py save       snapshot kafka-log-dirs to pr5/runs/logdirs-before.json
  ./pr5/evac.py apply      ONE log_dirs-only reassignment: everything else on b1/d3 -> d4, and
                           broker 1's replicas of lab-pr5-off-0/-1 and lab-pr5-off2-0 -> d3
  ./pr5/evac.py restore    move the evacuated replicas back to their snapshot dirs
  ./pr5/evac.py status     what is on b1/d3 now, and any future replica

Failing a log dir takes EVERY replica on it offline, so to fail exactly three scratch replicas the
dir has to hold nothing else. The reassignment keeps every replica set unchanged and only names log
dirs, so it is intra-broker only. Kafka 3.7.2 can park a log-dir move forever (isFuture true): it
is cancelled by an alterReplicaLogDirs back to the replica's CURRENT dir (HARNESS / memory), which
is what `wait_moves` does after 120 s. Never --verify (it deletes throttle configs).
"""
import json
import os
import subprocess
import sys
import time

LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SNAP = os.path.join(LAB, "pr5", "runs", "logdirs-before.json")
MOVED = os.path.join(LAB, "pr5", "runs", "evac-moved.json")
B, D3, D4 = 1, "/var/lib/kafka/d3", "/var/lib/kafka/d4"
SCRATCH = {"lab-pr5-off-0", "lab-pr5-off-1", "lab-pr5-off2-0"}


def k(tool, *args, stdin=None):
    return subprocess.run(["docker", "compose", "exec", "-T", "kafka1", f"/opt/kafka/bin/{tool}", "--bootstrap-server",
                           "kafka1:9092", *args], cwd=LAB, capture_output=True, text=True, timeout=600, input=stdin).stdout


def logdirs():
    return json.loads([x for x in k("kafka-log-dirs.sh", "--describe").splitlines() if x.startswith("{")][-1])


def where(ld):
    """{(partition, broker): (dir, isFuture)}"""
    out = {}
    for b in ld["brokers"]:
        for d in b["logDirs"]:
            for p in d["partitions"]:
                out[(p["partition"], b["broker"], p["isFuture"])] = d["logDir"]
    return out


def replicas(tp):
    t, p = tp.rsplit("-", 1)
    out = k("kafka-topics.sh", "--describe", "--topic", t)
    for line in out.splitlines():
        if f"Partition: {p}\t" in line or f"Partition: {p} " in line:
            return [int(x) for x in line.split("Replicas:")[1].split()[0].split(",")]
    return []


def reassign(moves):
    """moves: {tp: dir for broker 1}"""
    parts = []
    for tp, d in moves.items():
        reps = replicas(tp)
        if B not in reps:
            continue
        t, p = tp.rsplit("-", 1)
        parts.append({"topic": t, "partition": int(p), "replicas": reps, "log_dirs": [d if r == B else "any" for r in reps]})
    if not parts:
        return
    subprocess.run(["docker", "compose", "exec", "-T", "kafka1", "bash", "-c", "cat > /tmp/pr5-evac.json"], cwd=LAB,
                   input=json.dumps({"version": 1, "partitions": parts}), text=True, check=True)
    out = subprocess.run(["docker", "compose", "exec", "-T", "kafka1", "/opt/kafka/bin/kafka-reassign-partitions.sh",
                          "--bootstrap-server", "kafka1:9092", "--reassignment-json-file", "/tmp/pr5-evac.json", "--execute"],
                         cwd=LAB, capture_output=True, text=True).stdout
    print("  " + (out.strip().splitlines() or ["?"])[-1][:200])
    wait_moves(moves)


def wait_moves(moves):
    t0 = time.time()
    while time.time() - t0 < 300:
        w = where(logdirs())
        fut = [tp for (tp, b, f), d in w.items() if f and b == B]
        if not fut and all(w.get((tp, B, False)) == d for tp, d in moves.items() if (tp, B, False) in w):
            print(f"  moves done in {time.time() - t0:.0f}s")
            return
        if time.time() - t0 > 120 and fut:
            # cancel a parked move: alterReplicaLogDirs back to the CURRENT dir
            cancel = {tp: w[(tp, B, False)] for tp in fut if (tp, B, False) in w}
            print(f"  parked futures {fut}: cancelling back to the current dirs")
            reassign(cancel)
            return
        time.sleep(5)
    print("  WARNING: moves did not settle in 300 s")


def status():
    w = where(logdirs())
    print("  b1/d3: " + " ".join(sorted(tp for (tp, b, f), d in w.items() if b == B and d == D3 and not f)))
    fut = [f"{tp}@b{b}" for (tp, b, f), d in w.items() if f]
    print("  futures: " + (" ".join(fut) or "none"))


def main(cmd):
    if cmd == "save":
        json.dump(logdirs(), open(SNAP, "w"))
        print(f"  saved {SNAP}")
    elif cmd == "apply":
        w = where(logdirs())
        moves = {tp: D4 for (tp, b, f), d in w.items() if b == B and d == D3 and not f and tp not in SCRATCH}
        json.dump(moves, open(MOVED, "w"))
        moves.update({tp: D3 for tp in SCRATCH})
        print(f"  evacuating b1/d3 -> d4: {sorted(t for t, d in moves.items() if d == D4)}; scratch -> d3")
        reassign(moves)
        status()
    elif cmd == "restore":
        snap = where(json.load(open(SNAP)))
        moved = json.load(open(MOVED)) if os.path.exists(MOVED) else {}
        back = {tp: snap[(tp, B, False)] for tp in moved if (tp, B, False) in snap}
        print(f"  moving back to their snapshot dirs: {sorted(back)}")
        reassign(back)
        status()
    elif cmd == "status":
        status()
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main((sys.argv[1:] or ["status"])[0])
