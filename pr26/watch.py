#!/usr/bin/env python3
"""Sample the log-dir move throttle next to the execution it is supposed to slow.

    ./pr26/watch.py            wait for an execution, follow it, report
    ./pr26/watch.py --timeout 1800

One row per sample: the executor's own progress, the broker config PR #26 sets
(replica.alter.log.dirs.io.max.bytes.per.second, read straight from Kafka, not
from Cruise Control), and the future-replica bytes on the host.

Why all three: the executor's MB counter credits DEAD tasks as moved, so it says
100% even when nothing was copied (HARNESS.md). The host byte count is the only
honest view of a copy in flight, and the broker config is the only proof the
throttle was actually installed -- and then removed, which is tested here after
the executor goes idle, since the restore runs in Executor#execute()'s finally.
"""
import json
import os
import re
import subprocess
import sys
import time
import urllib.request

LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CC = "http://localhost:9090/kafkacruisecontrol"
CFG = "replica.alter.log.dirs.io.max.bytes.per.second"
MB = 1048576.0


def executor():
    with urllib.request.urlopen(f"{CC}/state?substates=executor&verbose=true&json=true", timeout=30) as r:
        return json.load(r)["ExecutorState"]


def throttles():
    """{broker: bytes/s} for every broker that has the config set, in ONE call."""
    out = subprocess.run(
        ["docker", "compose", "exec", "-T", "kafka1", "/opt/kafka/bin/kafka-configs.sh",
         "--bootstrap-server", "kafka1:9092", "--describe", "--entity-type", "brokers"],
        cwd=LAB, capture_output=True, text=True, timeout=120).stdout
    found, broker = {}, None
    for line in out.splitlines():
        m = re.match(r"Dynamic configs for broker (\d+)", line)
        if m:
            broker = int(m.group(1))
            continue
        m = re.search(rf"{re.escape(CFG)}=(\d+)", line)
        if m and broker is not None:
            found[broker] = int(m.group(1))
    return found


def host_futures():
    """(count, bytes) of future-replica directories, over every broker and disk."""
    n = total = 0
    for b in ("b1", "b2", "b3"):
        root = os.path.join(LAB, b)
        if not os.path.isdir(root):
            continue
        for d in sorted(os.listdir(root)):
            p = os.path.join(root, d)
            if not os.path.isdir(p):
                continue
            for part in os.listdir(p):
                if not part.endswith("-future"):
                    continue
                n += 1
                q = os.path.join(p, part)
                total += sum(os.path.getsize(os.path.join(q, f)) for f in os.listdir(q)
                             if os.path.isfile(os.path.join(q, f)))
    return n, total


def row(t0, e, thr, fut):
    n, b = fut
    done = e.get("numFinishedIntraBrokerPartitionMovements", 0)
    tot = e.get("numTotalIntraBrokerPartitionMovements", 0)
    mb = e.get("finishedIntraBrokerDataMovement", 0)
    mbtot = e.get("totalIntraBrokerDataToMove", 0)
    thr_s = " ".join(f"b{k}={v / MB:.0f}MB/s" for k, v in sorted(thr.items())) or "none set"
    print(f"  {time.time() - t0:6.0f}s  {e.get('state', '?'):26s} "
          f"tasks {done}/{tot}  {mb}/{mbtot} MB  futures {n} ({b / MB:7.1f} MB)  [{thr_s}]")
    return b


def main():
    timeout = 2400
    if "--timeout" in sys.argv:
        timeout = int(sys.argv[sys.argv.index("--timeout") + 1])
    t0 = time.time()
    print(f"  waiting for an execution to start (up to {timeout}s)")
    seen = False
    samples = []
    thr_seen, thr_rows = {}, 0
    while time.time() - t0 < timeout:
        e = executor()
        state = e.get("state")
        busy = state != "NO_TASK_IN_PROGRESS"
        if busy:
            seen = True
        if not seen:
            time.sleep(2)
            continue
        thr = throttles()
        for k, v in thr.items():
            thr_seen[k] = v
        if thr:
            thr_rows += 1
        b = row(t0, e, thr, host_futures())
        samples.append((time.time(), b))
        if not busy:
            break
        time.sleep(3)
    print("  ----")
    if not seen:
        print("  no execution started within the timeout")
        sys.exit(1)
    # Rate from the host byte curve, over the stretch where it was growing. The
    # first sample of a new segment over-reports by ~20 MB (pre-allocated sparse
    # indexes), so measure between the LOW point and the peak.
    if len(samples) > 3:
        lo = min(samples[1:], key=lambda s: s[1])
        peak = max(samples, key=lambda s: s[1])
        dt, db = peak[0] - lo[0], peak[1] - lo[1]
        if dt > 0 and db > 0:
            print(f"  future-replica growth: {db / MB:.1f} MB in {dt:.0f}s = {db / MB / dt:.2f} MB/s"
                  " (the quota is PER BROKER, so compare against configured x brokers moving)")
    print(f"  throttle was present in {thr_rows} of {len(samples)} samples: "
          + (" ".join(f"b{k}={v}" for k, v in sorted(thr_seen.items())) or "NEVER SET"))
    # Only read "after" when the executor is actually idle. On 2026-10-23 this
    # watcher timed out while one move was parked by the Kafka 3.7.2 future bug, and
    # the caller read its throttle line as a post-execution reading -- then cleaned
    # up broker configs mid-flight, which silently voided the scenario.
    if busy:
        print("  TIMED OUT: the execution is STILL RUNNING. Nothing below is a")
        print("  post-execution reading, and the throttle is still in force. Check")
        print("  for a parked future replica (b*/d*/*-future not growing, offsetLag 0)")
        print("  before concluding anything about the restore.")
        sys.exit(2)
    after = throttles()
    print(f"  after the execution: " + (" ".join(f"b{k}={v}" for k, v in sorted(after.items()))
                                        if after else "no broker has the config -- restored/removed"))


if __name__ == "__main__":
    main()
