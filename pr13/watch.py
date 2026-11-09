#!/usr/bin/env python3
"""Follow a throttled inter-broker execution and show what PR #13's adjuster does to it.

    ./pr13/watch.py                       follow the next execution until it ends
    ./pr13/watch.py --stop-after 300      ... and stop it if it is still running at 300 s
    ./pr13/watch.py --timeout 900 --label s1

One row per ~4 s sample:

    t  executor state  moves done/total  | b1 L/F  b2 L/F  b3 L/F | reassigning: hot-3 +3 (dest 41.2 MB)

* the leader / follower replication throttle of every broker, read from Kafka (not
  from Cruise Control) -- "-" when the broker carries none;
* every partition Kafka says is being reassigned, the replica being added, and the
  size of that replica's directory on the host. For a `hot` partition at its
  retention cap that size does not climb steadily: a follower that falls behind the
  leader's log start is truncated to zero and restarts (HARNESS.md, "the floor below
  which a move never finishes"), so a stalled move shows as a sawtooth that never
  reaches the leader's size, and a rescued one as a climb followed by the
  reassignment disappearing;
* every line the adjuster logged since the previous sample, interleaved at the time
  it was written: "changed the replication throttle of broker N" (INFO) and, with
  pr13/log4j2-pr13.properties, its skips ("unavailable metrics in the current metric
  window") at DEBUG.

The summary gives every rate each broker carried, in order, the adjuster's decisions
grouped by reason, and what is left on the cluster afterwards.

Exit codes: 0 the execution ended; 1 none started; 2 timed out still running.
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
MB = 1048576.0
ADJ = re.compile(r"Concurrency adjuster changed the replication throttle of broker (\d+) based on (.*?) \(leader: (\d+) -> (\d+), "
                 r"follower: (\d+) -> (\d+) bytes/sec\)")
SKIP = re.compile(r"Skip replication throttle adjustment for broker (\d+) due to (.*)\.")
INTEREST = re.compile(r"Concurrency adjuster|Skip replication throttle|over the acceptable limit|rebalance throttle|"
                      r"Removing replica movement throttles|Setting (leader|follower)\.replication\.throttled\.rate|"
                      r"Failed to|Exception")


def arg(name, default=None, cast=str):
    if name in sys.argv:
        return cast(sys.argv[sys.argv.index(name) + 1])
    return default


def executor():
    try:
        with urllib.request.urlopen(f"{CC}/state?substates=executor&verbose=true&json=true", timeout=30) as r:
            return json.load(r)["ExecutorState"]
    except Exception as e:                                   # noqa: BLE001
        return {"state": f"UNREACHABLE ({type(e).__name__})"}


def cluster_view():
    """({broker: {key: int}}, [(tp, adding)]) from ONE docker exec running both CLIs."""
    script = ("/opt/kafka/bin/kafka-configs.sh --bootstrap-server kafka1:9092 --describe --entity-type brokers; "
              "echo '=== REASSIGN'; "
              "/opt/kafka/bin/kafka-reassign-partitions.sh --bootstrap-server kafka1:9092 --list")
    out = subprocess.run(["docker", "compose", "exec", "-T", "kafka1", "bash", "-c", script],
                         cwd=LAB, capture_output=True, text=True, timeout=120).stdout
    cfg_part, _, re_part = out.partition("=== REASSIGN")
    rates, broker = {}, None
    for line in cfg_part.splitlines():
        m = re.match(r"Dynamic configs for broker (\d+)", line)
        if m:
            broker = int(m.group(1))
            continue
        if broker is None:
            continue
        for kv in re.finditer(r"((?:leader|follower)\.replication\.throttled\.rate)=(\d+)", line):
            rates.setdefault(broker, {})[kv.group(1)] = int(kv.group(2))
    moving = []
    for line in re_part.splitlines():
        # "hot-3: replicas: 3,1,2. adding: 3. removing: 1."
        m = re.match(r"(\S+-\d+): replicas: ([\d,]+)\. adding: ([\d,]*)\. removing: ([\d,]*)\.", line.strip())
        if m:
            moving.append((m.group(1), [int(x) for x in m.group(3).split(",") if x]))
    return rates, moving


def replica_dir_mb(tp, broker):
    root = os.path.join(LAB, f"b{broker}")
    best = None
    if not os.path.isdir(root):
        return None
    for d in os.listdir(root):
        p = os.path.join(root, d, tp)
        if os.path.isdir(p):
            try:
                size = sum(os.path.getsize(os.path.join(p, f)) for f in os.listdir(p) if os.path.isfile(os.path.join(p, f)))
            except OSError:
                continue
            best = size if best is None else max(best, size)
    return None if best is None else best / MB


def fmt_rate(v):
    if v is None:
        return "-"
    if v >= MB:
        return f"{v / MB:.1f}M"
    return f"{v / 1024:.0f}K"


def log_offset():
    try:
        return os.path.getsize(LOG)
    except OSError:
        return 0


def log_since(off):
    """New complete lines since byte offset `off` -> (lines, new offset). Survives a
    rollover (the file shrinks) by restarting at 0."""
    size = log_offset()
    if size < off:
        off = 0
    with open(LOG, "rb") as f:
        f.seek(off)
        data = f.read(size - off)
    cut = data.rfind(b"\n") + 1
    return data[:cut].decode(errors="replace").splitlines(), off + cut


def main():
    timeout = arg("--timeout", 1800, float)
    stop_after = arg("--stop-after", None, float)
    label = arg("--label", "")
    off = log_offset()
    t0 = time.time()
    print(f"  waiting for an execution (up to {timeout:.0f}s) {label}", flush=True)
    seen = busy = False
    t_busy = None
    stopped_at = None
    history = {}             # broker -> [(t, L, F)]
    adj, skips, other = [], {}, []
    done_at = {}             # tp -> t it left the reassignment list
    last_moving = set()
    stall_peaks = {}         # tp -> list of dest sizes, to show the sawtooth

    while time.time() - t0 < timeout:
        e = executor()
        state = e.get("state", "?")
        busy = state != "NO_TASK_IN_PROGRESS"
        if busy and not seen:
            seen, t_busy = True, time.time()
        if not seen:
            time.sleep(1)
            continue
        t = time.time() - t_busy
        rates, moving = cluster_view()
        for b in (1, 2, 3):
            lf = (rates.get(b, {}).get("leader.replication.throttled.rate"),
                  rates.get(b, {}).get("follower.replication.throttled.rate"))
            h = history.setdefault(b, [])
            if not h or h[-1][1:] != lf:
                h.append((t, *lf))
        lines, off = log_since(off)
        for line in lines:
            if not INTEREST.search(line):
                continue
            ts = line[1:24] if line.startswith("[") else ""
            m = ADJ.search(line)
            s = SKIP.search(line)
            if m:
                adj.append((t, int(m.group(1)), m.group(2), *map(int, m.group(3, 4, 5, 6))))
                print(f"         >> {ts[11:19]} adjuster b{m.group(1)}: L {fmt_rate(int(m.group(3)))}->{fmt_rate(int(m.group(4)))}"
                      f"  F {fmt_rate(int(m.group(5)))}->{fmt_rate(int(m.group(6)))}   [{m.group(2)[:90]}]", flush=True)
            elif s:
                skips[(int(s.group(1)), s.group(2))] = skips.get((int(s.group(1)), s.group(2)), 0) + 1
                print(f"         .. {ts[11:19]} skip b{s.group(1)}: {s.group(2)}", flush=True)
            elif "Setting " in line and "throttled.rate" in line:
                pass                                          # the write behind an adjuster line; counted, not printed
            else:
                other.append(line)
                body = re.sub(r"^\[[^]]*\] ", "", line)[:150]
                print(f"         -- {ts[11:19]} {body}", flush=True)
        now_moving = {tp for tp, _ in moving}
        for tp in last_moving - now_moving:
            done_at.setdefault(tp, t)
        last_moving = now_moving
        mv = []
        for tp, adding in moving:
            for a in adding:
                size = replica_dir_mb(tp, a)
                if size is not None:
                    stall_peaks.setdefault(tp, []).append(size)
                mv.append(f"{tp} +{a} ({'?' if size is None else f'{size:.1f}'} MB)")
        thr = "  ".join(f"b{b} {fmt_rate(history[b][-1][1])}/{fmt_rate(history[b][-1][2])}" for b in (1, 2, 3))
        # The inter-broker phase reports un-prefixed keys (numFinishedPartitionMovements),
        # unlike the intra-broker one.
        fin = e.get("numFinishedPartitionMovements", "-")
        tot = e.get("numTotalPartitionMovements", "-")
        print(f"  {t:6.0f}s  {state[:40]:40s} {fin}/{tot}  | {thr} | {', '.join(mv) or '-'}", flush=True)
        if stop_after is not None and stopped_at is None and t >= stop_after and busy:
            req = urllib.request.Request(f"{CC}/stop_proposal_execution", method="POST")
            try:
                with urllib.request.urlopen(req, timeout=60) as r:
                    body = r.read().decode(errors="replace").strip()
            except Exception as ex:                          # noqa: BLE001
                body = f"{type(ex).__name__}: {ex}"
            stopped_at = t
            print(f"  ---- STOPPED at {t:.0f}s (--stop-after): {body[:100]}", flush=True)
        if not busy:
            break
        time.sleep(2)

    print("  ----")
    if not seen:
        print("  no execution started within the timeout")
        sys.exit(1)
    print("  rates each broker carried, in order (t: leader/follower):")
    for b in (1, 2, 3):
        print(f"    b{b}: " + "  ->  ".join(f"{t:.0f}s {fmt_rate(L)}/{fmt_rate(F)}" for t, L, F in history.get(b, [])))
    print(f"  adjuster changes: {len(adj)}")
    by_reason = {}
    for row in adj:
        key = "MinISR" if "MinISR" in row[2] else ("limit" if "limit" in row[2] else "headroom/need")
        by_reason[key] = by_reason.get(key, 0) + 1
    for k, v in sorted(by_reason.items()):
        print(f"    {k:14s} {v}")
    if skips:
        print("  adjuster skips (DEBUG):")
        for (b, why), n in sorted(skips.items()):
            print(f"    b{b} x{n}: {why}")
    if done_at:
        print("  reassignments seen to complete: " + ", ".join(f"{tp} at {t:.0f}s" for tp, t in sorted(done_at.items(), key=lambda x: x[1])))
    for tp, sizes in stall_peaks.items():
        if tp not in done_at and sizes:
            print(f"  STILL MOVING {tp}: dest size min {min(sizes):.1f} / max {max(sizes):.1f} MB over {len(sizes)} samples")
    if stopped_at is not None:
        print(f"  the execution was STOPPED by --stop-after at {stopped_at:.0f}s")
    if busy:
        print("  TIMED OUT: the execution is STILL RUNNING.")
        sys.exit(2)
    rates, moving = cluster_view()
    print("  after the execution: rates " + (" ".join(f"b{b}={v}" for b, v in sorted(rates.items())) or "none")
          + "; reassignments " + (", ".join(tp for tp, _ in moving) or "none"))


if __name__ == "__main__":
    main()
