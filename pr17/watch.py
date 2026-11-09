#!/usr/bin/env python3
"""Follow an execution and change its throttle WHILE it runs -- PR #17's whole claim.

    ./pr17/watch.py --mode logdir --update 20971520 --at 25
    ./pr17/watch.py --mode repl   --update 33554432 --at 20
    ./pr17/watch.py --mode logdir                       (observe only, no update)

One row per ~3 s sample: the executor's own progress, the throttle configs read
straight from Kafka (not from Cruise Control), and the bytes that have appeared in
NEW partition directories on the host -- which for an intra-broker move are the
`<topic>-<p>.<id>-future` dirs and for an inter-broker move are the destination
replica's dirs. That host curve is the only honest view of a copy in flight: the
executor credits DEAD tasks as moved, and during an intra-broker execution its
counters do not move at all until the batch ends (HARNESS.md).

`--at N` POSTs `admin?<param>=<update>` exactly once, N seconds after the first
busy sample, and prints the HTTP status and body in the timeline. The report then
gives the host growth rate BEFORE and AFTER that moment, which is what turns "the
config changed" into "the new rate is being enforced".

Exit codes: 0 ok, 1 no execution started, 2 timed out with the execution still
running (nothing after that line is a post-execution reading).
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
MB = 1048576.0
KEYS = {
    "logdir": ("replica.alter.log.dirs.io.max.bytes.per.second",),
    "repl": ("leader.replication.throttled.rate", "follower.replication.throttled.rate"),
}
PARAM = {"logdir": "log_dir_throttle", "repl": "replication_throttle"}


def executor():
    with urllib.request.urlopen(f"{CC}/state?substates=executor&verbose=true&json=true", timeout=30) as r:
        return json.load(r)["ExecutorState"]


def broker_configs():
    """{broker: {key: value}} of the dynamic broker configs, in ONE call."""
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
        if broker is None:
            continue
        for kv in re.finditer(r"([a-z.]+)=(\d+)", line):
            found.setdefault(broker, {})[kv.group(1)] = int(kv.group(2))
    return found


def throttles(mode):
    """{broker: bytes/s} for the mode's keys. For repl, leader and follower are
    reported separately only when they disagree -- which would itself be a finding."""
    keys = KEYS[mode]
    out = {}
    for b, cfg in broker_configs().items():
        vals = {cfg[k] for k in keys if k in cfg}
        if vals:
            out[b] = sorted(vals)[0] if len(vals) == 1 else sorted(vals)
    return out


def partition_dirs():
    """{path: bytes} for every partition directory under the bind-mounted log dirs."""
    sizes = {}
    for b in ("b1", "b2", "b3"):
        root = os.path.join(LAB, b)
        if not os.path.isdir(root):
            continue
        for d in sorted(os.listdir(root)):
            p = os.path.join(root, d)
            if not os.path.isdir(p):
                continue
            for part in os.listdir(p):
                q = os.path.join(p, part)
                if not os.path.isdir(q):
                    continue
                try:
                    sizes[q] = sum(os.path.getsize(os.path.join(q, f)) for f in os.listdir(q)
                                   if os.path.isfile(os.path.join(q, f)))
                except OSError:
                    pass
    return sizes


def new_bytes(baseline, now):
    """Bytes in directories that did not exist at the first sample."""
    n = tot = 0
    for path, size in now.items():
        if path not in baseline:
            n += 1
            tot += size
    return n, tot


def post(url):
    """-> (status, body, seconds). The admin endpoint is a SYNCHRONOUS request and
    the throttle update it now performs does describe+alter+verify round trips with
    a retry budget, so how long it blocks is part of what is under test here."""
    req = urllib.request.Request(url, method="POST")
    t = time.time()
    try:
        with urllib.request.urlopen(req, timeout=600) as r:
            return r.status, r.read().decode(errors="replace").strip(), time.time() - t
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(errors="replace").strip(), time.time() - t
    except Exception as e:                                  # noqa: BLE001
        return 0, f"{type(e).__name__}: {e}", time.time() - t


def progress(e, mode):
    if mode == "logdir":
        return (e.get("numFinishedIntraBrokerPartitionMovements", 0),
                e.get("numTotalIntraBrokerPartitionMovements", 0),
                e.get("finishedIntraBrokerDataMovement", 0),
                e.get("totalIntraBrokerDataToMove", 0))
    return (e.get("numFinishedInterBrokerPartitionMovements", 0),
            e.get("numTotalInterBrokerPartitionMovements", 0),
            e.get("finishedInterBrokerDataMovement", 0),
            e.get("totalInterBrokerDataToMove", 0))


def arg(name, default=None, cast=str):
    if name in sys.argv:
        return cast(sys.argv[sys.argv.index(name) + 1])
    return default


def main():
    mode = arg("--mode", "logdir")
    if mode not in KEYS:
        sys.exit("--mode must be logdir or repl")
    update = arg("--update", None, int)
    at = arg("--at", 25, float)
    timeout = arg("--timeout", 2400, float)
    label = arg("--label", "")

    t0 = time.time()
    print(f"  mode={mode} update={update} at={at}s  waiting for an execution (up to {timeout:.0f}s) {label}")
    seen = busy = False
    t_busy = None
    samples = []          # (t, new_bytes)
    thr_seen, thr_rows = {}, 0
    fired = None          # (t, status, body)
    baseline = None

    while time.time() - t0 < timeout:
        e = executor()
        state = e.get("state", "?")
        busy = state != "NO_TASK_IN_PROGRESS"
        if busy and not seen:
            seen = True
            t_busy = time.time()
            baseline = partition_dirs()
        if not seen:
            time.sleep(1)
            continue
        thr = throttles(mode)
        for k, v in thr.items():
            # EVERY value seen, not the last one: a scenario that changes the rate
            # mid-execution is exactly the case where "the last value" hides the point.
            thr_seen.setdefault(k, []).append(v) if v not in thr_seen.get(k, []) else None
        if thr:
            thr_rows += 1
        n, nb = new_bytes(baseline, partition_dirs())
        samples.append((time.time(), nb))
        done, tot, mb, mbtot = progress(e, mode)
        thr_s = " ".join(f"b{k}={v if isinstance(v, int) else v}" for k, v in sorted(thr.items())) or "none set"
        print(f"  {time.time() - t_busy:6.0f}s  {state:34s} tasks {done}/{tot}  {mb}/{mbtot} MB  "
              f"new dirs {n} ({nb / MB:7.1f} MB)  [{thr_s}]", flush=True)
        # `if update and ...` would never fire for --update 0, which is exactly the
        # value scenario 3 exists to send: 0 is falsy in Python. Measured -- the first
        # scenario 3 run sent nothing at all and still read as a result.
        if update is not None and fired is None and time.time() - t_busy >= at:
            url = f"{CC}/admin?{PARAM[mode]}={update}"
            st, body, secs = post(url)
            fired = (time.time(), st, body, secs)
            print(f"  ---- POST admin?{PARAM[mode]}={update}  ->  HTTP {st} in {secs:.1f}s", flush=True)
            for line in body.splitlines():
                print(f"       {line}", flush=True)
        if not busy:
            break
        time.sleep(3)

    print("  ----")
    if not seen:
        print("  no execution started within the timeout")
        sys.exit(1)

    def rate(lo_t, hi_t):
        """Average MB/s of the new-directory curve between two wall-clock times."""
        pts = [s for s in samples if lo_t <= s[0] <= hi_t]
        if len(pts) < 2:
            return None
        dt = pts[-1][0] - pts[0][0]
        db = pts[-1][1] - pts[0][1]
        return None if dt <= 0 else db / MB / dt

    def peak(lo_t, hi_t):
        """Fastest MB/s over any ADJACENT pair of samples in the window.

        The average over a whole stretch is not a transfer rate and must not be read as
        one: most of an inter-broker round's wall clock is the helper writing and
        verifying throttle configs one entity at a time, and a `hot` destination replica
        sitting at retention.bytes is trimmed as fast as it is filled, so the directory
        size hovers. The peak over one sampling interval is the honest reading -- it is
        the window in which the copy actually happened."""
        pts = [s for s in samples if lo_t <= s[0] <= hi_t]
        best = None
        for a, b in zip(pts, pts[1:]):
            dt = b[0] - a[0]
            if dt <= 0:
                continue
            r = (b[1] - a[1]) / MB / dt
            best = r if best is None else max(best, r)
        return best

    def fmt(v):
        return "n/a" if v is None else f"{v:.2f} MB/s"

    if fired:
        # Skip the first sample of each stretch: a new segment over-reports by ~20 MB
        # while its sparse indexes are unrolled (HARNESS.md).
        lo = samples[1][0] if len(samples) > 1 else samples[0][0]
        print(f"  PEAK host growth over one sampling interval -- the honest transfer rate:")
        print(f"    before the update {fmt(peak(lo, fired[0]))}    after {fmt(peak(fired[0] + 3, samples[-1][0]))}")
        print(f"  average over the whole stretch (NOT a transfer rate -- mostly config work):")
        print(f"    before {fmt(rate(lo, fired[0]))}    after {fmt(rate(fired[0] + 3, samples[-1][0]))}")
        print("  (the quota is PER BROKER; compare the peak against configured x brokers moving)")
        print(f"  the update was answered HTTP {fired[1]} at t={fired[0] - t_busy:.0f}s, "
              f"and the request itself blocked for {fired[3]:.1f}s")
    elif len(samples) > 2:
        print(f"  peak host growth {fmt(peak(samples[1][0], samples[-1][0]))}"
              f"   average {fmt(rate(samples[1][0], samples[-1][0]))}")

    print(f"  throttle present in {thr_rows} of {len(samples)} samples; values seen: "
          + (" ".join(f"b{k}={'->'.join(str(x) for x in v)}" for k, v in sorted(thr_seen.items())) or "NEVER SET"))
    if busy:
        print("  TIMED OUT: the execution is STILL RUNNING. Nothing below is a post-execution")
        print("  reading. Check for a parked future replica (b*/d*/*-future not growing,")
        print("  offsetLag 0) before concluding anything about the restore.")
        sys.exit(2)
    after_thr = throttles(mode)
    print("  after the execution: " + (" ".join(f"b{k}={v}" for k, v in sorted(after_thr.items()))
                                       if after_thr else "no broker has the config -- restored/removed"))


if __name__ == "__main__":
    main()
