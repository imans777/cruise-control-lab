#!/usr/bin/env python3
"""PR #35's mini cluster: layouts and what each log dir holds.

  ./pr35/mini.py layout <name>   delete every topic but __*, then build <name> (one 1-partition topic per item)
  ./pr35/mini.py status          per dir: the tmpfs (df) next to the replicas Kafka reports there (+ futures, -delete dirs)
  ./pr35/mini.py layouts         the layouts, as tables
  ./pr35/mini.py watch <b> <dir> <stop-file> [out]   every 0.5 s: df used of b<b>:<dir> + its replicas; prints the PEAK

Every item is its own single-partition topic, so its size and its log dir are exact: "a 3:d2 70" is topic a,
RF1, on broker 3's /var/lib/kafka/d2, filled with 70 MB.
"""
import json, os, re, subprocess, sys, time

C = "cclab35-kafka1"
BS = "kafka1:9092"
# name -> list of (topic, MB, [(broker, dir), ...])  -- leader first
LAYOUTS = {
    # S1/S2: broker 3's three dirs are ~200 of 250 MB. An RF1 -> RF3 change of t0 (100 MB) and t1 (20 MB) adds a replica of
    # each on broker 3: t1 fits there, t0 does not fit ANY of its dirs.
    "full3": [
        ("f1", 200, [(3, "d1")]), ("f2", 200, [(3, "d2")]), ("f3", 200, [(3, "d3")]),
        ("t0", 100, [(1, "d1")]), ("t1", 20, [(2, "d1")]),
    ],
    # S3/S4: the PR's own example on one broker. d1 (205 of 250 MB) is over the 80 % capacity threshold, so the capacity goal
    # moves B to the empty d3; d1 is then the emptiest dir and the distribution goal pulls a 60 MB m* into it -- which only fits
    # once B has left d1 (205 + 60 > 250).
    "intra3": [
        ("B", 190, [(3, "d1")]), ("s", 15, [(3, "d1")]),
        ("m1", 60, [(3, "d2")]), ("m2", 60, [(3, "d2")]), ("m3", 60, [(3, "d2")]),
    ],
}


def k(tool, *a, stdin=None, timeout=900, container=C):
    return subprocess.run(["docker", "exec", "-i", container, f"/opt/kafka/bin/{tool}", *a], capture_output=True, text=True,
                          timeout=timeout, input=stdin).stdout


def topics():
    return [t for t in k("kafka-topics.sh", "--bootstrap-server", BS, "--list").split() if not t.startswith("__")]


def logdirs():
    out = [x for x in k("kafka-log-dirs.sh", "--bootstrap-server", BS, "--describe").splitlines() if x.startswith("{")]
    return json.loads(out[-1])["brokers"] if out else []


def reassign(parts):
    k("kafka-reassign-partitions.sh", "--bootstrap-server", BS, "--reassignment-json-file", "/dev/stdin", "--execute",
      stdin=json.dumps({"version": 1, "partitions": parts}))
    for _ in range(150):
        if "No partition reassignments found" in k("kafka-reassign-partitions.sh", "--bootstrap-server", BS, "--list"):
            break
        time.sleep(1)


def where():  # {(topic, broker): dir}
    w = {}
    for b in logdirs():
        for ld in b["logDirs"]:
            for p in ld["partitions"]:
                if not p.get("isFuture"):
                    w[(p["partition"].rsplit("-", 1)[0], b["broker"])] = ld["logDir"].rsplit("/", 1)[1]
    return w


def layout(name):
    items = LAYOUTS[name]
    old = topics()
    for t in old:
        k("kafka-topics.sh", "--bootstrap-server", BS, "--delete", "--topic", t)
    if old:
        print(f"  deleted {len(old)} topic(s); waiting for the files to go")
        for _ in range(60):
            if not [t for t in topics()]:
                break
            time.sleep(1)
        # Deleted logs keep their space for log.segment.delete.delay.ms (60 s at Kafka's default): wait for the -delete dirs.
        for _ in range(120):
            if not deleting():
                break
            time.sleep(1)
        time.sleep(2)
    for t, mb, reps in items:
        k("kafka-topics.sh", "--bootstrap-server", BS, "--create", "--topic", t, "--replica-assignment",
          ":".join(str(b) for b, _ in reps), "--config", "segment.bytes=4194304")
    time.sleep(3)
    # Pin every (still empty) replica to its dir: an empty log-dir move is instant.
    reassign([{"topic": t, "partition": 0, "replicas": [b for b, _ in reps],
               "log_dirs": [f"/var/lib/kafka/{d}" for _, d in reps]} for t, _, reps in items])
    w = where()
    bad = [(t, b, d, w.get((t, b))) for t, _, reps in items for b, d in reps if w.get((t, b)) != d]
    if bad:
        sys.exit(f"  FATAL: not where designed: {bad}")
    for t, mb, reps in items:
        n = int(mb * 1024 * 1024 / 10240)
        k("kafka-producer-perf-test.sh", "--topic", t, "--num-records", str(n), "--record-size", "10240", "--throughput", "-1",
          "--producer-props", f"bootstrap.servers={BS}", "acks=all", "linger.ms=20", "batch.size=262144")
        print(f"  {t:4} {mb:4} MB on {' '.join(f'b{b}:{d}' for b, d in reps)}")
    status()


def df():  # {(broker, dir): (size, used, avail) MB}
    r = {}
    for b in (1, 2, 3):
        out = subprocess.run(["docker", "exec", f"cclab35-kafka{b}", "df", "-m", "/var/lib/kafka/d1", "/var/lib/kafka/d2",
                              "/var/lib/kafka/d3"], capture_output=True, text=True).stdout
        for line in out.splitlines()[1:]:
            f = line.split()
            r[(b, f[5].rsplit("/", 1)[1])] = (int(f[1]), int(f[2]), int(f[3]))
    return r


def deleting():  # {(broker, dir): [names of -delete dirs]}
    r = {}
    for b in (1, 2, 3):
        out = subprocess.run(["docker", "exec", f"cclab35-kafka{b}", "sh", "-c", "ls -d /var/lib/kafka/d*/*-delete 2>/dev/null"],
                             capture_output=True, text=True).stdout
        for p in out.split():
            _, _, _, _, d, n = p.split("/")
            r.setdefault((b, d), []).append(re.sub(r"\.[0-9a-f]+-delete$", "", n))
    return r


def status():
    f = df()
    dl = deleting()
    print(f"  {'dir':8} {'tmpfs':>6} {'used':>5} {'free':>5}  replicas (MB)")
    for b in sorted(logdirs(), key=lambda x: x["broker"]):
        for ld in sorted(b["logDirs"], key=lambda x: x["logDir"]):
            d = ld["logDir"].rsplit("/", 1)[1]
            reps = " ".join(f"{p['partition']}{'(future)' if p.get('isFuture') else ''}:{p['size'] // 1048576}"
                            for p in sorted(ld["partitions"], key=lambda p: p["partition"]) if not p["partition"].startswith("__"))
            internal = sum(1 for p in ld["partitions"] if p["partition"].startswith("__"))
            size, used, avail = f[(b["broker"], d)]
            extra = (f"  +{internal} internal" if internal else "") + (f"  DELETING {dl[(b['broker'], d)]}" if (b["broker"], d) in dl else "")
            err = f"  ERROR {ld['error']}" if ld.get("error") not in (None, "none") else ""
            print(f"  b{b['broker']}:{d:5} {size:6} {used:5} {avail:5}  {reps}{extra}{err}")


def watch(b, d, stop, out=None):
    """Every 0.5 s: used MB of b<b>:<d>'s tmpfs (df, the truth) and the replicas there (ls). Stops when <stop> exists."""
    t0 = time.time()
    peak, peak_at, last = 0, 0.0, None
    fh = open(out, "w") if out else sys.stdout
    while not os.path.exists(stop):
        r = subprocess.run(["docker", "exec", f"cclab35-kafka{b}", "sh", "-c",
                            f"df -m /var/lib/kafka/{d} | tail -1; ls /var/lib/kafka/{d}"], capture_output=True, text=True).stdout.split("\n")
        if not r or not r[0].strip():
            time.sleep(0.5)
            continue
        used = int(r[0].split()[2])
        names = " ".join(sorted(n for n in r[1:] if n and not n.startswith(("__", "meta.", "cleaner", "log-start", "recovery",
                                                                                  "replication", ".lock", "lost+found"))))
        t = time.time() - t0
        if used > peak:
            peak, peak_at = used, t
        if names != last:
            print(f"{time.strftime('%H:%M:%S')} {t:6.1f}s {used:4} MB  {names}", file=fh, flush=True)
            last = names
        time.sleep(0.5)
    print(f"PEAK {peak} MB at {peak_at:.1f}s", file=fh, flush=True)


if __name__ == "__main__":
    a = sys.argv[1:] or ["status"]
    if a[0] == "layout":
        layout(a[1])
    elif a[0] == "status":
        status()
    elif a[0] == "layouts":
        for n, items in LAYOUTS.items():
            print(n)
            for t, mb, reps in items:
                print(f"  {t:4} {mb:4} MB  {' '.join(f'b{b}:{d}' for b, d in reps)}")
    elif a[0] == "watch":
        watch(int(a[1]), a[2], a[3], a[4] if len(a) > 4 else None)
    else:
        sys.exit(__doc__)
