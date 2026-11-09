#!/usr/bin/env python3
"""The two scratch topics every PR #30 scenario moves -- and nothing else.

  ./pr30/pair.py create          lab-pr30-fast + lab-pr30-slow: 1 partition, RF2 on [1,2], no retention
  ./pr30/pair.py fill            ~150 MB into slow (the move that is still running when things happen)
  ./pr30/pair.py seed            5 records into fast (re-run after a broker restart)
  ./pr30/pair.py status          replicas, ISR, size of both
  ./pr30/pair.py repin           both back to [1,2] (kafka-reassign-partitions --execute, poll --list; NEVER --verify)
  ./pr30/pair.py cancel          --cancel --preserve-throttles whatever of the pair is reassigning
  ./pr30/pair.py marker fast|slow on|off   plant/remove 99:2 on both throttled.replicas keys
  ./pr30/pair.py clean           delete the throttle keys that are actually SET: broker 1-3 rates and the
                                 pair's topics only. Re-plants slow's 99:2 marker afterwards.
  ./pr30/pair.py delete          delete both topics

Why a pair. Every request is topic_configuration?topic=lab-pr30-.*&replication_factor=3 with
concurrent_partition_movements_per_broker high: each partition gains a replica on broker 3, i.e.
two inter-broker moves that touch all three brokers. `fast` (5 records) finishes in the first
progress check, so its clearThrottles runs while `slow` (~150 MB) is still moving -- the window
every stop/failure/shutdown race in this PR is about. hot, idle and big are never moved.

Why the 99:2 marker on slow. A partition that does not exist cannot be in any plan, so a
`99:2` entry in slow's throttled.replicas is a FOREIGN entry: it must survive every clear (the
removal strips only the execution's own partition:broker strings). Also, with it in place,
slow's clear becomes a SET to 99:2 rather than a DELETE, which no build forgives on a stale
read -- that is what gives scenario 5 its ~10 s window on both builds.

Throttle keys are cleaned narrowly on purpose: pr25/throttles.py clean wipes every topic, which
would delete anything an operator planted on hot/idle/big between sessions.
"""
import json
import os
import re
import subprocess
import sys
import time

LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FAST, SLOW = "lab-pr30-fast", "lab-pr30-slow"
RATES = ("leader.replication.throttled.rate", "follower.replication.throttled.rate")
REPS = ("leader.replication.throttled.replicas", "follower.replication.throttled.replicas")
BS = "kafka1:9092"


def sh(cmd, timeout=600, stdin=None):
    r = subprocess.run(["docker", "compose", "exec", "-T", "kafka1", "bash", "-c", cmd], cwd=LAB,
                       capture_output=True, text=True, timeout=timeout, input=stdin)
    return r.stdout + r.stderr


def k(tool, *args, timeout=300):
    return sh(f"/opt/kafka/bin/{tool} --bootstrap-server {BS} " + " ".join(args), timeout=timeout)


def describe(topic):
    out = k("kafka-topics.sh", "--describe", "--topic", topic)
    m = re.search(r"Partition: 0\s+Leader: (\S+)\s+Replicas: (\S+)\s+Isr: (\S+)", out)
    return (m.group(1), m.group(2), m.group(3)) if m else None


def topic_cfg(topic):
    out = k("kafka-configs.sh", "--describe", "--entity-type", "topics", "--entity-name", topic)
    return {m.group(1): m.group(2) for m in re.finditer(r"\s([a-z.]+)=(\S*) sensitive=", out)}


def broker_cfg(b):
    out = k("kafka-configs.sh", "--describe", "--entity-type", "brokers", "--entity-name", str(b))
    return {m.group(1): m.group(2) for m in re.finditer(r"\s([a-z.]+)=(\S*) sensitive=", out)}


def create():
    for t in (FAST, SLOW):
        if describe(t):
            print(f"  {t} exists: {describe(t)}")
            continue
        print("  " + k("kafka-topics.sh", "--create", "--topic", t, "--replica-assignment", "1:2",
                       "--config", "retention.ms=-1", "--config", "retention.bytes=-1",
                       "--config", "segment.bytes=33554432").strip().splitlines()[-1])


def fill():
    out = sh(f"/opt/kafka/bin/kafka-producer-perf-test.sh --topic {SLOW} --num-records 1500 --record-size 102400 "
             f"--throughput -1 --producer-props bootstrap.servers={BS} acks=all", timeout=900)
    print("  " + out.strip().splitlines()[-1])


def seed():
    out = sh(f"/opt/kafka/bin/kafka-producer-perf-test.sh --topic {FAST} --num-records 5 --record-size 1024 "
             f"--throughput -1 --producer-props bootstrap.servers={BS} acks=all")
    print("  " + out.strip().splitlines()[-1])


def sizes():
    out = k("kafka-log-dirs.sh", "--describe", "--topic-list", f"{FAST},{SLOW}")
    line = [x for x in out.splitlines() if x.startswith("{")]
    res = {}
    if line:
        for b in json.loads(line[-1])["brokers"]:
            for ld in b["logDirs"]:
                for p in ld["partitions"]:
                    res.setdefault(p["partition"], []).append(f"b{b['broker']}:{p['size'] // 1048576}MB{'(future)' if p['isFuture'] else ''}")
    return res


def status():
    sz = sizes()
    for t in (FAST, SLOW):
        print(f"  {t}: {describe(t)} {sz.get(t + '-0', [])} throttle={ {k: v for k, v in topic_cfg(t).items() if k in REPS} }")


def reassign(plan, *flags):
    sh("cat > /tmp/pr30-pair.json", stdin=json.dumps(plan))
    return k("kafka-reassign-partitions.sh", "--reassignment-json-file", "/tmp/pr30-pair.json", *flags)


def busy():
    out = k("kafka-reassign-partitions.sh", "--list")
    return [ln.split(":")[0] for ln in out.splitlines() if ln.startswith("lab-pr30-") and ": replicas:" in ln]


def repin():
    todo = [t for t in (FAST, SLOW) if describe(t) and describe(t)[1] != "1,2"]
    if busy():
        print(f"  still reassigning: {busy()} -- cancel first"); sys.exit(1)
    if todo:
        print("  " + reassign({"version": 1, "partitions": [{"topic": t, "partition": 0, "replicas": [1, 2]} for t in todo]},
                              "--execute").strip().splitlines()[-1])
        for _ in range(120):
            if not busy():
                break
            time.sleep(1)
    status()


def cancel():
    b = busy()
    if not b:
        print("  nothing of the pair is reassigning"); return
    plan = {"version": 1, "partitions": []}
    for tp in b:
        t = tp.rsplit("-", 1)[0]
        plan["partitions"].append({"topic": t, "partition": 0, "replicas": [int(x) for x in describe(t)[1].split(",")]})
    print("  " + " ".join(reassign(plan, "--cancel", "--preserve-throttles").split())[:300])


def marker(which, onoff):
    t = FAST if which == "fast" else SLOW
    if onoff == "on":
        k("kafka-configs.sh", "--alter", "--entity-type", "topics", "--entity-name", t,
          "--add-config", "'leader.replication.throttled.replicas=[99:2],follower.replication.throttled.replicas=[99:2]'")
    else:
        present = [x for x in REPS if x in topic_cfg(t)]
        if present:
            k("kafka-configs.sh", "--alter", "--entity-type", "topics", "--entity-name", t, "--delete-config", ",".join(present))
    print(f"  {t}: {({k: v for k, v in topic_cfg(t).items() if k in REPS}) or 'no throttled replicas'}")


def clean():
    # kafka-configs --delete-config is all-or-nothing: name only the keys that are set.
    for b in (1, 2, 3):
        present = [x for x in RATES if x in broker_cfg(b)]
        if present:
            k("kafka-configs.sh", "--alter", "--entity-type", "brokers", "--entity-name", str(b), "--delete-config", ",".join(present))
            print(f"  broker {b}: deleted {present}")
    for t in (FAST, SLOW):
        present = [x for x in REPS if x in topic_cfg(t)]
        if present:
            k("kafka-configs.sh", "--alter", "--entity-type", "topics", "--entity-name", t, "--delete-config", ",".join(present))
    marker("slow", "on")


def delete():
    for t in (FAST, SLOW):
        k("kafka-topics.sh", "--delete", "--topic", t)
    print("  deleted the pair")


if __name__ == "__main__":
    a = sys.argv[1:] or ["status"]
    {"create": create, "fill": fill, "seed": seed, "status": status, "repin": repin, "cancel": cancel,
     "clean": clean, "delete": delete}.get(a[0], lambda: marker(a[1], a[2]) if a[0] == "marker" else sys.exit(__doc__))()
