#!/usr/bin/env python3
"""Create an INTER-broker imbalance Cruise Control will want to undo.

  ./pr29/displace.py                     hot:3 idle:2 onto the best target broker
  ./pr29/displace.py hot:3               only hot
  ./pr29/displace.py --target 3 hot:3    force the target broker

Scenario 10 needs an inter-broker partition movement, and the `stacked` profile
has none available by design: it is replica-count symmetric, so
ReplicaDistributionGoal has nothing to do.

Both `hot` (RF=2, ~65 MB) and `idle` (RF=2, 0 bytes) are short one broker per
partition, so replicas can be piled onto whichever broker is missing the most.

WHY TWO TOPICS. ReplicaDistributionGoal balances the TOTAL replica count per
broker, and its band is mean * replica.count.balance.threshold (1.10 by default).
With 52 replicas over 3 brokers the mean is 17.3 and the upper edge is ~19.1 --
and piling all three missing `hot` replicas onto one broker only reaches 19,
which is inside the band, so the goal answers NO-ACTION and nothing moves
(measured). Adding the two missing `idle` replicas takes it to 21, outside the
edge, while contributing no data of its own.

The request then excludes `big` (RF=3, every broker already holds every
partition, so nothing can move) and `idle` (0 bytes, would move instantly and
show no progress), which leaves the ~65 MB `hot` replicas as the only legal
moves -- so the goal has to move real data to get back inside the band.

Idempotent: a partition already on the target is skipped, so re-running is safe.
Reversed by ./pr29/run.sh reset.
"""
import json
import re
import subprocess
import sys
import time

LAB = __file__.rsplit("/", 2)[0]
BROKERS = {1, 2, 3}


def k(*args, timeout=180):
    return subprocess.run(["docker", "compose", "exec", "-T", "kafka1", f"/opt/kafka/bin/{args[0]}", *args[1:]],
                          cwd=LAB, capture_output=True, text=True, timeout=timeout).stdout


def describe(topic):
    out = k("kafka-topics.sh", "--bootstrap-server", "kafka1:9092", "--describe", "--topic", topic)
    parts = []
    for line in out.splitlines():
        m = re.search(r"Partition: (\d+)\s+Leader: (-?\d+)\s+Replicas: ([\d,]+)\s+Isr: ([\d,]+)", line)
        if m:
            parts.append(dict(topic=topic, partition=int(m.group(1)), leader=int(m.group(2)),
                              replicas=[int(x) for x in m.group(3).split(",")],
                              isr=[int(x) for x in m.group(4).split(",")]))
    return parts


def on_disk_counts():
    out = k("kafka-log-dirs.sh", "--describe", "--bootstrap-server", "kafka1:9092")
    line = next((l for l in out.splitlines() if l.startswith("{")), None)
    counts = {b: 0 for b in BROKERS}
    if line:
        for b in json.loads(line)["brokers"]:
            for d in b["logDirs"]:
                counts[b["broker"]] = counts.get(b["broker"], 0) + sum(
                    1 for p in d["partitions"] if not p.get("isFuture"))
    return dict(sorted(counts.items()))


def main():
    args = [a for a in sys.argv[1:]]
    target = None
    if "--target" in args:
        i = args.index("--target")
        target = int(args[i + 1])
        del args[i:i + 2]
    specs = [a for a in args if ":" in a] or ["hot:3", "idle:2"]
    want = {t: int(n) for t, n in (s.split(":") for s in specs)}

    by_topic = {t: describe(t) for t in want}
    healthy = {t: [p for p in ps if len(p["replicas"]) == 2 and sorted(p["isr"]) == sorted(p["replicas"])]
               for t, ps in by_topic.items()}

    if target is None:
        # The broker missing the most partitions across all the named topics.
        missing = {b: sum(1 for ps in healthy.values() for p in ps if b not in p["replicas"]) for b in BROKERS}
        target = max(missing, key=lambda b: missing[b])
        print(f"  target broker {target} (missing {missing[target]} of the named partitions)")

    moves = []
    for topic, n in want.items():
        candidates = [p for p in healthy[topic] if target not in p["replicas"]][:n]
        already = sum(1 for p in by_topic[topic] if target in p["replicas"])
        if not candidates:
            print(f"  {topic}: already {already} on broker {target}, nothing to displace")
            continue
        for p in candidates:
            moves.append({"topic": topic, "partition": p["partition"],
                          "replicas": [p["leader"], target], "log_dirs": ["any", "any"]})
            print(f"  {topic}-{p['partition']}: {p['replicas']} -> {[p['leader'], target]}")

    if not moves:
        print(f"  nothing to do; replica counts per broker: {on_disk_counts()}")
        return 0

    print(f"  replica counts before: {on_disk_counts()}")
    with open(f"{LAB}/reassign/displace.json", "w") as f:
        json.dump({"version": 1, "partitions": moves}, f)
    subprocess.run(["docker", "compose", "cp", "reassign/displace.json", "kafka1:/tmp/displace.json"],
                   cwd=LAB, capture_output=True)
    out = k("kafka-reassign-partitions.sh", "--bootstrap-server", "kafka1:9092",
            "--reassignment-json-file", "/tmp/displace.json", "--execute")
    print("  " + next((l for l in out.splitlines() if "Successfully started" in l or "Error" in l), "submitted"))
    for _ in range(40):
        v = k("kafka-reassign-partitions.sh", "--bootstrap-server", "kafka1:9092",
              "--reassignment-json-file", "/tmp/displace.json", "--verify")
        if "is completed" in v or "completed successfully" in v:
            print("  reassignment completed")
            break
        time.sleep(3)
    else:
        print("  WARNING: reassignment did not verify as complete; carrying on")
    print(f"  replica counts after:  {on_disk_counts()}   (mean {sum(on_disk_counts().values()) / 3:.1f},"
          f" ReplicaDistributionGoal's upper edge is mean x 1.10)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
