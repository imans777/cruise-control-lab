#!/usr/bin/env python3
"""Put broker 2's replicas that topics.sh does not pin (internal topics, lab-pr37-*) back on the log dirs they had before
PR #40's scenarios 3-4 (snapshot taken 2026-11-04 03:55 with ./pr40/disks.py 2). One intra-broker reassignment.
  ./pr40/restore_nondesigned.py"""
import json, os, re, subprocess, sys, time
LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(LAB, "pr3"))
from after_exec import live_placement  # noqa: E402
BROKER = 2
BEFORE = {"__CruiseControlMetrics-1": "d1", "lab-pr37-y-2": "d1", "lab-pr37-z-2": "d1",
          "__CruiseControlMetrics-0": "d3", "__consumer_offsets-1": "d3", "__consumer_offsets-2": "d3", "lab-pr37-z-0": "d3",
          "__consumer_offsets-0": "d4", "lab-pr37-x-0": "d4", "lab-pr37-y-0": "d4"}
def k(*args):
    return subprocess.run(["docker", "compose", "exec", "-T", "kafka1", "/opt/kafka/bin/" + args[0], *args[1:]],
                          cwd=LAB, capture_output=True, text=True, stdin=subprocess.DEVNULL).stdout
now, _ = live_placement()
todo = {tp: "/var/lib/kafka/" + d for tp, d in BEFORE.items() if now.get((BROKER, tp)) != "/var/lib/kafka/" + d}
if not todo:
    print("  nothing to restore"); sys.exit(0)
parts = []
for tp, target in sorted(todo.items()):
    topic, part = tp.rsplit("-", 1)
    desc = k("kafka-topics.sh", "--bootstrap-server", "kafka1:9092", "--describe", "--topic", topic)
    m = re.search(rf"Partition: {part}\s.*?Replicas: ([0-9,]+)", desc)
    order = [int(b) for b in m.group(1).split(",")]
    parts.append({"topic": topic, "partition": int(part), "replicas": order,
                  "log_dirs": [target if b == BROKER else "any" for b in order]})
    print(f"  {tp}: {now.get((BROKER, tp), '?').split('/')[-1]} -> {target.split('/')[-1]}")
with open(os.path.join(LAB, "reassign/pr40-restore.json"), "w") as fh:
    json.dump({"version": 1, "partitions": parts}, fh)
subprocess.run(["docker", "compose", "cp", "reassign/pr40-restore.json", "kafka1:/tmp/pr40-restore.json"], cwd=LAB, capture_output=True)
out = k("kafka-reassign-partitions.sh", "--bootstrap-server", "kafka1:9092", "--reassignment-json-file", "/tmp/pr40-restore.json", "--execute")
print("  " + (out.strip().splitlines()[-1] if out.strip() else "(no output)"))
for _ in range(60):
    time.sleep(3)
    now, fut = live_placement()
    if all(now.get((BROKER, tp)) == t for tp, t in todo.items()) and not fut:
        print("  restored"); sys.exit(0)
print("  NOT all restored (or future replicas pending):", {tp: now.get((BROKER, tp)) for tp in todo}, fut); sys.exit(1)
