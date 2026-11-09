#!/usr/bin/env python3
"""Ordered replica lists of every partition, saved and diffed (for the one execution, scenario 10).

  ./pr6/snapshot.py save <name>        pr6/runs/snap-<name>.json
  ./pr6/snapshot.py diff <a> <b>       partitions whose ordered replica list changed
Ordered lists, not leaders: auto.leader.rebalance.enable moves leaders on its own every 60 s.
"""
import json, os, re, subprocess, sys
LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
def path(n): return os.path.join(LAB, "pr6", "runs", f"snap-{n}.json")
def save(n):
    out = subprocess.run(["docker", "compose", "exec", "-T", "kafka1", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server",
                          "kafka1:9092", "--describe"], cwd=LAB, capture_output=True, text=True).stdout
    snap = {f"{m.group(1)}-{m.group(2)}": m.group(3) for m in re.finditer(r"Topic: (\S+)\s+Partition: (\d+)\s+Leader: \S+\s+Replicas: (\S+)", out)}
    json.dump(snap, open(path(n), "w"), indent=0); print(f"  saved {len(snap)} partitions as {n}")
def diff(a, b):
    A, B = json.load(open(path(a))), json.load(open(path(b)))
    ch = sorted(tp for tp in A if tp in B and A[tp] != B[tp])
    for tp in ch:
        print(f"    {tp}: [{A[tp]}] -> [{B[tp]}]")
    print(f"  {len(ch)} partition(s) changed their ordered replica list")
if __name__ == "__main__":
    a = sys.argv[1:]
    save(a[1]) if a[0] == "save" else diff(a[1], a[2])
