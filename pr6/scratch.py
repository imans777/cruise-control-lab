#!/usr/bin/env python3
"""PR #6's scratch topics: lab-pr6-t01..t12, 1 partition, RF2 on brokers 1 and 2.

  ./pr6/scratch.py create   create + seed ~100 KB each (DISK must be non-zero, or modelcheck flags them)
  ./pr6/scratch.py repin    put every one back on [1,2] / [2,1] (after scenario 10 moved some)
  ./pr6/scratch.py status   per-broker replica counts, and ReplicaDistributionGoal's band
  ./pr6/scratch.py delete

Why: on the designed layout the cluster is inside ReplicaDistributionGoal's band (17/18/17), so
no plan has replica-count work and "only the included topics moved" would be vacuous. 24 scratch
replicas on brokers 1 and 2 put broker 3 below the band, so an unfiltered plan wants to move
something onto 3 -- and included_topics decides WHAT.
"""
import os, re, subprocess, sys
LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TOPICS = [f"lab-pr6-t{i:02d}" for i in range(1, 13)]
def k(tool, *a, stdin=None):
    return subprocess.run(["docker", "compose", "exec", "-T", "kafka1", f"/opt/kafka/bin/{tool}", *a], cwd=LAB,
                          capture_output=True, text=True, timeout=600, input=stdin).stdout
def create():
    have = set(k("kafka-topics.sh", "--bootstrap-server", "kafka1:9092", "--list").split())
    for i, t in enumerate(TOPICS):
        if t not in have:
            k("kafka-topics.sh", "--bootstrap-server", "kafka1:9092", "--create", "--topic", t,
              "--replica-assignment", "1:2" if i % 2 == 0 else "2:1", "--config", "retention.bytes=1048576")
        k("kafka-producer-perf-test.sh", "--topic", t, "--num-records", "100", "--record-size", "1024",
          "--throughput", "-1", "--producer-props", "bootstrap.servers=kafka1:9092", "acks=1")
    print(f"  {len(TOPICS)} scratch topics on brokers 1,2, seeded ~100 KB each"); status()
def repin():
    import json
    plan = {"version": 1, "partitions": [{"topic": t, "partition": 0, "replicas": [1, 2] if i % 2 == 0 else [2, 1]} for i, t in enumerate(TOPICS)]}
    subprocess.run(["docker", "compose", "exec", "-T", "kafka1", "bash", "-c", "cat > /tmp/pr6-repin.json"], cwd=LAB, input=json.dumps(plan), text=True)
    print("  " + k("kafka-reassign-partitions.sh", "--bootstrap-server", "kafka1:9092", "--reassignment-json-file", "/tmp/pr6-repin.json", "--execute").strip().splitlines()[-1])
def status():
    out = k("kafka-topics.sh", "--bootstrap-server", "kafka1:9092", "--describe")
    cnt = {1: 0, 2: 0, 3: 0}
    for line in out.splitlines():
        m = re.search(r"Replicas: (\S+)", line)
        if m and "Partition:" in line:
            for b in m.group(1).split(","):
                cnt[int(b)] += 1
    avg = sum(cnt.values()) / 3
    print(f"  replicas per broker {cnt}; ReplicaDistributionGoal band at 1.10: [{avg * 0.91:.1f}, {avg * 1.09:.1f}]")
def delete():
    for t in TOPICS:
        k("kafka-topics.sh", "--bootstrap-server", "kafka1:9092", "--delete", "--topic", t)
    print("  deleted lab-pr6-t01..t12")
if __name__ == "__main__":
    {"create": create, "repin": repin, "status": status, "delete": delete}.get((sys.argv[1:] or ["status"])[0], lambda: sys.exit(__doc__))()
