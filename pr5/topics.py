#!/usr/bin/env python3
"""PR #5's scratch topics: 11 topics, 18 partitions, explicit replica lists, so every removal
order the PR changes is predictable.

  ./pr5/topics.py prep     create and seed them (1 MB each; lab-pr5-inc-* ~30 MB)
  ./pr5/topics.py ls       replicas / leader / ISR of every lab-pr5-* partition
  ./pr5/topics.py clean    delete every lab-pr5-* topic

Each A/B pair has a -base and a -pr copy, because an RF change is executed once per side and
cannot be undone without a second execution:
  lab-pr5-ctl           3p RF3  1:2:3,2:3:1,3:1:2   healthy decrease/increase control (dry runs only)
  lab-pr5-lag-{base,pr} 2p RF3  1:2:3,3:2:1         broker 2 is made to LAG (scenarios 6, 7)
  lab-pr5-thr-{base,pr} 2p RF3  1:2:3,2:3:1         removal-only execution with replication_throttle
  lab-pr5-mix-{base,pr} 1p RF3  3:1:2               decreased in a MIXED batch ...
  lab-pr5-inc-{base,pr} 1p RF2  2:3                 ... with this one increased (~30 MB to copy)
  lab-pr5-off           2p RF3  2:1:3,3:1:2         its broker-1 replicas go on the FAILED disk (s8)
  lab-pr5-off2          1p RF2  2:1                 ditto, the one outside a narrow request
"""
import os
import re
import subprocess
import sys

LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TOPICS = [
    ("lab-pr5-ctl", "1:2:3,2:3:1,3:1:2", 1),
    ("lab-pr5-lag-base", "1:2:3,3:2:1", 1), ("lab-pr5-lag-pr", "1:2:3,3:2:1", 1),
    ("lab-pr5-thr-base", "1:2:3,2:3:1", 1), ("lab-pr5-thr-pr", "1:2:3,2:3:1", 1),
    ("lab-pr5-mix-base", "3:1:2", 1), ("lab-pr5-mix-pr", "3:1:2", 1),
    ("lab-pr5-inc-base", "2:3", 30), ("lab-pr5-inc-pr", "2:3", 30),
    ("lab-pr5-off", "2:1:3,3:1:2", 1), ("lab-pr5-off2", "2:1", 1),
]


def k(tool, *args, timeout=600):
    return subprocess.run(["docker", "compose", "exec", "-T", "kafka1", f"/opt/kafka/bin/{tool}", *args], cwd=LAB,
                          capture_output=True, text=True, timeout=timeout, stdin=subprocess.DEVNULL).stdout


def prep():
    have = set(k("kafka-topics.sh", "--bootstrap-server", "kafka1:9092", "--list").split())
    for t, assign, mb in TOPICS:
        if t in have:
            print(f"  {t}: exists")
            continue
        k("kafka-topics.sh", "--bootstrap-server", "kafka1:9092", "--create", "--topic", t, "--replica-assignment", assign,
          "--config", "retention.ms=-1", "--config", "retention.bytes=-1")
        out = k("kafka-producer-perf-test.sh", "--topic", t, "--num-records", str(mb * 100), "--record-size", "10240",
                "--throughput", "-1", "--producer-props", "bootstrap.servers=kafka1:9092", "acks=all")
        print(f"  {t}: {assign}  seeded {mb} MB  {(out.strip().splitlines() or ['?'])[-1][:70]}")


def ls():
    out = k("kafka-topics.sh", "--bootstrap-server", "kafka1:9092", "--describe")
    for line in out.splitlines():
        m = re.search(r"Topic: (lab-pr5-\S+)\s+Partition: (\d+)\s+Leader: (\S+)\s+Replicas: (\S+)\s+Isr: (\S+)", line)
        if m:
            print(f"  {m.group(1)}-{m.group(2):3} L={m.group(3):4} R={m.group(4):8} ISR={m.group(5)}")


def clean():
    have = [t for t in k("kafka-topics.sh", "--bootstrap-server", "kafka1:9092", "--list").split() if t.startswith("lab-pr5-")]
    for t in have:
        k("kafka-topics.sh", "--bootstrap-server", "kafka1:9092", "--delete", "--topic", t)
    print(f"  deleted {len(have)} lab-pr5-* topic(s)")


if __name__ == "__main__":
    {"prep": prep, "ls": ls, "clean": clean}.get((sys.argv[1:] or ["ls"])[0], lambda: sys.exit(__doc__))()
