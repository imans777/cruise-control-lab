#!/usr/bin/env python3
"""PR #37's scratch topics (dry runs only, nothing is moved).

  ./pr37/scratch.py create   y: 3p RF2, every leader on broker 1 -> brokers 2 and 3 are below their share (min=0: 3/3 = 1)
                             x: 3p RF1 [2],[3],[1]               -> the topic whose RF changes in scenario 3
                             z: 3p RF2 [1,2],[1,3],[2,1]         -> pinned to brokers 2,3 by the pin cell (scenario 4)
                             w: 3p RF1 [1],[1],[1]               -> brokers 2 and 3 hold no replica: only a replica move can
                                                                    give them a leader (scenarios 5, 6: destination_broker_ids)
  ./pr37/scratch.py status
  ./pr37/scratch.py delete
"""
import os, re, subprocess, sys, time
LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SPEC = {"y": "1:2,1:3,1:2", "x": "2,3,1", "z": "1:2,1:3,2:1", "w": "1,1,1"}
def k(tool, *a):
    return subprocess.run(["docker", "compose", "exec", "-T", "kafka1", f"/opt/kafka/bin/{tool}", *a], cwd=LAB,
                          capture_output=True, text=True, timeout=300).stdout
def create():
    for x, assign in SPEC.items():
        t = f"lab-pr37-{x}"
        k("kafka-topics.sh", "--bootstrap-server", "kafka1:9092", "--create", "--topic", t, "--replica-assignment", assign)
        # A topic with no traffic is invisible to the analyzer: write a little to every partition.
        k("kafka-producer-perf-test.sh", "--topic", t, "--num-records", "3000", "--record-size", "1024", "--throughput", "-1",
          "--producer-props", "bootstrap.servers=kafka1:9092", "acks=1")
    time.sleep(5); status()
def status():
    d = k("kafka-topics.sh", "--bootstrap-server", "kafka1:9092", "--describe")
    for m in re.finditer(r"Topic: (lab-pr37-\S+)\s+Partition: (\d+)\s+Leader: (\S+)\s+Replicas: (\S+)\s+Isr: (\S+)", d):
        print(f"    {m.group(1)}-{m.group(2)}  L={m.group(3)} R=[{m.group(4)}] ISR=[{m.group(5)}]")
if __name__ == "__main__":
    a = sys.argv[1:] or ["status"]
    if a[0] == "create": create()
    elif a[0] == "status": status()
    elif a[0] == "delete":
        for x in SPEC: k("kafka-topics.sh", "--bootstrap-server", "kafka1:9092", "--delete", "--topic", f"lab-pr37-{x}")
        print("  deleted")
