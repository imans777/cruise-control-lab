#!/usr/bin/env python3
"""PR #9's scratch topics and their producers -- the only things any scenario moves.

  ./pr9/scratch.py create     create both topics (RF1) and start their producers
  ./pr9/scratch.py rf1        back to RF1 on the creation assignment (polls --list, never --verify)
  ./pr9/scratch.py status     replicas / ISR / size of every lab-pr9-* partition, producers
  ./pr9/scratch.py delete     stop the producers, delete the topics

  hot   1p RF1 [1]  ~400 KB/s  retention 64 MB    1.2 x 400 KB/s > a 400 KB/s throttle: does not fit even alone
  cool  1p RF1 [2]  ~40 KB/s   retention 8 MB     fits next to nothing but itself: (40 + 40 x 2) x 1.2 well under 400 KB/s
RF1 -> RF3 (topic_configuration&goals=RackAwareGoal) adds replicas on BOTH other brokers, so both
movements add a replica to broker 3 and share its follower throttle, from different leaders (1 and 2).
"""
import json, os, re, subprocess, sys, time
LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# name: (broker, records/s of 1 KB, retention.bytes, segment.bytes)
SPEC = {"hot": (1, 400, 64 << 20, 8 << 20), "cool": (2, 40, 8 << 20, 1 << 20)}
def k(tool, *a, stdin=None, timeout=300):
    return subprocess.run(["docker", "compose", "exec", "-T", "kafka1", f"/opt/kafka/bin/{tool}", *a], cwd=LAB,
                          capture_output=True, text=True, timeout=timeout, input=stdin).stdout
def name(x): return f"lab-pr9-{x}"
def producer(x): return f"cclab-pr9-prod-{x}"
def create():
    for x, (b, rate, ret, seg) in SPEC.items():
        k("kafka-topics.sh", "--bootstrap-server", "kafka1:9092", "--create", "--topic", name(x), "--replica-assignment", str(b),
          "--config", f"segment.bytes={seg}", "--config", "retention.ms=-1", "--config", f"retention.bytes={ret}")
        subprocess.run(["docker", "rm", "-f", producer(x)], capture_output=True)
        subprocess.run(["docker", "run", "-d", "--cpus", "0.3", "--memory", "350m", "--name", producer(x), "--network", "cclab",
                        "--log-opt", "max-size=10m", "--log-opt", "max-file=2", "apache/kafka:3.7.2",
                        "/opt/kafka/bin/kafka-producer-perf-test.sh", "--topic", name(x), "--num-records", "1000000000",
                        "--record-size", "1024", "--throughput", str(rate), "--producer-props",
                        "bootstrap.servers=kafka1:9092,kafka2:9092,kafka3:9092", "acks=1", "linger.ms=100"],
                       capture_output=True, check=True)
        print(f"  {name(x)}: RF1 on broker {b}, producer {producer(x)} at {rate} x 1 KB/s, retention {ret >> 20} MB")
def rf1():
    parts = [{"topic": name(x), "partition": 0, "replicas": [b]} for x, (b, _, _, _) in SPEC.items()]
    subprocess.run(["docker", "compose", "exec", "-T", "kafka1", "bash", "-c", "cat > /tmp/pr9-rf1.json"], cwd=LAB,
                   input=json.dumps({"version": 1, "partitions": parts}), text=True, check=True)
    k("kafka-reassign-partitions.sh", "--bootstrap-server", "kafka1:9092", "--reassignment-json-file", "/tmp/pr9-rf1.json", "--execute")
    for _ in range(150):
        if "lab-pr9-" not in k("kafka-reassign-partitions.sh", "--bootstrap-server", "kafka1:9092", "--list"):
            break
        time.sleep(2)
    status()
def status():
    d = k("kafka-topics.sh", "--bootstrap-server", "kafka1:9092", "--describe")
    sz = {}
    ld = [x for x in k("kafka-log-dirs.sh", "--bootstrap-server", "kafka1:9092", "--describe").splitlines() if x.startswith("{")]
    if ld:
        for b in json.loads(ld[-1])["brokers"]:
            for l in b["logDirs"]:
                for p in l["partitions"]:
                    if p["partition"].startswith("lab-pr9-"):
                        sz.setdefault(p["partition"], []).append(f"b{b['broker']}:{p['size'] / 1048576:.1f}")
    for m in re.finditer(r"Topic: (lab-pr9-\S+)\s+Partition: (\d+)\s+Leader: (\S+)\s+Replicas: (\S+)\s+Isr: (\S+)", d):
        tp = f"{m.group(1)}-{m.group(2)}"
        print(f"    {tp:16} L={m.group(3)} R=[{m.group(4)}] ISR=[{m.group(5)}] MB {sz.get(tp)}")
    ps = subprocess.run(["docker", "ps", "--filter", "name=cclab-pr9-prod-", "--format", "{{.Names}} {{.Status}}"],
                        capture_output=True, text=True).stdout.strip()
    print(f"    producers: {ps or 'none'}")
def delete():
    for x in SPEC:
        subprocess.run(["docker", "rm", "-f", producer(x)], capture_output=True)
        k("kafka-topics.sh", "--bootstrap-server", "kafka1:9092", "--delete", "--topic", name(x))
        print(f"  stopped {producer(x)}, deleted {name(x)}")
if __name__ == "__main__":
    a = sys.argv[1:] or ["status"]
    {"create": create, "rf1": rf1, "status": status, "delete": delete}.get(a[0], lambda: sys.exit(__doc__))()
