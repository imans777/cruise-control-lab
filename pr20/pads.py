#!/usr/bin/env python3
"""Make /var/lib/kafka/d1 the UNIQUE fewest-logs dir on every broker -- the dir Kafka picks by default.

  ./pr20/pads.py create [margin]   RF1 pad partitions on d2/d3/d4 until each has >= count(d1) + margin logs
  ./pr20/pads.py status            logs per dir per broker
  ./pr20/pads.py delete

Why. PR #20 tells the broker which dir a moved replica must be created in (alterReplicaLogDirs before
the reassignment). Without that, Kafka creates it in its DEFAULT dir: the one with the fewest logs
(LogManager.nextLogDirs). On START every broker's d1 holds `big` (~1.7 GB, the heaviest disk), so
Cruise Control never plans anything onto d1 -- but d1 does not hold the fewest LOGS. Pads make it so:
then "landed on d1" means "Kafka chose", and "landed on the planned dir" means "the PR's request
was honoured". Pads are tiny (one record each) and are deleted at the end.
"""
import json, os, subprocess, sys, time
LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
T = "lab-pr20-pad"
def k(tool, *a, stdin=None):
    return subprocess.run(["docker", "compose", "exec", "-T", "kafka1", f"/opt/kafka/bin/{tool}", "--bootstrap-server", "kafka1:9092", *a],
                          cwd=LAB, capture_output=True, text=True, timeout=600, input=stdin).stdout
def counts():
    ld = json.loads([x for x in k("kafka-log-dirs.sh", "--describe").splitlines() if x.startswith("{")][-1])
    c = {}
    for b in ld["brokers"]:
        for l in b["logDirs"]:
            c[(b["broker"], l["logDir"].rsplit("/", 1)[1])] = len([p for p in l["partitions"] if not p["isFuture"]])
    return c
def status():
    c = counts()
    for b in (1, 2, 3):
        print(f"  b{b}: " + "  ".join(f"{d}={c.get((b, d), 0)}" for d in ("d1", "d2", "d3", "d4")))
def create(margin):
    c = counts(); want = []           # (broker, dir) per pad
    for b in (1, 2, 3):
        for d in ("d2", "d3", "d4"):
            want += [(b, d)] * max(0, c.get((b, "d1"), 0) + margin - c.get((b, d), 0))
    if not want:
        print("  d1 is already the unique minimum"); status(); return
    k("kafka-topics.sh", "--create", "--topic", T, "--replica-assignment", ",".join(str(b) for b, _ in want))
    time.sleep(3)
    plan = {"version": 1, "partitions": [{"topic": T, "partition": i, "replicas": [b], "log_dirs": [f"/var/lib/kafka/{d}"]} for i, (b, d) in enumerate(want)]}
    subprocess.run(["docker", "compose", "exec", "-T", "kafka1", "bash", "-c", "cat > /tmp/pr20-pads.json"], cwd=LAB, input=json.dumps(plan), text=True)
    k("kafka-reassign-partitions.sh", "--reassignment-json-file", "/tmp/pr20-pads.json", "--execute")
    for _ in range(60):
        if "No partition reassignments found" in k("kafka-reassign-partitions.sh", "--list") and not any(
                p.get("isFuture") for b in json.loads([x for x in k("kafka-log-dirs.sh", "--describe").splitlines() if x.startswith("{")][-1])["brokers"]
                for l in b["logDirs"] for p in l["partitions"]):
            break
        time.sleep(2)
    k("kafka-producer-perf-test.sh", "--topic", T, "--num-records", str(2 * len(want)), "--record-size", "100", "--throughput", "-1",
      "--producer-props", "bootstrap.servers=kafka1:9092", "partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner")
    print(f"  {len(want)} pads created on d2-d4 (margin {margin})"); status()
if __name__ == "__main__":
    a = sys.argv[1:] or ["status"]
    if a[0] == "create": create(int(a[1]) if len(a) > 1 else 3)
    elif a[0] == "status": status()
    elif a[0] == "delete": k("kafka-topics.sh", "--delete", "--topic", T); print(f"  deleted {T}")
