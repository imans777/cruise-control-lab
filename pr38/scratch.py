#!/usr/bin/env python3
"""PR #38's scratch topic -- the only thing its scenarios move.

  ./pr38/scratch.py create     lab-pr38-x: 8 partitions RF1 on broker 1, two in each of its logdirs d1..d4, ~30 MB each
  ./pr38/scratch.py rf1        back to RF1 [1] (after a scenario's RF1 -> RF3)
  ./pr38/scratch.py status     replicas, leader and logdir of every replica
  ./pr38/scratch.py delete

Broker 1 leads all 8 partitions, so an RF1 -> RF3 change reads every movement from broker 1 (two per logdir) and
creates the new replicas on brokers 2 and 3, in logdirs that Kafka picks -- or, with the per-logdir limit, that the
executor picks and pins.
"""
import glob, json, os, re, subprocess, sys, time
LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
T = "lab-pr38-x"
N = 8
MB = 30
def k(tool, *a, stdin=None, timeout=900):
    return subprocess.run(["docker", "compose", "exec", "-T", "kafka1", f"/opt/kafka/bin/{tool}", *a], cwd=LAB,
                          capture_output=True, text=True, timeout=timeout, input=stdin).stdout
def reassign(parts):
    subprocess.run(["docker", "compose", "exec", "-T", "kafka1", "bash", "-c", "cat > /tmp/pr38.json"], cwd=LAB,
                   input=json.dumps({"version": 1, "partitions": parts}), text=True)
    print("   ", (k("kafka-reassign-partitions.sh", "--bootstrap-server", "kafka1:9092", "--reassignment-json-file",
                   "/tmp/pr38.json", "--execute").strip().splitlines() or ["?"])[-1][:120])
    for _ in range(300):
        if T not in k("kafka-reassign-partitions.sh", "--bootstrap-server", "kafka1:9092", "--list") and not futures():
            return
        time.sleep(2)
    print("    WARNING: still reassigning after 600 s")
def futures():
    return [p for p in glob.glob(os.path.join(LAB, "b*", "d*", f"{T}-*")) if p.endswith("-future")]
def dirs():
    out = {}
    for p in glob.glob(os.path.join(LAB, "b*", "d*", f"{T}-*")):
        m = re.match(rf".*/b(\d)/(d\d)/{T}-(\d+)$", p)
        if m:
            out.setdefault(int(m.group(3)), []).append(f"b{m.group(1)}:{m.group(2)}")
    return out
def create():
    k("kafka-topics.sh", "--bootstrap-server", "kafka1:9092", "--create", "--topic", T, "--replica-assignment",
      ",".join(["1"] * N), "--config", "segment.bytes=8388608", "--config", "retention.ms=-1",
      "--config", f"retention.bytes={MB * 1048576}")
    time.sleep(5)
    print("  pinning two partitions to each logdir of broker 1")
    reassign([{"topic": T, "partition": i, "replicas": [1], "log_dirs": [f"/var/lib/kafka/d{i % 4 + 1}"]} for i in range(N)])
    mb = MB * N * 1.3
    out = k("kafka-producer-perf-test.sh", "--topic", T, "--num-records", str(int(mb * 102.4)), "--record-size", "10240",
            "--throughput", "-1", "--producer-props", "bootstrap.servers=kafka1:9092", "acks=1")
    print(f"  filled ~{mb:.0f} MB: {(out.strip().splitlines() or ['?'])[-1][:100]}")
    time.sleep(20)
    status()
def status():
    d = k("kafka-topics.sh", "--bootstrap-server", "kafka1:9092", "--describe", "--topic", T)
    where = dirs()
    for m in re.finditer(r"Partition: (\d+)\s+Leader: (\S+)\s+Replicas: (\S+)\s+Isr: (\S+)", d):
        p = int(m.group(1))
        print(f"    {T}-{p}  L={m.group(2)} R=[{m.group(3)}] ISR=[{m.group(4)}]  logdirs {sorted(where.get(p, []))}")
if __name__ == "__main__":
    a = sys.argv[1:] or ["status"]
    if a[0] == "create": create()
    elif a[0] == "rf1": reassign([{"topic": T, "partition": i, "replicas": [1]} for i in range(N)]); status()
    elif a[0] == "status": status()
    elif a[0] == "delete": print(k("kafka-topics.sh", "--bootstrap-server", "kafka1:9092", "--delete", "--topic", T) or "  deleted")
    else: print(__doc__); sys.exit(1)
