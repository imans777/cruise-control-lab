#!/usr/bin/env python3
"""PR #11's scratch topics -- the only things any scenario moves.

  ./pr11/scratch.py create a|d|del|m    create + fill to size (overshoot, then retention trims)
  ./pr11/scratch.py rf1 a|del|m         back to RF1 on the creation assignment (poll --list, never --verify)
  ./pr11/scratch.py rf2 d               back to RF2 1:2,2:3,3:1
  ./pr11/scratch.py status              replicas / ISR / size of every lab-pr11-* partition
  ./pr11/scratch.py delete <names...>   e.g. delete a d m  (lab-pr11-* only)

  a    3p RF1 [1],[2],[3]   ~150 MB each   the RF1 -> RF3 vehicle: [x] -> [x,y,z] adds TWO replicas
  d    3p RF2 1:2,2:3,3:1   ~220 MB each   adds ONE replica on RF3 (not split) -- scenario 5's order
  del  3p RF1 [1],[2],[3]   ~50 MB each    deleted mid-execution (scenario 8)
  m    1p RF1 [1]           ~500 MB        one big partition (scenarios 6, 9)
On 3 brokers an RF1 -> RF3 change is the only proposal that adds two replicas at once.
"""
import json, os, re, subprocess, sys, time
LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SPEC = {"a": ("1,2,3", 157286400), "d": ("1:2,2:3,3:1", 230686720), "del": ("1,2,3", 52428800), "m": ("1", 524288000)}
def k(tool, *a, stdin=None, timeout=900):
    return subprocess.run(["docker", "compose", "exec", "-T", "kafka1", f"/opt/kafka/bin/{tool}", *a], cwd=LAB,
                          capture_output=True, text=True, timeout=timeout, input=stdin).stdout
def name(x): return f"lab-pr11-{x}"
def create(x):
    assign, ret = SPEC[x]
    t = name(x); nparts = len(assign.split(","))
    k("kafka-topics.sh", "--bootstrap-server", "kafka1:9092", "--create", "--topic", t, "--replica-assignment", assign,
      "--config", "segment.bytes=8388608", "--config", "retention.ms=-1", "--config", f"retention.bytes={ret}")
    mb = ret / 1048576 * nparts * 1.3
    out = k("kafka-producer-perf-test.sh", "--topic", t, "--num-records", str(int(mb * 102.4)), "--record-size", "10240",
            "--throughput", "-1", "--producer-props", "bootstrap.servers=kafka1:9092", "acks=1")
    print(f"  {t}: {assign}, filled ~{mb:.0f} MB, trimming to {ret // 1048576} MB/partition: {(out.strip().splitlines() or ['?'])[-1][:90]}")
    time.sleep(20); status(t)
def reassign(t, assign):
    parts = [{"topic": t, "partition": i, "replicas": [int(b) for b in r.split(":")]} for i, r in enumerate(assign.split(","))]
    subprocess.run(["docker", "compose", "exec", "-T", "kafka1", "bash", "-c", "cat > /tmp/pr11-rf.json"], cwd=LAB,
                   input=json.dumps({"version": 1, "partitions": parts}), text=True)
    k("kafka-reassign-partitions.sh", "--bootstrap-server", "kafka1:9092", "--reassignment-json-file", "/tmp/pr11-rf.json", "--execute")
    for _ in range(120):
        if t not in k("kafka-reassign-partitions.sh", "--bootstrap-server", "kafka1:9092", "--list"):
            break
        time.sleep(2)
    status(t)
def status(t="lab-pr11-.*"):
    d = k("kafka-topics.sh", "--bootstrap-server", "kafka1:9092", "--describe")
    sz = {}
    ld = [x for x in k("kafka-log-dirs.sh", "--bootstrap-server", "kafka1:9092", "--describe").splitlines() if x.startswith("{")]
    if ld:
        for b in json.loads(ld[-1])["brokers"]:
            for l in b["logDirs"]:
                for p in l["partitions"]:
                    if p["partition"].startswith("lab-pr11-"):
                        sz.setdefault(p["partition"], []).append(f"b{b['broker']}:{p['size'] // 1048576}")
    for m in re.finditer(r"Topic: (lab-pr11-\S+)\s+Partition: (\d+)\s+Leader: (\S+)\s+Replicas: (\S+)\s+Isr: (\S+)", d):
        tp = f"{m.group(1)}-{m.group(2)}"
        if re.fullmatch(t, m.group(1)):
            print(f"    {tp:16} L={m.group(3)} R=[{m.group(4)}] ISR=[{m.group(5)}] MB {sz.get(tp)}")
if __name__ == "__main__":
    a = sys.argv[1:] or ["status"]
    if a[0] == "create": create(a[1])
    elif a[0] == "rf1": reassign(name(a[1]), SPEC[a[1]][0].replace(",", ",") if a[1] != "d" else "1,2,3")
    elif a[0] == "rf2": reassign(name("d"), SPEC["d"][0])
    elif a[0] == "status": status()
    elif a[0] == "delete":
        for x in a[1:]:
            k("kafka-topics.sh", "--bootstrap-server", "kafka1:9092", "--delete", "--topic", name(x)); print(f"  deleted {name(x)}")
    else: sys.exit(__doc__)
