#!/usr/bin/env python3
"""Ordered replicas + leader of every partition (internal topics too), and the log dir of every replica.

  ./pr18/snap.py save <file>        kafka-topics + kafka-log-dirs + CC's URP list
  ./pr18/snap.py diff <a> [<b>]     partitions whose ORDER, LEADER or PLACEMENT changed (b = now if omitted)
  ./pr18/snap.py restore <file>     zero-data reorder back to <file>'s order, elect, drop CC's demotion history

A demotion moves no data: it REORDERS replicas (the demoted broker goes last) and then elects the
new first replica. Kafka's auto leader rebalance (60 s) then keeps that leader, because it is now the
preferred one -- so a restore must put the ORDER back; elect.sh alone cannot.
"""
import json, os, re, subprocess, sys, time, urllib.request
LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
def k(tool, *a, stdin=None):
    return subprocess.run(["docker", "compose", "exec", "-T", "kafka1", f"/opt/kafka/bin/{tool}", "--bootstrap-server", "kafka1:9092", *a],
                          cwd=LAB, capture_output=True, text=True, timeout=300, input=stdin).stdout
def now():
    parts = {}
    for m in re.finditer(r"Topic: (\S+)\s+Partition: (\d+)\s+Leader: (\S+)\s+Replicas: (\S+)\s+Isr: (\S*)", k("kafka-topics.sh", "--describe")):
        parts[f"{m.group(1)}-{m.group(2)}"] = {"leader": int(m.group(3)), "replicas": [int(x) for x in m.group(4).split(",")],
                                              "isr": sorted(int(x) for x in m.group(5).split(",") if x)}
    ld = [x for x in k("kafka-log-dirs.sh", "--describe").splitlines() if x.startswith("{")]
    dirs = {}
    if ld:
        for b in json.loads(ld[-1])["brokers"]:
            for l in b["logDirs"]:
                for p in l["partitions"]:
                    dirs[f"{p['partition']}@{b['broker']}{'(future)' if p['isFuture'] else ''}"] = l["logDir"]
    urp = []
    try:
        with urllib.request.urlopen("http://localhost:9090/kafkacruisecontrol/kafka_cluster_state?verbose=true&json=true", timeout=20) as r:
            urp = sorted(f"{x['topic']}-{x['partition']}" for x in json.load(r)["KafkaPartitionState"].get("urp", []))
    except Exception:
        pass
    return {"partitions": parts, "dirs": dirs, "urp": urp}
def diff(a, b):
    ch = []
    for tp, v in sorted(a["partitions"].items()):
        w = b["partitions"].get(tp)
        if w and (w["replicas"] != v["replicas"] or w["leader"] != v["leader"]):
            ch.append(f"    {tp}: {v['replicas']} L{v['leader']} -> {w['replicas']} L{w['leader']}")
    moved = sorted(set(a["dirs"].items()) ^ set(b["dirs"].items()))
    for line in ch:
        print(line)
    print(f"  {len(ch)} partition(s) changed order/leader; placement differences: {len(moved) // 2 if moved else 0}"
          f"{' (incl. futures)' if any('future' in x[0] for x in moved) else ''}")
    return len(ch) + len(moved)
def restore(f):
    a = json.load(open(f)); n = now()
    parts = [{"topic": tp.rsplit("-", 1)[0], "partition": int(tp.rsplit("-", 1)[1]), "replicas": v["replicas"]}
             for tp, v in a["partitions"].items() if tp in n["partitions"] and n["partitions"][tp]["replicas"] != v["replicas"]
             and sorted(n["partitions"][tp]["replicas"]) == sorted(v["replicas"])]
    if parts:
        subprocess.run(["docker", "compose", "exec", "-T", "kafka1", "bash", "-c", "cat > /tmp/pr18-restore.json"], cwd=LAB,
                       input=json.dumps({"version": 1, "partitions": parts}), text=True)
        print("  " + k("kafka-reassign-partitions.sh", "--reassignment-json-file", "/tmp/pr18-restore.json", "--execute").strip().splitlines()[-1][:120])
        for _ in range(60):
            if "No partition reassignments found" in k("kafka-reassign-partitions.sh", "--list"):
                break
            time.sleep(2)
    subprocess.run(["./elect.sh"], cwd=LAB, capture_output=True)
    try:
        req = urllib.request.Request("http://localhost:9090/kafkacruisecontrol/admin?drop_recently_demoted_brokers=1,2,3&json=true", method="POST")
        urllib.request.urlopen(req, timeout=30).read()
    except Exception as e:
        print(f"  (drop_recently_demoted_brokers: {e})")
    print(f"  reordered {len(parts)} partition(s) back; elected; demotion history dropped")
    return diff(a, now())
if __name__ == "__main__":
    a = sys.argv[1:]
    if a[0] == "save":
        json.dump(now(), open(a[1], "w")); print(f"  saved {a[1]}")
    elif a[0] == "diff":
        sys.exit(1 if diff(json.load(open(a[1])), json.load(open(a[2])) if len(a) > 2 else now()) else 0)
    elif a[0] == "restore":
        sys.exit(1 if restore(a[1]) else 0)
