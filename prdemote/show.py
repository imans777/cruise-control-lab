#!/usr/bin/env python3
"""The demotion scenario, one line per partition, and what a demote_broker answer does to it.

  ./prdemote/show.py                 the 5 scenario partitions now: replicas, ISR, leader, b1's dir, replica sizes
  ./prdemote/show.py <resp.json>     + the plan: every proposal for a partition on b1:d3, scenario or not,
                                       and the scenario partitions the plan left alone

Sizes are what kafka-log-dirs reports; a lagging follower is the one far below its leader.
"""
import json, os, re, subprocess, sys

LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
T, BROKER, DIR = "lab-prdemote-urp", 1, "/var/lib/kafka/d3"
CASE = {0: "(1)  leader, 2 followers in ISR",
        1: "(2)  leader, 1 follower in ISR (next in list)",
        2: "(2b) leader, 1 follower in ISR (LAST in list)",
        3: "(3)  leader, no follower in ISR",
        4: "(4)  follower"}


def k(tool, *a):
    return subprocess.run(["docker", "compose", "exec", "-T", "kafka1", f"/opt/kafka/bin/{tool}",
                           "--bootstrap-server", "kafka1:9092", *a],
                          cwd=LAB, capture_output=True, text=True, timeout=120).stdout


def state():
    parts = {}
    for m in re.finditer(r"Topic: (\S+)\s+Partition: (\d+)\s+Leader: (\S+)\s+Replicas: (\S+)\s+Isr: (\S*)", k("kafka-topics.sh", "--describe")):
        parts[f"{m.group(1)}-{m.group(2)}"] = {"leader": int(m.group(3)), "replicas": [int(x) for x in m.group(4).split(",")],
                                              "isr": sorted(int(x) for x in m.group(5).split(",") if x)}
    dirs, size = {}, {}
    ld = [x for x in k("kafka-log-dirs.sh", "--describe").splitlines() if x.startswith("{")]
    for b in json.loads(ld[-1])["brokers"] if ld else []:
        for l in b["logDirs"]:
            for p in l["partitions"]:
                key = f"{p['partition']}@{b['broker']}"
                if not p["isFuture"]:
                    dirs[key] = l["logDir"]
                    size[key] = p["size"] / 1048576
    return parts, dirs, size


def show_now(parts, dirs, size):
    print(f"  {T} -- b{BROKER}:{DIR.rsplit('/', 1)[1]} is the disk to demote")
    for p in range(5):
        tp = f"{T}-{p}"
        v = parts.get(tp)
        if not v:
            print(f"    p{p} {CASE[p]:46} MISSING"); continue
        sz = " ".join(f"b{r}={size.get(f'{tp}@{r}', 0):.1f}" for r in v["replicas"])
        print(f"    p{p} {CASE[p]:46} replicas {v['replicas']}  isr {v['isr']}  leader {v['leader']}  "
              f"b1 on {dirs.get(f'{tp}@1', '?').rsplit('/', 1)[-1]}  MB {sz}")


def show_plan(resp, parts, dirs):
    if "proposals" not in resp:
        print("  no plan:", str(resp.get("errorMessage", resp))[:300]); return
    props = {f"{p['topicPartition']['topic']}-{p['topicPartition']['partition']}": p for p in resp["proposals"]}
    on_disk = sorted(tp for tp in parts if dirs.get(f"{tp}@{BROKER}") == DIR)
    print(f"  plan: {len(props)} proposal(s); status {[g['status'] for g in resp.get('goalSummary', [])]}")
    for tp in on_disk + sorted(set(props) - set(on_disk)):
        v = parts[tp]
        label = CASE[int(tp.rsplit('-', 1)[1])] if tp.startswith(T + "-") else "(other topic)"
        p = props.get(tp)
        if not p:
            why = "RF 1, no other replica" if len(v["replicas"]) == 1 else "URP" if v["isr"] != sorted(v["replicas"]) else ("b1 already last" if v["replicas"][-1] == BROKER else "")
            what = f"left alone{' -- ' + why if why else ''}"
        else:
            new = p["newReplicas"]
            if new[0] != v["leader"]:
                ok = new[0] in v["isr"]
                what = (f"order {v['replicas']} -> {new}, leader {v['leader']} -> {new[0]}"
                        f"  {'(in ISR: the election can succeed)' if ok else '(NOT in ISR: Kafka will refuse the election)'}")
            else:
                what = f"order {v['replicas']} -> {new}, leader stays {v['leader']}"
        print(f"    {tp:22} {label:46} isr {v['isr']}  {what}")


if __name__ == "__main__":
    parts, dirs, size = state()
    show_now(parts, dirs, size)
    if len(sys.argv) > 1:
        show_plan(json.load(open(sys.argv[1])), parts, dirs)
