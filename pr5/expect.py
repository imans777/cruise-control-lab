#!/usr/bin/env python3
"""An independent oracle for an RF decrease: which replicas SHOULD stay, under each build's rule?

  ./pr5/expect.py <response.json> [--offline-brokers 3] [--offline-replicas lab-pr5-off-0@1,...]

Reads the partitions' current replicas / leader / ISR from kafka-topics --describe (take it in the
same minute as the request) and, for every proposal in the response that removes replicas,
computes newReplicas two ways:

  PR   ModelUtils#replicasToRetainOnReplicationFactorDecrease: online leader first, then online
       in-sync, then online out-of-sync, then offline -- each group in replica-list order -- and
       keep the first RF.
  base ClusterModel#createOrDeleteReplicas before the PR: the leader plus the first RF-1 others in
       replica-list order (an offline or lagging replica is kept if it comes early).

and prints, per partition, whether the replica SET Cruise Control keeps matches PR, base, both or
neither (the order is the leadership goals' business; a different order is flagged "reordered").
With every replica online and in sync the two rules agree -- that is the control.
"""
import json
import os
import re
import subprocess
import sys

LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def describe():
    out = subprocess.run(["docker", "compose", "exec", "-T", "kafka1", "/opt/kafka/bin/kafka-topics.sh",
                          "--bootstrap-server", "kafka1:9092", "--describe"], cwd=LAB, capture_output=True, text=True,
                         stdin=subprocess.DEVNULL).stdout
    parts = {}
    for line in out.splitlines():
        m = re.search(r"Topic: (\S+)\s+Partition: (\d+)\s+Leader: (\S+)\s+Replicas: (\S+)\s+Isr: (\S*)", line)
        if m:
            leader = int(m.group(3)) if m.group(3).lstrip("-").isdigit() and int(m.group(3)) >= 0 else None
            parts[f"{m.group(1)}-{m.group(2)}"] = (leader, [int(x) for x in m.group(4).split(",")],
                                                  set(int(x) for x in m.group(5).split(",") if x))
    return parts


def pr_rule(leader, reps, isr, offline, rf):
    online = [b for b in reps if b not in offline]
    first = [leader] if leader in online else []
    ins = [b for b in online if b in isr and b not in first]
    outs = [b for b in online if b not in isr and b not in first]
    off = [b for b in reps if b in offline]
    return (first + ins + outs + off)[:rf]


def base_rule(leader, reps, rf):
    others = [b for b in reps if b != leader]
    return ([leader] if leader is not None else []) + others[:rf - (1 if leader is not None else 0)]


def main(a):
    resp = json.load(open(a[0]))
    off_b = set(int(x) for x in a[a.index("--offline-brokers") + 1].split(",")) if "--offline-brokers" in a else set()
    off_r = {}
    if "--offline-replicas" in a:
        for x in a[a.index("--offline-replicas") + 1].split(","):
            tp, b = x.split("@")
            off_r.setdefault(tp, set()).add(int(b))
    parts = describe()
    tally = {}
    for p in resp.get("proposals", []):
        tp = f"{p['topicPartition']['topic']}-{p['topicPartition']['partition']}"
        old, new = p["oldReplicas"], p["newReplicas"]
        if len(new) >= len(old) or tp not in parts:
            continue
        leader, reps, isr = parts[tp]
        offline = off_b | off_r.get(tp, set())
        e_pr = pr_rule(leader, old, isr, offline, len(new))
        e_base = base_rule(leader if leader in old else p.get("oldLeader"), old, len(new))
        # the rule decides WHICH replicas stay; the order after it is the leadership goals' business
        n, sp, sb = set(new), set(e_pr), set(e_base)
        v = "both" if n == sp == sb else "PR" if n == sp else "base" if n == sb else "NEITHER"
        tally[v] = tally.get(v, 0) + 1
        ro = "" if new in (e_pr, e_base) else "  (reordered)"
        print(f"  {tp:28} {str(old):10} -> {str(new):10}  PR-rule {str(e_pr):10} base-rule {str(e_base):10} isr={sorted(isr)} offline={sorted(offline)}  => {v}{ro}")
    print("  verdict: " + ", ".join(f"{k} {v}" for k, v in sorted(tally.items())) if tally else "  no RF-decrease proposals in the response")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    main(sys.argv[1:])
