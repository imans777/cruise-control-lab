#!/usr/bin/env python3
"""Summarize a verbose remove_disks JSON response for one broker: goal statuses, per-disk space and estimated I/O before and
after (I/O = leader + follower NW in + read weight x NW out, the I/O goal's estimate), the proposals, and three checks:
the removed disk ends empty, every moved replica comes from it, and nothing moves on another broker.
  ./pr40/plan.py <response.json> <broker> <logdir> [read weight, default 1.0]"""
import json, sys
f, broker, removed = sys.argv[1], int(sys.argv[2]), sys.argv[3]
w = float(sys.argv[4]) if len(sys.argv) > 4 else 1.0
d = json.load(open(f))
print("  goals: " + ", ".join(f"{g['goal'].split('.')[-1].replace('IntraBrokerDisk', '')}={g['status']}" for g in d.get("goalSummary", [])))
def disks(load):
    b = [x for x in d[load]["brokers"] if x["Broker"] == broker][0]
    return {k: (v["DiskMB"], v["NumReplicas"], v["LeaderNwInRate"] + v["FollowerNwInRate"] + w * v["NwOutRate"]) for k, v in b["DiskState"].items()}
before, after = disks("loadBeforeOptimization"), disks("loadAfterOptimization")
print(f"  broker {broker}            before                      after")
for k in sorted(before):
    (mb0, n0, io0), (mb1, n1, io1) = before[k], after[k]
    mark = "  <- removed" if k == removed else ""
    print(f"   {k.split('/')[-1]:3s}  {mb0:7.1f} MB {n0:3d} repl {io0:7.0f} KB/s   {mb1:7.1f} MB {n1:3d} repl {io1:7.0f} KB/s{mark}")
moves, bad = {}, []
for p in d.get("proposals", []):
    tp = f"{p['topicPartition']['topic']}-{p['topicPartition']['partition']}"
    old, new = p.get("oldReplicaLogdirs", {}), p.get("newReplicaLogdirs", {})
    changed = {b for b in new if old.get(b) != new[b]}
    if p["oldReplicas"] != p["newReplicas"] or changed - {str(broker)}:
        bad.append(f"{tp}: {p['oldReplicas']}->{p['newReplicas']} {old}->{new}")
    if str(broker) in changed:
        if old.get(str(broker)) != removed:
            bad.append(f"{tp}: moved from {old.get(str(broker))}, not from the removed disk")
        moves.setdefault(new[str(broker)].split('/')[-1], []).append(tp)
print("  moves: " + "; ".join(f"-> {k}: {', '.join(sorted(v))}" for k, v in sorted(moves.items())))
print(f"  CHECK removed disk empty after: {'OK' if after[removed][1] == 0 else 'NO (' + str(after[removed][1]) + ' replicas)'}")
print(f"  CHECK only replicas of the removed disk move, only on broker {broker}: {'OK' if not bad else 'NO'}")
for b in bad:
    print("    " + b)
