#!/usr/bin/env python3
"""Print a dry run's replica movements, with the log dirs: ./pr35/plan.py <response.json>"""
import json, sys
d = json.load(open(sys.argv[1]))
s = d["summary"]
print(f"  inter {s['numReplicaMovements']} ({s['dataToMoveMB']} MB), intra {s['numIntraBrokerReplicaMovements']} ({s['intraBrokerDataToMoveMB']} MB)")
for p in d.get("proposals") or []:
    t = f"{p['topicPartition']['topic']}-{p['topicPartition']['partition']}"
    old = p.get("oldReplicas"); new = p.get("newReplicas")
    print(f"    {t:6} {old} -> {new}   " + str({k: v for k, v in p.items() if k not in ('topicPartition', 'oldReplicas', 'newReplicas', 'oldLeader')}))
for b in d.get("loadAfterOptimization", {}).get("brokers", []):
    if "DiskState" in b:
        print(f"    b{b['Broker']} after: " + "  ".join(f"{k.rsplit('/', 1)[1]}={v['DiskMB']:.0f}" for k, v in sorted(b["DiskState"].items())))
