#!/usr/bin/env python3
"""Per-disk layout of one broker before and after a dry run, from its verbose JSON response.

  python3 pr20/diskplan.py <response.json> [broker]      (default broker 3)
"""
import json
import sys

d = json.load(open(sys.argv[1]))
broker = int(sys.argv[2]) if len(sys.argv) > 2 else 3
if "errorMessage" in d:
    print("  ERROR " + d["errorMessage"].splitlines()[0][:200])
    sys.exit()
s = d["summary"]
print(f"  plan: inter {s['numReplicaMovements']} ({s['dataToMoveMB']} MB), intra {s['numIntraBrokerReplicaMovements']} "
      f"({s['intraBrokerDataToMoveMB']} MB), leaders {s['numLeaderMovements']}")
moved_in = [p for p in d.get("proposals", []) if broker in p["newReplicas"] and broker not in p["oldReplicas"]]
print(f"  replicas moving onto broker {broker}: {[p['topicPartition']['topic'] + '-' + str(p['topicPartition']['partition']) for p in moved_in]}")
for when in ("loadBeforeOptimization", "loadAfterOptimization"):
    for b in d[when]["brokers"]:
        if b["Broker"] == broker:
            ds = b.get("DiskState") or {}
            print(f"  {when[4:-12]:7} " + "  ".join(f"{l.rsplit('/', 1)[1]}={v['DiskMB']:.0f}MB/{v['DiskPct']:.0f}%/{v['NumReplicas']}r"
                                                   for l, v in sorted(ds.items())))
