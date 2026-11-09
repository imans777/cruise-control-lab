#!/usr/bin/env python3
"""Which proposals put a replica on a broker OUTSIDE destination_broker_ids?

  ./pr4/stray.py <response.json> --dest 3 [--expect clean|stray|empty]

Each proposal is classified as a MOVE (one replica changes broker), a SWAP half (two proposals
whose added brokers are each other's removed broker), or LEADER-only (same replica set). A STRAY is
a broker in newReplicas that was not in oldReplicas and is not in the destination set -- exactly
what PR #4's "Expected Behavior" says can no longer happen. Prints the goal statuses and per-broker
DiskMB/DiskPct before and after, so a 0-proposal answer can be told from a refused one.

Exit 0 = no strays, 1 = strays, 2 = not an optimization result (error body; printed).
With --expect, exit 0 only if the answer matches (clean = >0 proposals and no strays,
stray = at least one stray, empty = 0 proposals).
"""
import json
import sys


def main(path, dest, expect):
    try:
        d = json.load(open(path))
    except Exception:
        print("  not JSON: " + open(path).read()[:300].replace("\n", " "))
        return 2
    if "proposals" not in d:
        print("  error: " + json.dumps(d)[:300])
        return 2
    props = d["proposals"]
    strays = []
    for p in props:
        tp = f"{p['topicPartition']['topic']}-{p['topicPartition']['partition']}"
        old, new = p["oldReplicas"], p["newReplicas"]
        added = [b for b in new if b not in old]
        kind = "LEADER" if set(old) == set(new) else "MOVE"
        bad = [b for b in added if dest and b not in dest]
        strays += [(tp, b) for b in bad]
        print(f"  {kind:6} {tp:16} {old} -> {new}" + (f"   STRAY onto {bad}" if bad else ""))
    adds = {}
    for p in props:
        for b in set(p["newReplicas"]) - set(p["oldReplicas"]):
            adds.setdefault(b, []).append(set(p["oldReplicas"]) - set(p["newReplicas"]))
    s = d["summary"]
    print(f"  {len(props)} proposal(s), {s['numReplicaMovements']} replica moves, {s['dataToMoveMB']} MB; "
          f"strays: {len(strays)} {sorted(set(b for _, b in strays))}")
    for g in d.get("goalSummary", []):
        print(f"    {g['goal']:40} {g['status']}")
    for when in ("loadBeforeOptimization", "loadAfterOptimization"):
        bs = d.get(when, {}).get("brokers", [])
        if bs:
            print(f"    {when[4:-12]:7} " + "  ".join(f"b{b['Broker']} {b['DiskMB']:.0f}MB {b['DiskPct']:.2f}%" for b in bs))
    rc = 1 if strays else 0
    if expect:
        ok = {"clean": props and not strays, "stray": bool(strays), "empty": not props}[expect]
        print(f"  expected {expect}: {'YES' if ok else 'NO'}")
        rc = 0 if ok else 1
    return rc


if __name__ == "__main__":
    a = sys.argv[1:]
    dest = set(int(x) for x in a[a.index("--dest") + 1].split(",")) if "--dest" in a and a[a.index("--dest") + 1] else set()
    expect = a[a.index("--expect") + 1] if "--expect" in a else None
    sys.exit(main(a[0], dest, expect))
