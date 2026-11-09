#!/usr/bin/env python3
"""Which brokers' disks does a rebalance_disk plan actually touch?

PR #1 scopes a disk rebalance with destination_broker_ids, so the question every
scenario asks is "whose disks are in this plan". Cruise Control will not tell you
directly: ExecutionProposal renders replicas through brokerId() only, so an
intra-broker proposal prints

    {"oldReplicas": [2, 3, 1], "newReplicas": [2, 3, 1]}          # identical

with no log dir and no indication of WHICH of those brokers is moving a replica
between its own disks (PR #3 is the change that fixes that; this PR's merge base
does not have it, so the A/B cannot rely on it).

What both builds do print, under verbose=true, is the per-log-dir DiskState in
loadBeforeOptimization and loadAfterOptimization. A broker is in the plan iff one
of its log dirs changes between the two -- that is build-independent, so the same
reading works on the PR and on its merge base.

    pr1/scope.py <response.json> [more.json ...]
    pr1/scope.py --expect 2 <response.json>          # exit 1 unless exactly broker 2 moved
    pr1/scope.py --expect refused <response.json>    # exit 1 unless the request was refused
"""
import json
import sys


def disk_state(doc, which):
    out = {}
    for b in doc[which]["brokers"]:
        for logdir, v in b["DiskState"].items():
            out[(b["Broker"], logdir)] = (v["DiskMB"], v["NumReplicas"])
    return out


def report(path):
    try:
        doc = json.load(open(path))
    except json.JSONDecodeError:
        body = open(path).read().strip().replace("\n", " ")
        print(f"{path}\n  plaintext body: {body[:200]}")
        return "refused"
    if "errorMessage" in doc:
        # A refusal IS a result here: scenario 3 turns on which requests get one.
        msg = doc["errorMessage"]
        for marker in ("OptimizationFailureException: ", "due to: '"):
            if marker in msg:
                msg = msg.split(marker, 1)[1]
        print(f"{path}\n  REFUSED: {msg.splitlines()[0][:220]}")
        return "refused"
    if "loadBeforeOptimization" not in doc:
        # A plaintext body or an error response: say so rather than crashing, since
        # "the request was refused" is itself a result in several scenarios.
        print(f"{path}: no load tables (keys: {sorted(doc.keys())})")
        return None
    before, after = disk_state(doc, "loadBeforeOptimization"), disk_state(doc, "loadAfterOptimization")
    summary = doc.get("summary", {})
    touched = {}
    for key in sorted(before):
        if before[key] != after[key]:
            touched.setdefault(key[0], []).append((key[1], before[key], after[key]))

    print(f"{path}")
    print(f"  plan: {summary.get('numIntraBrokerReplicaMovements')} intra-broker moves, "
          f"{summary.get('intraBrokerDataToMoveMB')} MB   "
          f"(inter-broker: {summary.get('numReplicaMovements')} moves, {summary.get('dataToMoveMB')} MB)")
    for goal in doc.get("goalSummary", []):
        print(f"  goal: {goal.get('goal')}({goal.get('status')})  {goal.get('optimizationTimeMs')} ms")
    for broker in sorted(touched):
        moved = sum(max(0.0, b[0] - a[0]) for _, b, a in touched[broker])
        print(f"  broker {broker}: {len(touched[broker])} log dirs change, {moved:.0f} MB leaves its busiest disks")
        for logdir, b, a in touched[broker]:
            print(f"    {logdir:<22} {b[0]:>9.1f} MB /{b[1]:>2} rep  ->  {a[0]:>9.1f} MB /{a[1]:>2} rep")
    all_brokers = sorted({k[0] for k in before})
    print(f"  BROKERS IN PLAN: {sorted(touched) or 'none'}   (alive in model: {all_brokers})")
    return sorted(touched)


def main(argv):
    expect = None
    if argv and argv[0] == "--expect":
        expect = (argv[1] if argv[1] in ("refused", "none")
                  else sorted(int(x) for x in argv[1].split(",") if x.strip()))
        argv = argv[2:]
    if not argv:
        print(__doc__)
        return 2
    rc = 0
    for path in argv:
        got = report(path)
        if expect is not None:
            if expect == "none":
                expect = []
            if got == expect:
                print("  OK: refused, as expected" if expect == "refused"
                      else f"  OK: exactly {expect} in the plan")
            else:
                print(f"  MISMATCH: expected {expect}, got {got}")
                rc = 1
        print()
    return rc


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
