#!/usr/bin/env python3
"""Summarise an optimization response: excluded topics, which topics move, how.

  ./pr6/plan.py show <resp.json>
  ./pr6/plan.py assert-allowed <resp.json> <regex>    exit 1 if any proposal's topic does not FULL-match
  ./pr6/plan.py excluded <resp.json>                  just the sorted summary.excludedTopics (one line)

A proposal is a REPLICA move if its replica set changed, LEADERSHIP-only if the set is the same and
the leader changed (oldLeader != newReplicas[0]) -- included_topics must restrict both.
"""
import json, re, sys
def load(p):
    try:
        return json.load(open(p))
    except Exception:
        try:
            return {"_raw": open(p).read()[:300]}
        except OSError:
            return {"_raw": "no response saved"}
def show(p):
    d = load(p)
    if "_raw" in d or "errorMessage" in d:
        print("    error: " + (d.get("errorMessage") or d.get("_raw", "")).split("\n")[0][:330]); return
    s = d.get("summary", {})
    ex = sorted(s.get("excludedTopics", []))
    rep, lead = {}, {}
    for x in d.get("proposals", []):
        t = x["topicPartition"]["topic"]
        if set(x["oldReplicas"]) != set(x["newReplicas"]):
            rep.setdefault(t, []).append(sorted(set(x["newReplicas"]) - set(x["oldReplicas"])))
        elif x["oldLeader"] != x["newReplicas"][0] or x["oldReplicas"] != x["newReplicas"]:
            lead[t] = lead.get(t, 0) + 1
    print(f"    excludedTopics ({len(ex)}): {ex if len(ex) <= 6 else ex[:3] + ['...'] + ex[-2:]}")
    print(f"    replica moves {s.get('numReplicaMovements')} on {sorted(rep)}  (added brokers {sorted(set(b for v in rep.values() for l in v for b in l))});"
          f" leadership-only on {sorted(lead)}; intra {s.get('numIntraBrokerReplicaMovements')} ({s.get('intraBrokerDataToMoveMB')} MB)")
    st = {g['goal'].replace('Goal', ''): g['status'] for g in d.get('goalSummary', []) if g['status'] != 'NO-ACTION'}
    if st:
        print(f"    goals not NO-ACTION: {st}")
def allowed(p, rx):
    d = load(p); r = re.compile(rx)
    bad = sorted({x["topicPartition"]["topic"] for x in d.get("proposals", []) if not r.fullmatch(x["topicPartition"]["topic"])})
    print(f"    every proposal topic full-matches /{rx}/: {'YES' if not bad else 'NO -- ' + str(bad)}")
    return 1 if bad else 0
if __name__ == "__main__":
    a = sys.argv[1:]
    if a[0] == "show": show(a[1])
    elif a[0] == "assert-allowed": sys.exit(allowed(a[1], a[2]))
    elif a[0] == "excluded": print(sorted(load(a[1]).get("summary", {}).get("excludedTopics", [])))
