#!/usr/bin/env python3
"""What demote_broker SHOULD propose, from a snapshot, and whether Cruise Control did.

  ./pr18/expect.py <snap.json> <response.json> --broker 1 [--logdir /var/lib/kafka/d3] --pattern <re>|NONE
                   [--follower-demotion] [--no-skip-urp] [--isr]

PreferredLeaderElectionGoal in demotion mode, with PR #18's honour flag:
  * candidates: partitions with a replica on the demoted broker (on its demoted DISK with --logdir);
  * --pattern <re>: the request's excluded_topics -- it REPLACES the config's __.*; full match;
    matching topics are skipped (no reorder, no leader move). NONE = parameter absent: nothing is
    skipped (the PR honours exclusion only when the parameter is present), though summary still
    lists the config topics;
  * URP partitions are skipped (skip_urp_demotion defaults to true);
  * the demoted replica goes to the END of the list; if it was the leader, the new first replica
    becomes the leader. A follower is reordered only with --follower-demotion.
  * --isr (fork PR #18 d224ce5f, "only to in-sync replicas"): the new leader is the first IN-SYNC replica after the
    demoted one went to the end, swapped to the front (ClusterModel.relocateLeadership swaps); a partition whose other
    replicas are all out of sync is left alone (no reorder, no leader move).
Every proposal counts in numLeaderMovements (reorders too); status is FIXED iff some leader moved.
"""
import json, re, sys
a = sys.argv[1:]
snap, resp = json.load(open(a[0])), json.load(open(a[1]))
broker = int(a[a.index("--broker") + 1]); pat = a[a.index("--pattern") + 1]
logdir = a[a.index("--logdir") + 1] if "--logdir" in a else None
fol, skip_urp, isr = "--follower-demotion" in a, "--no-skip-urp" not in a, "--isr" in a
rx = None if pat == "NONE" else re.compile(pat)
want = {}
for tp, v in snap["partitions"].items():
    t = tp.rsplit("-", 1)[0]; reps = v["replicas"]
    if broker not in reps:
        continue
    if logdir and snap["dirs"].get(f"{tp}@{broker}") != logdir:
        continue
    if rx is not None and rx.fullmatch(t):
        continue
    if skip_urp and tp in snap.get("urp", []):
        continue
    if reps[-1] == broker:
        continue
    new = [r for r in reps if r != broker] + [broker]
    if v["leader"] == broker and isr:
        cands = [i for i, r in enumerate(new) if r != broker and r in v["isr"]]
        if not cands:
            continue
        new[0], new[cands[0]] = new[cands[0]], new[0]
    if v["leader"] == broker or fol:
        want[tp] = new
got = {f"{p['topicPartition']['topic']}-{p['topicPartition']['partition']}": p["newReplicas"] for p in resp.get("proposals", [])}
ok = True
for tp in sorted(set(want) | set(got)):
    w, g = want.get(tp), got.get(tp)
    mark = "ok " if w == g else "BAD"
    ok &= w == g
    print(f"    {mark} {tp:28} expected {w}  got {g}")
s = resp.get("summary", {})
print(f"  expected {len(want)} proposal(s), got {len(got)}; numLeaderMovements {s.get('numLeaderMovements')}; "
      f"excludedTopics {sorted(s.get('excludedTopics', []))}; status {[g['status'] for g in resp.get('goalSummary', [])]}")
print(f"  expect.py: {'PASS' if ok else 'FAIL'}")
sys.exit(0 if ok else 1)
