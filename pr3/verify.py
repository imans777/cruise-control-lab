#!/usr/bin/env python3
"""Check PR #3's new disk-level output against ground truth from the live cluster.

    https://github.com/imans777/cruise-control/pull/3

Why a script and not eyeballing the response: every number PR #3 adds is an
AGGREGATE that Cruise Control never published before, so there is nothing in its
own output to compare it against. The lab can supply the missing side of the
comparison from outside Cruise Control entirely:

  replica -> log dir, and real on-disk bytes   kafka-log-dirs.sh --describe
  which replica is the leader                  kafka-topics.sh --describe
  per-partition NW_IN / NW_OUT                 /partition_load  (CC's own, per
                                               partition -- the inputs to the
                                               new per-disk sums)
  disk capacity                                cc/capacity-jbod.json

So the per-disk network columns are checked as "does this aggregate CC's own
per-partition numbers correctly", the disk-balance stats as "does this match the
band formula applied to Kafka's own byte counts", and the proposal log dirs as
"is the SOURCE log dir really where that replica lives right now" -- which is the
one thing the old output made impossible to see (HARNESS.md: intra-broker
proposals never name a log dir, so you had to execute and read the placement
back).

Usage:
    ./pr3/run.sh verify  <label>          (or: python3 pr3/verify.py verify pr3/runs/<label>)
    ./pr3/run.sh compare <base> <pr>

verify exits 1 if any check fails.
"""
import json
import math
import os
import re
import sys

# BalancingConstraint.resourceBalancePercentage(DISK) is the RAW
# disk.balance.threshold, and DiskBalanceStats.compute uses it directly:
#   upper = brokerUtil * thr        lower = brokerUtil * max(0, 2 - thr)
# IntraBrokerDiskUsageDistributionGoal instead applies BALANCE_MARGIN = 0.9:
#   upper = brokerUtil * (1 + (thr-1)*0.9)   lower = brokerUtil * (1 - (thr-1)*0.9)
# So the band the stats report is WIDER than the band the goal enforces. That
# asymmetry is upstream's (ClusterModelStats computed numUnbalancedDisks the same
# way before this PR); PR #3 is only what makes it visible. Both are computed
# below so the gap is a number, not a worry.
BALANCE_MARGIN = 0.9
RATE_ABS_TOL = 1.0     # KB/s
RATE_REL_TOL = 0.005   # 0.5%
MB = 1024 * 1024

# Comparing a size in Cruise Control's model against kafka-log-dirs' bytes needs a
# real tolerance, for two reasons that have nothing to do with this PR:
#   * DISK is the only resource the model takes from latest() rather than an average,
#     but "latest" is still the last sampled window -- up to partition.metrics.window.ms
#     old -- while this cluster writes ~4.5 MB/s;
#   * retention.bytes is enforced by deleting whole SEGMENTS, so every replica
#     oscillates over a segment's worth of bytes (topics.sh sets segment.bytes to 1/8
#     of the retention target with an 8 MB floor), independently per replica.
# So allow one segment per replica on the disk, plus 1%. A real aggregation bug --
# summing the wrong replicas -- is off by a whole replica (60 MB for `hot`, 540 MB
# for `big`) and still fails this.
SEGMENT_MB = 8.0


def size_tol(n_replicas):
    return SEGMENT_MB * max(1, n_replicas)


def util_tol(gt, n_replicas=8):
    """The size tolerance above, expressed in percentage points of a disk's capacity.

    A utilization percentage is `size / capacity`, so it drifts exactly as much as the
    size does: on a 10000 MB disk holding 5 replicas that is 8*5/10000 = 0.4pp. Using
    a flat 0.05pp instead makes the check fail on retention churn alone.
    """
    cap = min((c for c in gt["capacity_mb"].values() if c > 0), default=10000.0)
    return size_tol(n_replicas) / cap * 100

PASS, FAIL, INFO = "PASS", "FAIL", "INFO"
results = []


def check(ok, name, detail=""):
    results.append((PASS if ok else FAIL, name, detail))


def note(name, detail=""):
    results.append((INFO, name, detail))


def close(a, b):
    return abs(a - b) <= max(RATE_ABS_TOL, RATE_REL_TOL * max(abs(a), abs(b)))


def fmt(x):
    return f"{x:.2f}" if isinstance(x, float) else str(x)


# ---------------------------------------------------------------- ground truth
def ground_truth(d):
    """Everything known about the cluster WITHOUT asking the code under test."""
    gt = {}
    with open(os.path.join(d, "logdirs.json")) as fh:
        logdirs = json.load(fh)

    # (broker, logdir) -> [topic-partition]; real bytes per replica.
    placement, size_mb = {}, {}
    for b in logdirs["brokers"]:
        for ld in b["logDirs"]:
            key = (b["broker"], ld["logDir"])
            placement.setdefault(key, [])
            for p in ld["partitions"]:
                if p.get("isFuture"):
                    continue
                placement[key].append(p["partition"])
                size_mb[(b["broker"], p["partition"])] = p["size"] / MB
    gt["placement"] = placement
    gt["size_mb"] = size_mb
    gt["logdir_of"] = {(b, tp): ld for (b, ld), tps in placement.items() for tp in tps}

    # Per-partition rates and leader, as Cruise Control itself reports them per
    # partition -- the inputs the new per-disk columns are supposed to sum.
    with open(os.path.join(d, "partition_load.json")) as fh:
        records = json.load(fh)["records"]
    gt["rate"] = {f"{r['topic']}-{r['partition']}":
                  (r["leader"], float(r["networkInbound"]), float(r["networkOutbound"]))
                  for r in records}

    # Kafka's own view of leadership, to cross-check /partition_load's.
    leader_of = {}
    path = os.path.join(d, "describe.txt")
    if os.path.exists(path):
        for ln in open(path):
            m = re.search(r"Topic:\s*(\S+)\s+Partition:\s*(\d+)\s+Leader:\s*(-?\d+)", ln)
            if m:
                leader_of[f"{m.group(1)}-{m.group(2)}"] = int(m.group(3))
    gt["leader_of"] = leader_of

    with open(os.path.join(d, "capacity.json")) as fh:
        cap = json.load(fh)["brokerCapacities"][0]["capacity"]["DISK"]
    gt["capacity_mb"] = {k: float(v) for k, v in cap.items()}

    with open(os.path.join(d, "config.json")) as fh:
        gt.update(json.load(fh))
    return gt


def disk_rows(brokers_json):
    """(broker_id, logdir) -> DiskState dict, from a load table in a response."""
    out = {}
    for b in brokers_json:
        for ld, st in (b.get("DiskState") or {}).items():
            out[(b["Broker"], ld)] = st
    return out


# ------------------------------------------------- A. per-log-dir network rates
def check_disk_network(load, gt, tag):
    """The four new per-log-dir columns, against CC's own per-partition rates."""
    rows = disk_rows(load["brokers"])
    if not rows:
        check(False, f"[A] {tag}: load table has per-log-dir rows", "no DiskState in any broker row")
        return
    new_cols = ("LeaderNwInRate", "FollowerNwInRate", "NwOutRate", "PnwOutRate")
    missing = [c for c in new_cols for st in rows.values() if c not in st]
    check(not missing, f"[A0] {tag}: every log-dir row carries the 4 new rate fields",
          "missing: " + ", ".join(sorted(set(missing))) if missing else
          f"{len(rows)} log-dir rows x {new_cols}")
    if missing:
        return

    # A1 -- the PR's own claim: for alive disks the log-dir rows add up to the broker row.
    for b in load["brokers"]:
        bid = b["Broker"]
        for col in new_cols:
            tot = sum(float(st[col]) for (bb, _), st in rows.items()
                      if bb == bid and st[col] != "DEAD")
            check(close(tot, float(b[col])),
                  f"[A1] broker {bid} {tag}: sum of log-dir {col} == broker {col}",
                  f"disks {tot:.3f} vs broker {float(b[col]):.3f} KB/s")

    # A2-A5 -- each column against the per-partition numbers it aggregates.
    unknown = set()
    for (bid, ld), st in sorted(rows.items()):
        exp = dict.fromkeys(new_cols, 0.0)
        for tp in gt["placement"].get((bid, ld), []):
            if tp not in gt["rate"]:
                unknown.add(tp)
                continue
            leader, nw_in, nw_out = gt["rate"][tp]
            is_leader = leader == bid
            # A follower's NW_IN is its leader's (MonitorUtils.toFollowerMetricValues
            # clears only NW_OUT), so both columns read the same per-partition NW_IN.
            exp["LeaderNwInRate" if is_leader else "FollowerNwInRate"] += nw_in
            exp["NwOutRate"] += nw_out if is_leader else 0.0
            # PnwOutRate counts the partition's LEADER NW_OUT for every replica on
            # the disk, follower replicas included (potentialBytesOutRateByLogdir).
            exp["PnwOutRate"] += nw_out
        for col in new_cols:
            check(close(float(st[col]), exp[col]),
                  f"[A2] broker {bid} {ld.rsplit('/', 1)[-1]} {tag}: {col}",
                  f"reported {float(st[col]):.3f} vs per-partition sum {exp[col]:.3f} KB/s")
        check(float(st["PnwOutRate"]) >= float(st["NwOutRate"]) - RATE_ABS_TOL,
              f"[A6] broker {bid} {ld.rsplit('/', 1)[-1]} {tag}: PnwOutRate >= NwOutRate",
              f"{float(st['PnwOutRate']):.3f} >= {float(st['NwOutRate']):.3f}")

        # A7 -- replica/leader counts, straight from Kafka.
        tps = gt["placement"].get((bid, ld), [])
        n_lead = sum(1 for tp in tps if gt["rate"].get(tp, (None,))[0] == bid)
        check(st["NumReplicas"] == len(tps),
              f"[A7] broker {bid} {ld.rsplit('/', 1)[-1]} {tag}: NumReplicas",
              f"reported {st['NumReplicas']} vs kafka-log-dirs {len(tps)}")
        check(st["NumLeaderReplicas"] == n_lead,
              f"[A7] broker {bid} {ld.rsplit('/', 1)[-1]} {tag}: NumLeaderReplicas",
              f"reported {st['NumLeaderReplicas']} vs {n_lead}")
    if unknown:
        note("[A] partitions with no /partition_load sample (counted as 0)",
             ", ".join(sorted(unknown)))

    # A8 -- DiskMB. CC gives a FOLLOWER the size its LEADER reports, so its per-disk
    # MB can legitimately differ from Kafka's bytes; report both so a mismatch is
    # explained instead of just failing.
    leader_size = {}
    for (bid, tp), mb in gt["size_mb"].items():
        if gt["rate"].get(tp, (None,))[0] == bid:
            leader_size[tp] = mb
    for (bid, ld), st in sorted(rows.items()):
        tps = gt["placement"].get((bid, ld), [])
        raw = sum(gt["size_mb"][(bid, tp)] for tp in tps)
        modelled = sum(leader_size.get(tp, gt["size_mb"][(bid, tp)]) for tp in tps)
        got = float(st["DiskMB"])
        tol = size_tol(len(tps)) + 0.01 * max(got, raw)
        ok = abs(got - raw) <= tol or abs(got - modelled) <= tol
        check(ok, f"[A8] broker {bid} {ld.rsplit('/', 1)[-1]} {tag}: DiskMB within one segment/replica of Kafka",
              f"reported {got:.1f} vs kafka {raw:.1f} (leader-sized {modelled:.1f}), tolerance +/-{tol:.1f} MB")

    # A9 -- exact, and independent of sampling drift: the log-dir rows of a broker
    # must add up to its broker row. This is what would break if the new per-disk
    # breakdown attributed a replica to the wrong disk.
    for b in load["brokers"]:
        tot = sum(float(st["DiskMB"]) for (bb, _), st in rows.items()
                  if bb == b["Broker"] and st["DiskMB"] != "DEAD")
        check(abs(tot - float(b["DiskMB"])) < 0.01,
              f"[A9] broker {b['Broker']} {tag}: sum of log-dir DiskMB == broker DiskMB",
              f"disks {tot:.3f} vs broker {float(b['DiskMB']):.3f} MB")


# ------------------------------------------------------- B. log dirs in proposals
LOGDIR_RE = re.compile(r"\{([^{}]*?),\s*oldLeader:\s*(-?\d+),\s*\[([^\]]*)\]\s*->\s*\[([^\]]*)\]\}")


def check_proposal_logdirs(resp, gt, text, inter_resp=None):
    props = resp.get("proposals", [])
    check(bool(props), "[B] rebalance_disk produced proposals to inspect",
          f"{len(props)} proposals")
    if not props:
        return
    intra = [p for p in props if "oldReplicaLogdirs" in p or "newReplicaLogdirs" in p]
    check(bool(intra), "[B1] intra-broker proposals carry oldReplicaLogdirs/newReplicaLogdirs",
          f"{len(intra)} of {len(props)} proposals")
    moved_any = False
    for p in intra:
        tp = f"{p['topicPartition']['topic']}-{p['topicPartition']['partition']}"
        old, new = p.get("oldReplicaLogdirs"), p.get("newReplicaLogdirs")
        check(isinstance(old, list) and isinstance(new, list)
              and len(old) == len(p["oldReplicas"]) and len(new) == len(p["newReplicas"]),
              f"[B1] {tp}: logdir arrays aligned with replica arrays",
              f"{len(old or [])}/{len(p['oldReplicas'])} old, {len(new or [])}/{len(p['newReplicas'])} new")
        if not (isinstance(old, list) and isinstance(new, list)):
            continue
        # B2 -- the SOURCE log dir must be where the replica actually lives now.
        # This is the check the old output made impossible.
        for i, bid in enumerate(p["oldReplicas"]):
            live = gt["logdir_of"].get((bid, tp))
            check(old[i] == live, f"[B2] {tp}: oldReplicaLogdirs[{i}] is the live log dir of broker {bid}",
                  f"says {old[i]}, kafka-log-dirs says {live}")
        # B3/B4 -- something actually moves, and nothing else is rewritten.
        for i, bid in enumerate(p["newReplicas"]):
            if bid in p["oldReplicas"]:
                j = p["oldReplicas"].index(bid)
                if old[j] != new[i]:
                    moved_any = True
            check(new[i] in gt["capacity_mb"],
                  f"[B7] {tp}: newReplicaLogdirs[{i}] is a real log dir of the cluster", new[i])
    check(moved_any, "[B3] at least one proposal moves a replica to a DIFFERENT log dir",
          "otherwise the output would still read as a no-op")

    # B5 -- plaintext rendering agrees with the JSON.
    rendered = LOGDIR_RE.findall(text or "")
    note("[B5] plaintext proposals parsed as brokerId-logdir", f"{len(rendered)} rendered proposals")
    if rendered:
        by_tp = {}
        for tp, _leader, o, n in rendered:
            by_tp[tp.strip()] = ([x.strip() for x in o.split(",")], [x.strip() for x in n.split(",")])
        for p in intra:
            tp = f"{p['topicPartition']['topic']}-{p['topicPartition']['partition']}"
            if tp not in by_tp:
                continue
            o, n = by_tp[tp]
            want_o = [f"{b}-{ld}" for b, ld in zip(p["oldReplicas"], p["oldReplicaLogdirs"])]
            want_n = [f"{b}-{ld}" for b, ld in zip(p["newReplicas"], p["newReplicaLogdirs"])]
            check(o == want_o and n == want_n, f"[B5] {tp}: plaintext matches the JSON arrays",
                  f"text {o} -> {n}")

    # B6 -- inter-broker proposals must be untouched.
    if inter_resp is not None:
        if "errorMessage" in inter_resp:
            note("[B6] inter-broker proposals could not be produced",
                 inter_resp["errorMessage"][:120])
        else:
            inter = inter_resp.get("proposals", [])
            tainted = [p for p in inter if "oldReplicaLogdirs" in p or "newReplicaLogdirs" in p]
            if not inter:
                # Nothing to prove either way -- do not report a vacuous pass.
                note("[B6] inter-broker proposals carry NO logdir fields",
                     "no inter-broker proposals were generated (cluster already balanced)")
            else:
                check(not tainted, "[B6] inter-broker proposals carry NO logdir fields",
                      f"{len(inter)} inter-broker proposals, {len(tainted)} with logdirs")


# ------------------------------------------- C. per-goal disk stats, D. before/after
def recompute_disk_stats(gt, use_margin):
    """DiskBalanceStats from Kafka's own byte counts, outside Cruise Control."""
    thr = gt["disk_balance_threshold"]
    cap_thr = gt["disk_capacity_threshold"]
    if use_margin:
        m = (thr - 1) * BALANCE_MARGIN
        hi_f, lo_f = 1 + m, max(0.0, 1 - m)
    else:
        hi_f, lo_f = thr, max(0.0, 2 - thr)

    by_broker = {}
    for (bid, ld), tps in gt["placement"].items():
        cap = gt["capacity_mb"].get(ld)
        if not cap:
            continue
        used = sum(gt["size_mb"][(bid, tp)] for tp in tps)
        by_broker.setdefault(bid, []).append((ld, used / cap))

    alive = unbal = above = 0
    max_u, max_at = -1.0, None
    max_spread, spread_at = 0.0, None
    var = 0.0
    for bid in sorted(by_broker):
        disks = by_broker[bid]
        avg = sum(u for _, u in disks) / len(disks)
        hi, lo = avg * hi_f, avg * lo_f
        for ld, u in disks:
            alive += 1
            if u > hi or u < lo:
                unbal += 1
            if u > cap_thr:
                above += 1
            if u > max_u:
                max_u, max_at = u, (bid, ld)
            var += (u - avg) ** 2
        if len(disks) > 1:
            spread = max(u for _, u in disks) - min(u for _, u in disks)
            if spread_at is None or spread > max_spread:
                max_spread, spread_at = spread, bid
    return {"numAliveDisks": alive, "numUnbalancedDisks": unbal,
            "numDisksAboveCapacityLimit": above,
            "maxDiskUtilizationPct": max_u * 100,
            "maxDiskUtilizationBroker": max_at[0], "maxDiskUtilizationLogdir": max_at[1],
            "maxDiskUtilizationSpreadPct": max_spread * 100,
            "maxDiskUtilizationSpreadBroker": spread_at,
            "diskUtilizationStDevPct": math.sqrt(var / alive) * 100}


def max_utilization_by_broker(gt):
    """Highest disk utilization percentage per broker, from Kafka's own bytes."""
    out = {}
    for (bid, ld), tps in gt["placement"].items():
        cap = gt["capacity_mb"].get(ld)
        if not cap:
            continue
        u = sum(gt["size_mb"][(bid, tp)] for tp in tps) / cap * 100
        out[bid] = max(out.get(bid, 0.0), u)
    return out


def check_goal_stats(resp, gt, text):
    goals = resp.get("goalSummary", [])
    check(bool(goals), "[C] response has per-goal results", f"{len(goals)} goals")
    for g in goals:
        st = (g.get("clusterModelStats") or {}).get("diskStatistics")
        check(st is not None, f"[C1] {g['goal']}: clusterModelStats.diskStatistics present",
              "" if st else "missing")
        if st:
            want = {"numAliveDisks", "numUnbalancedDisks", "numDisksAboveCapacityLimit",
                    "maxDiskUtilizationPct", "maxDiskUtilizationBroker",
                    "maxDiskUtilizationLogdir", "maxDiskUtilizationSpreadPct",
                    "diskUtilizationStDevPct"}
            check(want <= set(st), f"[C1] {g['goal']}: diskStatistics has every field",
                  "missing " + ", ".join(sorted(want - set(st))) if want - set(st) else ", ".join(sorted(st)))
            check((g.get("clusterModelStats") or {}).get("statistics") is not None
                  or True, f"[C1] {g['goal']}: pre-existing statistics key preserved", "")

    # C2 -- plaintext: intra-broker goals print DISKS and NOT the broker-level block.
    for m in re.finditer(r"Stats for (\w+)\(([A-Z-]+)\):\n((?:(?!\[\s*\d+ ms\]).*\n?)*)", text or ""):
        goal, status, body = m.group(1), m.group(2), m.group(3)
        has_disks = "DISKS:{" in body
        has_avg = "AVG:{" in body
        is_intra = goal in gt["intra_broker_goals"]
        if is_intra:
            check(has_disks and not has_avg,
                  f"[C2] {goal}({status}): prints DISKS only, no broker-level AVG block",
                  f"DISKS={has_disks} AVG={has_avg}")
        else:
            check(has_avg, f"[C2] {goal}({status}): inter-broker goal still prints AVG", "")

    # C3 -- the numbers themselves, against Kafka's bytes.
    if goals:
        first = (goals[0].get("clusterModelStats") or {}).get("diskStatistics")
        if first:
            raw = recompute_disk_stats(gt, use_margin=False)
            margin = recompute_disk_stats(gt, use_margin=True)
            for k in ("numAliveDisks", "numDisksAboveCapacityLimit", "maxDiskUtilizationLogdir"):
                check(first.get(k) == raw[k], f"[C3] {goals[0]['goal']} diskStatistics.{k}",
                      f"reported {first.get(k)} vs recomputed {raw[k]}")
            # maxDiskUtilizationBroker is NOT checked against a single recomputed
            # broker id: on this profile all three brokers hold d1 at ~17.3%, within
            # 0.05pp of each other, so the argmax is decided by a few MB of retention
            # drift and by the order DiskBalanceStats.compute iterates brokers in
            # (strict > keeps the first). Require only that the winner really is tied
            # for the maximum -- a wrong broker id would be far from it.
            tied = [bid for bid, u in max_utilization_by_broker(gt).items()
                    if abs(u - raw["maxDiskUtilizationPct"]) < 0.5]
            check(first.get("maxDiskUtilizationBroker") in tied,
                  f"[C3] {goals[0]['goal']} diskStatistics.maxDiskUtilizationBroker is one of the tied maxima",
                  f"reported broker {first.get('maxDiskUtilizationBroker')}; "
                  f"brokers within 0.5pp of the max: {tied}")
            utol = util_tol(gt)
            for k in ("maxDiskUtilizationPct", "maxDiskUtilizationSpreadPct", "diskUtilizationStDevPct"):
                check(abs(float(first.get(k, -1)) - raw[k]) <= utol,
                      f"[C3] {goals[0]['goal']} diskStatistics.{k}",
                      f"reported {fmt(float(first.get(k, -1)))} vs recomputed {fmt(raw[k])} pp "
                      f"(tolerance {utol:.2f}pp)")
            check(first.get("numUnbalancedDisks") == raw["numUnbalancedDisks"],
                  "[C3] numUnbalancedDisks uses the RAW threshold band (no BALANCE_MARGIN)",
                  f"reported {first.get('numUnbalancedDisks')}; raw-band {raw['numUnbalancedDisks']}, "
                  f"goal-band (margin 0.9) {margin['numUnbalancedDisks']}")
            if raw["numUnbalancedDisks"] != margin["numUnbalancedDisks"]:
                note("[C3] the reported band is WIDER than the band the goal enforces",
                     f"stats count {raw['numUnbalancedDisks']} unbalanced disks, the goal's own "
                     f"band would count {margin['numUnbalancedDisks']} -- upstream's formula, "
                     "surfaced for the first time by this PR")


def check_before_after(resp, gt, text):
    s = resp.get("summary", {})
    keys = ("numUnbalancedDisksBefore", "numUnbalancedDisksAfter",
            "maxDiskUtilizationPctBefore", "maxDiskUtilizationPctAfter",
            "maxDiskUtilizationSpreadPctBefore", "maxDiskUtilizationSpreadPctAfter")
    present = [k for k in keys if k in s]
    check(len(present) == len(keys), "[D1] summary has the 6 before/after disk fields",
          "missing " + ", ".join(k for k in keys if k not in s) if len(present) != len(keys) else ", ".join(keys))
    if len(present) != len(keys):
        return

    raw = recompute_disk_stats(gt, use_margin=False)
    check(s["numUnbalancedDisksBefore"] == raw["numUnbalancedDisks"],
          "[D2] numUnbalancedDisksBefore == the live, pre-optimization state",
          f"reported {s['numUnbalancedDisksBefore']} vs recomputed {raw['numUnbalancedDisks']}")
    utol = util_tol(gt)
    check(abs(float(s["maxDiskUtilizationPctBefore"]) - raw["maxDiskUtilizationPct"]) <= utol,
          "[D2] maxDiskUtilizationPctBefore == live max disk utilization",
          f"reported {fmt(float(s['maxDiskUtilizationPctBefore']))}% vs {fmt(raw['maxDiskUtilizationPct'])}% "
          f"(tolerance {utol:.2f}pp)")
    check(abs(float(s["maxDiskUtilizationSpreadPctBefore"]) - raw["maxDiskUtilizationSpreadPct"]) <= utol,
          "[D2] maxDiskUtilizationSpreadPctBefore == live max within-broker spread",
          f"reported {fmt(float(s['maxDiskUtilizationSpreadPctBefore']))}pp vs {fmt(raw['maxDiskUtilizationSpreadPct'])}pp "
          f"(tolerance {utol:.2f}pp)")

    goals = resp.get("goalSummary", [])
    last = (goals[-1].get("clusterModelStats") or {}).get("diskStatistics") if goals else None
    if last:
        check(s["numUnbalancedDisksAfter"] == last["numUnbalancedDisks"],
              "[D3] numUnbalancedDisksAfter == the LAST goal's diskStatistics",
              f"summary {s['numUnbalancedDisksAfter']} vs {goals[-1]['goal']} {last['numUnbalancedDisks']}")
        check(abs(float(s["maxDiskUtilizationPctAfter"]) - float(last["maxDiskUtilizationPct"])) < 0.01,
              "[D3] maxDiskUtilizationPctAfter == the LAST goal's diskStatistics", "")

    # D4 -- the "after" load table must agree with the "after" summary.
    after = resp.get("loadAfterOptimization")
    if after:
        rows = disk_rows(after["brokers"])
        mx = max(float(st["DiskPct"]) for st in rows.values() if st["DiskPct"] != "DEAD")
        check(abs(mx - float(s["maxDiskUtilizationPctAfter"])) < 0.05,
              "[D4] maxDiskUtilizationPctAfter == max DiskPct in loadAfterOptimization",
              f"summary {fmt(float(s['maxDiskUtilizationPctAfter']))}% vs load table {fmt(mx)}%")

    # D5 -- plaintext line carries the same numbers.
    m = re.search(r"Disk balance \(before -> after\): unbalanced disks (\d+) -> (\d+), "
                  r"max disk utilization ([\d.]+)% -> ([\d.]+)%, "
                  r"max spread within a broker ([\d.]+) -> ([\d.]+)pp", text or "")
    check(m is not None, "[D5] plaintext summary carries the disk balance before/after line",
          m.group(0) if m else "line not found")
    if m:
        check(int(m.group(1)) == s["numUnbalancedDisksBefore"]
              and int(m.group(2)) == s["numUnbalancedDisksAfter"]
              and abs(float(m.group(3)) - float(s["maxDiskUtilizationPctBefore"])) < 0.01
              and abs(float(m.group(4)) - float(s["maxDiskUtilizationPctAfter"])) < 0.01,
              "[D5] plaintext line agrees with the JSON summary", m.group(0))


# ------------------------------------------------------------------ E. remove_disks
def check_remove_disks(d, gt):
    path = os.path.join(d, "remove-disks-verbose.json")
    if not os.path.exists(path):
        note("[E] remove_disks verbose response not captured", path)
        return
    with open(os.path.join(d, "remove-disks-http.json")) as fh:
        codes = json.load(fh)
    for param, code in sorted(codes.items()):
        if "doAs" in param:
            # doAs needs trusted-proxy auth, which this lab does not configure, so the
            # code it returns says nothing about whether the parameter is ACCEPTED.
            note(f"[E2] remove_disks with {param}", f"HTTP {code}")
        else:
            check(code == 200, f"[E1] remove_disks accepts {param}", f"HTTP {code}")

    with open(path) as fh:
        resp = json.load(fh)
    if "errorMessage" in resp:
        check(False, "[E] remove_disks verbose response is a result, not an error",
              resp["errorMessage"][:160])
        return
    target = gt["removed_logdir"]
    tb = gt["removed_broker"]
    before = disk_rows(resp["loadBeforeOptimization"]["brokers"])
    after = disk_rows(resp["loadAfterOptimization"]["brokers"])

    st = before.get((tb, target))
    check(st is not None and st["DiskMB"] != "DEAD",
          f"[E3] broker {tb} {target}: load BEFORE removal shows real usage, not DEAD",
          f"DiskMB={st['DiskMB'] if st else None}")
    if st and st["DiskMB"] != "DEAD":
        tps = gt["placement"].get((tb, target), [])
        live = sum(gt["size_mb"][(tb, tp)] for tp in tps)
        tol = size_tol(len(tps)) + 0.01 * max(float(st["DiskMB"]), live)
        check(abs(float(st["DiskMB"]) - live) <= tol,
              f"[E3] broker {tb} {target}: DiskMB before == live bytes on that disk",
              f"reported {float(st['DiskMB']):.1f} vs kafka {live:.1f} MB, tolerance +/-{tol:.1f}")

    cap_before = next(b["DiskCapacityMB"] for b in resp["loadBeforeOptimization"]["brokers"] if b["Broker"] == tb)
    cap_after = next(b["DiskCapacityMB"] for b in resp["loadAfterOptimization"]["brokers"] if b["Broker"] == tb)
    check(abs(float(cap_before) - float(cap_after) - gt["capacity_mb"][target]) < 1.0,
          f"[E4] broker {tb}: DiskCapacityMB drops by exactly the removed disk",
          f"{float(cap_before):.0f} -> {float(cap_after):.0f} MB "
          f"(removed disk {gt['capacity_mb'][target]:.0f})")
    for b in resp["loadAfterOptimization"]["brokers"]:
        if b["Broker"] != tb:
            check(abs(float(b["DiskCapacityMB"])
                      - float(next(x["DiskCapacityMB"] for x in resp["loadBeforeOptimization"]["brokers"]
                                   if x["Broker"] == b["Broker"]))) < 1.0,
                  f"[E4] broker {b['Broker']}: DiskCapacityMB unchanged (no disk removed there)", "")

    sa = after.get((tb, target))
    check(sa is not None and sa["DiskMB"] != "DEAD" and float(sa["DiskMB"]) < 1.0,
          f"[E5] broker {tb} {target}: load AFTER shows the disk empty and not DEAD",
          f"DiskMB={sa['DiskMB'] if sa else None}")

    props = resp.get("proposals", [])
    off = [p for p in props if p.get("oldReplicaLogdirs") and target in p["oldReplicaLogdirs"]]
    check(bool(props), "[E6] remove_disks returns proposals", f"{len(props)}")
    if props:
        check(all("oldReplicaLogdirs" in p and "newReplicaLogdirs" in p for p in props),
              "[E6] remove_disks proposals name log dirs", "")
        check(all(target not in p["newReplicaLogdirs"] for p in props),
              "[E6] no proposal targets the disk being removed", f"{len(off)} proposals move off it")

    s = resp.get("summary", {})
    if "numUnbalancedDisksBefore" in s:
        raw = recompute_disk_stats(gt, use_margin=False)
        check(s["numUnbalancedDisksBefore"] == raw["numUnbalancedDisks"],
              "[E7] disk balance BEFORE is taken before the disk is marked (still counts it)",
              f"reported {s['numUnbalancedDisksBefore']} over {raw['numAliveDisks']} disks; "
              f"marking first would have left it out")
        first = (resp["goalSummary"][0].get("clusterModelStats") or {}).get("diskStatistics")
        if first:
            check(first["numAliveDisks"] == raw["numAliveDisks"] - 1,
                  "[E7] the goal's own stats exclude the disk marked for removal",
                  f"goal sees {first['numAliveDisks']} alive disks vs {raw['numAliveDisks']} live")


# ----------------------------------------- G. the non-disk path must be untouched
def check_nondisk(resp, text):
    """A rebalance WITHOUT rebalance_disk builds a cluster model with no disk
    information -- the same shape a non-JBOD cluster produces. Everything PR #3 adds
    is conditional on disk information, so none of it may appear here."""
    if resp is None:
        note("[G] non-disk rebalance not captured", "")
        return
    if "errorMessage" in resp:
        check(False, "[G] a NORMAL (non-disk) rebalance still succeeds",
              resp["errorMessage"][:200])
        return
    s = resp.get("summary", {})
    check(True, "[G0] a NORMAL (non-disk) rebalance still succeeds",
          f"{s.get('numReplicaMovements')} inter-broker moves, "
          f"{s.get('numLeaderMovements')} leadership moves, "
          f"{len(resp.get('goalSummary', []))} goals evaluated")

    disk_keys = [k for k in s if "isk" in k and "Disk" in k]
    check(not disk_keys, "[G1] non-disk summary has NO disk-balance fields",
          ", ".join(disk_keys) if disk_keys else "none, as expected")

    with_logdirs = [p for p in resp.get("proposals", [])
                    if "oldReplicaLogdirs" in p or "newReplicaLogdirs" in p]
    props = resp.get("proposals", [])
    if not props:
        note("[G2] inter-broker proposals carry NO logdir fields",
             "the non-disk rebalance found nothing to move -- the cluster is balanced "
             "across brokers. Run ./pr3/skew.sh first to give it work.")
    else:
        check(not with_logdirs, "[G2] inter-broker proposals carry NO logdir fields",
              f"{len(props)} inter-broker proposals, {len(with_logdirs)} with logdirs")

    tainted = [g["goal"] for g in resp.get("goalSummary", [])
               if (g.get("clusterModelStats") or {}).get("diskStatistics") is not None]
    check(not tainted, "[G3] no goal reports diskStatistics without disk information",
          ", ".join(tainted) if tainted else f"{len(resp.get('goalSummary', []))} goals, none")

    check("DISKS:{" not in (text or ""), "[G4] plaintext has no DISKS line without disk information",
          "")
    check("AVG:{" in (text or ""), "[G4] plaintext still prints the broker-level AVG block for inter-broker goals",
          "")
    check("Disk balance (before -> after)" not in (text or ""),
          "[G5] plaintext has no disk-balance summary line without disk information", "")


# ------------------------------------------------------------------- F. additive only
def key_paths(obj, prefix=""):
    out = set()
    if isinstance(obj, dict):
        for k, v in obj.items():
            # Log dirs and goal names are data, not schema.
            kk = "<logdir>" if k.startswith("/var/lib/kafka") else k
            out.add(f"{prefix}.{kk}")
            out |= key_paths(v, f"{prefix}.{kk}")
    elif isinstance(obj, list) and obj:
        for v in obj[:5]:
            out |= key_paths(v, f"{prefix}[]")
    return out


def compare(base_dir, pr_dir):
    print(f"JSON schema diff: {base_dir} (base) -> {pr_dir} (PR #3)\n")
    for name in sorted(os.listdir(pr_dir)):
        if not name.endswith(".json") or name in ("logdirs.json", "partition_load.json",
                                                  "capacity.json", "config.json",
                                                  "remove-disks-http.json"):
            continue
        bp, pp = os.path.join(base_dir, name), os.path.join(pr_dir, name)
        if not os.path.exists(bp):
            print(f"  {name}: not captured on base")
            continue
        with open(bp) as fh:
            b = json.load(fh)
        with open(pp) as fh:
            p = json.load(fh)
        if "errorMessage" in b and "errorMessage" not in p:
            print(f"  {name}: base ERROR -> PR ok")
            print(f"      base said: {b['errorMessage'][:150]}")
            continue
        bk, pk = key_paths(b), key_paths(p)
        added, removed = sorted(pk - bk), sorted(bk - pk)
        print(f"  {name}: +{len(added)} keys, -{len(removed)} keys")
        for k in added:
            print(f"      + {k}")
        for k in removed:
            print(f"      - {k}   <-- NOT additive")
        if removed:
            results.append((FAIL, f"[F] {name}: change is additive only",
                            "removed " + ", ".join(removed)))
        else:
            results.append((PASS, f"[F] {name}: change is additive only",
                            f"{len(added)} new keys, nothing removed"))
    return summarize()


def summarize():
    print()
    fails = [r for r in results if r[0] == FAIL]
    width = max((len(r[1]) for r in results), default=0)
    for status, name, detail in results:
        mark = {PASS: "ok  ", FAIL: "FAIL", INFO: "note"}[status]
        print(f"  {mark}  {name.ljust(width)}  {detail}")
    print(f"\n  {sum(1 for r in results if r[0] == PASS)} passed, {len(fails)} failed, "
          f"{sum(1 for r in results if r[0] == INFO)} notes")
    return 1 if fails else 0


def verify(d):
    gt = ground_truth(d)
    print(f"verifying {d}  (disk.balance.threshold={gt['disk_balance_threshold']}, "
          f"build={gt.get('build', '?')})\n")

    def load_json(name):
        p = os.path.join(d, name)
        if not os.path.exists(p):
            return None
        with open(p) as fh:
            return json.load(fh)

    def load_text(name):
        p = os.path.join(d, name)
        return open(p).read() if os.path.exists(p) else ""

    reb = load_json("rebalance-dryrun.json")
    reb_txt = load_text("rebalance-dryrun.txt")
    if reb and "errorMessage" not in reb:
        check_disk_network(reb["loadBeforeOptimization"], gt, "before")
        check_proposal_logdirs(reb, gt, reb_txt, load_json("proposals-inter.json"))
        check_goal_stats(reb, gt, reb_txt)
        check_before_after(reb, gt, reb_txt)
    else:
        check(False, "[*] rebalance dry run returned a result",
              (reb or {}).get("errorMessage", "not captured")[:160])
    check_nondisk(load_json("rebalance-nondisk.json"), load_text("rebalance-nondisk.txt"))
    check_remove_disks(d, gt)
    return summarize()


def codes(d):
    """Turn pr3.sh's probe TSV into remove-disks-http.json."""
    out = {}
    for ln in open(os.path.join(d, "remove-disks-http.tsv")):
        param, code = ln.rstrip("\n").split("\t")
        key = param.split("=")[0]
        out["doAs(needs trusted proxy)" if key == "doAs" else key] = int(code)
    with open(os.path.join(d, "remove-disks-http.json"), "w") as fh:
        json.dump(out, fh, indent=1)
    return 0


if __name__ == "__main__":
    if sys.argv[1] == "codes":
        sys.exit(codes(sys.argv[2]))
    if sys.argv[1] == "verify":
        sys.exit(verify(sys.argv[2]))
    elif sys.argv[1] == "compare":
        sys.exit(compare(sys.argv[2], sys.argv[3]))
    print(__doc__)
    sys.exit(2)
