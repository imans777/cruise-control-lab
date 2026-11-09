#!/usr/bin/env python3
"""Can IntraBrokerDiskUsageDistributionGoal actually succeed on each broker?

    pr1/bands.py                          report every broker against its band
    pr1/bands.py --capacity <file>        use a candidate capacity file instead of the live one
    pr1/bands.py --sweep 3 d4 200 2000 50 find capacities for one disk that make that broker stuck

The goal's own arithmetic, from GoalUtils and IntraBrokerDiskUsageDistributionGoal:

    avg_broker = sum(util of alive disks) / sum(capacity of alive disks)
    band       = avg_broker * (1 +/- (disk.balance.threshold - 1) * 0.9)
    a disk is OK iff  lo <= disk.util / disk.capacity <= hi

Two consequences make this solvable rather than guessable. `avg_broker` depends only
on the broker's TOTAL utilization and TOTAL declared capacity, and an intra-broker
move changes neither -- so the band is a CONSTANT for the broker, and each disk's
admissible size window is `[lo * capacity_i, hi * capacity_i]`, also constant. The
question "can this broker ever reach FIXED?" is therefore a packing problem with
fixed windows, and it can be answered exactly instead of by trying a rebalance and
seeing what happens.

Replicas of topics matching `topics.excluded.from.partition.movement` cannot be
moved, so they are pinned where they are; the rest are free. A 0-byte replica is
free and weightless, so it is left out of the search.

Exhaustive DFS with upper-bound pruning: if it finishes the tree, INFEASIBLE is a
proof, not a failure to find. The node cap is reported separately for that reason.
"""
import argparse
import json
import os
import re
import sys

LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MERGED = os.path.join(LAB, "cc", "cruisecontrol-lab.properties")
NODE_CAP = 20_000_000


def prop(key, default=None):
    """Last definition wins, exactly as java.util.Properties reads the merged file."""
    val = default
    try:
        with open(MERGED) as fh:
            for line in fh:
                line = line.strip()
                if line.startswith(key + "="):
                    val = line.split("=", 1)[1].strip()
    except OSError:
        pass
    return val


def load_capacity(path):
    caps = {}
    doc = json.load(open(path))
    for entry in doc["brokerCapacities"]:
        bid = int(entry["brokerId"])
        caps[bid] = {ld: float(v) for ld, v in entry["capacity"]["DISK"].items()}
    return caps


def load_placement(path):
    """-> {broker: {logdir: [(partition, size_mb), ...]}}"""
    out = {}
    doc = json.load(open(path))
    for b in doc["brokers"]:
        dirs = {}
        for ld in b["logDirs"]:
            if ld.get("error"):
                continue
            dirs[ld["logDir"]] = [(p["partition"], p["size"] / 1048576.0)
                                  for p in ld["partitions"] if not p.get("isFuture")]
        out[b["broker"]] = dirs
    return out


def feasible(windows, pinned, free):
    """windows: [(name, lo, hi)]; pinned: {name: mb}; free: [mb] descending.
    -> (True, layout) | (False, best_shortfall) | (None, nodes) if the cap was hit."""
    names = [w[0] for w in windows]
    los = [w[1] for w in windows]
    his = [w[2] for w in windows]
    start = [pinned.get(n, 0.0) for n in names]
    n = len(names)
    best = [float("inf")]
    nodes = [0]
    assign = [None] * len(free)
    result = []

    # Remaining free weight after index i, to prune when no disk can still be filled.
    suffix = [0.0] * (len(free) + 1)
    for i in range(len(free) - 1, -1, -1):
        suffix[i] = suffix[i + 1] + free[i]

    def shortfall(totals):
        return max((los[i] - totals[i] for i in range(n) if totals[i] < los[i]), default=0.0)

    def dfs(i, totals):
        nodes[0] += 1
        if nodes[0] > NODE_CAP:
            return "capped"
        if i == len(free):
            s = shortfall(totals)
            if s == 0:
                result.append(list(totals))
                return True
            best[0] = min(best[0], s)
            return False
        # If even all the remaining weight cannot lift every short disk, give up early.
        need = sum(max(0.0, los[j] - totals[j]) for j in range(n))
        if need > suffix[i] + 1e-9:
            best[0] = min(best[0], shortfall(totals))
            return False
        seen = set()
        for j in range(n):
            if totals[j] + free[i] > his[j] + 1e-9:
                continue
            key = round(totals[j], 3)
            if key in seen:        # identical partial states -> same subtree
                continue
            seen.add(key)
            totals[j] += free[i]
            got = dfs(i + 1, totals)
            totals[j] -= free[i]
            if got is True:
                assign[i] = j
                return True
            if got == "capped":
                return "capped"
        return False

    got = dfs(0, list(start))
    if got == "capped":
        return None, nodes[0]
    if got is True:
        return True, dict(zip(names, [round(x, 1) for x in result[0]]))
    return False, best[0]


def report(caps, placement, thr, excluded, brokers=None, quiet=False):
    margin = (thr - 1) * 0.9
    verdicts = {}
    for bid in sorted(placement):
        if brokers and bid not in brokers:
            continue
        dirs = placement[bid]
        cap = caps.get(bid) or caps.get(-1)
        alive = [ld for ld in dirs if ld in cap]
        total_u = sum(mb for ld in alive for _, mb in dirs[ld])
        total_c = sum(cap[ld] for ld in alive)
        avg = total_u / total_c if total_c else 0.0
        lo, hi = avg * (1 - margin), avg * (1 + margin)

        windows, pinned, free = [], {}, []
        for ld in sorted(alive):
            windows.append((ld, lo * cap[ld], hi * cap[ld]))
            for name, mb in dirs[ld]:
                topic = name.rsplit("-", 1)[0]
                if excluded and excluded.fullmatch(topic):
                    pinned[ld] = pinned.get(ld, 0.0) + mb
                elif mb > 0.05:
                    free.append(mb)
        free.sort(reverse=True)

        ok, detail = feasible(windows, pinned, free)
        verdicts[bid] = ok
        if quiet:
            continue
        print("  broker %d   %.0f MB over %.0f MB declared  ->  avg %.3f%%   band [%.3f%%, %.3f%%]"
              % (bid, total_u, total_c, avg * 100, lo * 100, hi * 100))
        for ld in sorted(alive):
            now = sum(mb for _, mb in dirs[ld])
            w_lo, w_hi = lo * cap[ld], hi * cap[ld]
            state = "ok" if w_lo - 1e-9 <= now <= w_hi + 1e-9 else ("UNDER" if now < w_lo else "OVER")
            print("    %-22s cap %7.0f   window [%7.1f, %7.1f] MB   now %7.1f  %s"
                  % (ld, cap[ld], w_lo, w_hi, now, state))
        pin_txt = ", ".join("%s:%.0f MB" % (k.rsplit("/", 1)[-1], v) for k, v in sorted(pinned.items()))
        print("    pinned by topics.excluded.from.partition.movement: %s" % (pin_txt or "none"))
        print("    free replicas: %s" % ", ".join("%.0f" % x for x in free))
        if ok is True:
            print("    -> FEASIBLE: e.g. %s" % detail)
        elif ok is False:
            print("    -> INFEASIBLE (exhaustive): no layout fits; closest miss leaves a disk "
                  "%.1f MB below its floor" % detail)
        else:
            print("    -> UNDECIDED: search cap hit after %d nodes" % detail)
        print()
    return verdicts


def main(argv):
    ap = argparse.ArgumentParser()
    ap.add_argument("--capacity", default=None)
    ap.add_argument("--placement", default=os.path.join(LAB, "reassign", "logdirs.json"))
    ap.add_argument("--threshold", type=float, default=None)
    ap.add_argument("--sweep", nargs=5, metavar=("BROKER", "DISK", "LO", "HI", "STEP"),
                    help="try capacities for one disk and report which make that broker stuck")
    args = ap.parse_args(argv)

    cap_path = args.capacity or prop("capacity.config.file")
    thr = args.threshold if args.threshold is not None else float(prop("disk.balance.threshold", "1.1"))
    excl = prop("topics.excluded.from.partition.movement")
    excluded = re.compile(excl) if excl else None
    caps = load_capacity(cap_path)
    placement = load_placement(args.placement)

    print("  capacity file: %s" % cap_path)
    print("  disk.balance.threshold=%s  ->  band = avg * (1 +/- %.2f)   excluded topics: %s"
          % (thr, (thr - 1) * 0.9, excl or "none"))
    print()

    if args.sweep:
        bid, disk, lo, hi, step = int(args.sweep[0]), args.sweep[1], float(args.sweep[2]), \
            float(args.sweep[3]), float(args.sweep[4])
        key = [ld for ld in caps[bid] if ld.endswith("/" + disk)][0]
        print("  sweeping broker %d %s from %.0f to %.0f MB" % (bid, key, lo, hi))
        value = lo
        while value <= hi:
            caps[bid][key] = value
            got = report(caps, placement, thr, excluded, brokers={bid}, quiet=True)
            print("    cap %7.0f MB  ->  %s" % (value, {True: "feasible", False: "STUCK",
                                                        None: "undecided"}[got[bid]]))
            value += step
        return 0

    verdicts = report(caps, placement, thr, excluded)
    stuck = [b for b, v in verdicts.items() if v is False]
    print("  brokers that can never reach FIXED: %s" % (stuck or "none"))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
