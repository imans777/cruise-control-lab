#!/usr/bin/env python3
"""Force IntraBrokerDiskUsageDistributionGoal into a SUCCESSFUL swap, by declaring
per-disk capacities -- without moving a single byte on the cluster.

    python3 pr10/swapcapacity.py solve            # find capacities, show the margins
    python3 pr10/swapcapacity.py write <outfile>  # emit the capacity JSON

Why this is needed. Every run on the `stacked` profile's own layout accepted only
MOVES: the goal entered the swap phase (12 disks spun for the full 500 ms at
disk.balance.threshold=1.0) but no swap was ever acceptable, so
AbstractGoal#maybeSwapReplicaBetweenDisks -- the other half of PR #10 -- was
never exercised. A swap happens only in the narrow gap where the move phase has
already failed and a swap is still allowed, and both tests are on the same
quantity, the destination disk's headroom in MB:

    move of a big    rejected  <=>  C_Y*U - u_Y <  min(big)
    swap big <-> hot accepted  <=>  C_Y*U - u_Y >= max(big) - min(hot)

with U the band ceiling as a FRACTION of capacity. On this profile that gap is
about one `hot` replica wide (~64 MB), and the designed layout misses it.

The lever is that the goal's band is defined on utilization PERCENTAGE
(GoalUtils.diskUtilizationPercentage = utilization/capacity, and the band is the
broker's aggregate utilization/capacity), while isChangeViolatingLimit compares
absolute MB against `capacity * threshold - utilization`. So the declared
capacity of each disk sets its headroom independently of how many bytes are on
it -- and disks come only from the capacity file (Broker.java), never from Kafka.
A capacity edit plus one Cruise Control restart therefore reaches the state that
would otherwise need gigabytes of alterReplicaLogDirs traffic and a run-in with
the Kafka 3.7.2 stuck-future bug. Heterogeneous disk sizes are also an ordinary
JBOD reality, so this is not a contrived cluster, just a stated one.

Conditions solved for, per broker (m = safety margin in MB):
  1. the disk holding the `big` replicas is ABOVE the band  -- it must be balanced
  2. the disk holding the `hot` replicas is BELOW the band   -- it is the partner
  3. the partner's headroom lands in the gap above, with margin m at both ends
  4. no OTHER disk has room for a big either, or the move phase succeeds and the
     swap phase is never reached
  5. every disk stays under disk.capacity.threshold, or IntraBrokerDiskCapacityGoal
     fails the request before the usage goal runs
"""
import json
import random
import subprocess
import sys

THR = 1.4
MARGIN_FACTOR = 0.9          # BALANCE_MARGIN in IntraBrokerDiskUsageDistributionGoal
CAP_THRESHOLD = 0.8          # disk.capacity.threshold
EXCLUDED = ("__consumer_offsets", "__CruiseControlMetrics")


def cluster():
    out = subprocess.run(
        ["docker", "compose", "exec", "-T", "kafka1", "/opt/kafka/bin/kafka-log-dirs.sh",
         "--bootstrap-server", "kafka1:9092", "--describe"],
        capture_output=True, text=True, stdin=subprocess.DEVNULL).stdout.strip().splitlines()
    d = json.loads(out[-1])
    brokers, dead = {}, []
    for b in d["brokers"]:
        disks = {}
        for ld in b["logDirs"]:
            # A log dir Kafka has marked failed (./faildisk.sh) reports an error and no
            # replicas, and Cruise Control renders it as DEAD with 0/0 in the load table.
            # It must be left out of BOTH sides of the band: GoalUtils.average-
            # DiskUtilizationPercentage sums only disks where isAlive(), and
            # rebalanceForBroker skips the rest. Counting its capacity here would solve
            # the split against a band the goal does not use, and the swap window -- 46 MB
            # wide -- would be missed silently on that broker.
            if ld.get("error"):
                dead.append((b["broker"], ld["logDir"]))
                continue
            mb = sum(p["size"] for p in ld["partitions"]) / 1048576
            topics = {p["partition"].rpartition("-")[0] for p in ld["partitions"]}
            disks[ld["logDir"]] = {"mb": mb, "topics": topics}
        brokers[b["broker"]] = disks
    if dead:
        print("  ignoring failed log dirs (Cruise Control sees them as DEAD): "
              + ", ".join(f"b{b}{ld[-3:]}" for b, ld in dead))
    sizes = {}
    for b in d["brokers"]:
        for ld in b["logDirs"]:
            for p in ld["partitions"]:
                sizes.setdefault(p["partition"].rpartition("-")[0], []).append(p["size"] / 1048576)
    return brokers, sizes


def band(caps, disks):
    total_u = sum(v["mb"] for v in disks.values())
    avg = total_u / sum(caps.values())
    return avg * (1 - (THR - 1) * MARGIN_FACTOR), avg * (1 + (THR - 1) * MARGIN_FACTOR)


def solve_broker(disks, total_cap, target_headroom):
    """Capacities that put the partner disk's headroom at `target_headroom` MB.

    Derivation. The band ceiling as a fraction of capacity is U = 1.36 * A / S,
    where A is the broker's used MB and S its TOTAL declared capacity -- so S is
    held at whatever the broker already declares and only the SPLIT changes. For
    every disk except the one holding the `big` replicas, pick the capacity that
    gives it exactly the target headroom:

        C_d = (T + u_d) / U

    and give the remainder to the big disk. That disk is then above the band
    whenever T > 0.12 * A, which 525 MB satisfies with room to spare here:

        u_X / C_X > U  <=>  A + 3T > 1.36 A  <=>  3T > 0.36 A

    Headrooms are invariant in S (U scales as 1/S and C as S), so S is free and
    is kept at the current value purely so the broker's total capacity -- and
    every percentage the response prints -- stays comparable with other runs.
    """
    A = sum(v["mb"] for v in disks.values())
    xdisk = max(disks, key=lambda d: disks[d]["mb"])
    u = 1.36 * A / total_cap
    caps = {}
    for d, v in disks.items():
        if d != xdisk:
            caps[d] = int(round((target_headroom + v["mb"]) / u, -2))  # round to 100 MB
    caps[xdisk] = int(total_cap - sum(caps.values()))
    return caps, xdisk


def check(caps, disks, big_lo, big_hi, hot_lo, hot_hi, xdisk, ydisk):
    """Margin in MB on each condition; all must be positive for the scenario to hold."""
    lo, up = band(caps, disks)
    out = {}
    for d, v in disks.items():
        pct, head = v["mb"] / caps[d], caps[d] * up - v["mb"]
        if d == xdisk:
            out[f"{d[-2:]} above the band"] = (pct - up) * caps[d]
            out[f"{d[-2:]} under capacity limit"] = CAP_THRESHOLD * caps[d] - v["mb"]
        else:
            out[f"{d[-2:]} below the band"] = (lo - pct) * caps[d]
            out[f"{d[-2:]} refuses a big move"] = big_lo - head
            if d == ydisk:
                out[f"{d[-2:]} accepts the big<->hot swap"] = head - (big_hi - hot_lo)
    return out


def main(cmd, outfile=None):
    brokers, sizes = cluster()
    big_lo, big_hi = min(sizes["big"]), max(sizes["big"])
    hot_lo, hot_hi = min(sizes["hot"]), max(sizes["hot"])
    per_disk_cap = json.load(open("cc/capacity-jbod.json"))["brokerCapacities"][0]["capacity"]["DISK"]
    target = (big_hi - hot_lo + big_lo) / 2                  # the middle of the window
    print(f"big {big_lo:.1f}-{big_hi:.1f} MB   hot {hot_lo:.1f}-{hot_hi:.1f} MB   "
          f"disk.balance.threshold={THR}")
    print(f"swap window on the partner disk: headroom in [{big_hi - hot_lo:.1f}, {big_lo:.1f}) MB; "
          f"aiming at {target:.1f}")
    print("total declared capacity per broker kept at what the lab's own file declares for "
          "its ALIVE disks; only the split changes\n")
    caps, worst = {}, 1e9
    for b, disks in sorted(brokers.items()):
        # Budget = what the lab's uniform file declares for this broker's alive disks, so
        # a broker with a failed disk gets a smaller budget rather than a phantom one.
        budget = sum(int(per_disk_cap[d]) for d in disks)
        c, xdisk = solve_broker(disks, budget, target)
        ydisk = max((d for d in disks if "hot" in disks[d]["topics"]), key=lambda d: disks[d]["mb"])
        caps[b] = c
        lo, up = band(c, disks)
        print(f"  broker {b}: band [{lo * 100:.3f}%, {up * 100:.3f}%] of each disk's capacity")
        for d in sorted(disks):
            pct = disks[d]["mb"] / c[d]
            role = ("BIG   -- over the band, the disk to be balanced" if d == xdisk else
                    "HOT   -- under the band, the swap partner" if d == ydisk else
                    "empty -- under the band, nothing to swap with")
            where = "^^" if pct > up else ("vv" if pct < lo else "  ")
            print(f"    {d[-2:]}  {disks[d]['mb']:7.1f} MB / cap {c[d]:6d} = {pct * 100:6.3f}% {where}"
                  f"  headroom {c[d] * up - disks[d]['mb']:7.1f}  {role}")
        for name, m in check(c, disks, big_lo, big_hi, hot_lo, hot_hi, xdisk, ydisk).items():
            worst = min(worst, m)
            if m <= 0:
                print(f"    FAILS: {name} by {m:.1f} MB")
    print(f"\n  worst margin across every condition and broker: {worst:.1f} MB"
          + ("   (the cluster must stay frozen: ./stop-load.sh)" if worst > 0 else "   SCENARIO DOES NOT HOLD"))
    if cmd == "write":
        entries = []
        doc = ("PR #10 swap scenario. The per-disk capacities are NOT the real disk sizes: "
               "they are chosen so that IntraBrokerDiskUsageDistributionGoal reaches a "
               "SUCCESSFUL swap, which the lab's own layout never does. The goal's band is "
               "defined on utilization/capacity (GoalUtils.diskUtilizationPercentage) while "
               "isChangeViolatingLimit compares MB against capacity*threshold - utilization, "
               "so the declared capacity sets each disk's headroom independently of its bytes. "
               "Every disk except the one holding `big` gets ~525 MB of headroom, which is "
               "inside the window where a big replica is too large to MOVE but a big<->hot "
               "SWAP still fits. Each broker's TOTAL stays 40000 MB; only the split changes. "
               "Regenerate with: python3 pr10/swapcapacity.py write pr10/capacity-swap.json "
               "(after ./stop-load.sh -- the window is sized from live replica sizes).")
        for b, cc in sorted(caps.items()):
            entries.append({"brokerId": str(b), "capacity": {
                "DISK": {d: str(v) for d, v in sorted(cc.items())},
                "CPU": {"num.cores": "2"}, "NW_IN": "100000", "NW_OUT": "200000"},
                "doc": f"Broker {b}. " + doc})
        # The -1 default must stay: LoadMonitor.clusterCapacity() resolves with
        # allowCapacityEstimation=false, so a broker missing from this file fails
        # the request outright (HARNESS.md).
        anyb = caps[min(caps)]
        entries.insert(0, {"brokerId": "-1", "capacity": {
            "DISK": {d: str(v) for d, v in sorted(anyb.items())},
            "CPU": {"num.cores": "2"}, "NW_IN": "100000", "NW_OUT": "200000"},
            "doc": "Unused default; kept because a missing broker is a hard failure. " + doc})
        json.dump({"brokerCapacities": entries}, open(outfile, "w"), indent=2)
        print(f"\nwrote {outfile}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1] if len(sys.argv) > 1 else "solve", *sys.argv[2:]))
