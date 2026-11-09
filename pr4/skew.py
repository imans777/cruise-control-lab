#!/usr/bin/env python3
"""Build a cluster whose ONLY DiskUsageDistributionGoal fix is a replica SWAP between brokers 1 and 2.

  ./pr4/skew.py plan     sizes -> L, S and per-broker DISK capacities; writes pr4/capacity-pr4.json
  ./pr4/skew.py create   lab-pr4-a (RF1 on broker 1, L MB) and lab-pr4-b (RF1 on broker 2, S MB)
  ./pr4/skew.py verify   re-check every inequality against Cruise Control's own /load (exit 1 if not)
  ./pr4/skew.py status
  ./pr4/skew.py delete   delete both scratch topics

PR #4 changes exactly one thing: GoalUtils.eligibleReplicasForSwap returns nothing when
destination_broker_ids is set and either end of the swap is not listed. Swaps are the FALLBACK of
the resource distribution goals (only after every plain move failed), so a scenario must make every
plain move fail and leave one swap that works:

  broker 1  over the band          (it holds lab-pr4-a, L MB)
  broker 2  under the band         (it holds lab-pr4-b, S MB)
  broker 3  inside the band, holds no movable replica (so no swap can ever involve it)
  a -> 2 and a -> 3 OVERSHOOT the upper limit   -> no plain move fixes broker 1
  a <-> b lands brokers 1 and 2 inside the band -> the swap is the fix
with every inequality true by >= MARGIN MB. Requests exclude every other topic
(excluded_topics=^(?!lab-pr4-).*), so the a/b replicas are the only movable ones.

The lever is DECLARED CAPACITY (HARNESS: the band is a percentage of each broker's own capacity):
  avg   = total DISK / total capacity        (ResourceDistributionGoal.initGoalState)
  band  = avg x (1 +/- (disk.balance.threshold - 1) x 0.9) = avg x (1 +/- 0.09) at the repo's 1.10
The inequalities are invariant under scaling all capacities together, so broker 3's is fixed and
brokers 1 and 2 are searched. Cruise Control gives every replica its partition LEADER's size, so the
background is computed that way, not from each replica's own size (they differ by up to ~30 MB on
`hot`). The load generators must be STOPPED first: a `hot` replica swings 62 -> 129 MB in under a
minute while producing, which is the whole margin.
"""
import json
import os
import re
import subprocess
import sys

LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PD = os.path.join(LAB, "pr4")
CAP = os.path.join(PD, "capacity-pr4.json")
SKEW = os.path.join(PD, "runs", "skew.json")
A, B = "lab-pr4-a", "lab-pr4-b"
T = 0.1 * 0.9           # (disk.balance.threshold - 1) x BALANCE_MARGIN at the repo's 1.10
MARGIN = float(os.environ.get("MARGIN", "60"))
C3 = 40000.0            # MB; only the RATIOS between capacities matter
DISKS = ["/var/lib/kafka/d1", "/var/lib/kafka/d2", "/var/lib/kafka/d3", "/var/lib/kafka/d4"]


def k(tool, *args):
    return subprocess.run(["docker", "compose", "exec", "-T", "kafka1", f"/opt/kafka/bin/{tool}",
                           "--bootstrap-server", "kafka1:9092", *args], cwd=LAB, capture_output=True,
                          text=True, timeout=900, stdin=subprocess.DEVNULL).stdout


def background(exclude_scratch=True):
    """Per-broker DISK as Cruise Control will see it: every replica at its leader's size."""
    ld = json.loads([x for x in k("kafka-log-dirs.sh", "--describe").splitlines() if x.startswith("{")][-1])
    size = {}
    for b in ld["brokers"]:
        for d in b["logDirs"]:
            for p in d["partitions"]:
                if not p["isFuture"]:
                    size[(p["partition"], b["broker"])] = p["size"] / 1048576.0
    out = k("kafka-topics.sh", "--describe")
    per = {1: 0.0, 2: 0.0, 3: 0.0}
    for line in out.splitlines():
        m = re.search(r"Topic: (\S+)\s+Partition: (\d+)\s+Leader: (\d+)\s+Replicas: (\S+)", line)
        if not m:
            continue
        t, p, leader, reps = m.group(1), m.group(2), int(m.group(3)), [int(x) for x in m.group(4).split(",")]
        if exclude_scratch and t.startswith("lab-pr4-"):
            continue
        tp = f"{t}-{p}"
        ls = size.get((tp, leader), max([size.get((tp, r), 0.0) for r in reps] or [0.0]))
        for r in reps:
            per[r] += ls
    return per


def margins(Bk, L, S, C):
    U = {1: Bk[1] + L, 2: Bk[2] + S, 3: Bk[3]}
    avg = sum(U.values()) / sum(C.values())
    up = lambda b: (1 + T) * avg * C[b]
    lo = lambda b: (1 - T) * avg * C[b]
    return {
        "b1 over the band": U[1] - up(1),
        "b2 under the band": lo(2) - U[2],
        "b3 above lower": U[3] - lo(3),
        "b3 below upper": up(3) - U[3],
        "a->2 overshoots": U[2] + L - up(2),
        "a->3 overshoots": U[3] + L - up(3),
        "after swap b1 above lower": Bk[1] + S - lo(1),
        "after swap b1 below upper": up(1) - (Bk[1] + S),
        "after swap b2 above lower": Bk[2] + L - lo(2),
        "after swap b2 below upper": up(2) - (Bk[2] + L),
    }, avg


def plan():
    if subprocess.run("docker ps --format '{{.Names}}' | grep -q cclab-prod", shell=True).returncode == 0:
        sys.exit("  REFUSED: the load generators are running; freeze first (./stop-load.sh) -- sizes drift ~2x/min")
    Bk = background()
    print("  background (leader-sized, MB): " + "  ".join(f"b{b}={v:.0f}" for b, v in Bk.items()))
    best = None
    for L in range(300, 1001, 25):
        for S in range(50, 451, 25):
            if L - S < 2 * MARGIN:
                continue
            for c1 in range(200, 1601, 10):
                for c2 in range(200, 1601, 10):
                    C = {1: C3 * c1 / 1000.0, 2: C3 * c2 / 1000.0, 3: C3}
                    m, _ = margins(Bk, L, S, C)
                    mn = min(m.values())
                    if mn < MARGIN:
                        continue
                    score = (mn >= MARGIN, -(L + S), mn)
                    if best is None or score > best[0]:
                        best = (score, L, S, C, m)
            if best and best[1] == L:
                break          # the smallest S that works for this L
        if best:
            break              # the smallest L that works at all
    if not best:
        sys.exit(f"  no (L, S, capacities) satisfies every inequality by {MARGIN} MB")
    _, L, S, C, m = best
    print(f"  L={L} MB on broker 1, S={S} MB on broker 2; capacities b1={C[1]:.0f} b2={C[2]:.0f} b3={C[3]:.0f} MB")
    for name, v in m.items():
        print(f"    {name:28} {v:8.0f} MB")
    caps = {"brokerCapacities": []}
    for bid, c in [("-1", C3)] + [(str(b), C[b]) for b in (1, 2, 3)]:
        caps["brokerCapacities"].append({"brokerId": bid, "capacity": {
            "DISK": {d: str(int(c / 4)) for d in DISKS}, "CPU": {"num.cores": "2"}, "NW_IN": "100000", "NW_OUT": "200000"},
            "doc": "pr4/skew.py: tilted DISK so that broker 1 is over, 2 under, 3 inside the DiskUsageDistributionGoal band"})
    json.dump(caps, open(CAP, "w"), indent=1)
    os.makedirs(os.path.dirname(SKEW), exist_ok=True)
    json.dump({"L": L, "S": S, "C": C, "background": Bk, "margins": m}, open(SKEW, "w"), indent=1)
    print(f"  wrote {CAP} and {SKEW}")


def fill(topic, mb):
    out = subprocess.run(["docker", "compose", "exec", "-T", "kafka1", "/opt/kafka/bin/kafka-producer-perf-test.sh",
                          "--topic", topic, "--num-records", str(int(mb * 102.4)), "--record-size", "10240",
                          "--throughput", "-1", "--producer-props", "bootstrap.servers=kafka1:9092", "acks=1",
                          "compression.type=none"], cwd=LAB, capture_output=True, text=True, timeout=900)
    print("  " + (out.stdout.strip().splitlines() or ["?"])[-1][:150])


def create():
    s = json.load(open(SKEW))
    for t, b, mb in ((A, 1, s["L"]), (B, 2, s["S"])):
        print("  " + (k("kafka-topics.sh", "--create", "--topic", t, "--replica-assignment", str(b),
                        "--config", "retention.bytes=-1", "--config", "retention.ms=-1",
                        "--config", "segment.bytes=67108864").strip().splitlines() or ["?"])[-1])
        fill(t, mb)
    status()


def status():
    ld = json.loads([x for x in k("kafka-log-dirs.sh", "--describe", "--topic-list", f"{A},{B}").splitlines() if x.startswith("{")][-1])
    for b in ld["brokers"]:
        for d in b["logDirs"]:
            for p in d["partitions"]:
                print(f"  {p['partition']} on broker {b['broker']} {d['logDir']}: {p['size'] / 1048576:.0f} MB")


def verify():
    """Re-check every inequality with Cruise Control's OWN numbers (/load), which is what the goal uses."""
    import urllib.request
    d = json.load(urllib.request.urlopen("http://localhost:9090/kafkacruisecontrol/load?json=true", timeout=60))
    U = {b["Broker"]: b["DiskMB"] for b in d["brokers"]}
    C = {b["Broker"]: b["DiskCapacityMB"] for b in d["brokers"]}
    s = json.load(open(SKEW))
    # the scratch replicas' sizes in the model: from /partition_load would be exact; the planned sizes
    # are within a few MB of the written ones, and the margins absorb that.
    L, S = s["L"], s["S"]
    Bk = {1: U[1] - L, 2: U[2] - S, 3: U[3]}
    m, avg = margins(Bk, L, S, C)
    bad = {n: v for n, v in m.items() if v < 40}
    print("  model: " + "  ".join(f"b{b} {U[b]:.0f}MB/{C[b]:.0f}MB={100 * U[b] / C[b]:.2f}%" for b in (1, 2, 3)) + f"  avg {100 * avg:.2f}%")
    for name, v in m.items():
        print(f"    {name:28} {v:8.0f} MB{'   <-- under 40' if v < 40 else ''}")
    sys.exit(1 if bad else 0)


def delete():
    for t in (A, B):
        k("kafka-topics.sh", "--delete", "--topic", t)
    print("  deleted lab-pr4-a and lab-pr4-b")


if __name__ == "__main__":
    {"plan": plan, "create": create, "status": status, "verify": verify, "delete": delete}.get(
        (sys.argv[1:] or ["?"])[0], lambda: sys.exit(__doc__))()
