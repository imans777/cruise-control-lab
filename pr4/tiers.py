#!/usr/bin/env python3
"""PR #4, tiered brokers: a 1G broker next to 10G brokers, the hot topic on all three.

  ./pr4/tiers.py plan                     measure hot's network load in /load, write pr4/capacity-tiers.json
  ./pr4/tiers.py verify                   is broker 1 over its network capacity threshold in the model?
  ./pr4/tiers.py status                   where hot's replicas and leaders are, per tier
  ./pr4/tiers.py check <resp.json> [--dest 2,3]   apply a plan to the live placement and judge it

Broker 1 is the "1G" broker, brokers 2 and 3 are "10G" (10x its declared NW_IN / NW_OUT). Only ONE
broker can be 1G here: hot is RF2, so a hot partition needs two destination brokers to leave the 1G
tier completely. The lab moves ~4.4 MB/s, not gigabits, so the tiers are SCALED: the 1G broker's
capacity is set to the network load it carries right now (100% utilised = 125% of the 0.8 capacity
threshold), the way a hot topic saturates a real 1G NIC. DISK and CPU are identical on all brokers so
that only the network differs.

`check` answers two different questions, deliberately on separate lines:
  * PR #4's guarantee: no replica lands on a broker outside destination_broker_ids (a STRAY);
  * the stronger expectation "no hot replica is left on the 1G broker" -- which destination_broker_ids
    does not promise (it filters where a replica may go, never forces one to leave).
"""
import json
import subprocess
import sys
import urllib.request
from pathlib import Path

CC = "http://localhost:9090/kafkacruisecontrol"
PD = Path(__file__).resolve().parent
CAP = PD / "capacity-tiers.json"
LOW, HIGH = [1], [2, 3]
TOPIC = "hot"
THRESHOLD = 0.8                      # network.{in,out}bound.capacity.threshold in cc/cruisecontrol-lab.properties
DESIGNED_IN_KBS = 450 * 10240 / 1024  # load.sh: hot at 450 rec/s x 10 KiB


def k(*args):
    return subprocess.run(["docker", "compose", "exec", "-T", "kafka1", f"/opt/kafka/bin/{args[0]}",
                           "--bootstrap-server", "kafka1:9092", *args[1:]],
                          cwd=PD.parent, capture_output=True, text=True, check=True).stdout


def load():
    d = json.load(urllib.request.urlopen(f"{CC}/load?json=true", timeout=60))
    return {b["Broker"]: b for b in d["brokers"]}


def placement():
    """{partition: (replicas, leader)} for TOPIC, live from Kafka."""
    out = {}
    for line in k("kafka-topics.sh", "--describe", "--topic", TOPIC).splitlines():
        f = line.split()
        if "Partition:" in f:
            out[int(f[f.index("Partition:") + 1])] = ([int(x) for x in f[f.index("Replicas:") + 1].split(",")],
                                                      int(f[f.index("Leader:") + 1]))
    return out


def plan():
    L = load()
    total_in = sum(b["LeaderNwInRate"] for b in L.values())
    if total_in < 0.8 * DESIGNED_IN_KBS:
        sys.exit(f"  REFUSED: the model sees {total_in:.0f} KB/s of leader bytes-in, the producer sends "
                 f"{DESIGNED_IN_KBS:.0f}. The windows are still ramping up (or the load is stopped) -- wait and re-run.")
    b1 = L[LOW[0]]
    nin = b1["LeaderNwInRate"] + b1["FollowerNwInRate"]
    nout = b1["NwOutRate"]
    cap_in, cap_out = int(nin // 10 * 10), int(nout // 10 * 10)   # 100% utilised now
    disk = {f"/var/lib/kafka/d{i}": "10000" for i in range(1, 5)}

    def entry(bid, cin, cout, tier):
        return {"brokerId": str(bid), "capacity": {"DISK": disk, "CPU": {"num.cores": "2"},
                                                   "NW_IN": str(cin), "NW_OUT": str(cout)},
                "doc": f"pr4/tiers.py: {tier} tier (scaled; 1G = broker 1's own network load at plan time)"}
    # Every broker explicitly, not only via -1: modelcheck.sh asks /load with allow_capacity_estimation=false,
    # which refuses a broker whose capacity comes from the default entry.
    caps = ([entry(-1, cap_in * 10, cap_out * 10, "10G")] + [entry(b, cap_in, cap_out, "1G") for b in LOW]
            + [entry(b, cap_in * 10, cap_out * 10, "10G") for b in HIGH])
    CAP.write_text(json.dumps({"brokerCapacities": caps}, indent=1) + "\n")
    print(f"  measured on broker 1: NW_IN {nin:.0f} KB/s, NW_OUT {nout:.0f} KB/s (cluster leader bytes-in {total_in:.0f} KB/s)")
    print(f"  1G  (broker {','.join(map(str, LOW))}): NW_IN {cap_in} KB/s, NW_OUT {cap_out} KB/s")
    print(f"  10G (brokers {','.join(map(str, HIGH))}): NW_IN {cap_in * 10} KB/s, NW_OUT {cap_out * 10} KB/s")
    print(f"  wrote {CAP}")


def verify():
    """Cruise Control's own numbers: broker 1 over the capacity threshold on the network, 2 and 3 well under."""
    L, ok = load(), True
    for bid, b in sorted(L.items()):
        uin = (b["LeaderNwInRate"] + b["FollowerNwInRate"]) / b["NetworkInCapacity"]
        uout = b["NwOutRate"] / b["NetworkOutCapacity"]
        tier = "1G " if bid in LOW else "10G"
        want = (lambda u: u > THRESHOLD) if bid in LOW else (lambda u: u < THRESHOLD / 2)
        good = want(uin) or (bid in LOW and want(uout))
        if bid in HIGH:
            good = want(uin) and want(uout)
        ok &= good
        print(f"  b{bid} {tier} NW_IN {uin:6.1%}  NW_OUT {uout:6.1%}  of capacity   {'ok' if good else 'NOT AS DESIGNED'}")
    print(f"  (capacity threshold {THRESHOLD:.0%}: the 1G broker must be above it, the 10G brokers far below)")
    return 0 if ok else 1


def tier_counts(pl):
    reps = sum(1 for r, _ in pl.values() for b in r if b in LOW)
    leads = sum(1 for _, l in pl.values() if l in LOW)
    return reps, leads


def status():
    pl = placement()
    for p, (r, l) in sorted(pl.items()):
        print(f"  {TOPIC}-{p}  replicas {r}  leader {l}" + ("   <- on 1G" if any(b in LOW for b in r) else ""))
    reps, leads = tier_counts(pl)
    print(f"  {TOPIC} on the 1G broker: {reps} replica(s), {leads} leader(s)")


def check(path, dest):
    try:
        d = json.load(open(path))
    except Exception:
        print("  not JSON: " + open(path).read()[:300].replace("\n", " "))
        return 2
    if "proposals" not in d:
        print("  error: " + json.dumps(d)[:300])
        return 2
    before = placement()
    after = dict(before)
    strays, others, leader_onto_low = [], [], []
    for p in d["proposals"]:
        t, n = p["topicPartition"]["topic"], p["topicPartition"]["partition"]
        old, new = p["oldReplicas"], p["newReplicas"]
        added = [b for b in new if b not in old]
        bad = [b for b in added if dest and b not in dest]
        strays += [(f"{t}-{n}", b) for b in bad]
        kind = "LEADER" if set(old) == set(new) else "MOVE"
        if t != TOPIC:
            others.append(f"{t}-{n}")
        else:
            before[n] = (old, p.get("oldLeader", old[0]))
            after[n] = (new, new[0])
            if new[0] in LOW and p.get("oldLeader") not in LOW:
                leader_onto_low.append(f"{t}-{n}")
        print(f"  {kind:6} {t}-{n:<3} {old} -> {new}" + (f"   STRAY onto {bad}" if bad else ""))
    s = d["summary"]
    print(f"  {len(d['proposals'])} proposal(s): {s['numReplicaMovements']} replica moves ({s['dataToMoveMB']} MB), "
          f"{s['numLeaderMovements']} leadership moves")
    for g in d.get("goalSummary", []):
        print(f"    {g['goal']:40} {g['status']}")
    for when in ("loadBeforeOptimization", "loadAfterOptimization"):
        bs = d.get(when, {}).get("brokers", [])
        if bs:
            print(f"    {when[4:-12]:7} " + "  ".join(
                f"b{b['Broker']} in {(b['LeaderNwInRate'] + b['FollowerNwInRate']) / b['NetworkInCapacity']:.0%}"
                f" out {b['NwOutRate'] / b['NetworkOutCapacity']:.0%} r{b['Replicas']}" for b in bs))
    r0, l0 = tier_counts(before)
    r1, l1 = tier_counts(after)
    print(f"  {TOPIC} on the 1G broker: replicas {r0} -> {r1}, leaders {l0} -> {l1}")
    if others:
        print(f"  NOTE: {len(others)} proposal(s) touch topics other than {TOPIC}: {', '.join(others[:6])}")
    if leader_onto_low:
        print(f"  NOTE: leadership moved ONTO the 1G broker for {', '.join(leader_onto_low)} "
              f"(destination_broker_ids does not restrict leadership)")
    if dest:
        print(f"  PR #4 guarantee (no replica added outside {sorted(dest)}): "
              + ("HOLDS" if not strays else f"BROKEN -- {len(strays)} stray(s) {sorted(set(b for _, b in strays))}"))
    print(f"  expectation 'no {TOPIC} replica left on the 1G broker': "
          + ("MET" if r1 == 0 else f"NOT MET -- {r1} of {r0} still there"))
    return 1 if strays else 0


if __name__ == "__main__":
    a = sys.argv[1:]
    cmd = (a or ["?"])[0]
    if cmd == "check":
        ds = a[a.index("--dest") + 1] if "--dest" in a and a.index("--dest") + 1 < len(a) else ""
        sys.exit(check(a[1], set(int(x) for x in ds.split(",") if x)))
    fn = {"plan": plan, "verify": verify, "status": status}.get(cmd)
    if not fn:
        sys.exit(__doc__)
    sys.exit(fn() or 0)
