#!/usr/bin/env python3
"""Single source of truth for the lab's topic/replica/log-dir layout.

Everything else (topic creation, log-dir pinning, the expected per-disk table,
the live per-disk I/O report) is derived from the tables below, so there is one
place to edit when you want to play with a different scenario.

Model recap, which is what the goal under test actually sees (RF=2):
  NW_IN  = LEADER_BYTES_IN + REPLICATION_BYTES_IN
  NW_OUT = LEADER_BYTES_OUT + REPLICATION_BYTES_OUT,
           replicationBytesOut = leaderBytesIn * (replicas - 1)
  A follower's load is the leader's load with NW_OUT cleared
  (MonitorUtils.toFollowerMetricValues), because it still writes every
  produced byte to its own disk.
So with P = per-partition produce rate and G = consumer groups:
  leader   I/O = P + w * (G*P + P*(RF-1))
  follower I/O = P
"""
import json
import math
import os
import random
import sys

RECORD_SIZE = 10240          # bytes, matches load.sh / topics.sh
PREFILL_OVERSHOOT = 1.15     # produce 15% past the cap so retention trims to it
# Disks per broker, from $NDISKS (lib.sh sets it per profile: 4 for
# "indivisible", 3 otherwise). Everything below is written in terms of DISKS.
def _env_profile():
    """The active profile: $PROFILE, else the one setup.sh persisted in .env.

    Falling back to the "coexist" default when PROFILE is simply not exported is
    a trap this has paid for twice: `python3 plan/placement.py verify` run
    straight from the shell (rather than from a script that sourced lib.sh)
    checked the designed layout of the WRONG profile and reported "42 replicas
    are not on the intended log dir" against a cluster that was in fact exactly
    where it should be.
    """
    if os.environ.get("PROFILE"):
        return os.environ["PROFILE"]
    env = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), ".env")
    try:
        for ln in open(env):
            k, _, v = ln.strip().partition("=")
            if k == "PROFILE" and v:
                return v
    except OSError:
        pass
    return "coexist"


os.environ["PROFILE"] = _env_profile()
NDISKS = int(os.environ.get("NDISKS", "4" if os.environ["PROFILE"] in ("indivisible", "stacked") else "3"))
DISKS = tuple(f"d{i}" for i in range(1, NDISKS + 1))
BROKERS = (1, 2, 3)
LOGDIR_ROOT = "/var/lib/kafka"

# Which scenario to build. Override with PROFILE=hotspot in the environment.
#
#   coexist  (default) -- symmetric cluster designed so that BOTH
#            IntraBrokerDiskIORateDistributionGoal and
#            IntraBrokerDiskUsageDistributionGoal start out violated and both can
#            reach FIXED. See the comment on PROFILES["coexist"].
#   hotspot  -- the original single-purpose I/O hotspot: only the I/O goal can win.
#   indivisible -- 6 non-empty replicas per broker over 4 disks, so NEITHER band
#            can be satisfied by any placement. Shows what the goals do when the
#            target is unreachable. See the comment on PROFILES["indivisible"].
#   stacked  -- space and I/O pull in provably OPPOSITE directions: every
#            space-balanced layout piles all three hot LEADERS onto one disk,
#            and every I/O-balanced layout spreads them one per disk. The
#            clearest demonstration that the I/O goal does something the usage
#            goal cannot. See the comment on PROFILES["stacked"].
PROFILE = os.environ["PROFILE"]   # resolved by _env_profile() above

# Symmetric broker assignment for 6 partitions at RF=2: every broker ends up with
# exactly 2 leaders and 2 followers of every topic, so all three brokers have an
# identical replica multiset and therefore identical balance bands. The leader is
# the first broker listed.
SYMMETRIC_BROKERS = [[1, 2], [1, 3], [2, 3], [2, 1], [3, 1], [3, 2]]

PROFILES = {
    # ---------------------------------------------------------------- coexist
    # Goal: both goals violated at the start, both reachable.
    #
    # The trick is orthogonal topic classes, because the two goals fight when a
    # single replica dominates one dimension:
    #   fast  small + high I/O   -> moving it fixes I/O at almost no space cost
    #   bulk  big   + near-idle  -> moving it fixes space at almost no I/O cost
    #   mid   medium both        -> filler
    #   idle  empty, no traffic  -> exercises zero-load replicas
    #
    # Per broker (2 leaders + 2 followers of each topic):
    #   I/O   2(4096+1024) + 2(128+64) + 2(768+256) = 12672   avg 4224
    #   space 2(120+120)   + 2(600+600) + 2(280+280) = 4000   avg 1333
    # At disk.balance.threshold=1.3 the bands are +/-27%:
    #   I/O   [3083, 5365]      space [973, 1693]
    #
    # START (what this table builds):
    #   d1  2 fastL + 2 fastF + 2 midL   I/O 11776 OVER   space 1040 ok
    #   d2  2 bulkL + 2 bulkF            I/O   384 under  space 2400 OVER
    #   d3  2 midF  + 4 idle             I/O   512 under  space  560 under
    # so the I/O goal must act (d1) and the usage goal must act (d2/d3).
    #
    # A both-balanced TARGET exists, e.g.
    #   A {fastL, bulkF, bulkF}            I/O 4224  space 1320
    #   B {fastL, bulkL, bulkL}            I/O 4352  space 1320
    #   C {2 fastF, 2 midL, 2 midF, idle}  I/O 4096  space 1360
    # `placement.py solve` re-derives one by local search rather than trusting this.
    "coexist": {
        "topics": {
            "fast": dict(partitions=6, size_mb=120, rate_kbps=6144, groups=2),
            "bulk": dict(partitions=6, size_mb=600, rate_kbps=384,  groups=0),
            "mid":  dict(partitions=6, size_mb=280, rate_kbps=1536, groups=1),
            "idle": dict(partitions=6, size_mb=0,   rate_kbps=0,    groups=0),
        },
        # class -> starting disk, applied uniformly on every broker, which keeps
        # the three brokers symmetric.
        "start_disk": {
            ("fast", "L"): "d1", ("fast", "F"): "d1",
            ("mid",  "L"): "d1", ("mid",  "F"): "d3",
            ("bulk", "L"): "d2", ("bulk", "F"): "d2",
            ("idle", "L"): "d3", ("idle", "F"): "d3",
        },
    },
    # ---------------------------------------------------------------- hotspot
    # The original scenario: an I/O hotspot on broker 1 with space held even, so
    # only the I/O goal has work. Asymmetric on purpose, which is also why the
    # usage goal can never reach FIXED here -- broker 3's single hot leader
    # (~5.6k KB/s) consumes its whole I/O band, leaving no room for the big cold
    # replicas that disk needs to carry its share of space.
    "hotspot": {
        "topics": {
            "hot":   dict(partitions=6, size_mb=500,  rate_kbps=6144, groups=3),
            "warm":  dict(partitions=6, size_mb=250,  rate_kbps=3072, groups=1),
            "cold":  dict(partitions=6, size_mb=1000, rate_kbps=1536, groups=0),
            "empty": dict(partitions=3, size_mb=0,    rate_kbps=0,    groups=0),
        },
        "placement": {
            "hot": [
                [(1, "d1"), (2, "d1")], [(1, "d1"), (3, "d2")], [(1, "d1"), (2, "d2")],
                [(2, "d1"), (1, "d3")], [(3, "d1"), (1, "d3")], [(2, "d2"), (3, "d3")],
            ],
            "warm": [
                [(2, "d3"), (1, "d1")], [(3, "d2"), (1, "d1")], [(2, "d3"), (1, "d1")],
                [(3, "d2"), (1, "d1")], [(2, "d3"), (1, "d1")], [(3, "d3"), (1, "d1")],
            ],
            "cold": [
                [(1, "d2"), (2, "d1")], [(1, "d2"), (3, "d1")], [(1, "d2"), (2, "d2")],
                [(2, "d3"), (1, "d3")], [(3, "d2"), (1, "d3")], [(2, "d3"), (3, "d3")],
            ],
            "empty": [
                [(1, "d3"), (2, "d1")], [(1, "d3"), (3, "d2")], [(2, "d2"), (3, "d3")],
            ],
        },
    },
    # ------------------------------------------------------------ indivisible
    # Goal: a target that does NOT exist. Six equally sized non-empty replicas
    # per broker over FOUR disks (NDISKS=4). 6 does not divide by 4, so every
    # placement leaves some disk carrying 2 units where the mean is 1.5.
    #
    # `even` is one topic, 9 partitions at RF=2 -> 18 replicas -> exactly 6 per
    # broker, of which 3 are leaders and 3 followers. Equal retention.bytes makes
    # all six the same SIZE (size is role-independent); 3 consumer groups make
    # the I/O multiset {5P,5P,5P,P,P,P} with P the per-partition produce rate:
    #   leader I/O = (2 + groups) * P = 5P = 2560      follower I/O = P = 512
    #
    # Why 3 groups and not 1 or 2: with groups=1 the I/O multiset is
    # {3,3,3,1,1,1}, which splits as (3,3,3,1+1+1) -- perfectly balanced, so the
    # I/O goal would have a reachable target and the scenario would prove nothing.
    # groups=3 is the smallest value that makes BOTH dimensions infeasible, and it
    # makes both become feasible at the same threshold (1.375), which is what the
    # threshold sweep in `feasibility` demonstrates.
    #
    # At disk.balance.threshold=1.3 (band +/-27%), per broker:
    #   space  6 x 400 = 2400   avg 600    band [438, 762]
    #   I/O    3(2560) + 3(512) = 9216  avg 2304  band [1682, 2926]
    # Exhaustive enumeration of all 4^6 placements (see `feasibility`) gives:
    #   best achievable space violation  8.7%  at replica counts (2,2,1,1)
    #   best achievable I/O   violation  8.7%  at replica counts (1,1,1,3)
    # and those are DIFFERENT placements -- the space optimum costs 39.1% on I/O,
    # the I/O optimum costs 57.5% on space. So the two goals disagree about where
    # to go as well as both being unable to arrive, and priority order decides.
    #
    # START: all six `even` replicas on d1 (the worst case, 215% over on both
    # dimensions), with one `idle` replica on each of d1..d4 so every disk holds
    # something and zero-load replicas are exercised.
    "indivisible": {
        "topics": {
            # rate_kbps is the TOPIC total; per-partition P = 4608/9 = 512 KB/s
            "even": dict(partitions=9, size_mb=400, rate_kbps=4608, groups=3),
            "idle": dict(partitions=6, size_mb=0,   rate_kbps=0,    groups=0),
        },
        "placement": {
            # 9 partitions cycling (b, b+1) so each broker gets 3 leaders and
            # 3 followers; every one of them starts on d1.
            "even": [
                [(1, "d1"), (2, "d1")], [(2, "d1"), (3, "d1")], [(3, "d1"), (1, "d1")],
                [(1, "d1"), (3, "d1")], [(2, "d1"), (1, "d1")], [(3, "d1"), (2, "d1")],
                [(1, "d1"), (2, "d1")], [(2, "d1"), (3, "d1")], [(3, "d1"), (1, "d1")],
            ],
            # one per disk on every broker: b1 d1/d2/d3/d4, b2 d1/d2/d3/d4, b3 ditto
            "idle": [
                [(1, "d1"), (2, "d1")], [(1, "d2"), (3, "d1")], [(2, "d2"), (3, "d2")],
                [(2, "d3"), (1, "d3")], [(3, "d3"), (1, "d4")], [(3, "d4"), (2, "d4")],
            ],
        },
    },
    # ---------------------------------------------------------------- stacked
    # Goal: make the two goals want OPPOSITE things about leader placement, so
    # that "did the I/O goal actually help?" has a yes/no answer you can read
    # off a disk listing instead of a status string.
    #
    # The trick is to anti-correlate size and I/O, which needs two topics because
    # a leader and its follower always have the same SIZE:
    #   hot  small (100 MB) + hot (leader 2500 KB/s, follower 500) -- 9 partitions
    #        at RF=2 gives every broker 3 leaders and 3 followers
    #   big  large (900 MB) + NO traffic at all -- 3 partitions at RF=3 gives
    #        every broker exactly one replica of each, i.e. pure space ballast
    # Per broker: 3 big (2700 MB) + 6 hot (600 MB) = 3300 MB over 4 disks.
    #
    # Why this forces the result. There are only 3 big replicas for 4 disks, so
    # one disk gets no ballast; at threshold 1.4 the space band is [528, 1122]
    # and that disk can only clear the 528 floor by taking essentially ALL six
    # 100 MB hot replicas -- which puts all three hot leaders on it. Enumerating
    # every placement of a broker's 9 replicas over its 4 disks confirms there is
    # no way around it:
    #
    #   space-feasible placements: 24    hot leaders on one disk: ALWAYS 3
    #                                    -> I/O violated by 194%
    #   I/O-feasible placements: 1536    hot leaders on one disk: NEVER MORE THAN 1
    #                                    -> space violated by 43%
    #
    # So with the usage goal first the cluster MUST end up with three hot leaders
    # sharing a disk, and with the I/O goal first it MUST end up with them spread
    # one per disk. Run `./placement.py feasibility` to re-derive that rather than
    # trusting this comment, and ./bench.sh to execute and measure it.
    #
    # START: all three big replicas on d1, all six hot replicas on d2, idle on
    # d3/d4 -- so space is violated (d1 2700 vs band) AND I/O is violated
    # (d2 9000 vs avg 2250), giving both goals work to do.
    "stacked": {
        "topics": {
            # hot: per-partition P = 4500/9 = 500 KB/s; leader = (2+3)*P = 2500
            "hot":  dict(partitions=9, size_mb=60,  rate_kbps=4500, groups=3),
            # big: no producer at all (rate 0), so it is pure space with ~0 I/O.
            # Only the 9:1 size ratio to `hot` matters -- the forced-stacking
            # property is scale-invariant (verified by enumeration at 100/900,
            # 60/540, 50/450 and 40/360: identical counts), so these are sized
            # for the smallest footprint that keeps retention controllable.
            # 9.7 GB -> 5.8 GB of data.
            "big":  dict(partitions=3, size_mb=540, rate_kbps=0,    groups=0),
            "idle": dict(partitions=6, size_mb=0,   rate_kbps=0,    groups=0),
        },
        "placement": {
            # RF=3: every broker holds one replica of every partition. The leader
            # rotates so no broker is special. All start on d1.
            "big": [
                [(1, "d1"), (2, "d1"), (3, "d1")],
                [(2, "d1"), (3, "d1"), (1, "d1")],
                [(3, "d1"), (1, "d1"), (2, "d1")],
            ],
            # RF=2, 9 partitions cycling (b, b+1): 3 leaders + 3 followers per
            # broker, every one of them starting on d2.
            "hot": [
                [(1, "d2"), (2, "d2")], [(2, "d2"), (3, "d2")], [(3, "d2"), (1, "d2")],
                [(1, "d2"), (3, "d2")], [(2, "d2"), (1, "d2")], [(3, "d2"), (2, "d2")],
                [(1, "d2"), (2, "d2")], [(2, "d2"), (3, "d2")], [(3, "d2"), (1, "d2")],
            ],
            # two per broker on d3 and two on d4, so no disk starts truly empty
            "idle": [
                [(1, "d3"), (2, "d3")], [(1, "d3"), (3, "d3")], [(2, "d3"), (3, "d3")],
                [(2, "d4"), (1, "d4")], [(3, "d4"), (1, "d4")], [(3, "d4"), (2, "d4")],
            ],
        },
    },
}


TOPICS = PROFILES[PROFILE]["topics"]


def _build_placement(profile):
    """(topic -> per-partition [(broker, logdir), ...]) from the profile tables."""
    cfg = PROFILES[profile]
    out = {}
    for topic in cfg["topics"]:
        rows = []
        for replicas in SYMMETRIC_BROKERS:
            rows.append([(b, cfg["start_disk"][(topic, "L" if i == 0 else "F")])
                         for i, b in enumerate(replicas)])
        out[topic] = rows
    return out


PLACEMENT = PROFILES[PROFILE].get("placement") or _build_placement(PROFILE)


def logdir(d):
    return f"{LOGDIR_ROOT}/{d}"


def retention_bytes(topic):
    mb = TOPICS[topic]["size_mb"]
    return mb * 1024 * 1024 if mb else 64 * 1024 * 1024


def per_partition_rate(topic):
    t = TOPICS[topic]
    return t["rate_kbps"] / t["partitions"] if t["partitions"] else 0.0


def replica_io(topic, is_leader, rf, w=1.0):
    """Estimated disk I/O rate of one replica, KB/s -- GoalUtils.replicaDiskIORate."""
    p = per_partition_rate(topic)
    if not is_leader:
        return p
    return p + w * (TOPICS[topic]["groups"] * p + p * (rf - 1))


def expected_layout(w=1.0):
    """(broker, disk) -> dict(replicas=[...], space_mb, io_kbps)"""
    out = {(b, d): {"replicas": [], "space_mb": 0.0, "io_kbps": 0.0}
           for b in BROKERS for d in DISKS}
    for topic, parts in PLACEMENT.items():
        rf = len(parts[0])
        for pid, replicas in enumerate(parts):
            for idx, (broker, disk) in enumerate(replicas):
                is_leader = idx == 0
                cell = out[(broker, disk)]
                cell["replicas"].append(
                    f"{topic}-{pid}{'(L)' if is_leader else '(F)'}")
                cell["space_mb"] += TOPICS[topic]["size_mb"]
                cell["io_kbps"] += replica_io(topic, is_leader, rf, w)
    return out


def sanity_check():
    """Fail loudly if the tables above are inconsistent."""
    problems = []
    for topic, parts in PLACEMENT.items():
        if len(parts) != TOPICS[topic]["partitions"]:
            problems.append(
                f"{topic}: PLACEMENT has {len(parts)} partitions, "
                f"TOPICS says {TOPICS[topic]['partitions']}")
        rfs = {len(p) for p in parts}
        if len(rfs) != 1:
            problems.append(f"{topic}: inconsistent replication factors {rfs}")
        for pid, replicas in enumerate(parts):
            brokers = [b for b, _ in replicas]
            if len(set(brokers)) != len(brokers):
                problems.append(
                    f"{topic}-{pid}: same broker twice in {replicas}")
            for b, d in replicas:
                if b not in BROKERS or d not in DISKS:
                    problems.append(f"{topic}-{pid}: bad placement {(b, d)}")
    if problems:
        for p in problems:
            print(f"PLACEMENT ERROR: {p}", file=sys.stderr)
        sys.exit(1)


# --------------------------------------------------------------------------
# subcommands
# --------------------------------------------------------------------------
def cmd_topics():
    """One line per topic: name partitions retention_bytes replica-assignment"""
    for topic, parts in PLACEMENT.items():
        assignment = ",".join(":".join(str(b) for b, _ in replicas)
                              for replicas in parts)
        print(f"{topic} {len(parts)} {retention_bytes(topic)} {assignment}")


def cmd_reassign():
    """kafka-reassign-partitions.sh JSON that pins every replica to a log dir."""
    partitions = []
    for topic, parts in PLACEMENT.items():
        for pid, replicas in enumerate(parts):
            partitions.append({
                "topic": topic,
                "partition": pid,
                "replicas": [b for b, _ in replicas],
                "log_dirs": [logdir(d) for _, d in replicas],
            })
    print(json.dumps({"version": 1, "partitions": partitions}, indent=1))


def cmd_prefill():
    """One line per topic: name records throughput_records_per_sec (steady state)."""
    for topic, t in TOPICS.items():
        total_mb = t["size_mb"] * t["partitions"] * PREFILL_OVERSHOOT
        records = int(math.ceil(total_mb * 1024 * 1024 / RECORD_SIZE))
        steady = int(round(t["rate_kbps"] * 1024 / RECORD_SIZE))
        print(f"{topic} {records} {steady}")


def _render(layout, w, title):
    print(title)
    print(f"  (read weight w = {w}; I/O in KB/s, space in MB)")
    print(f"  balance band = avg x (1 +/- (disk.balance.threshold-1) x 0.9), "
          f"threshold={THRESHOLD}\n")
    for b in BROKERS:
        cells = [layout[(b, d)] for d in DISKS]
        ios = [c["io_kbps"] for c in cells]
        spaces = [c["space_mb"] for c in cells]
        avg_io = sum(ios) / len(ios)
        avg_sp = sum(spaces) / len(spaces)
        # Thresholds as the goals compute them: (threshold-1) * BALANCE_MARGIN(0.9)
        margin = (THRESHOLD - 1) * 0.9
        io_lo, io_hi = avg_io * (1 - margin), avg_io * (1 + margin)
        sp_lo, sp_hi = avg_sp * (1 - margin), avg_sp * (1 + margin)
        print(f"broker {b}:  I/O avg {avg_io:9.1f}  limits [{io_lo:9.1f}, {io_hi:9.1f}]"
              f"   space avg {avg_sp:7.1f}  limits [{sp_lo:7.1f}, {sp_hi:7.1f}]")
        for d, c in zip(DISKS, cells):
            io_flag = "OVER " if c["io_kbps"] > io_hi else ("under" if c["io_kbps"] < io_lo else "  ok ")
            sp_flag = "OVER " if c["space_mb"] > sp_hi else ("under" if c["space_mb"] < sp_lo else "  ok ")
            print(f"   {d}  I/O {c['io_kbps']:9.1f} {io_flag}  space {c['space_mb']:7.1f} {sp_flag}"
                  f"  n={len(c['replicas']):2d}  {' '.join(sorted(c['replicas']))}")
        print()


def cmd_expect(w):
    _render(expected_layout(w), w,
            "DESIGNED STARTING layout -- the engineered hotspot BEFORE any rebalance.\n"
            "  This is deliberately UNBALANCED on I/O: that is the problem the goal is\n"
            "  meant to find. It is a reference for ./diskio.sh, not a target state.")


def cmd_verify(logdirs_path):
    """Compare kafka-log-dirs.sh --describe output against PLACEMENT."""
    with open(logdirs_path) as fh:
        data = json.load(fh)
    actual = {}
    for broker in data["brokers"]:
        for ld in broker["logDirs"]:
            if ld.get("error"):
                print(f"log dir error on broker {broker['broker']} "
                      f"{ld['logDir']}: {ld['error']}", file=sys.stderr)
            for p in ld["partitions"]:
                if p.get("isFuture"):
                    continue
                actual[(p["partition"], broker["broker"])] = ld["logDir"]

    bad = 0
    for topic, parts in PLACEMENT.items():
        for pid, replicas in enumerate(parts):
            for b, d in replicas:
                key = (f"{topic}-{pid}", b)
                want, got = logdir(d), actual.get(key)
                if got != want:
                    print(f"MISMATCH {topic}-{pid} on broker {b}: "
                          f"want {want}, got {got}", file=sys.stderr)
                    bad += 1
    if bad:
        print(f"\n{bad} replica(s) are not on the intended log dir.", file=sys.stderr)
        sys.exit(1)
    print(f"placement OK: all {sum(len(p) * len(p[0]) for p in PLACEMENT.values())} "
          f"replicas are on their intended log dirs")


def cmd_solve(w=1.0, seed=7):
    """Prove the scenario before building it.

    Checks two things per broker:
      1. the STARTING layout violates BOTH the I/O band and the space band, so
         each goal has work to do (FIXED needs hasDiff && succeeded -- see
         GoalOptimizer: a goal that changes nothing reports NO-ACTION);
      2. there EXISTS an assignment of that broker's replicas to its disks that
         is inside BOTH bands, found by local search rather than asserted.
    If (2) fails the goals cannot both reach FIXED no matter how good they are.
    """
    rnd = random.Random(seed)
    margin = (THRESHOLD - 1) * 0.9
    layout = expected_layout(w)
    ok_overall = True

    # replicas per broker as (label, space_mb, io)
    per_broker = {b: [] for b in BROKERS}
    for topic, parts in PLACEMENT.items():
        rf = len(parts[0])
        for pid, replicas in enumerate(parts):
            for idx, (broker, _d) in enumerate(replicas):
                is_leader = idx == 0
                per_broker[broker].append(
                    (f"{topic}-{pid}{'L' if is_leader else 'F'}",
                     float(TOPICS[topic]["size_mb"]),
                     replica_io(topic, is_leader, rf, w)))

    def bands(items):
        tot_io = sum(i for _, _, i in items)
        tot_sp = sum(s for _, s, _ in items)
        a_io, a_sp = tot_io / len(DISKS), tot_sp / len(DISKS)
        return ((a_io * (1 - margin), a_io * (1 + margin)),
                (a_sp * max(0.0, 1 - margin), a_sp * (1 + margin)))

    def cost(assign, items, io_b, sp_b):
        c = 0.0
        for d in range(len(DISKS)):
            io = sum(items[k][2] for k in range(len(items)) if assign[k] == d)
            sp = sum(items[k][1] for k in range(len(items)) if assign[k] == d)
            c += max(0.0, io - io_b[1]) ** 2 + max(0.0, io_b[0] - io) ** 2
            c += (max(0.0, sp - sp_b[1]) ** 2 + max(0.0, sp_b[0] - sp) ** 2) * 100
        return c

    for b in BROKERS:
        items = per_broker[b]
        io_b, sp_b = bands(items)
        print(f"--- broker {b}: {len(items)} replicas  "
              f"I/O band [{io_b[0]:.0f}, {io_b[1]:.0f}]  space band [{sp_b[0]:.0f}, {sp_b[1]:.0f}]")

        # 1. does the START violate both dimensions?
        io_bad = [d for d in DISKS
                  if layout[(b, d)]["io_kbps"] > io_b[1] or layout[(b, d)]["io_kbps"] < io_b[0]]
        sp_bad = [d for d in DISKS
                  if layout[(b, d)]["space_mb"] > sp_b[1] or layout[(b, d)]["space_mb"] < sp_b[0]]
        print(f"    start: I/O out of band on {io_bad or 'nothing'}; space out of band on {sp_bad or 'nothing'}")
        if not io_bad:
            print("    WARNING: I/O goal will report NO-ACTION on this broker (nothing to fix)")
        if not sp_bad:
            print("    WARNING: usage goal will report NO-ACTION on this broker (nothing to fix)")

        # 2. is a both-balanced assignment reachable at all?
        best, best_c = None, float("inf")
        for _ in range(40):
            assign = [rnd.randrange(len(DISKS)) for _ in items]
            c = cost(assign, items, io_b, sp_b)
            improved = True
            while improved:
                improved = False
                for k in range(len(items)):
                    cur = assign[k]
                    for d in range(len(DISKS)):
                        if d == cur:
                            continue
                        assign[k] = d
                        nc = cost(assign, items, io_b, sp_b)
                        if nc < c - 1e-9:
                            c, cur, improved = nc, d, True
                        else:
                            assign[k] = cur
            if c < best_c:
                best, best_c = list(assign), c
        if best_c <= 1e-6:
            print("    FEASIBLE: found an assignment inside both bands:")
            for d in range(len(DISKS)):
                io = sum(items[k][2] for k in range(len(items)) if best[k] == d)
                sp = sum(items[k][1] for k in range(len(items)) if best[k] == d)
                names = [items[k][0] for k in range(len(items)) if best[k] == d]
                print(f"      {DISKS[d]}  I/O {io:8.0f}  space {sp:7.0f}  {' '.join(sorted(names))}")
        else:
            ok_overall = False
            print(f"    INFEASIBLE: best residual cost {best_c:.1f} -- both goals cannot be "
                  f"satisfied together on this broker")
        print()
    print("VERDICT:", "both goals are satisfiable on every broker"
          if ok_overall else "NOT satisfiable -- redesign needed")
    return 0 if ok_overall else 1


def cmd_leaders(describe_path):
    """Check the live leader of each partition against PLACEMENT.

    Reads `kafka-topics.sh --describe` text. Leadership matters as much as log-dir
    placement here: the hotspot exists only because broker 1 holds the hot
    LEADERS (a follower contributes NW_IN only). Any broker restart fails
    leadership over and it does not come back on its own until
    leader.imbalance.check.interval.seconds elapses, so a preferred-leader
    election is part of the setup.
    """
    want = {}
    for topic, parts in PLACEMENT.items():
        for pid, replicas in enumerate(parts):
            want[(topic, pid)] = replicas[0][0]

    got = {}
    with open(describe_path) as fh:
        for line in fh:
            line = line.strip()
            if not line.startswith("Topic:") or "Partition:" not in line:
                continue
            fields = line.replace("\t", " ").split()
            d = {}
            for i, f in enumerate(fields):
                if f.endswith(":") and i + 1 < len(fields):
                    d[f[:-1]] = fields[i + 1]
            if "Topic" in d and "Partition" in d and "Leader" in d:
                got[(d["Topic"], int(d["Partition"]))] = int(d["Leader"])

    bad = 0
    for key, leader in sorted(want.items()):
        actual = got.get(key)
        if actual != leader:
            print(f"WRONG LEADER {key[0]}-{key[1]}: want broker {leader}, got {actual}",
                  file=sys.stderr)
            bad += 1
    if bad:
        print(f"\n{bad} partition(s) have the wrong leader. Run ./elect.sh", file=sys.stderr)
        sys.exit(1)
    print(f"leadership OK: all {len(want)} partitions are led by the intended broker")


def cmd_diskio(logdirs_path, partload_path, w):
    """Live per-disk I/O, joining kafka-log-dirs with Cruise Control's /partition_load.

    /partition_load reports the LEADER's load per partition. A follower's load is
    the leader's with NW_OUT cleared, so a follower contributes only NW_IN --
    exactly what GoalUtils.replicaDiskIORate computes.
    """
    with open(logdirs_path) as fh:
        logdirs = json.load(fh)
    with open(partload_path) as fh:
        records = json.load(fh)["records"]

    load = {}
    for r in records:
        load[f"{r['topic']}-{r['partition']}"] = (
            r["leader"], float(r["networkInbound"]), float(r["networkOutbound"]),
            float(r["disk"]))

    layout = {(b, d): {"replicas": [], "space_mb": 0.0, "io_kbps": 0.0}
              for b in BROKERS for d in DISKS}
    unknown = []
    for broker in logdirs["brokers"]:
        b = broker["broker"]
        for ld in broker["logDirs"]:
            d = ld["logDir"].rsplit("/", 1)[-1]
            if (b, d) not in layout:
                continue
            for p in ld["partitions"]:
                if p.get("isFuture"):
                    continue
                tp = p["partition"]
                size_mb = p["size"] / (1024 * 1024)
                if tp not in load:
                    unknown.append(f"{tp}@{b}")
                    nw_in = nw_out = 0.0
                    is_leader = False
                else:
                    leader, nw_in, nw_out, _ = load[tp]
                    is_leader = leader == b
                io = nw_in + w * nw_out if is_leader else nw_in
                cell = layout[(b, d)]
                cell["replicas"].append(f"{tp}{'(L)' if is_leader else '(F)'}")
                cell["space_mb"] += size_mb
                cell["io_kbps"] += io

    _render(layout, w, "LIVE layout (kafka-log-dirs + Cruise Control /partition_load)")
    if unknown:
        print("note: no load sample for (counted as 0, normally internal topics): "
              + ", ".join(sorted(set(unknown))))


# Must match disk.balance.threshold in the overlay Cruise Control is running.
# Override together, e.g. DISK_BALANCE_THRESHOLD=1.4 ./diskio.sh
THRESHOLD = float(os.environ.get("DISK_BALANCE_THRESHOLD", "1.3"))

def cmd_footprint():
    """Disk this profile needs, in GB -- what setup.sh checks free space against.

    Logical size is sum(size_mb * partitions * rf). On disk it runs higher:
    retention.bytes is enforced at log.segment.bytes granularity, so each replica
    settles up to one segment above its cap, plus index/timeindex files. 1.35x
    covers both with room to spare, and a real execution needs a few GB more
    because it copies segments before deleting them.
    """
    logical = 0
    for topic, parts in PLACEMENT.items():
        rf = len(parts[0])
        logical += TOPICS[topic]["size_mb"] * len(parts) * rf
    on_disk = logical * 1.35 / 1024.0
    print(f"{on_disk + 4:.0f}")


def cmd_feasibility(w=1.0):
    """Exhaustively decide whether either band is reachable at all.

    cmd_solve() uses local search, which can only ever say "found one". For the
    indivisible profile we need the opposite claim -- that NO placement works --
    and that needs enumeration. With n replicas over len(DISKS) disks there are
    len(DISKS)**n placements, which is 4096 for 6 replicas over 4 disks, so the
    exhaustive answer is free.

    Prints, per broker: the best achievable violation for each dimension, the
    placement that achieves it, what that placement costs the OTHER dimension,
    and the threshold at which each dimension would first become satisfiable.
    """
    from itertools import product

    per_broker = {b: [] for b in BROKERS}
    for topic, parts in PLACEMENT.items():
        rf = len(parts[0])
        for pid, replicas in enumerate(parts):
            for idx, (broker, _d) in enumerate(replicas):
                is_leader = idx == 0
                per_broker[broker].append(
                    (f"{topic}-{pid}{'L' if is_leader else 'F'}",
                     float(TOPICS[topic]["size_mb"]),
                     replica_io(topic, is_leader, rf, w)))

    def worst(load, thr):
        """Largest relative distance outside the band; 0.0 means every disk is in."""
        a = sum(load) / len(load)
        lo, hi = a * (1 - (thr - 1) * 0.9), a * (1 + (thr - 1) * 0.9)
        out = 0.0
        for L in load:
            if hi > 0 and L > hi:
                out = max(out, (L - hi) / hi)
            elif lo > 0 and L < lo:
                out = max(out, (lo - L) / lo)
        return out

    def scan(items, thr):
        """(best space, best io, best compromise) over every placement."""
        n, d = len(items), len(DISKS)
        best = {"space": None, "io": None, "both": None}
        for asg in product(range(d), repeat=n):
            sp = [0.0] * d
            io = [0.0] * d
            cnt = [0] * d
            for (_nm, s, i), k in zip(items, asg):
                sp[k] += s
                io[k] += i
                cnt[k] += 1
            vs, vi = worst(sp, thr), worst(io, thr)
            rec = (vs, vi, tuple(cnt), tuple(sp), tuple(io))
            for key, rank in (("space", (vs, vi)), ("io", (vi, vs)),
                              ("both", (max(vs, vi), vs + vi))):
                if best[key] is None or rank < best[key][0]:
                    best[key] = (rank, rec)
        return {k: v[1] for k, v in best.items()}

    def first_feasible(items, dim):
        t = 1.0
        while t < 3.0:
            r = scan(items, round(t, 3))[dim]
            if (r[0] if dim == "space" else r[1]) <= 1e-12:
                return round(t, 3)
            t += 0.025
        return None

    print(f"FEASIBILITY of profile '{PROFILE}' at disk.balance.threshold={THRESHOLD}")
    print(f"  {len(DISKS)} disks per broker, read weight w={w}")
    print("  A dimension is INFEASIBLE when no placement of that broker's replicas")
    print("  puts every disk inside the band. The goal then cannot report FIXED --")
    print("  FIXED needs hasDiff && succeeded, and succeeded is false while any")
    print("  alive disk is out of band -- so VIOLATED is the correct, honest answer")
    print("  and the movement count is the only evidence of progress.")
    for b in BROKERS:
        items = per_broker[b]
        tot_sp = sum(s for _, s, _ in items)
        tot_io = sum(i for _, _, i in items)
        m = (THRESHOLD - 1) * 0.9
        a_sp, a_io = tot_sp / len(DISKS), tot_io / len(DISKS)
        print()
        print(f"broker {b}: {len(items)} replicas over {len(DISKS)} disks")
        print(f"  space total {tot_sp:8.0f} MB   avg {a_sp:8.0f}  "
              f"band [{a_sp * (1 - m):.0f}, {a_sp * (1 + m):.0f}]")
        print(f"  I/O   total {tot_io:8.0f} KB/s avg {a_io:8.0f}  "
              f"band [{a_io * (1 - m):.0f}, {a_io * (1 + m):.0f}]")
        r = scan(items, THRESHOLD)
        for tag, key in (("best for SPACE", "space"), ("best for I/O  ", "io"),
                         ("best COMPROMISE", "both")):
            vs, vi, cnt, sp, io = r[key]
            print(f"    {tag}: replicas/disk {cnt}  "
                  f"space viol {vs * 100:5.1f}%  I/O viol {vi * 100:5.1f}%")
        vs_best = r["space"][0]
        vi_best = r["io"][1]
        print(f"    => space {'INFEASIBLE' if vs_best > 1e-12 else 'feasible'}"
              f" (best {vs_best * 100:.1f}%), "
              f"I/O {'INFEASIBLE' if vi_best > 1e-12 else 'feasible'}"
              f" (best {vi_best * 100:.1f}%)")
        if b == BROKERS[0]:
            fs, fi = first_feasible(items, "space"), first_feasible(items, "io")
            print(f"    threshold at which it would become satisfiable: "
                  f"space {fs}, I/O {fi}  (currently {THRESHOLD})")


if __name__ == "__main__":
    sanity_check()
    args = sys.argv[1:]
    cmd = args[0] if args else "expect"
    if cmd == "topics":
        cmd_topics()
    elif cmd == "reassign":
        cmd_reassign()
    elif cmd == "prefill":
        cmd_prefill()
    elif cmd == "expect":
        cmd_expect(float(args[1]) if len(args) > 1 else 1.0)
    elif cmd == "verify":
        cmd_verify(args[1])
    elif cmd == "footprint":
        cmd_footprint()
    elif cmd == "feasibility":
        cmd_feasibility(float(args[1]) if len(args) > 1 else 1.0)
    elif cmd == "solve":
        sys.exit(cmd_solve(float(args[1]) if len(args) > 1 else 1.0))
    elif cmd == "leaders":
        cmd_leaders(args[1])
    elif cmd == "diskio":
        cmd_diskio(args[1], args[2], float(args[3]) if len(args) > 3 else 1.0)
    else:
        print(__doc__)
        print("usage: placement.py {topics|reassign|prefill|expect [w]|"
              "verify <logdirs.json>|leaders <describe.txt>|feasibility [w]|"
              "diskio <logdirs.json> <partition_load.json> [w]}",
              file=sys.stderr)
        sys.exit(2)
