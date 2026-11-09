#!/usr/bin/env python3
"""Many topics, no data -- the scale the batching claim is about.

  ./pr25/topics.py create [N]   create N one-partition RF=2 `thr-NN` topics on
                                brokers 1 and 2 only   (default 48)
  ./pr25/topics.py seed         write a few records to each one, so Cruise Control
                                can sample them (without this they never become
                                valid partitions and the goal cannot see them)
  ./pr25/topics.py repin        put every thr-* back on brokers 1 and 2
  ./pr25/topics.py status       how many exist, and the replica count per broker
  ./pr25/topics.py delete       delete every thr-* topic

WHY. ReplicationThrottleHelper writes throttled-replica configs per TOPIC IN THE
PROPOSALS, so the batching win scales with the number of distinct topics one
execution touches -- and the `stacked` profile has three. These topics add topic
count and nothing else: one partition each, RF=2, no producer, no consumer, zero
bytes. The data that moves is still zero, which is deliberate: PR #25 changes the
CONFIG path, not the data path, so a scenario that also moved gigabytes would just
be slower to run and no more conclusive.

Placing every one of them on brokers 1 and 2 leaves broker 3 short of N replicas,
which puts the cluster far outside ReplicaDistributionGoal's band (mean x 1.10)
and makes the goal move about a third of them to broker 3 -- one topic per move.
Leadership alternates 1:2 / 2:1 so broker 1 does not also become the leader of
every one of them, which would be a second imbalance this scenario is not about.

THESE TOPICS MUST BE DELETED BEFORE ANY LAB RESET. `plan/placement.py verify`
(and therefore `at_start_layout`, `./status.sh` and `./topics.sh --no-prefill`)
knows only the profile's own topics, so a leftover thr-* reads as a cluster that
is not at the START layout. `./pr25/run.sh reset` deletes them first for that
reason.
"""
import json
import re
import subprocess
import sys

LAB = __file__.rsplit("/", 2)[0]
PREFIX = "thr-"


def k(*args, timeout=180):
    r = subprocess.run(["docker", "compose", "exec", "-T", "kafka1", f"/opt/kafka/bin/{args[0]}", *args[1:]],
                       cwd=LAB, capture_output=True, text=True, timeout=timeout)
    return r.stdout + r.stderr


def sh(script, timeout=900):
    """One docker exec, many kafka-topics.sh calls: the JVM start is ~1 s and the
    docker exec round trip is another, so looping inside the container halves it."""
    r = subprocess.run(["docker", "compose", "exec", "-T", "kafka1", "bash", "-c", script],
                       cwd=LAB, capture_output=True, text=True, timeout=timeout)
    return r.stdout + r.stderr


def existing():
    out = k("kafka-topics.sh", "--bootstrap-server", "kafka1:9092", "--list")
    return sorted(t for t in out.split() if t.startswith(PREFIX))


def counts():
    out = k("kafka-log-dirs.sh", "--describe", "--bootstrap-server", "kafka1:9092")
    line = next((l for l in out.splitlines() if l.startswith("{")), None)
    per = {1: 0, 2: 0, 3: 0}
    mine = {1: 0, 2: 0, 3: 0}
    if line:
        for b in json.loads(line)["brokers"]:
            for d in b["logDirs"]:
                for p in d["partitions"]:
                    if p.get("isFuture"):
                        continue
                    per[b["broker"]] = per.get(b["broker"], 0) + 1
                    if p["partition"].startswith(PREFIX):
                        mine[b["broker"]] = mine.get(b["broker"], 0) + 1
    return per, mine


def create(n):
    have = set(existing())
    want = [f"{PREFIX}{i:02d}" for i in range(n)]
    todo = [t for t in want if t not in have]
    if not todo:
        print(f"  all {n} topics already exist")
    else:
        print(f"  creating {len(todo)} topics ({len(have)} already there) ...")
        # leader alternates so brokers 1 and 2 share leadership
        cmds = []
        for t in todo:
            idx = int(t[len(PREFIX):])
            pin = ":".join(str(b) for b in assignment(idx))
            cmds.append(f"/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:9092 --create "
                        f"--topic {t} --replica-assignment {pin} "
                        f"--config retention.bytes=1048576 >/dev/null 2>&1")
        out = sh(" ; ".join(cmds))
        if out.strip():
            print("  " + out.strip()[:400])
    got = existing()
    per, mine = counts()
    print(f"  thr-* topics: {len(got)}")
    print(f"  replicas per broker: total {per}, of which thr-* {mine}")
    mean = sum(per.values()) / 3
    print(f"  ReplicaDistributionGoal: mean {mean:.1f}, band [{mean / 1.1:.1f}, {mean * 1.1:.1f}]"
          f" -- broker 3 at {per.get(3, 0)} is {'OUTSIDE (good)' if per.get(3, 0) < mean / 1.1 else 'inside (no moves)'}")
    return 0


def seed(records=5):
    """Write a handful of records to every thr-* topic.

    MEASURED, and the reason this function exists: with NO traffic at all these
    topics stay invalid in Cruise Control's model forever --
    `numValidPartitions` sat at 23 while `numTotalPartitions` climbed to 71 for
    four minutes. A partition is sampled from the BROKER's per-topic metrics, and
    Kafka does not create those metrics for a topic that has never seen a byte, so
    there is nothing for the metrics reporter to report and the analyzer never sees
    the replica. One write per topic creates the metric; Kafka's Meters keep
    reporting (decaying to zero) afterwards, so one shot is enough for every later
    window.

    The lab's own `idle` topic is the thing that makes this confusing: it is also
    zero-byte and IS valid, because it has existed since `./setup.sh` and was
    sampled while the cluster was being built.
    """
    got = existing()
    if not got:
        print("  no thr-* topics to seed")
        return 1
    print(f"  seeding {len(got)} topics with {records} records each ...")
    payload = " ; ".join(
        f"for i in $(seq 1 {records}); do echo x; done | "
        f"/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka1:9092 --topic {t} >/dev/null 2>&1"
        for t in got)
    sh(payload, timeout=1800)
    print("  seeded; Cruise Control needs about 2 minutes of windows to call them valid")
    return 0


def assignment(idx):
    """Brokers for thr-<idx>: leadership alternates so brokers 1 and 2 share it."""
    return [1, 2] if idx % 2 == 0 else [2, 1]


def repin():
    """Move every thr-* back onto brokers 1 and 2, in ONE reassignment.

    This is what makes the scenario repeatable: after an execution the goal has
    moved a third of them to broker 3, so the imbalance is gone and the other side
    of the A/B would have nothing to do. Deleting and recreating 48 topics costs
    three minutes; re-pinning them costs seconds, because they hold no data.
    """
    got = existing()
    if not got:
        print("  no thr-* topics to repin")
        return 1
    moves = [{"topic": t, "partition": 0, "replicas": assignment(int(t[len(PREFIX):])),
              "log_dirs": ["any", "any"]} for t in got]
    with open(f"{LAB}/reassign/thr-repin.json", "w") as f:
        json.dump({"version": 1, "partitions": moves}, f)
    subprocess.run(["docker", "compose", "cp", "reassign/thr-repin.json", "kafka1:/tmp/thr-repin.json"],
                   cwd=LAB, capture_output=True)
    out = k("kafka-reassign-partitions.sh", "--bootstrap-server", "kafka1:9092",
            "--reassignment-json-file", "/tmp/thr-repin.json", "--execute")
    print("  " + next((l for l in out.splitlines() if "Successfully started" in l or "Error" in l), "submitted")[:160])
    import time
    for _ in range(40):
        v = k("kafka-reassign-partitions.sh", "--bootstrap-server", "kafka1:9092",
              "--reassignment-json-file", "/tmp/thr-repin.json", "--verify")
        if "is completed" in v or "completed successfully" in v:
            print("  reassignment completed")
            break
        time.sleep(3)
    per, mine = counts()
    mean = sum(per.values()) / 3
    print(f"  replicas per broker: total {per}, of which thr-* {mine}")
    print(f"  ReplicaDistributionGoal: mean {mean:.1f}, band [{mean / 1.1:.1f}, {mean * 1.1:.1f}]"
          f" -- broker 3 at {per.get(3, 0)} is {'OUTSIDE (good)' if per.get(3, 0) < mean / 1.1 else 'inside (no moves)'}")
    return 0


def delete():
    got = existing()
    if not got:
        print("  no thr-* topics to delete")
        return 0
    print(f"  deleting {len(got)} topics ...")
    cmds = [f"/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:9092 --delete --topic {t} >/dev/null 2>&1"
            for t in got]
    sh(" ; ".join(cmds))
    left = existing()
    print(f"  left: {len(left)}" + (f"  {left[:5]}" if left else "  (clean)"))
    return 1 if left else 0


def main():
    args = sys.argv[1:]
    cmd = args[0] if args else "status"
    if cmd == "create":
        return create(int(args[1]) if len(args) > 1 else 48)
    if cmd == "seed":
        return seed(int(args[1]) if len(args) > 1 else 5)
    if cmd == "repin":
        return repin()
    if cmd == "delete":
        return delete()
    got = existing()
    per, mine = counts()
    print(f"  thr-* topics: {len(got)}")
    print(f"  replicas per broker: total {per}, of which thr-* {mine}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
