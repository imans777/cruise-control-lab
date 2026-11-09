#!/usr/bin/env python3
"""An UNRELATED partition reassignment, frozen in flight -- someone else's move.

  ./pr15/external.py start <state-file>   add a 3rd replica to a `hot` partition the
                                          state file does NOT name, and freeze it
  ./pr15/external.py status
  ./pr15/external.py stop                 cancel it and delete exactly what start set

Scenario 4c needs Kafka to report a reassignment that is not part of the persisted
execution while PR #15 recovers it with resume=true: RecoveryPlan.reasonToNotResume
must then refuse to resume ("there are ongoing partition reassignments that are not
part of the execution"). A new replica is throttled only if it is listed in
follower.replication.throttled.replicas AND the follower rate applies, and a quota of 0
is a hard stop (HARNESS.md, measured with pr17/zeroquota.py) -- so the move stays in
flight for as long as the configs stay.

Note what that means for the recovery's cleanup: it deletes the rate KEY on every
broker its own proposals name, so if the frozen move's destination is one of them the
freeze is lifted as collateral and the external move completes. That is an
observation of the scenario, not a failure of this helper.
"""
import json
import os
import re
import subprocess
import sys

LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REC = os.path.join(LAB, "pr15", "runs", "external.json")
RATES = ("leader.replication.throttled.rate", "follower.replication.throttled.rate")


def k(*args, stdin=None):
    return subprocess.run(["docker", "compose", "exec", "-T", "kafka1", f"/opt/kafka/bin/{args[0]}", *args[1:]],
                          cwd=LAB, capture_output=True, text=True, input=stdin, timeout=180)


def kfile(content, *args):
    """kafka-reassign-partitions wants a FILE inside the container."""
    path = "/tmp/pr15-external.json"
    subprocess.run(["docker", "compose", "exec", "-T", "kafka1", "bash", "-c", f"cat > {path}"],
                   cwd=LAB, input=content, text=True, check=True)
    return k("kafka-reassign-partitions.sh", "--bootstrap-server", "kafka1:9092", "--reassignment-json-file", path, *args)


def hot():
    out = k("kafka-topics.sh", "--bootstrap-server", "kafka1:9092", "--describe", "--topic", "hot").stdout
    parts = {}
    for line in out.splitlines():
        m = re.search(r"Partition: (\d+)\s+Leader: (\d+)\s+Replicas: ([\d,]+)", line)
        if m:
            parts[int(m.group(1))] = [int(x) for x in m.group(3).split(",")]
    return parts


def start(state_file):
    named = {(p["topic"], p["partition"]) for p in json.load(open(state_file)).get("proposals", [])}
    parts = hot()
    cands = [p for p, r in sorted(parts.items()) if ("hot", p) not in named and len(r) == 2]
    if not cands:
        sys.exit(f"no hot partition outside the state file's proposals {sorted(named)}")
    p = cands[0]
    old = parts[p]
    new_b = ({1, 2, 3} - set(old)).pop()
    print(f"  external move: hot-{p} {old} -> {old + [new_b]} (new replica on broker {new_b}), frozen at rate 0")
    # Freeze FIRST, so not a byte is copied before the quota is in place.
    k("kafka-configs.sh", "--bootstrap-server", "kafka1:9092", "--alter", "--entity-type", "topics", "--entity-name", "hot",
      "--add-config", f"follower.replication.throttled.replicas=[{p}:{new_b}],leader.replication.throttled.replicas=[{','.join(f'{p}:{b}' for b in old)}]")
    for b in [new_b] + old:
        k("kafka-configs.sh", "--bootstrap-server", "kafka1:9092", "--alter", "--entity-type", "brokers", "--entity-name", str(b),
          "--add-config", ",".join(f"{r}=0" for r in RATES))
    plan = {"version": 1, "partitions": [{"topic": "hot", "partition": p, "replicas": old + [new_b]}]}
    r = kfile(json.dumps(plan), "--execute")
    print("  " + (r.stdout.strip().splitlines() or [r.stderr.strip()])[-1])
    json.dump({"partition": p, "old": old, "new_broker": new_b}, open(REC, "w"))


def stop():
    if not os.path.exists(REC):
        print("  no external move recorded")
        return
    rec = json.load(open(REC))
    p, old, new_b = rec["partition"], rec["old"], rec["new_broker"]
    plan = {"version": 1, "partitions": [{"topic": "hot", "partition": p, "replicas": old + [new_b]}]}
    r = kfile(json.dumps(plan), "--cancel", "--preserve-throttles")
    print("  cancel: " + " ".join((r.stdout + r.stderr).split())[:200])
    # If the move finished in the meantime (its freeze was lifted), cancel is a no-op
    # and the partition is at RF3: put it back.
    if len(hot().get(p, [])) == 3:
        r = kfile(json.dumps({"version": 1, "partitions": [{"topic": "hot", "partition": p, "replicas": old}]}), "--execute")
        print("  it had completed; reassigned back to " + str(old))
    # Delete exactly the keys start() set, and only where they are still present
    # (kafka-configs --delete-config is all-or-nothing, HARNESS.md).
    for b in [new_b] + old:
        desc = k("kafka-configs.sh", "--bootstrap-server", "kafka1:9092", "--describe", "--entity-type", "brokers", "--entity-name", str(b)).stdout
        present = [r for r in RATES if f"{r}=" in desc]
        if present:
            k("kafka-configs.sh", "--bootstrap-server", "kafka1:9092", "--alter", "--entity-type", "brokers", "--entity-name", str(b),
              "--delete-config", ",".join(present))
    desc = k("kafka-configs.sh", "--bootstrap-server", "kafka1:9092", "--describe", "--entity-type", "topics", "--entity-name", "hot").stdout
    present = [r for r in ("leader.replication.throttled.replicas", "follower.replication.throttled.replicas") if f"{r}=" in desc]
    if present:
        k("kafka-configs.sh", "--bootstrap-server", "kafka1:9092", "--alter", "--entity-type", "topics", "--entity-name", "hot",
          "--delete-config", ",".join(present))
    os.remove(REC)
    print("  external move removed")


if __name__ == "__main__":
    a = sys.argv[1:]
    if a[:1] == ["start"]:
        start(a[1])
    elif a[:1] == ["stop"]:
        stop()
    elif a[:1] == ["status"]:
        print(open(REC).read() if os.path.exists(REC) else "  none")
    else:
        sys.exit(__doc__)
