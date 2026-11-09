#!/usr/bin/env python3
"""What throttle configs are actually on the cluster -- the ground truth PR #25
is judged against.

  ./pr25/throttles.py                 show every replication throttle now set
  ./pr25/throttles.py --json
  ./pr25/throttles.py clean           delete all four keys from brokers + topics
  ./pr25/throttles.py wait-clean 120  poll until nothing is set; print how long
  ./pr25/throttles.py default 2048000 set a CLUSTER-WIDE default broker throttle
  ./pr25/throttles.py default off     remove it
  ./pr25/throttles.py watch 90 F      sample for 90s into F (jsonl, ~3s cadence)

Four keys, two entity types -- Cruise Control writes all four and must remove all
four (ReplicationThrottleHelper):

  brokers  leader.replication.throttled.rate       follower.replication.throttled.rate
  topics   leader.replication.throttled.replicas   follower.replication.throttled.replicas

`default` is scenario 4's lever and the reason it finds anything. A throttle set
with --entity-default is a real operator practice (one cluster-wide cap instead of
per-broker ones) and it changes what describeConfigs returns AFTER Cruise Control
deletes its own per-broker value: the key does not disappear, it reappears with
source DYNAMIC_DEFAULT_BROKER_CONFIG and the default's value. On the base build
configsEqual() then compares that value against the expected null and never
agrees, so the verification loop cannot converge. Set no default and the key is
absent when unset (verified on this cluster), which is why ordinary executions on
main do converge and the bug stays hidden.

Reads only `--describe` (not `--all`), i.e. dynamic configs: a key that is absent
here is absent on the entity, which is exactly the state "fully cleared" means.
"""
import json
import re
import subprocess
import sys

LAB = __file__.rsplit("/", 2)[0]
BROKERS = (1, 2, 3)
RATE_KEYS = ("leader.replication.throttled.rate", "follower.replication.throttled.rate")
REPLICA_KEYS = ("leader.replication.throttled.replicas", "follower.replication.throttled.replicas")


def k(*args, timeout=180):
    r = subprocess.run(["docker", "compose", "exec", "-T", "kafka1", f"/opt/kafka/bin/{args[0]}", *args[1:]],
                       cwd=LAB, capture_output=True, text=True, timeout=timeout)
    return r.stdout


def sh(script, timeout=900):
    """One docker exec, many kafka-configs.sh calls. Each call is a JVM start of
    about a second, so a per-entity loop on the host costs a minute once there are
    50 topics; looping inside the container is the difference between a usable
    cleanup and one that looks like a hang."""
    r = subprocess.run(["docker", "compose", "exec", "-T", "kafka1", "bash", "-c", script],
                       cwd=LAB, capture_output=True, text=True, timeout=timeout)
    return r.stdout + r.stderr


# "Dynamic configs for broker 1 are:" / "Default configs for brokers in the cluster are:"
# / "Dynamic configs for topic hot are:", each followed by indented "key=value sensitive=..."
# "brokers" BEFORE "broker": a regex alternation takes the first branch that
# matches, so broker|brokers parsed "Default configs for brokers in the cluster"
# as kind=broker with name="s" -- which made the CLUSTER DEFAULT show up as a
# throttle on a broker called "s" and never populated broker_default.
RE_HEADER = re.compile(r"^(?:Dynamic|Default) configs for (?P<kind>brokers|broker|topic)\s*(?P<name>\S*)\s*(?:in the cluster\s*)?are:")
# The value of a *.throttled.replicas contains commas ("5:1,5:2"), so the value ends
# at " sensitive=", never at the next comma.
RE_ENTRY = re.compile(r"^\s+(?P<key>[a-z0-9.]+)=(?P<val>.*?) sensitive=")


def describe_all(entity_type):
    """{entity name -> {key: value}} for every entity of one type, in ONE call.
    kafka-configs.sh with --entity-type and no --entity-name describes them all,
    and for brokers it appends the cluster-wide --entity-default section."""
    out = k("kafka-configs.sh", "--bootstrap-server", "kafka1:9092", "--describe",
            "--entity-type", entity_type)
    found, current = {}, None
    for line in out.splitlines():
        m = RE_HEADER.match(line)
        if m:
            current = m.group("name") or "__default__"
            found.setdefault(current, {})
            continue
        m = RE_ENTRY.match(line)
        if m and current is not None:
            found[current][m.group("key")] = m.group("val")
    return found


def topics():
    out = k("kafka-topics.sh", "--bootstrap-server", "kafka1:9092", "--list")
    return [t for t in out.split() if t and not t.startswith("__")]


def snapshot():
    snap = {"brokers": {}, "topics": {}, "broker_default": {}}
    for name, c in describe_all("brokers").items():
        got = {key: c[key] for key in RATE_KEYS if key in c}
        if not got:
            continue
        if name in ("__default__", "in"):   # the cluster-wide --entity-default section
            snap["broker_default"] = got
        else:
            snap["brokers"][name] = got
    for name, c in describe_all("topics").items():
        if name.startswith("__"):
            continue
        got = {key: c[key] for key in REPLICA_KEYS if key in c}
        if got:
            snap["topics"][name] = got
    return snap


def is_clean(snap):
    return not snap["brokers"] and not snap["topics"]


def show(snap):
    if snap["broker_default"]:
        for key, v in sorted(snap["broker_default"].items()):
            print(f"    CLUSTER DEFAULT  {key}={v}")
    if not snap["brokers"]:
        print("    brokers: no replication throttle rate set on 1, 2 or 3")
    for b, got in sorted(snap["brokers"].items()):
        print(f"    broker {b}: " + "  ".join(f"{key.split('.')[0]}={v}" for key, v in sorted(got.items())))
    if not snap["topics"]:
        print("    topics: no throttled replicas set on any non-internal topic")
    for t, got in sorted(snap["topics"].items()):
        print(f"    topic {t}: " + "  ".join(f"{key.split('.')[0]}={v}" for key, v in sorted(got.items())))


def clean():
    """Delete the throttle keys that are ACTUALLY SET on each broker and topic.

    MEASURED the hard way: `kafka-configs.sh --delete-config a,b` rejects the whole
    request if ANY named key is not currently set on that entity --

        $ kafka-configs.sh --alter --entity-type brokers --entity-name 1 \
              --delete-config leader.replication.throttled.rate,follower.replication.throttled.rate
        Invalid config(s): leader.replication.throttled.rate

    -- so on a broker carrying only the follower rate, naming both keys deleted
    NEITHER, and the earlier version of this function hid that behind >/dev/null.
    Read first, then delete exactly what is there.
    """
    snap = snapshot()
    cmds = []
    for b, got in sorted(snap["brokers"].items()):
        cmds.append(f"/opt/kafka/bin/kafka-configs.sh --bootstrap-server kafka1:9092 --alter "
                    f"--entity-type brokers --entity-name {b} --delete-config {','.join(sorted(got))}")
    for t, got in sorted(snap["topics"].items()):
        cmds.append(f"/opt/kafka/bin/kafka-configs.sh --bootstrap-server kafka1:9092 --alter "
                    f"--entity-type topics --entity-name {t} --delete-config {','.join(sorted(got))}")
    if not cmds:
        return
    out = sh(" ; ".join(cmds))
    for line in out.splitlines():
        if "Invalid config" in line or "Error" in line:
            print(f"      kafka-configs said: {line.strip()}")


def set_default(value):
    if value in ("off", "none", "0"):
        # Only the keys actually set, for the same reason as clean() above.
        have = sorted(k for k in snapshot()["broker_default"])
        if not have:
            return
        k("kafka-configs.sh", "--bootstrap-server", "kafka1:9092", "--alter",
          "--entity-type", "brokers", "--entity-default",
          "--delete-config", ",".join(have))
    else:
        k("kafka-configs.sh", "--bootstrap-server", "kafka1:9092", "--alter",
          "--entity-type", "brokers", "--entity-default",
          "--add-config", ",".join(f"{key}={value}" for key in RATE_KEYS))


def watch(seconds, out_path):
    """Sample the throttle configs for `seconds` (about every 3 s) into JSON lines.

    The point is to catch the configs WHILE the execution holds them: zero-byte
    moves finish inside one progress tick, so "the throttles were applied" cannot
    be read off the end state -- by then Cruise Control has correctly removed them.
    """
    import time
    t0 = time.time()
    peak = {"brokers": 0, "topics": 0}
    with open(out_path, "w") as f:
        while time.time() - t0 < seconds:
            snap = snapshot()
            snap["t"] = round(time.time() - t0, 1)
            f.write(json.dumps(snap, sort_keys=True) + "\n")
            f.flush()
            peak["brokers"] = max(peak["brokers"], len(snap["brokers"]))
            peak["topics"] = max(peak["topics"], len(snap["topics"]))
            # No sleep worth the name: one snapshot is two kafka-configs.sh JVM
            # starts, about 3 s, and that is already the sampling cadence.
            time.sleep(0.2)
    print(f"  sampled {seconds}s: peak {peak['brokers']} brokers and {peak['topics']} topics throttled")
    return 0


def main():
    args = sys.argv[1:]
    if args and args[0] == "clean":
        before = snapshot()
        print("  before:")
        show(before)
        clean()
        after = snapshot()
        print("  after:")
        show(after)
        return 0 if is_clean(after) else 1
    if args and args[0] == "wait-clean":
        import time
        limit = int(args[1]) if len(args) > 1 else 120
        t0 = time.time()
        while time.time() - t0 < limit:
            snap = snapshot()
            if is_clean(snap):
                print(f"  fully cleared after {time.time() - t0:.0f}s")
                return 0
            time.sleep(5)
        snap = snapshot()
        print(f"  STILL NOT CLEAR after {limit}s:")
        show(snap)
        return 1
    if args and args[0] == "watch":
        return watch(int(args[1]) if len(args) > 1 else 60,
                     args[2] if len(args) > 2 else f"{LAB}/pr25/runs/throttle-watch.jsonl")
    if args and args[0] == "default":
        set_default(args[1] if len(args) > 1 else "off")
        show(snapshot())
        return 0
    snap = snapshot()
    if "--json" in args:
        print(json.dumps(snap, indent=2, sort_keys=True))
    else:
        show(snap)
    return 0


if __name__ == "__main__":
    sys.exit(main())
