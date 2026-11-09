#!/usr/bin/env python3
"""What does `leader/follower.replication.throttled.rate=0` actually DO to a move?

    ./pr17/zeroquota.py 0            # the question
    ./pr17/zeroquota.py off          # control: the same move with no throttle
    ./pr17/zeroquota.py 524288       # control: 512 KB/s, the rate HARNESS.md measured
    ./pr17/zeroquota.py 0 --seconds 120 --partition 5

No Cruise Control: this sets the two broker rate configs and the two topic
throttled.replicas configs by hand, adds a third replica to one `hot` partition with
kafka-reassign-partitions, samples the destination replica's directory on the host,
and then puts the replica set and the configs back. A quota applies only to a replica
that is BOTH listed in throttled.replicas and not in ISR, so a brand new replica is
the only honest subject.
"""
import json
import os
import re
import subprocess
import sys
import time

LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TOPIC = "hot"
BROKERS = (1, 2, 3)
RATE_KEYS = ("leader.replication.throttled.rate", "follower.replication.throttled.rate")
MB = 1048576.0


def k(*args, timeout=180):
    return subprocess.run(["docker", "compose", "exec", "-T", "kafka1", f"/opt/kafka/bin/{args[0]}", *args[1:]],
                          cwd=LAB, capture_output=True, text=True, timeout=timeout, stdin=subprocess.DEVNULL).stdout


def assignment(partition):
    out = k("kafka-topics.sh", "--bootstrap-server", "kafka1:9092", "--describe", "--topic", TOPIC)
    for line in out.splitlines():
        m = re.search(r"Partition: (\d+)\s+Leader: (\d+)\s+Replicas: ([\d,]+)\s+Isr: ([\d,]+)", line)
        if m and int(m.group(1)) == partition:
            return int(m.group(2)), [int(x) for x in m.group(3).split(",")], [int(x) for x in m.group(4).split(",")]
    raise SystemExit(f"partition {TOPIC}-{partition} not found")


def set_broker_rate(value):
    for b in BROKERS:
        if value is None:
            k("kafka-configs.sh", "--bootstrap-server", "kafka1:9092", "--alter", "--entity-type", "brokers",
              "--entity-name", str(b), "--delete-config", ",".join(RATE_KEYS))
        else:
            k("kafka-configs.sh", "--bootstrap-server", "kafka1:9092", "--alter", "--entity-type", "brokers",
              "--entity-name", str(b), "--add-config", ",".join(f"{key}={value}" for key in RATE_KEYS))


def set_topic_throttled_replicas(partition, leaders, follower):
    lead = ",".join(f"{partition}:{r}" for r in leaders)
    k("kafka-configs.sh", "--bootstrap-server", "kafka1:9092", "--alter", "--entity-type", "topics",
      "--entity-name", TOPIC, "--add-config",
      f"leader.replication.throttled.replicas=[{lead}],follower.replication.throttled.replicas=[{partition}:{follower}]")


def clear_topic_throttled_replicas():
    k("kafka-configs.sh", "--bootstrap-server", "kafka1:9092", "--alter", "--entity-type", "topics",
      "--entity-name", TOPIC, "--delete-config",
      "leader.replication.throttled.replicas,follower.replication.throttled.replicas")


def reassign(partition, replicas, name):
    path = f"{LAB}/reassign/{name}.json"
    with open(path, "w") as f:
        json.dump({"version": 1, "partitions": [{"topic": TOPIC, "partition": partition, "replicas": replicas}]}, f)
    subprocess.run(["docker", "compose", "cp", f"reassign/{name}.json", f"kafka1:/tmp/{name}.json"],
                   cwd=LAB, capture_output=True, text=True, check=True)
    return k("kafka-reassign-partitions.sh", "--bootstrap-server", "kafka1:9092",
             "--reassignment-json-file", f"/tmp/{name}.json", "--execute")


def dest_size(broker, partition):
    """Bytes of the destination replica's directory, found across that broker's disks."""
    root = os.path.join(LAB, f"b{broker}")
    want = f"{TOPIC}-{partition}"
    for d in sorted(os.listdir(root)):
        p = os.path.join(root, d, want)
        if os.path.isdir(p):
            try:
                return sum(os.path.getsize(os.path.join(p, f)) for f in os.listdir(p)
                           if os.path.isfile(os.path.join(p, f))), os.path.join(f"b{broker}", d)
            except OSError:
                return 0, os.path.join(f"b{broker}", d)
    return 0, "-"


def main():
    arg = sys.argv[1] if len(sys.argv) > 1 else "0"
    rate = None if arg == "off" else int(arg)
    seconds = int(sys.argv[sys.argv.index("--seconds") + 1]) if "--seconds" in sys.argv else 90
    partition = int(sys.argv[sys.argv.index("--partition") + 1]) if "--partition" in sys.argv else 5

    leader, replicas, isr = assignment(partition)
    target = [b for b in BROKERS if b not in replicas]
    if not target:
        raise SystemExit(f"{TOPIC}-{partition} is already on every broker")
    target = target[0]
    print(f"  {TOPIC}-{partition}: leader {leader}, replicas {replicas}, isr {isr} -> adding broker {target}")
    print(f"  throttle: {'none (control run)' if rate is None else f'{rate} bytes/sec on brokers {list(BROKERS)}'}")

    set_topic_throttled_replicas(partition, replicas, target)
    set_broker_rate(rate)
    # Read the configs back: a write that did not land makes the whole run meaningless.
    shown = k("kafka-configs.sh", "--bootstrap-server", "kafka1:9092", "--describe", "--entity-type", "brokers")
    for line in shown.splitlines():
        if "replication.throttled.rate" in line or "Dynamic configs for broker" in line:
            print("   ", line.strip()[:150])

    print(reassign(partition, replicas + [target], "zeroquota").strip()[:300])
    t0 = time.time()
    samples = []
    while time.time() - t0 < seconds:
        b, where = dest_size(target, partition)
        samples.append((time.time() - t0, b))
        print(f"  {time.time() - t0:6.1f}s  {b / MB:8.2f} MB   {where}", flush=True)
        time.sleep(3)
    print("  ----")
    if len(samples) > 2:
        dt = samples[-1][0] - samples[1][0]
        db = samples[-1][1] - samples[1][1]
        print(f"  grew {db / MB:.2f} MB in {dt:.0f}s = {db / MB / dt * 1000:.1f} KB/s")
    _, repl_now, isr_now = assignment(partition)
    print(f"  assignment now: replicas {repl_now}, isr {isr_now}")

    print("  reverting the replica set and clearing the throttle configs")
    print(reassign(partition, replicas, "zeroquota-revert").strip()[:200])
    set_broker_rate(None)
    clear_topic_throttled_replicas()
    time.sleep(5)
    _, repl_end, isr_end = assignment(partition)
    print(f"  after revert: replicas {repl_end}, isr {isr_end}")


if __name__ == "__main__":
    main()
