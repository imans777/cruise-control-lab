#!/usr/bin/env python3
"""Move ONE replica between two log dirs of the same broker, and time it.

    plan/logdir_move.py <topic> <partition> <dirA> <dirB> [broker]

The replica is moved to whichever of dirA/dirB it is not currently on. This exists
to answer one question that cannot be answered by reading a config back:

    is `replica.alter.log.dirs.io.max.bytes.per.second` ENFORCED, or merely accepted?

`kafka-configs.sh --alter` reports success for it on Kafka 3.7.2, and
`--describe` shows it as a DYNAMIC_BROKER_CONFIG, neither of which says the
ReplicaAlterLogDirsThread honours it. PR #1's motivation is that disk-to-disk moves
cannot be throttled below Kafka 3.9, so whether this knob bites on 3.7.2 decides how
that sentence should read.

So: issue one real move, sample the future replica's size every two seconds, and
report the rate actually achieved next to the rate configured. A move that is not
throttled finishes in a few seconds at over 100 MB/s; a throttled one tracks its
quota closely, because the quota window here is 1 second x 11 samples.
"""
import json
import subprocess
import sys
import time

LAB = subprocess.run(["dirname", sys.argv[0]], capture_output=True, text=True).stdout.strip() + "/.."
POLL = 2.0
LIMIT = 1800
CFG = "replica.alter.log.dirs.io.max.bytes.per.second"


def kafka(*args, inside="kafka1"):
    """Run a Kafka CLI tool inside a broker container."""
    cmd = ["docker", "compose", "exec", "-T", inside, "/opt/kafka/bin/" + args[0]] + list(args[1:])
    return subprocess.run(cmd, capture_output=True, text=True, cwd=LAB, stdin=subprocess.DEVNULL).stdout


def log_dirs():
    out = kafka("kafka-log-dirs.sh", "--bootstrap-server", "kafka1:9092", "--describe")
    line = [ln for ln in out.splitlines() if ln.startswith("{")]
    return json.loads(line[-1]) if line else None


def placement(topic, part, broker):
    """-> (current log dir, size MB, future log dir or None, future size MB)"""
    name = "%s-%s" % (topic, part)
    cur = fut = None
    cur_mb = fut_mb = 0.0
    d = log_dirs()
    for b in (d or {}).get("brokers", []):
        if b["broker"] != broker:
            continue
        for ld in b["logDirs"]:
            for p in ld["partitions"]:
                if p["partition"] != name:
                    continue
                if p.get("isFuture"):
                    fut, fut_mb = ld["logDir"], p["size"] / 1048576.0
                else:
                    cur, cur_mb = ld["logDir"], p["size"] / 1048576.0
    return cur, cur_mb, fut, fut_mb


def replicas(topic, part):
    out = kafka("kafka-topics.sh", "--bootstrap-server", "kafka1:9092", "--describe", "--topic", topic)
    for line in out.splitlines():
        if ("Partition: %s" % part) in line and "Replicas:" in line:
            field = line.split("Replicas:")[1].split()[0]
            return [int(x) for x in field.split(",")]
    return None


def configured_rate(broker):
    out = kafka("kafka-configs.sh", "--bootstrap-server", "kafka1:9092", "--describe",
                "--entity-type", "brokers", "--entity-name", str(broker))
    for chunk in out.replace(",", "\n").split("\n"):
        if CFG + "=" in chunk:
            try:
                return int(chunk.split(CFG + "=")[1].split()[0])
            except (IndexError, ValueError):
                pass
    return None


def main(argv):
    if len(argv) < 4:
        print(__doc__)
        return 2
    topic, part, dir_a, dir_b = argv[0], int(argv[1]), argv[2], argv[3]
    broker = int(argv[4]) if len(argv) > 4 else 1

    cur, cur_mb, fut, _ = placement(topic, part, broker)
    if fut:
        print("  broker %d already has a FUTURE replica of %s-%d on %s -- a move is in flight; "
              "wait for it or restart that broker" % (broker, topic, part, fut))
        return 1
    if cur not in (dir_a, dir_b):
        print("  broker %d holds %s-%d on %s, which is neither %s nor %s"
              % (broker, topic, part, cur, dir_a, dir_b))
        return 1
    target = dir_b if cur == dir_a else dir_a
    order = replicas(topic, part)
    if not order or broker not in order:
        print("  could not read the replica list for %s-%d" % (topic, part))
        return 1

    rate = configured_rate(broker)
    print("  moving %s-%d on broker %d:  %s -> %s   (%.1f MB)"
          % (topic, part, broker, cur, target, cur_mb))
    print("  configured throttle on broker %d: %s"
          % (broker, ("%.1f MB/s" % (rate / 1048576.0)) if rate else "none"))

    plan = {"version": 1, "partitions": [{
        "topic": topic, "partition": part, "replicas": order,
        "log_dirs": [target if b == broker else "any" for b in order]}]}
    path = LAB + "/reassign/logdir-move.json"
    with open(path, "w") as fh:
        json.dump(plan, fh)
    subprocess.run(["docker", "compose", "cp", "reassign/logdir-move.json", "kafka1:/tmp/logdir-move.json"],
                   cwd=LAB, capture_output=True, text=True)

    t0 = time.time()
    out = kafka("kafka-reassign-partitions.sh", "--bootstrap-server", "kafka1:9092",
                "--reassignment-json-file", "/tmp/logdir-move.json", "--execute")
    if "Successfully started" not in out and "successfully" not in out.lower():
        print("  reassignment was not accepted:")
        print("   ", out.strip().splitlines()[-1] if out.strip() else "(no output)")
        return 1

    samples = []
    while time.time() - t0 < LIMIT:
        cur2, cur2_mb, fut2, fut2_mb = placement(topic, part, broker)
        t = time.time() - t0
        if fut2:
            samples.append((t, fut2_mb))
            print("    t=%6.1fs  future replica on %s: %7.1f MB" % (t, fut2[-2:], fut2_mb))
        elif cur2 == target:
            print("  DONE in %.1fs" % t)
            # Rate over the whole move, and over the sampled window where the copy
            # was actually running (the first sample is already non-zero, so the
            # window rate is the honest one to compare against the quota).
            overall = cur_mb / t if t else 0
            print("  moved %.1f MB in %.1fs  ->  %.1f MB/s overall" % (cur_mb, t, overall))
            if len(samples) >= 2:
                dt = samples[-1][0] - samples[0][0]
                dmb = samples[-1][1] - samples[0][1]
                if dt > 0:
                    print("  growth of the future replica between samples: %.1f MB/s" % (dmb / dt))
            if rate:
                want = rate / 1048576.0
                verdict = "ENFORCED" if overall <= want * 1.6 else "NOT ENFORCED"
                print("  configured %.1f MB/s, achieved %.1f MB/s  ->  %s" % (want, overall, verdict))
            else:
                print("  no throttle was configured, so this is the unthrottled baseline")
            return 0
        else:
            print("    t=%6.1fs  waiting for the move to start (replica still on %s)"
                  % (t, (cur2 or "?")[-2:]))
        time.sleep(POLL)
    print("  TIMED OUT after %ds -- check for a parked future replica (Kafka 3.7.2 bug; "
          "a broker restart completes it)" % LIMIT)
    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
