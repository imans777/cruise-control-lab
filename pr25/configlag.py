#!/usr/bin/env python3
"""How long does Kafka take to admit a config write it has already accepted?

  ./pr25/configlag.py [broker]      default broker 1

This is the measurement behind every number in the PR #25 scenarios, and it is a
property of KAFKA, not of Cruise Control: ReplicationThrottleHelper writes a
config and then re-reads it until the read agrees, and the whole cost of the
throttle path is how many of those reads fail and how long the backoff after a
failed read is (10s for the first retry --
CruiseControlMetricsUtils.retry(fn, 30) uses scale 5s x base 2).

So: SET leader/follower.replication.throttled.rate on one broker, then read it
back every 200 ms until it appears; DELETE it, then read every 200 ms until it is
gone -- and report what the read returns in the meantime, because the interesting
answer is not only "how long" but "what does a stale read look like".

Run it on an IDLE cluster: it writes and deletes the same two broker configs that
every scenario reads, so it must not overlap with an execution.
"""
import re
import subprocess
import sys
import time

LAB = __file__.rsplit("/", 2)[0]
KEYS = ("leader.replication.throttled.rate", "follower.replication.throttled.rate")
VALUE = "12345678"


def k(*args, timeout=120):
    r = subprocess.run(["docker", "compose", "exec", "-T", "kafka1", f"/opt/kafka/bin/{args[0]}", *args[1:]],
                       cwd=LAB, capture_output=True, text=True, timeout=timeout)
    return r.stdout


def read(broker, with_all=False):
    """-> (value, source) of the leader rate as describeConfigs reports it.

    --all is what the AdminClient's default DescribeConfigsOptions is closest to:
    it asks for every config of the resource including the ones that are not set,
    which is why a deleted key can come back with a DEFAULT_CONFIG source instead
    of being absent."""
    cmd = ["kafka-configs.sh", "--bootstrap-server", "kafka1:9092", "--describe",
           "--entity-type", "brokers", "--entity-name", str(broker)]
    if with_all:
        cmd.append("--all")
    out = k(*cmd)
    m = re.search(r"leader\.replication\.throttled\.rate=(\S*) sensitive=\S+ synonyms=\{([^:}]*)", out)
    if not m:
        return None, None
    return m.group(1), m.group(2).strip().rstrip(":") or "-"


def alter(broker, add):
    cmd = ["kafka-configs.sh", "--bootstrap-server", "kafka1:9092", "--alter",
           "--entity-type", "brokers", "--entity-name", str(broker)]
    cmd += ["--add-config", ",".join(f"{key}={VALUE}" for key in KEYS)] if add else \
           ["--delete-config", ",".join(KEYS)]
    return k(*cmd)


def poll(broker, want, limit=60):
    """Read until `want(value)` is true. Returns (seconds, observations)."""
    t0 = time.time()
    seen = []
    while time.time() - t0 < limit:
        v, src = read(broker, with_all=True)
        seen.append((round(time.time() - t0, 2), v, src))
        if want(v):
            return round(time.time() - t0, 2), seen
        time.sleep(0.2)
    return None, seen


def main():
    broker = int(sys.argv[1]) if len(sys.argv) > 1 else 1
    print(f"  broker {broker}, before: {read(broker, with_all=True)}")
    print(f"  SET {KEYS[0]}={VALUE}")
    alter(broker, True)
    t, seen = poll(broker, lambda v: v == VALUE)
    print(f"    visible after {t}s ({len(seen)} reads)" if t is not None
          else f"    NOT visible within the limit ({len(seen)} reads)")
    for row in seen[:4]:
        print(f"      t={row[0]:<6} value={row[1]} source={row[2]}")
    print(f"  DELETE {KEYS[0]}")
    alter(broker, False)
    t, seen = poll(broker, lambda v: v is None or v == "" )
    print(f"    gone after {t}s ({len(seen)} reads)" if t is not None
          else f"    STILL present within the limit ({len(seen)} reads)")
    for row in seen[:6]:
        print(f"      t={row[0]:<6} value={row[1]} source={row[2]}")
    if seen and seen[0][2] and "DEFAULT" in (seen[0][2] or ""):
        print("    ^ this is the state base's configsEqual() cannot accept: a non-empty")
        print("      value whose source is not STATIC_BROKER_CONFIG, compared against null.")
    print(f"  after: {read(broker, with_all=True)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
