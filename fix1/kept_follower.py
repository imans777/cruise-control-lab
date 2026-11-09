#!/usr/bin/env python3
"""Can a kept follower that fell out of the ISR catch up while its broker's follower quota is full?

    ./fix1/kept_follower.py cc       # Cruise Control's lists today: every old and new replica on BOTH lists
    ./fix1/kept_follower.py fix1     # fix 1: the follower list names only the replicas being added (Kafka's own tool)
    ./fix1/kept_follower.py clean    # remove the topics, throttles and reassignment this script creates
    ./fix1/kept_follower.py cc --rate 4194304 --observe 240    # other knobs: --write, --prefill, --pause
    ./fix1/kept_follower.py fix1 --leader-rate 1048576 --rate 104857600   # the LEADER side holding K back instead

No Cruise Control. Two scratch topics, both led by broker L:
  fix1-p  [L, K] -> [L, K, N]   a moving partition whose kept follower K drops out of the ISR
  fix1-q  [L, N] -> [L, K]      a pre-filled partition being copied INTO K, so K's follower quota is busy
Leader rates are 100 MiB/s, except L's when --leader-rate is given, so by default only the follower side can
hold anything back; K's and N's follower rates are --rate. fix1-p is written at --write records/s of 1 KiB throughout. K is paused past
the ISR timeout, unpaused, and fix1-p's ISR is watched until K is back or --observe runs out.
Every run ends with `clean`, so the lab is left as it was found.
"""
import argparse
import json
import os
import re
import subprocess
import sys
import time

LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
P, Q = "fix1-p", "fix1-q"
RATE_KEYS = ("leader.replication.throttled.rate", "follower.replication.throttled.rate")
LIST_KEYS = ("leader.replication.throttled.replicas", "follower.replication.throttled.replicas")
HIGH = 100 * 1048576
MB = 1048576.0
L, K, N = 1, 2, 3
LOG = None


def say(line=""):
    print(line, flush=True)
    if LOG:
        LOG.write(line + "\n")
        LOG.flush()


def k(*args, broker=L, timeout=120):
    r = subprocess.run(["docker", "compose", "exec", "-T", f"kafka{broker}", f"/opt/kafka/bin/{args[0]}", *args[1:]],
                       cwd=LAB, capture_output=True, text=True, timeout=timeout, stdin=subprocess.DEVNULL)
    return r.stdout + r.stderr


def boot():
    return f"kafka{L}:9092"


def isr():
    """{topic: (leader, replicas, isr)} for the two scratch topics."""
    out = k("kafka-topics.sh", "--bootstrap-server", boot(), "--describe", "--topic", "fix1-.*")
    res = {}
    for line in out.splitlines():
        m = re.search(r"Topic: (\S+)\s+Partition: 0\s+Leader: (-?\d+)\s+Replicas: ([\d,]+)\s+Isr: ([\d,]*)", line)
        if m:
            res[m.group(1)] = (int(m.group(2)), [int(x) for x in m.group(3).split(",")],
                               [int(x) for x in m.group(4).split(",") if x])
    return res


def sizes(brokers):
    """{(topic, broker): bytes} of the current (not future) replicas on the given brokers."""
    out = k("kafka-log-dirs.sh", "--bootstrap-server", boot(), "--describe",
            "--broker-list", ",".join(map(str, brokers)), "--topic-list", f"{P},{Q}", timeout=60)
    res = {}
    for line in out.splitlines():
        if line.startswith("{"):
            for b in json.loads(line)["brokers"]:
                for d in b["logDirs"]:
                    for p in d["partitions"]:
                        if not p["isFuture"]:
                            res[(p["partition"].rsplit("-", 1)[0], b["broker"])] = p["size"]
    return res


def broker_throttles(b):
    out = k("kafka-configs.sh", "--bootstrap-server", boot(), "--describe", "--entity-type", "brokers",
            "--entity-name", str(b))
    return [key for key in RATE_KEYS if f"{key}=" in out]


def set_rates(rate, leader_rate):
    for b, leader, follower in ((L, leader_rate, HIGH), (K, HIGH, rate), (N, HIGH, rate)):
        out = k("kafka-configs.sh", "--bootstrap-server", boot(), "--alter", "--entity-type", "brokers",
                "--entity-name", str(b), "--add-config", f"{RATE_KEYS[0]}={leader},{RATE_KEYS[1]}={follower}")
        if "Completed" not in out:
            sys.exit(f"setting broker {b}'s rates failed: {out}")


def set_lists(mode):
    # Leader lists as Cruise Control sets them in both modes (old + new replicas); fix 1 changes the follower list only.
    lead = {P: [L, K, N], Q: [L, N, K]}
    follow = dict(lead) if mode == "cc" else {P: [N], Q: [K]}
    for t in (P, Q):
        cfg = (f"{LIST_KEYS[0]}=[{','.join(f'0:{b}' for b in lead[t])}],"
               f"{LIST_KEYS[1]}=[{','.join(f'0:{b}' for b in follow[t])}]")
        out = k("kafka-configs.sh", "--bootstrap-server", boot(), "--alter", "--entity-type", "topics",
                "--entity-name", t, "--add-config", cfg)
        if "Completed" not in out:
            sys.exit(f"setting {t}'s throttled replicas failed: {out}")
        say(f"  {t}: {cfg}")


def reassign_file():
    path = os.path.join(LAB, "reassign", "fix1.json")
    with open(path, "w") as f:
        json.dump({"version": 1, "partitions": [{"topic": P, "partition": 0, "replicas": [L, K, N]},
                                                {"topic": Q, "partition": 0, "replicas": [L, K]}]}, f)
    subprocess.run(["docker", "compose", "cp", "reassign/fix1.json", f"kafka{L}:/tmp/fix1.json"],
                   cwd=LAB, capture_output=True, text=True, check=True)


def clean():
    say("clean: stop the producer, cancel the reassignment, delete the topics and the broker rates")
    subprocess.run(["docker", "unpause", f"cclab-kafka{K}"], capture_output=True)
    subprocess.run(["docker", "compose", "exec", "-T", f"kafka{L}", "pkill", "-f", "ProducerPerformance"],
                   cwd=LAB, capture_output=True)
    if k("kafka-reassign-partitions.sh", "--bootstrap-server", boot(), "--list").find("fix1-") >= 0:
        reassign_file()
        say("  " + k("kafka-reassign-partitions.sh", "--bootstrap-server", boot(), "--reassignment-json-file",
                     "/tmp/fix1.json", "--cancel").strip().splitlines()[-1])
    for t in (P, Q):
        if t in k("kafka-topics.sh", "--bootstrap-server", boot(), "--list").split():
            k("kafka-topics.sh", "--bootstrap-server", boot(), "--delete", "--topic", t)
    for _ in range(30):
        if not any(t in k("kafka-topics.sh", "--bootstrap-server", boot(), "--list").split() for t in (P, Q)):
            break
        time.sleep(2)
    for b in (L, K, N):
        keys = broker_throttles(b)
        if keys:
            out = k("kafka-configs.sh", "--bootstrap-server", boot(), "--alter", "--entity-type", "brokers",
                    "--entity-name", str(b), "--delete-config", ",".join(keys))
            if "Completed" not in out:
                sys.exit(f"deleting broker {b}'s {keys} failed: {out}")
    time.sleep(3)
    left = {b: broker_throttles(b) for b in (L, K, N)}
    left = {b: v for b, v in left.items() if v}
    say(f"  left over: {left or 'nothing'}")


def row(t0, phase, paused):
    st = isr()
    sz = sizes([L, N] if paused else [L, K, N])
    p = st.get(P, (None, [], []))
    lead_p, k_p, n_p, k_q = (sz.get((P, L)), sz.get((P, K)), sz.get((P, N)), sz.get((Q, K)))
    behind = f"{(lead_p - k_p) / MB:7.1f}" if lead_p is not None and k_p is not None else "      -"
    fmt = lambda v: f"{v / MB:7.1f}" if v is not None else "      -"
    say(f"{time.time() - t0:6.0f}s  {phase:<8} {str(p[2]):<10} {fmt(lead_p)} {fmt(k_p)} {behind} {fmt(n_p)} {fmt(k_q)}")
    return K in p[2]


def run(a):
    global LOG
    os.makedirs(os.path.join(LAB, "fix1", "runs"), exist_ok=True)
    LOG = open(os.path.join(LAB, "fix1", "runs", f"{a.mode}-{time.strftime('%Y%m%d-%H%M%S')}.log"), "w")
    say(f"mode {a.mode}: L={L} K={K} N={N}, follower rate on K and N {a.rate} B/s, leader rate on L {a.leader_rate} B/s (others {HIGH}), "
        f"{P} written at {a.write} x 1 KiB/s, {Q} pre-filled with {a.prefill} MiB, pause {a.pause}s")
    if k("kafka-reassign-partitions.sh", "--bootstrap-server", boot(), "--list").find("No partition reassignments") < 0:
        sys.exit("a reassignment is in progress -- not touching the cluster")
    if any(broker_throttles(b) for b in (L, K, N)):
        sys.exit("a broker already has a replication throttle rate -- run `clean` or look first")
    for t, assignment in ((P, f"{L}:{K}"), (Q, f"{L}:{N}")):
        out = k("kafka-topics.sh", "--bootstrap-server", boot(), "--create", "--topic", t,
                "--replica-assignment", assignment, "--config", "min.insync.replicas=1")
        if "Created" not in out:
            sys.exit(f"creating {t} failed: {out}")
    say(f"pre-filling {Q} ...")
    out = k("kafka-producer-perf-test.sh", "--topic", Q, "--num-records", str(a.prefill * 1024), "--record-size", "1024",
            "--throughput", "-1", "--producer-props", f"bootstrap.servers={boot()}", "acks=1", "linger.ms=20",
            "batch.size=262144", timeout=600)
    say("  " + out.strip().splitlines()[-1])
    total = a.write * (60 + a.pause + a.observe + 120)
    subprocess.run(["docker", "compose", "exec", "-d", f"kafka{L}", "/opt/kafka/bin/kafka-producer-perf-test.sh",
                    "--topic", P, "--num-records", str(total), "--record-size", "1024", "--throughput", str(a.write),
                    "--producer-props", f"bootstrap.servers={boot()}", "acks=1", "linger.ms=5"], cwd=LAB, check=True)
    say(f"throttles ({a.mode} lists):")
    set_rates(a.rate, a.leader_rate)
    set_lists(a.mode)
    time.sleep(10)
    st = isr()
    if st.get(P, (0, [], []))[2] != [L, K] or sorted(st.get(Q, (0, [], []))[2]) != sorted([L, N]):
        sys.exit(f"unexpected ISRs before the reassignment: {st}")
    reassign_file()
    out = k("kafka-reassign-partitions.sh", "--bootstrap-server", boot(), "--reassignment-json-file", "/tmp/fix1.json",
            "--execute")
    if "Successfully started" not in out:
        sys.exit(f"reassignment failed: {out}")
    t0 = time.time()
    say(f"reassignment started: {P} -> [{L},{K},{N}], {Q} -> [{L},{K}]")
    say(f"{'t':>7}  {'phase':<8} {P + ' ISR':<10} {'P@L MB':>7} {'P@K MB':>7} {'K behind':>7} {'P@N MB':>7} {'Q@K MB':>7}")
    while time.time() - t0 < 30:
        row(t0, "before", False)
        time.sleep(3)
    subprocess.run(["docker", "pause", f"cclab-kafka{K}"], check=True, capture_output=True)
    tp = time.time()
    while time.time() - tp < a.pause:
        row(t0, "paused", True)
        time.sleep(3)
    subprocess.run(["docker", "unpause", f"cclab-kafka{K}"], check=True, capture_output=True)
    tu = time.time()
    back = None
    while time.time() - tu < a.observe:
        if row(t0, "after", False):
            back = time.time() - tu
            for _ in range(3):
                time.sleep(3)
                row(t0, "after", False)
            break
        time.sleep(3)
    say(f"RESULT ({a.mode}): " + (f"K={K} back in {P}'s ISR {back:.0f}s after the unpause" if back is not None
                                  else f"K={K} still OUT of {P}'s ISR {a.observe}s after the unpause"))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=("cc", "fix1", "clean"))
    ap.add_argument("--rate", type=int, default=1048576, help="follower rate (B/s) on K and N")
    ap.add_argument("--leader-rate", type=int, default=HIGH, help="leader rate (B/s) on L")
    ap.add_argument("--write", type=int, default=1000, help="records/s of 1 KiB written to fix1-p")
    ap.add_argument("--prefill", type=int, default=400, help="MiB pre-filled into fix1-q")
    ap.add_argument("--pause", type=int, default=40)
    ap.add_argument("--observe", type=int, default=180)
    a = ap.parse_args()
    if a.mode == "clean":
        clean()
        return
    try:
        run(a)
    finally:
        clean()


if __name__ == "__main__":
    main()
