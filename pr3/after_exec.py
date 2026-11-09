#!/usr/bin/env python3
"""Did the replicas actually land on the log dirs PR #3 said they would?

This is the one claim in PR #3 that a dry run cannot settle. Before this PR an
intra-broker proposal printed `{hot-3, oldLeader: 1, [1, 3] -> [1, 3]}` -- source
and target identical, no log dir anywhere -- so the only way to learn where a
replica went was to execute and read the placement back (HARNESS.md, and the
reason bench.sh exists). PR #3 now prints `[1-/var/lib/kafka/d2] ->
[1-/var/lib/kafka/d3]`. That prediction is either true of the cluster afterwards
or it is not.

    # 1. EXECUTE, keeping the response (this is a real rebalance):
    curl -sS -X POST "http://localhost:9090/kafkacruisecontrol/rebalance?rebalance_disk=true&dryrun=false&verbose=true&json=true" \
         -o pr3/runs/exec/rebalance-exec.json
    # 2. wait for the executor to finish, clear the 3.7.2 future/retention stalls:
    ./status.sh
    # 3. read the placement back and compare:
    python3 pr3/after_exec.py pr3/runs/exec/rebalance-exec.json

Compares the executed plan's newReplicaLogdirs against kafka-log-dirs.sh, and
reports every replica that did not arrive where the proposal said. Pending
`isFuture` replicas are called out separately: on Kafka 3.7.2 a log-dir move can
park as a future replica forever while the executor reports success, which is a
Kafka bug, not a wrong prediction (HARNESS.md).
"""
import json
import os
import subprocess
import sys

# docker compose must run where docker-compose.yml is, not wherever the caller happens
# to be: this script lives in <lab>/pr3/, so the lab root is one level up.
LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def live_placement():
    """replica -> log dir, straight from Kafka. Returns (current, pending-future)."""
    proc = subprocess.run(
        ["docker", "compose", "exec", "-T", "kafka1",
         "/opt/kafka/bin/kafka-log-dirs.sh", "--bootstrap-server", "kafka1:9092", "--describe"],
        capture_output=True, text=True, stdin=subprocess.DEVNULL, cwd=LAB)
    lines = [ln for ln in proc.stdout.strip().splitlines() if ln.startswith("{")]
    if not lines:
        raise SystemExit(
            "Could not read the log dirs from Kafka.\n"
            f"  docker compose exec ... exited {proc.returncode} in {LAB}\n"
            f"  stdout: {proc.stdout.strip()[:300] or '(empty)'}\n"
            f"  stderr: {proc.stderr.strip()[:300] or '(empty)'}\n"
            "Is the cluster up? Check with ./status.sh")
    d = json.loads(lines[-1])
    now, future = {}, {}
    for b in d["brokers"]:
        for ld in b["logDirs"]:
            for p in ld["partitions"]:
                (future if p.get("isFuture") else now)[(b["broker"], p["partition"])] = ld["logDir"]
    return now, future


def main(path):
    if not os.path.exists(path):
        raise SystemExit(
            f"No such file: {path}\n"
            "This script compares an EXECUTED plan against the placement that resulted, so it\n"
            "needs the response of a real (dryrun=false) rebalance. Produce one with:\n"
            "  mkdir -p pr3/runs/exec\n"
            "  curl -sS -X POST 'http://localhost:9090/kafkacruisecontrol/rebalance"
            "?rebalance_disk=true&dryrun=false&verbose=true&json=true' \\\n"
            "       -o pr3/runs/exec/rebalance-exec.json\n"
            "then wait for ExecutorState to return to NO_TASK_IN_PROGRESS before running this.")
    try:
        with open(path) as fh:
            resp = json.load(fh)
    except json.JSONDecodeError as e:
        raise SystemExit(f"{path} is not JSON ({e}).\n"
                         "Did the request include json=true, or did Cruise Control return plaintext?")
    if "errorMessage" in resp:
        raise SystemExit(f"That response is an error, not an executed plan:\n  "
                         + resp["errorMessage"][:400])
    props = [p for p in resp.get("proposals", []) if p.get("newReplicaLogdirs")]
    if not props:
        n = len(resp.get("proposals", []))
        print(f"No proposal in that response carries newReplicaLogdirs ({n} proposals total).")
        if n:
            print("The response HAS proposals but no log dirs, so it came from a build without")
            print("PR #3 -- check cc/.running-build and the classpath of the running process.")
        else:
            print("The response has no proposals at all: the optimizer found nothing to move,")
            print("so there is no prediction to check. Give it work first (the disks have to be")
            print("out of balance -- ./diskio.sh shows the current state).")
        return 2

    now, future = live_placement()
    ok = wrong = pending = 0
    rows = []
    for p in props:
        tp = f"{p['topicPartition']['topic']}-{p['topicPartition']['partition']}"
        # PR #3's later rounds key newReplicaLogdirs by broker id ({"2": "/var/lib/kafka/d3"}); the first round had a list in the
        # order of newReplicas. Zipping newReplicas with the dict paired each broker with a KEY, so every replica read as WRONG.
        logdirs = p["newReplicaLogdirs"]
        pairs = ([(int(b), ld) for b, ld in logdirs.items()] if isinstance(logdirs, dict)
                 else list(zip(p["newReplicas"], logdirs)))
        for bid, want in pairs:
            got = now.get((bid, tp))
            if got == want:
                ok += 1
            elif (bid, tp) in future:
                pending += 1
                rows.append(("PENDING", tp, bid, want, f"{got}  (future replica in {future[(bid, tp)]})"))
            else:
                wrong += 1
                rows.append(("WRONG", tp, bid, want, str(got)))

    for kind, tp, bid, want, got in rows:
        print(f"  {kind:8} {tp:<12} broker {bid}  proposal said {want}  actual {got}")
    print(f"\n  {ok} replicas landed exactly where the proposal said")
    print(f"  {wrong} did NOT  <-- these would mean the printed log dirs are wrong")
    print(f"  {pending} still pending as Kafka 3.7.2 'future' replicas "
          f"(restart the broker and re-run: that is the known JBOD bug, not a bad prediction)")
    return 1 if wrong else 0


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print(__doc__)
        sys.exit(2)
    sys.exit(main(sys.argv[1]))
