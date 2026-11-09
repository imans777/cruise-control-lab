#!/usr/bin/env python3
"""Stop a real INTER-broker execution mid-flight, and read how it is reported.

PR #2 is meant to make the intra-broker stop behave like the inter-broker one, so
"are stopped movements reported the same way on both paths?" has to be asked of a
real inter-broker execution rather than inferred from the diff. That is what this
does, and the answer it produced (2026-10-23) is: identically -- the in-flight
reassignment is marked DEAD, carried in the same `[Stopped: [...]]` list, and
immediately counted as finished work.

Two things make this harder than the intra-broker case and both are encoded here:

  * **The stop has to be fired within a few seconds of a task going IN_PROGRESS.**
    `setThrottles` writes the throttle configs and then verifies them by reading
    them back, and on Kafka 3.7.2 a config write is not visible to the next read
    (HARNESS.md), so the executor pays ~40 s of 10 s backoffs BEFORE the first
    reassignment starts. A stop fired on a timer, or 20 s after the first task
    appears, lands after a ~40 s move has already completed -- which reports
    honestly and tests nothing. So: poll for `numInProgressPartitionMovements > 0`,
    wait only `--grace` seconds, then stop.
  * **The executor-state keys for inter-broker are the UNPREFIXED ones** --
    `numInProgressPartitionMovements`, `numPendingPartitionMovements`,
    `numFinishedPartitionMovements`, `finishedDataMovement`, `totalDataToMove` --
    while intra-broker has `...Intra...` in every name. Reading the intra names on
    an inter-broker execution silently gives None and the trigger never fires.

The request needs a plan that moves DATA: `excluded_topics=big|idle`, because
ReplicaDistributionGoal balances replica COUNT and a zero-byte `idle` replica does
that as well as a 60 MB `hot` one. `./pr2/run.sh 8` arranges the rest.

    pr2/interstop.py <label> [--throttle 4194304] [--grace 5] [--timeout 900]
"""
import argparse
import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import stopexec as S                                        # noqa: E402

LOG_MARKERS = (
    "inter-broker partition movements",
    "Finished tasks:",
    "Inter-broker partition movements stopped",
    "User requested to stop",
    "Execution finished",
    "Execution failed",
)


def main(argv):
    ap = argparse.ArgumentParser()
    ap.add_argument("label")
    ap.add_argument("--throttle", type=int, default=4194304,
                    help="replication_throttle in bytes/s. 4 MB/s is above the ~3 MB/s "
                         "floor HARNESS.md derives for C=1 (throttle >= 6*C*W); below it a "
                         "follower under retention pressure sawtooths forever.")
    ap.add_argument("--grace", type=float, default=5,
                    help="seconds to let the move run after it is seen IN_PROGRESS")
    ap.add_argument("--timeout", type=int, default=900)
    args = ap.parse_args(argv)

    st0 = S.executor_state(verbose=False)
    if st0.get("state") != "NO_TASK_IN_PROGRESS":
        print(f"FATAL: executor is {st0.get('state')} -- refusing to start")
        return 1

    url = (S.CC + "/rebalance?dryrun=false&json=true&verbose=true"
           "&goals=ReplicaDistributionGoal&skip_hard_goal_check=true"
           "&excluded_topics=big%7Cidle"
           f"&replication_throttle={args.throttle}&concurrent_partition_movements_per_broker=1")
    build = "unknown"
    try:
        build = open(os.path.join(S.LAB, "cc", ".running-build")).read().strip().replace("\t", " ")
    except OSError:
        pass
    offset = os.path.getsize(S.CC_LOG) if os.path.exists(S.CC_LOG) else 0
    print(f"label   : {args.label}\nbuild   : {build}\nrequest : POST {url.split('/kafkacruisecontrol/')[-1]}")

    res = {}
    threading.Thread(target=lambda: res.setdefault("r", S.post(url)), daemon=True).start()
    t0 = time.time()
    stopped = idle = None
    seen = False
    samples = []
    while True:
        st = S.executor_state()
        state = st.get("state", "?")
        inflight = st.get("numInProgressPartitionMovements") or 0
        row = {
            "t": round(time.time() - t0, 1), "state": state, "inflight": inflight,
            "pending": st.get("numPendingPartitionMovements"),
            "finished": st.get("numFinishedPartitionMovements"),
            "total": st.get("numTotalPartitionMovements"),
            "finishedMB": st.get("finishedDataMovement"),
            "totalMB": st.get("totalDataToMove"),
        }
        samples.append(row)
        print("  t=%6.1f %-46s inflight %s  pend %s  fin %s/%s  %s/%s MB"
              % (row["t"], state, inflight, row["pending"], row["finished"],
                 row["total"], row["finishedMB"], row["totalMB"]), flush=True)
        if state in S.TASK_IN_PROGRESS_STATES:
            seen = True
        if stopped is None and seen and inflight > 0:
            time.sleep(args.grace)
            code, body, _h = S.post(S.CC + "/stop_proposal_execution?json=true", timeout=120)
            stopped = round(time.time() - t0, 1)
            print(f"    >>> t={stopped}s STOP POSTed (HTTP {code}); {inflight} reassignment(s) in flight",
                  flush=True)
        if seen and state == "NO_TASK_IN_PROGRESS":
            idle = round(time.time() - t0, 1)
            break
        if time.time() - t0 > args.timeout:
            print("TIMEOUT", flush=True)
            break
        time.sleep(2)

    with open(S.CC_LOG, "rb") as fh:
        fh.seek(offset)
        chunk = fh.read().decode("utf-8", "replace")
    log = [l.strip() for l in chunk.splitlines() if any(m in l for m in LOG_MARKERS)]

    print("\n" + "=" * 78)
    print(f"{args.label}   build {build}")
    print("=" * 78)
    print(f"stop fired at : t={stopped}s")
    print(f"executor idle : t={idle}s" + (f"   (stop -> idle {round(idle - stopped, 1)}s)"
                                          if stopped and idle else ""))
    print("\nINTER-BROKER LOG SLICE")
    for line in log:
        print("  " + line[:320])
    print("\nRead the two lines after the stop together: a DEAD task is counted by")
    print("numFinishedInterBrokerPartitionMovements() (COMPLETED + DEAD + ABORTED) and")
    print("credited in finishedInterBrokerDataMovementInMB, so the progress line reports")
    print("it as moved data while the summary line says '0 tasks completed'. The same")
    print("arithmetic applies to the intra-broker counters -- it is not a divergence.")

    out = os.path.join(S.LAB, "pr2", "runs", "inter")
    os.makedirs(out, exist_ok=True)
    path = os.path.join(out, f"{args.label}.txt")
    with open(path, "w") as fh:
        for r in samples:
            fh.write("t=%6.1f %-46s inflight %s pend %s fin %s/%s %s/%s MB\n"
                     % (r["t"], r["state"], r["inflight"], r["pending"], r["finished"],
                        r["total"], r["finishedMB"], r["totalMB"]))
        fh.write(f"\nstop at {stopped}s, idle at {idle}s\n\n=== LOG ===\n")
        fh.write("\n".join(log) + "\n")
    print(f"\nsaved {os.path.relpath(path, S.LAB)}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
