#!/usr/bin/env python3
"""Run ONE real intra-broker execution, stop it mid-move, and report what happened.

This is the only way to test PR #2. The change is entirely inside
`Executor.waitForIntraBrokerReplicaTasksToFinish()` on the `_stopSignal` path, so
no dry run reaches it, no unit test can show the Kafka-side effect, and the whole
claim is about a cluster state: after `POST /stop_proposal_execution` the replicas
that were mid-copy must be back on their ORIGINAL log dir with no future replica
left behind, instead of finishing the move.

What is measured, and why each observable was chosen:

  * **The future replicas, read off the host.** A log-dir move in progress is a
    directory `<topic>-<partition>.<uniqueId>-future` inside the DESTINATION log
    dir (Kafka's `UnifiedLog.logFutureDirName`), and the lab's log dirs are bind
    mounts, so `os.scandir` sees it with no RPC at all. That is the one signal
    that is both instant and unambiguous: `ExecutorState` usually never catches an
    intra-broker task IN_PROGRESS (see HARNESS.md), and `kafka-log-dirs` costs a
    ~2 s `docker compose exec` per sample. The authoritative `kafka-log-dirs`
    snapshot is still taken before and after, because the host view cannot tell a
    promoted replica from one that never moved.
  * **The stop is fired on OBSERVED progress, not on a timer.** `--stop-when mb:N`
    waits until some future replica actually holds N MB. A timer races the
    dispatch tick and lands either before the move starts (testing nothing) or
    after it finished (also testing nothing).
  * **stop -> idle wall time.** On the base build the executor waits for every
    in-flight move to complete, so with a throttle in force this is minutes; the
    PR should make it ~one progress tick plus the rollback.
  * **The placement delta.** The verdict is not what Cruise Control reports -- a
    failed intra-broker execution reports 100% completed (HARNESS.md) -- but
    whether each replica is on the log dir it started on.

The POST happens EXACTLY ONCE. Cruise Control's async protocol invites you to
re-send the request to collect the result, and for `dryrun=false` that starts a
SECOND execution once the task id stops being recognised. So the request is posted
from a background thread and everything afterwards watches the executor.

    pr2/stopexec.py <label> [--stop-when mb:40|now|never] [--endpoint rebalance|remove_disks]
                            [--logdirs 1-/var/lib/kafka/d1,...] [--extra k=v]
                            [--poll 1.0] [--timeout 2400] [--settle 15]

Writes pr2/runs/<label>.json (raw samples + verdict) and prints the report.
"""
import argparse
import json
import os
import re
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CC = "http://localhost:9090/kafkacruisecontrol"
CC_LOG = os.path.join(LAB, "logs", "kafkacruisecontrol.log")
NDISKS = int(os.environ.get("NDISKS", "4"))
BROKERS = (1, 2, 3)
MB = 1048576.0

TASK_IN_PROGRESS_STATES = {
    "INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS",
    "INTRA_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS",
    "LEADER_MOVEMENT_TASK_IN_PROGRESS",
    "STARTING_EXECUTION",
    "STOPPING_EXECUTION",
}

# The lines this PR's path writes, plus the ones that frame an execution. Kept as
# substrings rather than one regex so a changed wording still shows up somewhere.
LOG_MARKERS = (
    "intra-broker partition movements",          # start / progress / finished / stopped
    "Finished tasks:",                           # carries [Stopped: ...] on the PR
    "marked as dead to stop the execution",      # the PR's own DEBUG line
    "Waiting for the rollback",                  # the PR's own INFO line
    "Handling stopped intra-broker replica",     # the PR's own DEBUG line
    "Skip cancelling task",                      # the unknown-logdir skip
    "Encounter exception",                       # a rejected cancellation
    "Execution started",
    "Execution finished",
    "Killing execution for task",
    "User requested to stop the ongoing execution",
    "Waiting for ",                              # "Waiting for N tasks moving M MB to finish"
)


def get(url, timeout=30):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return r.status, r.read().decode("utf-8", "replace")


def post(url, timeout=600, task_id=None):
    req = urllib.request.Request(url, method="POST", data=b"")
    if task_id:
        req.add_header("User-Task-ID", task_id)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read().decode("utf-8", "replace"), dict(r.headers)
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace"), dict(e.headers)
    except Exception as e:                                   # noqa: BLE001
        return -1, repr(e), {}


def executor_state(verbose=True):
    url = f"{CC}/state?substates=executor&json=true" + ("&verbose=true" if verbose else "")
    try:
        _, body = get(url, timeout=20)
        return json.loads(body)["ExecutorState"]
    except Exception as e:                                   # noqa: BLE001
        return {"state": "UNREACHABLE", "error": repr(e)}


def dryrun_false_tasks():
    """How many dryrun=false user tasks CC has seen. Must grow by exactly one."""
    try:
        _, body = get(f"{CC}/user_tasks?json=true", timeout=20)
        return sum(1 for t in json.loads(body).get("userTasks", [])
                   if "dryrun=false" in t.get("RequestURL", ""))
    except Exception:                                        # noqa: BLE001
        return -1


def user_task_rows():
    try:
        _, body = get(f"{CC}/user_tasks?json=true", timeout=20)
        return json.loads(body).get("userTasks", [])
    except Exception:                                        # noqa: BLE001
        return []


# ---------------------------------------------------------------- host-side view
def dir_bytes(path):
    total = 0
    for root, _dirs, files in os.walk(path):
        for f in files:
            try:
                total += os.path.getsize(os.path.join(root, f))
            except OSError:
                pass
    return total


def host_scan(suffix="-future"):
    """{(broker, 'topic-partition'): (logdir, bytes)} for every <...>SUFFIX dir.

    Kafka names an in-flight log-dir move's directory `<topic>-<partition>.<id>-future`
    in the DESTINATION dir, and an asynchronously deleted one `<...>-delete`. The lab's
    log dirs are host bind mounts, so this needs no RPC and no broker round trip.
    """
    out = {}
    for b in BROKERS:
        for d in range(1, NDISKS + 1):
            base = os.path.join(LAB, f"b{b}", f"d{d}")
            try:
                entries = list(os.scandir(base))
            except OSError:
                continue
            for e in entries:
                if not e.is_dir() or not e.name.endswith(suffix):
                    continue
                tp = e.name.rsplit(".", 1)[0]
                out[(b, tp)] = (f"/var/lib/kafka/d{d}", dir_bytes(e.path))
    return out


def kafka_log_dirs():
    """{(broker, 'topic-partition'): {'logDir':..., 'size':..., 'future': bool}} -- authoritative."""
    cmd = ["docker", "compose", "exec", "-T", "kafka1",
           "/opt/kafka/bin/kafka-log-dirs.sh", "--bootstrap-server", "kafka1:9092", "--describe"]
    try:
        r = subprocess.run(cmd, cwd=LAB, capture_output=True, text=True, timeout=120,
                           stdin=subprocess.DEVNULL)
        payload = json.loads(r.stdout.strip().splitlines()[-1])
    except Exception as e:                                   # noqa: BLE001
        return {"error": repr(e)}
    out = {}
    for b in payload["brokers"]:
        for ld in b["logDirs"]:
            if ld.get("error"):
                out[(b["broker"], f"__ERROR__{ld['logDir']}")] = {"logDir": ld["logDir"],
                                                                  "error": ld["error"]}
                continue
            for p in ld["partitions"]:
                key = (b["broker"], p["partition"])
                rec = {"logDir": ld["logDir"], "size": p["size"], "future": p.get("isFuture", False)}
                if p.get("isFuture"):
                    out.setdefault(key, {}).setdefault("futures", []).append(rec)
                else:
                    cur = out.setdefault(key, {})
                    cur.update(rec)
    return out


def placement(snapshot):
    """{(broker, tp): logdir} of the CURRENT (non-future) replica."""
    return {k: v["logDir"] for k, v in snapshot.items()
            if isinstance(v, dict) and "logDir" in v and not k[1].startswith("__ERROR__")}


def futures_of(snapshot):
    return {k: v["futures"] for k, v in snapshot.items()
            if isinstance(v, dict) and v.get("futures")}


# ---------------------------------------------------------------- main
def main(argv):
    ap = argparse.ArgumentParser(add_help=True)
    ap.add_argument("label")
    ap.add_argument("--endpoint", default="rebalance", choices=["rebalance", "remove_disks"])
    ap.add_argument("--logdirs", default="",
                    help="remove_disks only: brokerid_and_logdirs, e.g. 1-/var/lib/kafka/d1")
    ap.add_argument("--stop-when", default="mb:40",
                    help="mb:N  stop once some future replica holds N MB (default 40); "
                         "now  stop as soon as the executor reports an in-progress state; "
                         "never  do not stop (control run)")
    ap.add_argument("--poll", type=float, default=1.0)
    ap.add_argument("--timeout", type=int, default=2400)
    ap.add_argument("--settle", type=int, default=15,
                    help="seconds to keep watching the host view after the executor goes idle, "
                         "because an interrupted move can be finished by Kafka unsupervised")
    ap.add_argument("--extra", default="", help="extra query parameters, verbatim")
    ap.add_argument("--fail", default="",
                    help="take a log dir away from its broker BEFORE firing the stop: "
                         "disk:<broker>:<dN>. Restore with ./faildisk.sh restore. Use the SOURCE "
                         "dir of an in-flight move to make describeReplicaLogDirs report a null "
                         "current logdir, which is the case PR #2's cancel path guards.")
    ap.add_argument("--fail-at-mb", type=float, default=0,
                    help="fire --fail once some future replica holds this many MB "
                         "(default: the same trigger as the stop, fired just before it)")
    args = ap.parse_args(argv)

    if args.endpoint == "rebalance":
        query = "rebalance?rebalance_disk=true&dryrun=false&verbose=true&json=true"
    else:
        if not args.logdirs:
            print("FATAL: --endpoint remove_disks needs --logdirs")
            return 1
        query = f"remove_disks?brokerid_and_logdirs={args.logdirs}&dryrun=false&json=true"
    if args.extra:
        query += "&" + args.extra.lstrip("&")
    url = f"{CC}/{query}"

    st0 = executor_state(verbose=False)
    if st0.get("state") != "NO_TASK_IN_PROGRESS":
        print(f"FATAL: executor is {st0.get('state')}, not NO_TASK_IN_PROGRESS -- refusing to start")
        return 1

    build = "unknown"
    try:
        build = open(os.path.join(LAB, "cc", ".running-build")).read().strip().replace("\t", " ")
    except OSError:
        pass
    log_offset = os.path.getsize(CC_LOG) if os.path.exists(CC_LOG) else 0
    tasks_before = dryrun_false_tasks()

    print(f"label              : {args.label}")
    print(f"build serving :9090: {build}")
    print(f"request            : POST {query}")
    print(f"stop trigger       : {args.stop_when}")
    stray = host_scan("-future")
    if stray:
        print(f"  WARNING: {len(stray)} future replica dir(s) exist BEFORE the run: "
              f"{sorted(k[1] for k in stray)}")
    print("taking the before placement (kafka-log-dirs) ...", flush=True)
    before = kafka_log_dirs()
    if "error" in before:
        print(f"FATAL: kafka-log-dirs failed: {before['error']}")
        return 1
    before_place = placement(before)
    print(f"  {len(before_place)} replicas")

    result = {}

    def do_post():
        status, body, headers = post(url)
        result["status"] = status
        result["body"] = body
        result["task_id"] = headers.get("User-Task-ID")

    t0 = time.time()
    threading.Thread(target=do_post, daemon=True).start()

    want_mb = float(args.stop_when.split(":", 1)[1]) if args.stop_when.startswith("mb:") else None
    samples, shape_last, seen_execution = [], None, False
    failed_at = None
    stop_at = None          # (t, [(broker, tp, logdir, mb)]) when the stop was fired
    stop_resp = None
    idle_at = None
    while True:
        now = time.time()
        st = executor_state()
        state = st.get("state", "?")
        fut = host_scan("-future")
        sample = {
            "t": round(now - t0, 2),
            "state": state,
            "futures": {f"{b}:{tp}": [ld, round(sz / MB, 1)] for (b, tp), (ld, sz) in sorted(fut.items())},
            "numFinished": st.get("numFinishedIntraBrokerPartitionMovements"),
            "numTotal": st.get("numTotalIntraBrokerPartitionMovements"),
            "finishedMB": st.get("finishedIntraBrokerDataMovement"),
            "totalMB": st.get("totalIntraBrokerDataToMove"),
            "inProgress": [t.get("proposal", {}).get("topicPartition", {}) for t in
                           (st.get("inProgressIntraBrokerPartitionMovement") or [])],
            "nPending": len(st.get("pendingIntraBrokerPartitionMovement") or []),
            "nInProgress": len(st.get("inProgressIntraBrokerPartitionMovement") or []),
            "nCompleted": len(st.get("completedIntraBrokerPartitionMovement") or []),
            "nDead": len(st.get("deadIntraBrokerPartitionMovement") or []),
            "nAborted": len(st.get("abortedIntraBrokerPartitionMovement") or []),
            "nAborting": len(st.get("abortingIntraBrokerPartitionMovement") or []),
        }
        samples.append(sample)
        if state in TASK_IN_PROGRESS_STATES:
            seen_execution = True

        shape = (state, tuple(sorted(sample["futures"].items())), sample["numFinished"],
                 sample["nPending"], sample["nInProgress"], sample["nDead"])
        if shape != shape_last:
            shape_last = shape
            inflight = ", ".join(f"{k}->{v[0].rsplit('/', 1)[1]} {v[1]}MB"
                                 for k, v in sample["futures"].items()) or "-"
            print(f"  t={sample['t']:7.1f}s {state:<46s} pend/prog/done/dead "
                  f"{sample['nPending']}/{sample['nInProgress']}/{sample['nCompleted']}/{sample['nDead']}"
                  f"  moving: {inflight}", flush=True)

        # --- take a disk away, on observed progress ------------------------------
        # Before the stop, so the executor's next progress check sees both at once:
        # that is the state in which cancelIntraBrokerReplicaMovements has to decide
        # what to do with a replica whose current logdir it can no longer resolve.
        if args.fail and failed_at is None:
            trigger = args.fail_at_mb or (want_mb or 0)
            if any(sz / MB >= trigger for _ld, sz in fut.values()):
                spec = args.fail.split(":")
                path = os.path.join(LAB, f"b{spec[1]}", spec[2])
                os.chmod(path, 0o000)
                with open(os.path.join(LAB, ".failed-disks"), "a") as fh:
                    fh.write(f"{spec[1]} {spec[2]}\n")
                failed_at = round(time.time() - t0, 2)
                print(f"    >>> t={failed_at}s INJECT: chmod 000 {path}", flush=True)
                time.sleep(5)       # let Kafka notice (measured at ~3 s on this rig)

        # --- fire the stop, on observed progress ---------------------------------
        if stop_at is None and args.stop_when != "never":
            ready = False
            if want_mb is not None:
                ready = any(sz / MB >= want_mb for _ld, sz in fut.values())
            else:                                   # "now"
                ready = seen_execution and state in TASK_IN_PROGRESS_STATES
            if ready:
                snap = [(b, tp, ld, round(sz / MB, 1)) for (b, tp), (ld, sz) in sorted(fut.items())]
                code, body, _h = post(f"{CC}/stop_proposal_execution?json=true", timeout=120)
                stop_at = (round(time.time() - t0, 2), snap)
                stop_resp = {"status": code, "body": body[:400]}
                print(f"    >>> t={stop_at[0]}s STOP POSTed (HTTP {code}); in flight at that moment: "
                      f"{', '.join(f'{b}:{tp} -> {ld} {mb}MB' for b, tp, ld, mb in snap) or 'nothing'}",
                      flush=True)

        if seen_execution and state == "NO_TASK_IN_PROGRESS":
            idle_at = round(now - t0, 2)
            break
        if now - t0 > args.timeout:
            print(f"\nTIMEOUT after {args.timeout}s in state {state}")
            break
        if not seen_execution and result.get("status", 200) not in (200, 202) and "status" in result:
            print(f"\nthe request was refused: HTTP {result['status']}")
            print(result["body"][:800])
            break
        time.sleep(args.poll)

    wall = round(time.time() - t0, 2)

    # --- the host view after the executor is done -------------------------------
    # An interrupted log-dir move can be finished by Kafka unsupervised (HARNESS.md),
    # so look again after a settle window rather than at the instant of idleness.
    settle = []
    for _ in range(max(1, args.settle // 3)):
        fut = host_scan("-future")
        settle.append({"t": round(time.time() - t0, 2),
                       "futures": {f"{b}:{tp}": [ld, round(sz / MB, 1)]
                                   for (b, tp), (ld, sz) in sorted(fut.items())}})
        time.sleep(3)

    print("taking the after placement (kafka-log-dirs) ...", flush=True)
    after = kafka_log_dirs()
    after_place = placement(after) if "error" not in after else {}
    tasks_after = dryrun_false_tasks()

    moved = {k: (before_place[k], after_place[k]) for k in before_place
             if k in after_place and before_place[k] != after_place[k]}
    vanished = sorted(k for k in before_place if k not in after_place)
    appeared = sorted(k for k in after_place if k not in before_place)
    leftover_future = host_scan("-future")
    leftover_delete = host_scan("-delete")

    # --- the log slice this run wrote -------------------------------------------
    log_lines = []
    if os.path.exists(CC_LOG):
        with open(CC_LOG, "rb") as fh:
            fh.seek(log_offset)
            chunk = fh.read().decode("utf-8", "replace")
        for line in chunk.splitlines():
            if any(m in line for m in LOG_MARKERS):
                log_lines.append(line.strip())

    # --- report -------------------------------------------------------------------
    print()
    print("=" * 78)
    print(f"{args.label}   build {build}")
    print("=" * 78)
    print(f"POST status            : {result.get('status')}   task {result.get('task_id')}")
    print(f"dryrun=false user tasks: {tasks_before} -> {tasks_after}"
          + ("" if tasks_after - tasks_before == 1 else "   <-- NOT exactly one execution!"))
    if failed_at is not None:
        print(f"disk failed at         : t={failed_at}s   ({args.fail})")
    if stop_at:
        print(f"stop fired at          : t={stop_at[0]}s   (HTTP {stop_resp['status']})")
        print(f"executor idle at       : t={idle_at}s")
        if idle_at is not None:
            print(f"STOP -> IDLE           : {round(idle_at - stop_at[0], 1)}s")
        print("in flight when stopped :")
        for b, tp, ld, mb in stop_at[1]:
            src = before_place.get((b, tp), "?")
            print(f"    b{b} {tp:<12s} {src} -> {ld}   {mb} MB copied")
    else:
        print(f"no stop was fired (--stop-when {args.stop_when}); executor idle at t={idle_at}s")
    print(f"total wall             : {wall}s")

    last = samples[-2] if len(samples) > 1 else samples[-1]
    print(f"last task counts       : pending {last['nPending']} in-progress {last['nInProgress']} "
          f"completed {last['nCompleted']} dead {last['nDead']} aborted {last['nAborted']}")
    print(f"CC progress line       : {last['numFinished']}/{last['numTotal']} tasks, "
          f"{last['finishedMB']}/{last['totalMB']} MB")

    print()
    print(f"PLACEMENT DELTA (log dir changed): {len(moved)}")
    for (b, tp), (src, dst) in sorted(moved.items()):
        was_in_flight = any(b == sb and tp == stp for sb, stp, _l, _m in (stop_at[1] if stop_at else []))
        print(f"    b{b} {tp:<12s} {src} -> {dst}" + ("   <-- was in flight at the stop" if was_in_flight else ""))
    if vanished:
        print(f"  replicas gone from the cluster: {vanished}")
    if appeared:
        print(f"  replicas new to the cluster   : {appeared}")
    print(f"future replicas left over : {len(leftover_future)} "
          f"{sorted(f'{b}:{tp}' for b, tp in leftover_future)}")
    print(f"async-delete dirs left    : {len(leftover_delete)} "
          f"{sorted(f'{b}:{tp}' for b, tp in leftover_delete)}")
    fut_after = futures_of(after)
    if fut_after:
        print(f"kafka-log-dirs still reports futures: "
              f"{sorted(f'{b}:{tp}' for b, tp in fut_after)}")

    print()
    print("CRUISE CONTROL LOG (this run only)")
    for line in log_lines:
        print("   " + line[:220])

    out = {
        "label": args.label, "build": build, "request": query, "stop_when": args.stop_when,
        "post": {k: v for k, v in result.items() if k != "body"},
        "post_body": (result.get("body") or "")[:20000],
        "stop_response": stop_resp,
        "t_fail": failed_at,
        "t_stop": stop_at[0] if stop_at else None,
        "stopped_inflight": stop_at[1] if stop_at else [],
        "t_idle": idle_at, "wall": wall,
        "tasks_before": tasks_before, "tasks_after": tasks_after,
        "moved": {f"{b}:{tp}": v for (b, tp), v in moved.items()},
        "vanished": [f"{b}:{tp}" for b, tp in vanished],
        "appeared": [f"{b}:{tp}" for b, tp in appeared],
        "leftover_future": {f"{b}:{tp}": v for (b, tp), v in leftover_future.items()},
        "leftover_delete": {f"{b}:{tp}": v for (b, tp), v in leftover_delete.items()},
        "futures_after": {f"{b}:{tp}": v for (b, tp), v in fut_after.items()},
        "settle": settle,
        "samples": samples,
        "log": log_lines,
        "user_tasks": user_task_rows()[-6:],
    }
    os.makedirs(os.path.join(LAB, "pr2", "runs"), exist_ok=True)
    path = os.path.join(LAB, "pr2", "runs", f"{args.label}.json")
    with open(path, "w") as fh:
        json.dump(out, fh, indent=1, default=str)
    print(f"\nsaved {os.path.relpath(path, LAB)}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
