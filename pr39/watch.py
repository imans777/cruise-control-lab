#!/usr/bin/env python3
"""Follow one request with queue_rebalance_disk through /state and /user_tasks, once a second.

  ./pr39/watch.py --uuid <user task id> [--stop-when inter|queued] [--timeout 900]

Prints every change of (executor state, reason suffix, queuedExecution, user task status). With --stop-when, POSTs
stop_proposal_execution once: 'inter' as soon as inter-broker movements are in progress, 'queued' as soon as the executor
is reserved for the queued disk rebalance (GENERATING_PROPOSALS_FOR_EXECUTION with "(queued" in the reason).
Ends once the executor is idle and the user task is completed (or at --timeout). Exit status 0.
"""
import argparse, json, time, urllib.request
CC = "http://localhost:9090/kafkacruisecontrol"
def get(path):
    with urllib.request.urlopen(f"{CC}/{path}", timeout=10) as r:
        return json.load(r)
def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--uuid", required=True); ap.add_argument("--stop-when")
    ap.add_argument("--timeout", type=float, default=900); a = ap.parse_args()
    t0, last, stopped, phases = time.time(), None, False, []
    while time.time() - t0 < a.timeout:
        try:
            e = get("state?substates=executor&json=true")["ExecutorState"]
            tasks = get(f"user_tasks?user_task_ids={a.uuid}&json=true").get("userTasks", [])
        except Exception as ex:
            time.sleep(1); continue
        st, reason, queued = e.get("state"), e.get("triggeredTaskReason", ""), e.get("queuedExecution")
        status = tasks[0].get("Status") if tasks else "?"
        suffix = "(queued REBALANCE_DISK)" if "(queued" in (reason or "") else ""
        cur = (st, suffix, queued, status)
        t = round(time.time() - t0, 1)
        if cur != last:
            print(f"  +{t:5.1f}s  {st:48} {suffix:24} queuedExecution={queued!s:15} userTask={status}", flush=True)
            phases.append(cur); last = cur
        if a.stop_when and not stopped:
            hit = (a.stop_when == "inter" and st == "INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS") or \
                  (a.stop_when == "queued" and st == "GENERATING_PROPOSALS_FOR_EXECUTION" and suffix)
            if hit:
                req = urllib.request.Request(f"{CC}/stop_proposal_execution?json=true", method="POST")
                with urllib.request.urlopen(req, timeout=30) as r:
                    print(f"  +{t:5.1f}s  POST stop_proposal_execution -> HTTP {r.status}", flush=True)
                stopped = True
        if st == "NO_TASK_IN_PROGRESS" and status in ("Completed", "CompletedWithError") and len(phases) > 1:
            break
        # Poll fast while waiting to stop the queued disk rebalance: the executor is reserved for it only briefly.
        time.sleep(0.2 if a.stop_when == "queued" and not stopped else 1)
if __name__ == "__main__":
    main()
