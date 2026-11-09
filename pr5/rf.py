#!/usr/bin/env python3
"""topic_configuration (replication_factor) requests, in either form, and what came back.

  ./pr5/rf.py dry  <out> <topic-regex> <rf> [extra-query]
  ./pr5/rf.py dry  <out> --body '{"2":"lab-pr5-off","1":"lab-pr5-off2"}' [extra-query]
  ./pr5/rf.py exec <out> <topic-regex> <rf> [extra-query]          POST once (dryrun=false)
  ./pr5/rf.py exec <out> --body '{...}' [extra-query]
  ./pr5/rf.py wide <broker> [--no-internal]      print the body putting every topic with a replica
                                                 on <broker> at RF-1 (from kafka-topics --describe)

Prints the HTTP code, the error message if any, and one line per proposal (old -> new replicas,
marking which broker was REMOVED). The JSON body form re-sends the same body plus the User-Task-ID
on every poll (an async POST is identified by its parameters, body included). An execution is
POSTed exactly ONCE; its plan is fetched afterwards from user_tasks, never by re-POSTing.
"""
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request

LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CC = "http://localhost:9090/kafkacruisecontrol"


def post(q, body=None, uid=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(f"{CC}/{q}", data=data, method="POST")
    if body is not None:
        req.add_header("Content-Type", "application/json")
    if uid:
        req.add_header("User-Task-ID", uid)
    try:
        with urllib.request.urlopen(req, timeout=300) as r:
            return r.status, r.headers.get("User-Task-ID"), r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.headers.get("User-Task-ID"), e.read().decode()


def run(out, args, dry):
    if args[0] == "--body":
        body = {"replication_factor": {"topic_by_replication_factor": json.loads(args[1])}}
        q = f"topic_configuration?dryrun={'true' if dry else 'false'}&json=true&verbose=true" + (("&" + args[2]) if len(args) > 2 else "")
    else:
        body = None
        q = (f"topic_configuration?topic={args[0]}&replication_factor={args[1]}&dryrun={'true' if dry else 'false'}"
             f"&json=true&verbose=true" + (("&" + args[2]) if len(args) > 2 else ""))
    code, uid, text = post(q, body)
    if dry:
        n = 0
        while code == 202 and n < 120:
            time.sleep(3)
            n += 1
            code, _, text = post(q, body, uid)
    open(out, "w").write(text)
    print(f"  {'DRY ' if dry else 'EXEC'} {q.split('?')[1][:150]}{' body=' + json.dumps(body['replication_factor']['topic_by_replication_factor']) if body else ''}")
    print(f"    HTTP {code}  user-task-id {uid}")
    try:
        d = json.loads(text)
    except ValueError:
        print("    " + text[:300])
        return code
    if "errorMessage" in d:
        print("    error: " + d["errorMessage"].split("\n")[0][:400])
        return code
    show(d)
    return code


def show(d):
    s = d.get("summary", {})
    print(f"    proposals {len(d.get('proposals', []))}, numReplicaMovements {s.get('numReplicaMovements')}, dataToMoveMB {s.get('dataToMoveMB')}")
    for p in sorted(d.get("proposals", []), key=lambda p: (p["topicPartition"]["topic"], p["topicPartition"]["partition"])):
        tp = f"{p['topicPartition']['topic']}-{p['topicPartition']['partition']}"
        old, new = p["oldReplicas"], p["newReplicas"]
        gone = [b for b in old if b not in new]
        added = [b for b in new if b not in old]
        print(f"      {tp:26} {str(old):10} -> {str(new):10}" + (f"  removed {gone}" if gone else "") + (f"  added {added}" if added else ""))
    bad = [g for g in d.get("goalSummary", []) if g.get("status") == "VIOLATED"]
    if bad:
        print("    VIOLATED: " + ", ".join(g["goal"] for g in bad))


def wide(broker, no_internal):
    out = subprocess.run(["docker", "compose", "exec", "-T", "kafka1", "/opt/kafka/bin/kafka-topics.sh",
                          "--bootstrap-server", "kafka1:9092", "--describe"], cwd=LAB, capture_output=True, text=True,
                         stdin=subprocess.DEVNULL).stdout
    rf, on = {}, set()
    for line in out.splitlines():
        m = re.search(r"Topic: (\S+)\s+Partition: \d+\s+Leader: \S+\s+Replicas: (\S+)", line)
        if m:
            reps = m.group(2).split(",")
            rf[m.group(1)] = len(reps)
            if str(broker) in reps:
                on.add(m.group(1))
    by = {}
    for t in sorted(on):
        if no_internal and t.startswith("__"):
            continue
        if rf[t] > 1:
            by.setdefault(str(rf[t] - 1), []).append(re.escape(t))
    print(json.dumps({k: "|".join(v) for k, v in by.items()}))


if __name__ == "__main__":
    a = sys.argv[1:]
    if not a:
        sys.exit(__doc__)
    if a[0] == "wide":
        wide(int(a[1]), "--no-internal" in a)
    elif a[0] in ("dry", "exec"):
        run(a[1], a[2:], a[0] == "dry")
    else:
        sys.exit(__doc__)
