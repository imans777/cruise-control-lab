#!/usr/bin/env python3
"""PR #15's persisted execution state, read from the outside.

  ./pr15/state.py                      show the live file (or say there is none)
  ./pr15/state.py show <file>          show any copy
  ./pr15/state.py watch <dir> <secs>   copy every new version of the file into <dir> (100 ms poll)
  ./pr15/state.py table <dir>          one line per copied version
  ./pr15/state.py corrupt garbage      write a truncated JSON document
  ./pr15/state.py corrupt version99    write a valid document claiming "version": 99
  ./pr15/state.py corrupt unreadable   write a valid empty document, then chmod 000
  ./pr15/state.py plant <file> [k=v]  put a saved copy back as the live file (mode 0600);
                                       k=v overrides a top-level field (SYNTHETIC -- say so)
  ./pr15/state.py cond <spec>          exit 0 when the live file satisfies <spec>, printing
                                       the in-progress tasks; the kill/TERM triggers:
        reorder:N    >= N INTER_BROKER_REPLICA_ACTION COMPLETED and >= N PENDING
        completed:N  >= N INTER_BROKER COMPLETED and >= 1 IN_PROGRESS
        leader:N     LEADER_MOVEMENT_TASK_IN_PROGRESS, >= N LEADER_ACTION COMPLETED, >= 2 PENDING
        intra:N      >= N INTRA_BROKER_REPLICA_ACTION COMPLETED and >= 1 IN_PROGRESS
  ./pr15/state.py clear                remove the live file and its .tmp/.corrupt siblings

The live file is executor.state.file.path relative to the JVM's cwd, i.e. the worktree:
$BUILDS_DIR/cc-pr15/fileStore/executionState.json for every PR cell (see cc.sh).

`watch` exists because the file is replaced by rename (save() writes <path>.tmp and
moves it over), so each version is a new inode -- polling the inode catches every
write, and the copies are what the write-ahead check is made of: before every
alterPartitionReassignments there must be a version listing that partition IN_PROGRESS.
"""
import collections
import hashlib
import json
import os
import shutil
import stat
import sys
import time

# STATE_PATH overrides it for the altpath cell (cc.sh records the cell's path in the stamp).
BUILDS = os.environ.get("BUILDS_DIR") or os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "builds")
LIVE = os.environ.get("STATE_PATH") or os.path.join(BUILDS, "cc-pr15", "fileStore", "executionState.json")


def summary(path):
    raw = open(path, "rb").read()
    d = json.loads(raw)
    tasks = collections.Counter((t.get("type", "?"), t.get("state", "?")) for t in d.get("tasks", []))
    by_type = collections.defaultdict(dict)
    for (ty, st), n in tasks.items():
        by_type[ty][st] = n
    p = d.get("parameters", {})
    return {
        "uuid": d.get("uuid"), "operation": d.get("operation"), "executorState": d.get("executorState"),
        "resumeCount": d.get("resumeCount"), "triggeredByUserRequest": d.get("triggeredByUserRequest"),
        "lastUpdateTimeMs": d.get("lastUpdateTimeMs"), "proposals": len(d.get("proposals", [])),
        "replicationThrottle": p.get("replicationThrottle"),
        "interConcurrency": p.get("interBrokerPartitionMovementConcurrency"),
        "strategy": p.get("replicaMovementStrategy"),
        "tasks": {k: dict(v) for k, v in by_type.items()},
        "in_progress": sorted(f"{t['topic']}-{t['partition']}" + (f"@b{t['brokerId']}" if t.get("brokerId") is not None else "")
                              for t in d.get("tasks", []) if t.get("state") == "IN_PROGRESS"),
        "sha": hashlib.sha256(raw).hexdigest()[:12],
    }


def show(path):
    if not os.path.exists(path):
        print(f"  no state file at {path}")
        return 1
    st = os.stat(path)
    print(f"  {path}  {stat.filemode(st.st_mode)}  {st.st_size} B  inode {st.st_ino}  mtime {time.strftime('%H:%M:%S', time.localtime(st.st_mtime))}")
    try:
        s = summary(path)
    except PermissionError:
        print("  (unreadable)")
        return 0
    except Exception as e:
        print(f"  (not parseable: {e})")
        return 0
    for k, v in s.items():
        print(f"    {k:24} {v}")
    return 0


def watch(outdir, secs):
    os.makedirs(outdir, exist_ok=True)
    last, n, end = None, 0, time.time() + secs
    while time.time() < end:
        try:
            st = os.stat(LIVE)
            key = (st.st_ino, st.st_mtime_ns, st.st_size)
            if key != last:
                n += 1
                dst = os.path.join(outdir, f"v{n:03d}-{time.strftime('%H%M%S')}{int(time.time() * 1000) % 1000:03d}.json")
                shutil.copyfile(LIVE, dst)
                last = key
        except FileNotFoundError:
            if last is not None and last != "gone":
                n += 1
                open(os.path.join(outdir, f"v{n:03d}-{time.strftime('%H%M%S')}-DELETED"), "w").close()
                last = "gone"
        except (PermissionError, OSError):
            pass
        time.sleep(0.1)
    print(f"  {n} version(s) captured into {outdir}")


def table(outdir):
    for f in sorted(os.listdir(outdir)):
        p = os.path.join(outdir, f)
        if f.endswith("DELETED"):
            print(f"  {f[:15]}  <file deleted>")
            continue
        try:
            s = summary(p)
        except Exception as e:
            print(f"  {f[:15]}  unparseable: {e}")
            continue
        tasks = " ".join(f"{ty.split('_')[0]}:{','.join(f'{k[:4]}={v}' for k, v in sorted(st.items()))}"
                         for ty, st in sorted(s["tasks"].items()))
        print(f"  {f[:15]}  {s['executorState']:<46} resume={s['resumeCount']}  {tasks}  inflight={s['in_progress']}")


def counts(d):
    c = collections.Counter((t.get("type"), t.get("state")) for t in d.get("tasks", []))
    return lambda ty, st: c.get((ty, st), 0)


def cond(spec):
    try:
        d = json.load(open(LIVE))
    except Exception:
        return 1
    kind, _, n = spec.partition(":")
    n = int(n or 1)
    c = counts(d)
    I, X, L = "INTER_BROKER_REPLICA_ACTION", "INTRA_BROKER_REPLICA_ACTION", "LEADER_ACTION"
    ok = {
        "reorder": c(I, "COMPLETED") >= n and c(I, "PENDING") >= n,
        "completed": c(I, "COMPLETED") >= n and c(I, "IN_PROGRESS") >= 1,
        "leader": d.get("executorState") == "LEADER_MOVEMENT_TASK_IN_PROGRESS" and c(L, "COMPLETED") >= n and c(L, "PENDING") >= 2,
        "intra": c(X, "COMPLETED") >= n and c(X, "IN_PROGRESS") >= 1,
    }[kind]
    if ok:
        print(" ".join(f"{t['topic']}-{t['partition']}" for t in d["tasks"] if t.get("state") == "IN_PROGRESS"))
    return 0 if ok else 1


def main(a):
    cmd = a[0] if a else "show"
    if cmd == "show":
        return show(a[1] if len(a) > 1 else LIVE)
    if cmd == "watch":
        return watch(a[1], float(a[2]))
    if cmd == "table":
        return table(a[1])
    if cmd == "plant":
        os.makedirs(os.path.dirname(LIVE), exist_ok=True)
        if os.path.exists(LIVE):
            os.chmod(LIVE, 0o600)
        d = json.load(open(a[1]))
        for kv in a[2:]:
            k, v = kv.split("=", 1)
            try:
                d[k] = json.loads(v)      # tasks=[] , resumeCount=3
            except ValueError:
                d[k] = v                  # executorState=STOPPING_EXECUTION
        open(LIVE, "w").write(json.dumps(d))
        os.chmod(LIVE, 0o600)
        return show(LIVE)
    if cmd == "cond":
        return cond(a[1])
    if cmd == "clear":
        for suffix in ("", ".tmp", ".corrupt"):
            p = LIVE + suffix
            if os.path.exists(p):
                os.chmod(p, 0o600)
                os.remove(p)
                print(f"  removed {p}")
        return 0
    if cmd == "corrupt":
        kind = a[1]
        os.makedirs(os.path.dirname(LIVE), exist_ok=True)
        if os.path.exists(LIVE):
            os.chmod(LIVE, 0o600)
        # A VALID v1 document with nothing in it: PersistedExecutionStateSerde.fromJson
        # requires parameters.kafkaAssignerMode and .skipInterBrokerReplicaConcurrencyAdjustment
        # (a bare "parameters": {} is parsed as CORRUPT, measured -- which is not the case
        # an empty-state scenario means to test).
        doc = {"version": 1, "uuid": "lab-empty", "reason": "lab", "operation": "EXECUTE_PROPOSALS",
               "triggeredByUserRequest": True, "startTimeMs": 0, "lastUpdateTimeMs": 0, "resumeCount": 0,
               "executorState": "INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS",
               "parameters": {"kafkaAssignerMode": False, "skipInterBrokerReplicaConcurrencyAdjustment": False},
               "proposals": [], "tasks": []}
        if kind == "garbage":
            open(LIVE, "w").write('{"version":1,"uuid":')
        elif kind == "version99":
            doc["version"] = 99
            open(LIVE, "w").write(json.dumps(doc))
        elif kind == "empty":
            open(LIVE, "w").write(json.dumps(doc))
        elif kind == "unreadable":
            open(LIVE, "w").write(json.dumps(doc))
            os.chmod(LIVE, 0)
        else:
            sys.exit("corrupt garbage|version99|unreadable|empty")
        print(f"  planted '{kind}' at {LIVE}, sha {hashlib.sha256(open(LIVE, 'rb').read()).hexdigest()[:12] if kind != 'unreadable' else '-'}")
        return 0
    sys.exit(__doc__)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
