#!/usr/bin/env python3
"""Capture, show and diff the plan Cruise Control answers with, for PR #7.

    ./pr7/plan.py capture <label> [--inter]   dry run -> pr7/runs/<label>.json + a summary
    ./pr7/plan.py show    <label>
    ./pr7/plan.py diff    <labelA> <labelB>

Why a capture is not just the response body: the thing PR #7 changes is a BAND,
and a band is only visible through what the goal did with it. Four readings
together are the plan:

  * numIntraBrokerReplicaMovements / intraBrokerDataToMoveMB -- how much it moved;
  * the set of (topic, partition) in `proposals` -- WHICH replicas it chose. An
    intra-broker proposal never names a log dir (ExecutionProposal maps replicas
    through brokerId() only), so this is as specific as the proposal list gets;
  * loadAfterOptimization[].DiskState[logdir].DiskMB -- the resulting per-disk
    layout, which IS the log-dir detail the proposals omit;
  * goalSummary[].status -- FIXED / NO-ACTION / VIOLATED, cluster-wide and binary.

Every capture records the build and the two thresholds that were on :9090
(cc/.running-pr7, written by pr7/cc.sh) so a diff can refuse a mislabelled pair:
a capture labelled `pr-intra-1.4` that was actually answered by the base build is
a silently wrong A/B, and that class of mistake has happened in this lab before.
"""
import json
import subprocess
import sys
from pathlib import Path

LAB = Path(__file__).resolve().parent.parent
RUNS = LAB / "pr7" / "runs"
STAMP = LAB / "cc" / ".running-pr7"

DISK_QUERY = "rebalance?rebalance_disk=true&dryrun=true&verbose=true"
# skip_hard_goal_check: this asks ONE soft goal in isolation, which the sanity
# check otherwise refuses. The inter-broker goal is the point, not the preamble.
INTER_QUERY = ("rebalance?dryrun=true&verbose=true&skip_hard_goal_check=true"
               "&goals=DiskUsageDistributionGoal")


def running():
    if not STAMP.exists():
        return dict(build="?", disk="?", intra="?", cap="?")
    # The stamp's FIRST line is the cell; cc.sh appends overlay/log/pid lines after it.
    first = STAMP.read_text().splitlines()[0]
    side, disk, intra, cap = first.split("\t")
    return dict(build=side, disk=disk, intra=intra, cap=cap)


def owner():
    """Which PR's cc.sh launched the Cruise Control that is serving :9090.

    The lab has one :9090 and every cc.sh kills by `pkill -f KafkaCruiseControlMain`,
    which matches ANY session's CC. So a second Claude Code session working another PR
    silently takes :9090 over, and cc/.running-* still names your cell -- it is written
    by your cc.sh and nobody updates it when someone else wins. On 2026-10-23 a capture
    was answered by another session's non-JBOD build that way.

    The stamp cannot answer this; the process can. A CC's stdout is the per-cell .out
    file its own cc.sh redirected it to, so the path names the owner.
    """
    pids = subprocess.run(["pgrep", "-f", "java.*KafkaCruiseControlMain"],
                          capture_output=True, text=True).stdout.split()
    if not pids:
        return None, "no Cruise Control process is running"
    out = subprocess.run(["lsof", "-p", pids[0], "-a", "-d", "1"],
                         capture_output=True, text=True).stdout.splitlines()
    path = out[-1].split()[-1] if len(out) > 1 else "?"
    return path, f"pid {pids[0]}, stdout {path}"


def capture(label, inter=False):
    path, who = owner()
    if path is None or "/pr7/runs/logs/" not in path:
        sys.exit(f"REFUSING to capture '{label}': :9090 is not served by a pr7 build "
                 f"({who}).\n  Another session may have taken it over -- re-run "
                 f"./pr7/cc.sh to claim it, and expect to lose it again while they work.")
    out = RUNS / f"{label}.json"
    RUNS.mkdir(parents=True, exist_ok=True)
    query = INTER_QUERY if inter else DISK_QUERY
    r = subprocess.run([str(LAB / "ask.sh"), "-j", "-o", str(out), query],
                       capture_output=True, text=True)
    print(r.stdout.strip().splitlines()[0] if r.stdout.strip() else r.stderr.strip())
    if not out.exists():
        sys.exit(f"FATAL: no body saved; CC said: {r.stdout}{r.stderr}")
    body = json.loads(out.read_text())
    if "summary" not in body:
        # A 500 body has errorMessage/stackTrace and no plan. The one worth naming:
        # "Missing disk information for disk ... on broker Broker[... logdirs=[<one>]]"
        # is Cruise Control still building its JBOD disk map, NOT a wrong capacity
        # file -- the same text appears when the capacity file really is wrong. The
        # giveaway is the broker's own logdirs list in the message being short.
        msg = body.get("errorMessage", "<no errorMessage>")
        print(f"    NO PLAN -- {msg[:220]}")
        if "Missing disk information" in msg:
            print("    This is the disk-map warm-up race: wait_model_ready only checks windows")
            print("    and partition counts, not that every log dir is in the model yet. Retry.")
        sys.exit(2)
    body["_lab"] = dict(label=label, mode="inter" if inter else "disk", **running())
    out.write_text(json.dumps(body, indent=2))
    show(label)


def digest(body):
    s = body["summary"]
    props = sorted(f"{p['topicPartition']['topic']}-{p['topicPartition']['partition']}"
                   for p in body.get("proposals") or [])
    # An INTER-broker request builds a model with no disks in it at all -- the
    # brokers carry DiskMB/DiskPct and no DiskState -- so fall back to the broker
    # row there. That absence is a property of the request, not of this PR.
    def rows(which):
        out = {}
        for b in body[which]["brokers"]:
            st = b.get("DiskState")
            if st:
                for ld, v in sorted(st.items()):
                    out[f"b{b['Broker']}/{ld.rsplit('/', 1)[-1]}"] = round(v["DiskMB"])
            else:
                out[f"b{b['Broker']}"] = f"{round(b['DiskMB'])}MB/{b['DiskPct']:.2f}%"
        return out

    layout = rows("loadAfterOptimization")
    before = rows("loadBeforeOptimization")
    return dict(
        lab=body.get("_lab", {}),
        intra_moves=s["numIntraBrokerReplicaMovements"],
        intra_mb=s["intraBrokerDataToMoveMB"],
        inter_moves=s["numReplicaMovements"],
        inter_mb=s["dataToMoveMB"],
        partitions=props,
        goals={g["goal"]: g["status"] for g in body["goalSummary"]},
        times={g["goal"]: g["optimizationTimeMs"] for g in body["goalSummary"]},
        before=before,
        after=layout,
    )


def fmt_layout(d):
    out = []
    for b in (1, 2, 3):
        cells = " ".join(f"{k.split('/')[1]}={v:5d}" for k, v in d.items() if k.startswith(f"b{b}/"))
        if not cells:
            cells = str(d.get(f"b{b}", "-"))
        out.append(f"      b{b}  {cells}")
    return "\n".join(out)


def show(label):
    body = json.loads((RUNS / f"{label}.json").read_text())
    d = digest(body)
    lab = d["lab"]
    print(f"  {label}: build={lab.get('build')} disk.balance.threshold={lab.get('disk')} "
          f"intra={lab.get('intra')} capacity={lab.get('cap')} mode={lab.get('mode')}")
    print(f"    intra-broker: {d['intra_moves']} moves, {d['intra_mb']} MB"
          f"    inter-broker: {d['inter_moves']} moves, {d['inter_mb']} MB")
    print(f"    goals: " + ", ".join(f"{g.replace('Goal', '')}={s}" for g, s in d["goals"].items()))
    if d["partitions"]:
        print(f"    partitions in the plan: {', '.join(d['partitions'])}")
    print("    per-disk MB after:")
    print(fmt_layout(d["after"]))
    return d


def diff(a, b):
    da = digest(json.loads((RUNS / f"{a}.json").read_text()))
    db = digest(json.loads((RUNS / f"{b}.json").read_text()))
    la, lb = da["lab"], db["lab"]
    print(f"  A {a}: build={la.get('build')} disk={la.get('disk')} intra={la.get('intra')} cap={la.get('cap')}")
    print(f"  B {b}: build={lb.get('build')} disk={lb.get('disk')} intra={lb.get('intra')} cap={lb.get('cap')}")
    if la.get("build") == "?" or lb.get("build") == "?":
        print("  WARNING: a capture has no build stamp -- it was not taken through pr7/cc.sh")
    if da["before"] != db["before"]:
        drift = {k: (da["before"][k], db["before"][k])
                 for k in da["before"] if da["before"][k] != db["before"][k]}
        print(f"  NOTE: the cluster itself differs between the two captures: "
              + ", ".join(f"{k} {x} -> {y}" for k, (x, y) in list(drift.items())[:4]))
        print("        Stop the load (./stop-load.sh) for an exact A/B, and check the capacity file.")
    same = True
    for key, name in (("intra_moves", "intra-broker moves"), ("intra_mb", "intra-broker MB"),
                      ("inter_moves", "inter-broker moves"), ("inter_mb", "inter-broker MB"),
                      ("partitions", "partitions chosen"), ("goals", "goal statuses"),
                      ("after", "per-disk layout after")):
        if da[key] == db[key]:
            continue
        same = False
        print(f"  DIFFERS -- {name}:")
        if key == "after":
            for k in da[key]:
                if da[key][k] != db[key][k]:
                    print(f"      {k}: {da[key][k]} -> {db[key][k]}")
        else:
            print(f"      A: {da[key]}")
            print(f"      B: {db[key]}")
    print("  IDENTICAL PLANS" if same else "  PLANS DIFFER")
    return same


def main(argv):
    if len(argv) < 2:
        sys.exit(__doc__)
    cmd = argv[1]
    if cmd == "capture":
        capture(argv[2], inter="--inter" in argv)
    elif cmd == "show":
        show(argv[2])
    elif cmd == "diff":
        diff(argv[2], argv[3])
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main(sys.argv)
