#!/usr/bin/env python3
"""What the anomaly detector did about the disks -- and whether it looked at all.

    ./pr26/anomalies.py                one snapshot
    ./pr26/anomalies.py --wait 420     poll until the verdict is decided

Exit code IS the verdict, because "no violation reported" has four different
meanings and a scenario that cannot tell them apart proves nothing:

    0  detected      an intra-broker goal violation is in /state
    1  quiet         the goal WAS evaluated and reported no violation
    2  skipped       the JBOD gate: no broker's capacity declares multiple logdirs
    3  incomplete    load completeness requirement not met -- the goal never ran
    4  no-goals      the detection goal list is empty
    5  undecided     no detection cycle has happened yet

Verdicts 1 and 3 both show up as an empty recentIntraBrokerGoalViolations, and
confusing them is how this rig first "proved" that commit 3's threshold
multiplier worked when the detector had in fact not evaluated the goal: after a
Cruise Control restart the intra-broker usage goal needs several more minutes
than LoadMonitor's own "windows ready" to meet its completeness requirement.
So the state endpoint is read next to Cruise Control's own log lines, which need
the detector package at DEBUG (pr26/cc.sh does that by default).
"""
import json
import os
import re
import sys
import time
import urllib.request

LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LOG = os.path.join(LAB, "logs", "kafkacruisecontrol.log")
CC = "http://localhost:9090/kafkacruisecontrol"
TYPE = "INTRA_BROKER_GOAL_VIOLATION"
CODES = {0: "detected", 1: "quiet", 2: "skipped(no JBOD)", 3: "incomplete(goal never ran)",
         4: "no-goals", 5: "undecided(no cycle yet)"}

# What the detector says about the intra-broker check, newest-wins.
MARKS = (
    (re.compile(r"Detecting if (IntraBroker\w+) is violated"), "evaluated"),
    (re.compile(r"Skipping intra-broker goal violation detection for (\S+) because load completeness"), "incomplete"),
    (re.compile(r"Skipping intra-broker goal violation detection because the capacity of no broker"), "nojbod"),
    (re.compile(r"Skipping intra-broker goal violation detection because broker capacities cannot"), "nocapacity"),
)


def detection_goals_emptied():
    """True if the running config DEFINES an empty intra-broker detection goal list.

    shouldDetectIntraBrokerGoalViolations() returns on an empty goal list without
    logging anything at any level, so this is the only way to tell "turned off" from
    "no cycle yet". The merged properties file is what the running process was
    handed by start-cc.sh.
    """
    merged = os.path.join(LAB, "cc", "cruisecontrol-lab.properties")
    if not os.path.exists(merged):
        return False
    emptied = False
    for line in open(merged, errors="replace"):
        if line.startswith("anomaly.detection.intra.broker.goals="):
            emptied = not line.split("=", 1)[1].strip()
    return emptied


def state():
    with urllib.request.urlopen(f"{CC}/state?substates=anomaly_detector&json=true", timeout=30) as r:
        return json.load(r)["AnomalyDetectorState"]


def last_detector_mark(since):
    """(mark, line) for the most recent intra-broker decision after `since` epoch."""
    if not os.path.exists(LOG):
        return None, None
    hit = (None, None)
    with open(LOG, errors="replace") as f:
        for line in f:
            m = re.match(r"\[(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d)", line)
            if not m:
                continue
            t = time.mktime(time.strptime(m.group(1), "%Y-%m-%d %H:%M:%S"))
            if t < since:
                continue
            for pat, mark in MARKS:
                if pat.search(line):
                    hit = (mark, line.strip())
    return hit


def show(s, since):
    known = s.get("selfHealingEnabled", []) + s.get("selfHealingDisabled", [])
    have_type = TYPE in known
    print(f"  anomaly types this build knows : {len(known)}"
          + ("" if have_type else "   -- no INTRA_BROKER_GOAL_VIOLATION: this is not the PR build"))
    if have_type:
        print(f"  self-healing for it            : "
              + ("ENABLED" if TYPE in s.get("selfHealingEnabled", []) else "disabled"))
    for key, label in (("recentIntraBrokerGoalViolations", "intra-broker"),
                       ("recentGoalViolations", "inter-broker")):
        recent = s.get(key)
        if recent is None:
            print(f"  recent {label} violations  : (no such field in this build)")
            continue
        print(f"  recent {label} violations  : {len(recent)}")
        for a in recent[:4]:
            fix = a.get("fixableViolatedGoals") or []
            unfix = a.get("unfixableViolatedGoals") or []
            when = a.get("detectionDate") or time.strftime("%H:%M:%S", time.localtime(
                (a.get("detectionMs") or 0) / 1000))
            print(f"      {when}  status={a.get('status')}")
            print(f"        fixable  : {', '.join(fix) or '-'}")
            print(f"        unfixable: {', '.join(unfix) or '-'}")
    mark, line = last_detector_mark(since)
    if line:
        print(f"  the detector's own last word   : {line.split('] ', 1)[-1]}")
    if s.get("recentIntraBrokerGoalViolations"):
        return 0
    if mark is None and detection_goals_emptied():
        return 4
    return {"evaluated": 1, "nojbod": 2, "incomplete": 3, "nocapacity": 3, None: 5}[mark]


def main():
    wait = 0
    if "--wait" in sys.argv:
        wait = int(sys.argv[sys.argv.index("--wait") + 1])
    # Only lines from this process's lifetime count: an older run's verdict sits
    # in the same log file and would be read as this one's.
    since = time.time() - 30
    deadline = time.time() + wait
    while True:
        code = show(state(), since)
        decided = code in (0, 1, 2, 4)
        if decided or time.time() >= deadline:
            print(f"  VERDICT: {CODES[code]}")
            sys.exit(code)
        print(f"  ... {CODES[code]}, {int(deadline - time.time())}s left")
        time.sleep(15)


if __name__ == "__main__":
    main()
