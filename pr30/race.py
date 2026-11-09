#!/usr/bin/env python3
"""Wait for an ORDERED list of log lines, then fire one action at once.

  ./pr30/race.py <offset> <action> <regex> [<regex> ...]
      offset   byte offset into logs/kafkacruisecontrol.log (wc -c before the POST)
      action   stop | stopforce | kafka3 | term | kill9 | mark
               optionally "<action>+<seconds>" to wait that long after the last match
  RACE_LIMIT=600 (s) bounds the wait.

PR #30's scenarios are races against the executor's own steps: a stop that must land while
round 1's clearThrottles runs, a broker that must go down while the rates are being SET, a
SIGTERM that must land while a move is in flight. A timer cannot hit those windows; the
helper's own DEBUG lines (pr25/log4j2-rpc.properties) can. The log is polled every 50 ms and
followed across log4j's size rollover (the file shrinks -> start again from 0).

Prints the matched lines with their timestamps, the action time and its result, so a run
can be judged IN-WINDOW or not from its own output.
"""
import os
import re
import signal
import subprocess
import sys
import time
import urllib.request

LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LOG = os.path.join(LAB, "logs", "kafkacruisecontrol.log")
CC = "http://localhost:9090/kafkacruisecontrol"


def now():
    return time.strftime("%H:%M:%S") + f".{int(time.time() * 1000) % 1000:03d}"


def own_pid(pr):
    pid = subprocess.run("pgrep -f 'java.*KafkaCruiseControlMain' | head -1", shell=True,
                         capture_output=True, text=True).stdout.strip()
    out = subprocess.run(["lsof", "-p", pid, "-a", "-d", "1"], capture_output=True, text=True).stdout if pid else ""
    if f"/pr{pr}/runs/logs/" not in out:
        sys.exit(f"  REFUSED: the Cruise Control on :9090 (pid {pid or '-'}) is not this PR's")
    return int(pid)


def act(action):
    a, _, delay = action.partition("+")
    if delay:
        time.sleep(float(delay))
    t = now()
    if a in ("stop", "stopforce"):
        q = "stop_proposal_execution" + ("?force_stop=true" if a == "stopforce" else "")
        with urllib.request.urlopen(urllib.request.Request(f"{CC}/{q}", method="POST"), timeout=30) as r:
            res = f"HTTP {r.status} {r.read().decode()[:160]}"
    elif a == "kafka3":
        r = subprocess.run(["docker", "compose", "stop", "kafka3"], cwd=LAB, capture_output=True, text=True)
        res = f"docker compose stop kafka3 -> rc {r.returncode}, done at {now()}"
    elif a in ("term", "kill9"):
        pid = own_pid(os.environ.get("PRN", "30"))
        os.kill(pid, signal.SIGTERM if a == "term" else signal.SIGKILL)
        res = f"{'SIGTERM' if a == 'term' else 'SIGKILL'} pid {pid}"
    else:
        res = "marked"
    print(f"  ACTION {a} at {t}: {res}", flush=True)


def main(offset, action, patterns):
    limit = float(os.environ.get("RACE_LIMIT", "600"))
    want = [re.compile(p) for p in patterns]
    pos, i, buf, t0 = offset, 0, "", time.time()
    while i < len(want):
        if time.time() - t0 > limit:
            print(f"  RACE TIMEOUT after {limit:.0f}s waiting for /{patterns[i]}/", flush=True)
            sys.exit(2)
        size = os.path.getsize(LOG)
        if size < pos:            # rolled over
            pos = 0
        if size > pos:
            with open(LOG, "rb") as f:
                f.seek(pos)
                chunk = f.read(size - pos).decode("utf-8", "replace")
                pos = size
            buf += chunk
            lines = buf.split("\n")
            buf = lines.pop()
            for ln in lines:
                if i < len(want) and want[i].search(ln):
                    print(f"  MATCH {i + 1}/{len(want)} at {now()}: {ln[:260]}", flush=True)
                    i += 1
        else:
            time.sleep(0.05)
    act(action)


if __name__ == "__main__":
    if len(sys.argv) < 4:
        sys.exit(__doc__)
    main(int(sys.argv[1]), sys.argv[2], sys.argv[3:])
