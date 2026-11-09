#!/usr/bin/env python3
"""The recovery's own lines from one Cruise Control start's console (.out), condensed.

  ./pr15v2/recov.py <cc-*.out> [max lines]

PR #15 logs its recovery on the console (OPERATION_LOG and the lab notifier's LAB-EXECUTOR-*
lines reach only the console), PR #30 its removals and retained throttles. A wait logs the same
line every 5 s, so repeats collapse to "... xN until HH:MM:SS"; the long summary lines are cut
down to the part that carries information (the recovered task states, the reason not to resume).
"""
import re
import sys

KEEP = re.compile(
    r"There is no interrupted|Recovering the interrupted|Recovered task states|Not resuming|Skip recovering|"
    r"Adopted [0-9]+|Monitoring [0-9]+ adopted|Waiting for [0-9]+ in-flight|Removing leftover|Removing replica movement throttles|"
    r"Retaining the|interrupted execution is cleaned up|resumed execution is finished|Failed to clean up|Failed to remove|"
    r"Starting [0-9]+ inter-broker|Found [A-Z_]+ config|Skipping removal|Attempt [0-9]+/[0-9]+|Execution (succeeded|failed)|"
    r"Executor got exception|Skip deleting|Resuming the execution|Recovered the replication throttles retained|Will retry later|"
    r"Keeping the throttled rate|Cancelling [0-9]+ in-flight|Failed to retrieve the ongoing|failed to delete|Throttled rates that were not removed")
TS = re.compile(r"^\[(?:[0-9-]+ )?([0-9:]{8})(?:,[0-9]+)?\] (\w+) (.*)$")


def condense(level, msg):
    msg = re.sub(r" \((com\.linkedin\.[\w.$]+|Executor|ReplicationThrottleHelper|[A-Za-z]+)\)$", "", msg)
    msg = re.sub(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", lambda m: m.group(0)[:8], msg)
    if msg.startswith("LAB-EXECUTOR-"):
        kind = msg.split()[0].replace("LAB-EXECUTOR-", "")
        return f"{kind}: " + condense(level, msg.split(" ", 1)[1])[:150]
    m = re.search(r"Recovering the interrupted execution .*?(executorState: \w+, resumeCount: \d+, proposals: \d+, tasks: \d+)", msg)
    if m:
        return "Recovering the interrupted execution {" + m.group(1) + "}"
    m = re.search(r"Recovered task states: \{([^}]*)\}\.(.*)", msg)
    if m:
        states = ", ".join(kv for kv in m.group(1).split(", ") if not kv.endswith("=0"))
        why = re.search(r"(Not resuming the execution because .*?\.(?= Removing)|Not resuming the execution because .*?\.|Resuming the execution\.)",
                        m.group(2))
        return "Recovered task states: {" + states + "}." + (" " + why.group(1) if why else "")
    m = re.search(r"(Attempt \d+/\d+): configs .*? are not applied to ConfigResource\(type=(\w+), name='([^']+)'\) yet, current values: \{(.*?)\}", msg)
    if m:
        return f"{m.group(1)}: {m.group(2).lower()} {m.group(3)} not applied yet, current {m.group(4)[:90]}"
    return msg


def main(path, limit):
    out, prev, rep, last_ts = [], None, 0, ""
    for line in open(path, errors="replace"):
        line = line.rstrip("\n")
        if not KEEP.search(line):
            continue
        m = TS.match(line)
        ts, level, msg = (m.group(1), m.group(2), m.group(3)) if m else ("", "", line)
        c = condense(level, msg)
        key = re.sub(r"Attempt \d+/", "Attempt N/", re.sub(r"^(ALERT|NOTIFICATION): ", "", c))
        if key[:120] == (prev or "")[:120] and c.startswith(("ALERT", "NOTIFICATION")):
            out[-1] += f"  [{c.split(':')[0]} sent]"
            continue
        if key == prev:
            rep += 1; last_ts = ts
            continue
        if rep:
            out.append(f"      ... x{rep} more until {last_ts}")
        rep, prev = 0, key
        out.append(f"{ts} {level:<5} {c}"[:260])
    if rep:
        out.append(f"      ... x{rep} more until {last_ts}")
    for ln in out[:limit]:
        print("    " + ln)
    if len(out) > limit:
        print(f"    ({len(out) - limit} more lines in {path})")


if __name__ == "__main__":
    main(sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 20)
