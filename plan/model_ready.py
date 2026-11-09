#!/usr/bin/env python3
"""Is Cruise Control's cluster model usable yet? Exit 0 when it is.

    python3 plan/model_ready.py [min_partitions]

Why this is not just "numMonitoredWindows >= 5": a just-restarted Cruise Control
reports numMonitoredWindows = 5 while it still has NO partitions at all --

    {"numMonitoredWindows": 5, "numValidPartitions": 0, "numTotalPartitions": 0,
     "monitoringCoveragePct": 0.0}

-- so the obvious readiness test, `windows >= 5 and valid == total`, is vacuously
true at 0 == 0 and lets a caller proceed against an empty model. Requiring a
partition count as well closes that hole.
"""
import json
import sys
import urllib.request

CC = "http://localhost:9090/kafkacruisecontrol"


def main(min_partitions):
    try:
        with urllib.request.urlopen(f"{CC}/state?substates=monitor&json=true", timeout=10) as r:
            d = json.load(r)["MonitorState"]
    except Exception as e:
        print(f"  cruise control not answering: {e}")
        return 1
    w, valid, total = (d["numMonitoredWindows"], d["numValidPartitions"], d["numTotalPartitions"])
    print(f"  windows={w} valid={valid}/{total} coverage={d['monitoringCoveragePct']}% state={d['state']}")
    return 0 if (w >= 5 and total >= min_partitions and valid == total) else 1


if __name__ == "__main__":
    sys.exit(main(int(sys.argv[1]) if len(sys.argv) > 1 else 1))
