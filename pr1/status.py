#!/usr/bin/env python3
"""One-line status (or plan) of a saved rebalance response.

    pr1/status.py <file>           -> IntraBrokerDiskUsageDistributionGoal's status
    pr1/status.py --plan <file>    -> moves, MB, and every goal's status

FIXED = changed something and succeeded, NO-ACTION = changed nothing and succeeded,
VIOLATED = did not succeed (GoalOptimizer.goalResultDescription). A refused request
prints REFUSED, which is a result too.
"""
import json
import sys

GOAL = "IntraBrokerDiskUsageDistributionGoal"


def main(argv):
    want_plan = argv and argv[0] == "--plan"
    path = argv[1] if want_plan else argv[0]
    try:
        doc = json.load(open(path))
    except Exception:                                        # noqa: BLE001
        print("UNREADABLE")
        return 0
    if "errorMessage" in doc:
        msg = doc["errorMessage"]
        if want_plan:
            print("REFUSED: " + msg.split("due to: '")[-1].splitlines()[0][:110])
        else:
            print("REFUSED")
        return 0
    goals = {g.get("goal"): g.get("status") for g in doc.get("goalSummary", [])}
    if want_plan:
        s = doc.get("summary", {})
        print("%s moves, %s MB   %s" % (s.get("numIntraBrokerReplicaMovements"),
                                        s.get("intraBrokerDataToMoveMB"),
                                        "  ".join("%s=%s" % (k.replace("IntraBrokerDisk", ""), v)
                                                  for k, v in goals.items())))
    else:
        print(goals.get(GOAL, "?"))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
