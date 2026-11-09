#!/usr/bin/env bash
# PR #37 "MinTopicLeadersPerBrokerGoal: hold topics a request cannot move instead of failing it" -- dry runs, numbered.
#   ./pr37/run.sh          list
#   ./pr37/run.sh prep     create lab-pr37-{x,y,z,w} (once)
#   ./pr37/run.sh N        run one on the cell serving :9090 (./pr37/cc.sh base|pr|pin)
#   ./pr37/run.sh ab N     run one on base, then on pr
# "FIXED/NO-ACTION/VIOLATED" is the goal summary; "left below the minimum" is the goal's INFO line (c5c3bc90 on).
. "$(dirname "$0")/../lib.sh"
PRN=37; . "$LAB/prkit.sh"
MTL=MinTopicLeadersPerBrokerGoal
o() { mkdir -p "$D/$(cell)"; echo "$D/$(cell)/$1.json"; }
show() {  # show <file> <http code>
  python3 - "$1" "$2" <<'PY'
import json, sys
f, code = sys.argv[1], sys.argv[2]
try:
    d = json.load(open(f))
except ValueError:
    print(f"    HTTP {code} (not JSON)"); sys.exit()
if "errorMessage" in d:
    print(f"    HTTP {code}  ERROR: {d['errorMessage'].splitlines()[0][:260]}"); sys.exit()
g = {x["goal"].split(".")[-1]: x["status"] for x in d.get("goalSummary", [])}
ps = d.get("proposals", [])
mine = [p for p in ps if p["topicPartition"]["topic"].startswith("lab-pr37-")]
print(f"    HTTP {code}  goals {g}")
print(f"    {len(ps)} proposals; on lab-pr37-*: " + ("; ".join(f"{p['topicPartition']['topic']}-{p['topicPartition']['partition']}: "
      f"{p['oldReplicas']} -> {p['newReplicas']}" for p in mine) or "none"))
PY
}
run() {  # run <tag> <query>
  local code held; code=$(fetch "$(o "$1")" "$2"); show "$(o "$1")" "$code"
  # The goal's INFO line (c5c3bc90 on): what it left below the minimum because the request could not fix it.
  held=$(log_since "${OFF:-1}" | grep -a 'stay below their minimum leaders per broker' | tail -1 \
         | sed -E 's/.*Brokers below the minimum by topic[^:]*: //; s/\. \(com\.linkedin.*//' || true)
  [ -z "$held" ] || echo "    left below the minimum (logged, not a violation): $held"
}
s1() { hr; echo "[$(cell)] 1  rebalance with excluded_topics=lab-pr37-y (min-leaders goal, pattern .*)"; hr
  run s1 "rebalance?dryrun=true&goals=$MTL&skip_hard_goal_check=true&excluded_topics=lab-pr37-y&verbose=true&json=true"; }
s2() { hr; echo "[$(cell)] 2  RF change of lab-pr37-x (1 -> 2) while lab-pr37-y has no leader on brokers 2 and 3"; hr
  run s2 "topic_configuration?topic=lab-pr37-x&replication_factor=2&goals=RackAwareGoal,$MTL&skip_hard_goal_check=true&dryrun=true&verbose=true&json=true"; }
s3() { hr; echo "[$(cell)] 3  CONTROL: a plain rebalance with the goal, no exclusion -- the goal still enforces (y gets leaders on 2 and 3)"; hr
  run s3 "rebalance?dryrun=true&goals=$MTL&skip_hard_goal_check=true&verbose=true&json=true"; }
s4() { hr; echo "[$(cell)] 4  pinned lab-pr37-z (brokers 2,3) under .*: BrokerSetAwareGoal then the min-leaders goal (pin cell)"; hr
  [ "$(cell)" = pin ] || { echo "  needs ./pr37/cc.sh pin (through ./experiment-all/run.sh)"; return 0; }
  run s4 "rebalance?dryrun=true&goals=BrokerSetAwareGoal,$MTL&skip_hard_goal_check=true&verbose=true&json=true"
  echo "    WARN about skipped pinned topics in this run: $(log_since "${OFF:-1}" | grep -ac 'are mapped to a broker set but are excluded' || true)"; }
# 5-7: destination_broker_ids. A broker outside the list may not receive a replica, so if it is below a topic's minimum and holds
# no follower of that topic to promote, the goal throws -- on main and on #37 alike. The lab has two such cases:
# __consumer_offsets lives on brokers 2,3 only (broker 1 short), lab-pr37-w on broker 1 only (brokers 2,3 short).
s5() { hr; echo "[$(cell)] 5  destination_broker_ids=2: broker 1 holds no __consumer_offsets replica and may not receive one"; hr
  run s5 "rebalance?dryrun=true&goals=$MTL&skip_hard_goal_check=true&destination_broker_ids=2&verbose=true&json=true"; }
s6() { hr; echo "[$(cell)] 6  destination_broker_ids=1: brokers 2,3 hold no lab-pr37-w replica and may not receive one"; hr
  run s6 "rebalance?dryrun=true&goals=$MTL&skip_hard_goal_check=true&destination_broker_ids=1&verbose=true&json=true"; }
s7() { hr; echo "[$(cell)] 7  CONTROL: destination_broker_ids=1,2,3 (every broker may receive): the goal fixes both topics"; hr
  run s7 "rebalance?dryrun=true&goals=$MTL&skip_hard_goal_check=true&destination_broker_ids=1,2,3&verbose=true&json=true"; }
case "${1:-}" in
  prep|status|delete) [ "$1" = prep ] && set -- create; python3 "$PD/scratch.py" "$1" ;;
  1|2|3|5|6|7) OFF=$(log_offset); s$1 ;;
  4) OFF=$(log_offset); s4 ;;
  ab) for c in base pr; do ./pr37/cc.sh $c 2>&1 | { grep -E 'answering|FATAL|NEVER' || true; } | sed 's/^/  /'; wait_model_ready "$((NPARTS + 12))" 600 >/dev/null || true; OFF=$(log_offset); s$2; done ;;
  "") hr; echo "PR #37  MinTopicLeadersPerBrokerGoal holds topics a request cannot move        :9090 = $(cell)"; hr
      cat <<'TXT'
  prep  create lab-pr37-x, -y, -z, -w        (status: show them; delete: remove them)
  1     excluded_topics=lab-pr37-y          base: 500 "cannot be excluded"; pr: 200 FIXED, y left below on 2,3 (logged only)
  2     RF change of x while y is short    base: 500 "Cannot make broker N have at least 1 leaders from topic ...";
                                            pr: 200 NO-ACTION (x already meets its minimum; the untouched topics logged only)
  3     CONTROL plain rebalance             both: 200 FIXED, y gets leaders on brokers 2 and 3 (enforced as before)
  4     pinned z under .* (pin cell, experiment-all)   before: z not pinned (WARN); after: z only on 2,3, a leader on each
  5     destination_broker_ids=2            base: 500 "Cannot make broker 1 ... __consumer_offsets" (the production case in README.md);
                                            pr: 200 FIXED, broker 1 (offsets) and 3 (w) left below (logged only)
  6     destination_broker_ids=1            base: 500 on lab-pr37-w; pr: 200 FIXED, w left below on 2,3 (logged only)
  7     CONTROL destination_broker_ids=1,2,3   both: 200 FIXED, same plan as 3
  ab N  run N on base, then on pr
TXT
      hr ;;
  *) echo "no such scenario: $1"; exit 1 ;;
esac
