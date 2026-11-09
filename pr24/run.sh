#!/usr/bin/env bash
# PR #24 "Add metrics for ongoing execution progress and per-anomaly-type self-healing"
#   https://github.com/imans777/cruise-control/pull/24      head 75ceca6b, base fc85868e (fork main)
#
#   ./pr24/run.sh          the scenarios, numbered
#   ./pr24/run.sh N        run scenario N on the side serving :9090  (./pr24/cc.sh pr|base)
#   ./pr24/run.sh all      PR 1-11, then base 1, 2, 3, 5, 7
#   ./pr24/run.sh reset    scratch topics, freeze, throttles, self-healing all off, START
#
# JMX only (port 9099): 9 Executor gauges -- ongoing-execution-duration-ms and
# ongoing-execution-{inter,intra}-broker-data-movement-{total,finished,in-execution,remaining}-MB -- and
# 18 AnomalyDetector sensors, num-of-self-healing-{started,ended}-for-<type> + ongoing-self-healing-
# duration-ms-for-<type>. Every scenario samples them next to /state (pr24/watch.py) and checks the
# invariants the PR states. The prediction worth testing hardest (scenario 5): an IDLE
# stop_proposal_execution leaves the tracker's stop flag set, so the NEXT execution reads remaining-MB=0
# from start to end. Never POST an idle stop anywhere else.
. "$(dirname "$0")/../lib.sh"
PRN=24; . "$LAB/prkit.sh"
# The JMX client run.sh and watch.py use, compiled on first use.
[ -f "$LAB/pr24/jmx/Pr24Jmx.class" ] || "${JAVA_HOME:+$JAVA_HOME/bin/}javac" -d "$LAB/pr24/jmx" "$LAB/pr24/jmx/Pr24Jmx.java"
W() { python3 pr24/watch.py "$@"; }
EXCL='excluded_topics=__.%2A%7Cbig%7Cidle'
REQ="rebalance?dryrun=false&json=true&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&$EXCL&replication_throttle=6291456&concurrent_partition_movements_per_broker=1&max_partition_movements_in_cluster=1"
o() { mkdir -p "$D/$(cell)"; echo "$D/$(cell)/$1"; }
header() { hr; echo "[$(cell)] PR #24 scenario $1"; hr; }
admin() { curl -sS -X POST "$CC/admin?$1&json=true" | python3 -c 'import json,sys; d=json.load(sys.stdin); print("  admin %s -> after %s" % (sys.argv[1], d.get("selfHealingEnabledAfter", d)))' "$1"; }
displaced() {
  local r; r=$(fetch "$D/dry/plan.json" "rebalance?dryrun=true&json=true&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&$EXCL")
  local n; n=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["summary"]["numReplicaMovements"])' "$D/dry/plan.json" 2>/dev/null || echo 0)
  [ "$n" -ge "${1:-3}" ] && { echo "  plan: $n moves"; return 0; }
  [ "$(throttles --json | python3 -c 'import json,sys; d=json.load(sys.stdin); print(len(d["brokers"])+len(d["topics"]))')" = 0 ] || { echo "  FATAL: throttles set before displacing"; exit 1; }
  python3 pr29/displace.py hot:3 | tail -1 | sed 's/^/  /'; sleep 25; warm
  for i in $(seq 1 20); do fetch "$D/dry/plan.json" "rebalance?dryrun=true&json=true&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&$EXCL" >/dev/null
    n=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["summary"]["numReplicaMovements"])' "$D/dry/plan.json" 2>/dev/null || echo 0)
    [ "$n" -ge "${1:-3}" ] && { echo "  plan: $n moves"; return 0; }; sleep 15; done
  echo "  FATAL: no plan with >= ${1:-3} moves"; exit 1
}
freeze() {  # freeze on|off lab-pr24-rf -- a 0 quota that only this topic's catch-up is subject to
  if [ "$1" = on ]; then
    K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type topics --entity-name lab-pr24-rf --add-config 'leader.replication.throttled.replicas=*,follower.replication.throttled.replicas=*' >/dev/null
    local b; for b in 1 2 3; do K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type brokers --entity-name $b --add-config leader.replication.throttled.rate=0,follower.replication.throttled.rate=0 >/dev/null; done
  else throttles clean >/dev/null; fi
  echo "  freeze $1: $(throttles | tr -s ' ' | tr '\n' ' ')"
}
wait_log() {  # wait_log <offset> <regex> <limit s>
  local t0; t0=$(date +%s)
  until log_since "$1" | grep -qaE "$2"; do [ $(( $(date +%s) - t0 )) -ge "$3" ] && return 1; sleep 3; done
  log_since "$1" | grep -aE "$2" | short | tail -1 | cut -c1-200 | sed 's/^/  log: /'
}

s1() {
  header "1  MBean inventory at idle, and Sensors.md against the live names"
  local f; f=$(o s1-mbeans.tsv)
  "$JAVA" -cp pr24/jmx Pr24Jmx dump > "$f"
  echo "  $(wc -l < "$f" | tr -d ' ') attributes; the 27 new names:"
  grep -cE 'ongoing-execution-(duration-ms|(inter|intra)-broker-data-movement)|self-healing-(started|ended)-for-|ongoing-self-healing-duration-ms-for-' "$f" | sed 's/^/    present: /'
  grep -E 'ongoing-execution-(duration-ms|(inter|intra)-broker-data-movement)' "$f" | awk -F'\t' '{printf "    %s %s=%s\n", $1, $2, $4}' | head -9
  local repo; repo=$(awk -F'\t' '$1=="repo"{print $2}' "$STAMP")
  python3 - "$repo/docs/wiki/User Guide/Sensors.md" "$f" <<'PY'
import re, sys
doc = set(re.findall(r"kafka\.cruisecontrol:name=((?:Executor|AnomalyDetector)\.[A-Za-z0-9_.\-]+)", open(sys.argv[1]).read()))
live = {l.split("\t")[0] for l in open(sys.argv[2]) if l.startswith(("Executor.", "AnomalyDetector."))}
print(f"  Sensors.md vs live: documented {len(doc)}, live {len(live)}")
print(f"    documented but not live: {sorted(doc - live)[:12]}")
print(f"    live but not documented: {sorted(live - doc)[:20]}")
PY
}
s2() {
  header "2  CONTROL: a dry run moves no new sensor; /state key sets"
  warm; W --tag "s2-$(cell)" --timeout 30 >/dev/null &
  local w=$!
  fetch "$(o s2-dry.json)" "rebalance?dryrun=true&json=true&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&$EXCL" >/dev/null
  wait $w || true; W --check "s2-$(cell)" | head -6
  curl -s "$CC/state?substates=executor,anomaly_detector,monitor,analyzer&json=true" | python3 -c 'import json,sys
def keys(d,p=""):
  out=set()
  if isinstance(d,dict):
    for k,v in d.items(): out|={p+k}|keys(v,p+k+".")
  return out
print("  /state key count:", len(keys(json.load(sys.stdin))))'
}
s3() {
  header "3  a THROTTLED inter-broker rebalance (C=1, max 1): gauges vs plan, /state and Kafka; progress and ETA"
  warm; modelok; displaced 3
  W --tag "s3-$(cell)" --idle-stop --timeout 900 > "$(o s3-watch.txt)" 2>&1 &
  local w=$!; sleep 3
  local r; r=$(execute_once "$(o s3.json)" "$REQ"); echo "  POST once: HTTP ${r%% *}; plan $(python3 -c 'import json,sys; s=json.load(open(sys.argv[1]))["summary"]; print(s["numReplicaMovements"], "moves", s["dataToMoveMB"], "MB")' "$(o s3.json)")"
  wait $w || true; cat "$(o s3-watch.txt)"
}
s4() {
  header "4  stop MID-task with pending tasks; a rejected second POST; stop_ongoing_execution"
  warm; modelok; displaced 3
  W --tag "s4-$(cell)" --every 250 --idle-stop --timeout 900 > "$(o s4-watch.txt)" 2>&1 &
  local w=$!; sleep 3
  execute_once "$(o s4-1.json)" "$REQ" >/dev/null
  local i; for i in $(seq 1 120); do
    curl -s "$CC/state?substates=executor&json=true" | python3 -c 'import json,sys; e=json.load(sys.stdin)["ExecutorState"]; sys.exit(0 if e.get("numInProgressPartitionMovements",0)>=1 and e.get("numPendingPartitionMovements",0)>=2 else 1)' 2>/dev/null && break; sleep 1
  done; sleep 3
  local r; r=$(execute_once "$(o s4-2.json)" "$REQ"); echo "  second POST without stop_ongoing_execution: HTTP ${r%% *} $(head -c 160 "$(o s4-2.json)")"
  r=$(execute_once "$(o s4-3.json)" "$REQ&stop_ongoing_execution=true"); echo "  POST with stop_ongoing_execution=true: HTTP ${r%% *}"
  sleep 20; curl -sS -X POST -o /dev/null -w '  stop #2: HTTP %{http_code}\n' "$CC/stop_proposal_execution?json=true"
  wait $w || true; cat "$(o s4-watch.txt)"
}
s5() {
  header "5  NEGATIVE: an IDLE stop_proposal_execution, then a normal execution -- is remaining-MB 0 throughout?"
  [ "$(exec_state)" = NO_TASK_IN_PROGRESS ] && [ -z "$(reassignments | grep ': replicas:' || true)" ] || { echo "  FATAL: not idle"; return 1; }
  warm; modelok; displaced 3
  curl -sS -X POST "$CC/stop_proposal_execution?stop_external_agent=false&json=true" | head -c 120; echo "   <- the idle stop"
  W --tag "s5-$(cell)" --idle-stop --timeout 900 > "$(o s5-watch.txt)" 2>&1 &
  local w=$!; sleep 3
  execute_once "$(o s5.json)" "$REQ" >/dev/null
  wait $w || true; cat "$(o s5-watch.txt)"
}
s6() {
  header "6  NEGATIVE: a TOPIC_ANOMALY fix that cannot start (target RF 4 > 3 brokers)"
  K kafka-topics.sh --bootstrap-server kafka1:9092 --create --topic lab-pr24-rf4 --partitions 1 --replication-factor 3 --config min.insync.replicas=3 >/dev/null 2>&1
  local off; off=$(log_offset); wait_log "$off" 'TOPIC_ANOMALY.*lab-pr24-rf4|lab-pr24-rf4.*TOPIC_ANOMALY' 120 || echo "  (no detection line within 120 s)"
  W --tag "s6-$(cell)" --timeout 90 > "$(o s6-watch.txt)" 2>&1 &
  local w=$!
  admin enable_self_healing_for=TOPIC_ANOMALY; sleep 80; admin disable_self_healing_for=TOPIC_ANOMALY
  wait $w || true; cat "$(o s6-watch.txt)"
  log_since "$off" | grep -aE 'failed to start|Unable to change replication factor' | short | tail -2 | cut -c1-200 | sed 's/^/  log: /' || true
  K kafka-topics.sh --bootstrap-server kafka1:9092 --delete --topic lab-pr24-rf4 >/dev/null 2>&1 || true
}
s7() {
  header "7  TOPIC_ANOMALY self-healing on a scratch topic: frozen (stuck), stopped (ended with error), then success"
  K kafka-topics.sh --bootstrap-server kafka1:9092 --create --topic lab-pr24-rf --replica-assignment 1,2,3 >/dev/null 2>&1 || true
  K kafka-producer-perf-test.sh --topic lab-pr24-rf --num-records 90000 --record-size 1000 --throughput -1 --producer-props bootstrap.servers=kafka1:9092 >/dev/null 2>&1
  local off; off=$(log_offset); wait_log "$off" 'TOPIC_ANOMALY.*lab-pr24-rf|lab-pr24-rf.*TOPIC_ANOMALY' 150 || echo "  (no detection line within 150 s)"
  freeze on
  W --tag "s7-$(cell)" --every 250 --timeout 1500 > "$(o s7-watch.txt)" 2>&1 &
  local w=$!; off=$(log_offset)
  admin enable_self_healing_for=TOPIC_ANOMALY
  wait_log "$off" 'Self-healing started successfully' 120 || echo "  (self-healing did not start)"
  sleep 60; admin disable_self_healing_for=TOPIC_ANOMALY
  curl -sS -X POST -o /dev/null -w '  stop: HTTP %{http_code}\n' "$CC/stop_proposal_execution?json=true"
  wait_idle 300 >/dev/null || true; wait_log "$off" 'completed with error|completed successfully' 60 || true
  freeze off
  if [ "$(cell)" = pr ]; then
    off=$(log_offset); admin enable_self_healing_for=TOPIC_ANOMALY
    wait_log "$off" 'Self-healing for anomalyId .* completed successfully' 300 || echo "  (no successful completion)"
    admin disable_self_healing_for=TOPIC_ANOMALY
    K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic lab-pr24-rf | grep Partition: | sed 's/^/    /'
  fi
  sleep 5; { pkill -TERM -P "$w"; kill "$w"; } 2>/dev/null || true; sleep 2; W --check "s7-$(cell)"
  K kafka-topics.sh --bootstrap-server kafka1:9092 --delete --topic lab-pr24-rf >/dev/null 2>&1 || true
}
s8() {
  header "8  GOAL_VIOLATION self-healing: a second type, and the executor gauges on a self-healing execution"
  warm; modelok; displaced 3
  local off; off=$(log_offset)
  W --tag "s8-$(cell)" --every 250 --timeout 400 > "$(o s8-watch.txt)" 2>&1 &
  local w=$!
  admin enable_self_healing_for=GOAL_VIOLATION
  wait_log "$off" 'Self-healing for anomalyId .* completed' 300 || echo "  (no completion within 300 s)"
  admin disable_self_healing_for=GOAL_VIOLATION
  sleep 5; { pkill -TERM -P "$w"; kill "$w"; } 2>/dev/null || true; sleep 2; W --check "s8-$(cell)"
}
s9() {
  header "9  a LEADERSHIP-only execution: duration counts, the data gauges stay 0"
  # reverse the replica order of two hot partitions whose leader is the first replica (same set, no data)
  local plan; plan=$(K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic hot 2>/dev/null | python3 -c 'import re,sys,json
ps=[]
for l in sys.stdin:
  m=re.search(r"Partition: (\d+)\s+Leader: (\d+)\s+Replicas: (\S+)", l)
  if m and m.group(3).split(",")[0]==m.group(2) and len(ps)<2:
    r=[int(x) for x in m.group(3).split(",")]; ps.append({"topic":"hot","partition":int(m.group(1)),"replicas":r[::-1]})
print(json.dumps({"version":1,"partitions":ps}))')
  echo "$plan" | docker compose exec -T kafka1 bash -c 'cat > /tmp/pr24-reorder.json'
  K kafka-reassign-partitions.sh --bootstrap-server kafka1:9092 --reassignment-json-file /tmp/pr24-reorder.json --execute >/dev/null 2>&1; sleep 5
  W --tag "s9-$(cell)" --every 250 --idle-stop --timeout 300 > "$(o s9-watch.txt)" 2>&1 &
  local w=$!; sleep 3
  execute_once "$(o s9.json)" "rebalance?dryrun=false&json=true&goals=PreferredLeaderElectionGoal&skip_hard_goal_check=true&$EXCL" >/dev/null
  python3 -c 'import json,sys; s=json.load(open(sys.argv[1])).get("summary",{}); print("  plan:", s.get("numLeaderMovements"), "leader moves,", s.get("numReplicaMovements"), "replica moves,", s.get("dataToMoveMB"), "MB")' "$(o s9.json)"
  wait $w || true; cat "$(o s9-watch.txt)"
}
s10() {
  header "10 NEGATIVE: an execution that FAILS at start (an ongoing intra-broker move) leaves no stale gauge"
  ./throttle.sh 1 | tail -1 | sed 's/^/  /'
  local plan; plan=$(K kafka-log-dirs.sh --bootstrap-server kafka1:9092 --describe --broker-list 1 --topic-list big 2>/dev/null | tail -1 | python3 -c 'import json,sys
d=json.load(sys.stdin)
cur=[l["logDir"] for b in d["brokers"] for l in b["logDirs"] if any(p["partition"]=="big-0" for p in l["partitions"])][0]
dst=[l["logDir"] for b in d["brokers"] for l in b["logDirs"] if l["logDir"]!=cur][-1]
print(json.dumps({"version":1,"partitions":[{"topic":"big","partition":0,"replicas":[1,2,3],"log_dirs":[dst,"any","any"]}]}), cur)')
  local cur=${plan##* }; plan=${plan% *}
  echo "$plan" | docker compose exec -T kafka1 bash -c 'cat > /tmp/pr24-ldm.json'
  K kafka-reassign-partitions.sh --bootstrap-server kafka1:9092 --reassignment-json-file /tmp/pr24-ldm.json --execute >/dev/null 2>&1; sleep 5
  echo "  future: $(futures | tr '\n' ' ')"
  W --tag "s10-$(cell)" --every 250 --timeout 30 > "$(o s10-watch.txt)" 2>&1 &
  local w=$!
  local r; r=$(execute_once "$(o s10.json)" "rebalance?dryrun=false&json=true&rebalance_disk=true&excluded_topics=__.%2A")
  echo "  POST: HTTP ${r%% *} $(python3 -c 'import json,sys
try: print(json.load(open(sys.argv[1])).get("errorMessage","")[:200])
except Exception: print("")' "$(o s10.json)")"
  wait $w || true; cat "$(o s10-watch.txt)"
  echo "{\"version\":1,\"partitions\":[{\"topic\":\"big\",\"partition\":0,\"replicas\":[1,2,3],\"log_dirs\":[\"$cur\",\"any\",\"any\"]}]}" | docker compose exec -T kafka1 bash -c 'cat > /tmp/pr24-ldm-back.json'
  K kafka-reassign-partitions.sh --bootstrap-server kafka1:9092 --reassignment-json-file /tmp/pr24-ldm-back.json --execute >/dev/null 2>&1; sleep 6
  echo "  cancelled (alterReplicaLogDirs back to the current dir); futures now: $(futures | wc -l | tr -d ' ')"
}
s11() {
  header "11 an INTRA-broker rebalance_disk at concurrency 1: intra gauges against -future dirs (also: s5's flag was reset)"
  modelok; ./throttle.sh 3 | tail -1 | sed 's/^/  /'
  W --tag "s11-$(cell)" --idle-stop --intra --timeout 900 > "$(o s11-watch.txt)" 2>&1 &
  local w=$!; sleep 3
  local r; r=$(execute_once "$(o s11.json)" "rebalance?dryrun=false&json=true&rebalance_disk=true&excluded_topics=__.%2A&concurrent_intra_broker_partition_movements=1")
  echo "  POST once: HTTP ${r%% *}; plan $(python3 -c 'import json,sys; s=json.load(open(sys.argv[1]))["summary"]; print(s["numIntraBrokerReplicaMovements"], "intra moves", s["intraBrokerDataToMoveMB"], "MB")' "$(o s11.json)" 2>/dev/null)"
  wait $w || true; cat "$(o s11-watch.txt)"
  ./throttle.sh 4 | tail -1 | sed 's/^/  /'
  unstick
}
unstick() {  # Kafka 3.7.2 can park a finished log-dir move forever (lag 0, never promoted); CC then
             # sits in INTRA_..._IN_PROGRESS / STOPPING. A restart of the broker holding it completes it.
  [ "$(exec_state)" = NO_TASK_IN_PROGRESS ] && return 0
  echo "  executor still $(exec_state) after the watch: stopping it"
  curl -sS -X POST -o /dev/null "$CC/stop_proposal_execution?json=true"; sleep 15
  local b; for b in $(futures | awk '{print $1}' | tr -d b | sort -u); do
    echo "  INTRUSIVE: restarting kafka$b (parked log-dir move: $(futures | grep "^b$b " | tr '\n' ' '))"
    docker compose restart "kafka$b" >/dev/null 2>&1; wait_for_brokers >/dev/null
  done
  wait_idle 120 >/dev/null && echo "  executor idle; futures: $(futures | wc -l | tr -d ' ')"
}
reset24() {
  hr; echo "reset"
  local t; for t in lab-pr24-rf lab-pr24-rf4; do K kafka-topics.sh --bootstrap-server kafka1:9092 --delete --topic $t >/dev/null 2>&1 || true; done
  throttles clean >/dev/null; ./throttle.sh 4 >/dev/null 2>&1 || true
  [ "$(exec_state)" != UNREACHABLE ] && for t in GOAL_VIOLATION TOPIC_ANOMALY BROKER_FAILURE DISK_FAILURE; do curl -s -o /dev/null -X POST "$CC/admin?disable_self_healing_for=$t&json=true"; done
  reset_lab
}
usage() {
  cat <<TXT
PR #24 -- execution-progress + per-anomaly-type self-healing metrics (JMX)   (head 75ceca6b, base fc85868e)
  :9090 is serving: $(cell)     switch: ./pr24/cc.sh pr|base   (JMX on 9099)
  Runs on the side serving :9090; the base answers '-' for every new MBean.

   1  MBean inventory at idle; Sensors.md vs the live names                    ~2 min
   2  CONTROL: a dry run moves nothing                                         ~2 min
   3  throttled inter-broker rebalance: total/finished/in-exec/remaining/ETA   ~8 min   EXECUTES
   4  stop mid-task; rejected 2nd POST; stop_ongoing_execution                 ~8 min   EXECUTES
   5  an IDLE stop, then an execution: is remaining-MB stuck at 0?             ~8 min   EXECUTES
   6  TOPIC_ANOMALY whose fix cannot start (RF 4 > 3 brokers)                  ~4 min   SELF-HEALING
   7  TOPIC_ANOMALY self-healing: frozen, stopped, then success                ~10 min  SELF-HEALING
   8  GOAL_VIOLATION self-healing                                              ~6 min   SELF-HEALING
   9  leadership-only execution: duration > 0, data gauges 0                   ~3 min   EXECUTES
  10  execution failing at start (ongoing log-dir move): no stale gauge         ~3 min
  11  intra-broker rebalance_disk: intra gauges vs -future dirs                 ~6 min   EXECUTES
  ./pr24/run.sh N | all | reset
TXT
}
case "${1:-}" in
  [1-9]|10|11) "s$1" ;;
  all) ./pr24/cc.sh pr | sed 's/^/  /'; for n in 1 2 3 4 5 6 7 8 9 10 11; do "s$n" || echo "  scenario $n FAILED"; done
       ./pr24/cc.sh base | sed 's/^/  /'; for n in 1 2 3 5 7; do "s$n" || echo "  scenario $n FAILED"; done; reset24 ;;
  base) ./pr24/cc.sh base | sed 's/^/  /'; for n in 1 2 3 5 7; do "s$n" || echo "  scenario $n FAILED"; done; reset24 ;;
  reset) reset24 ;;
  *) usage ;;
esac
