#!/usr/bin/env bash
# PR #35 -- defer replica movements until the destination log dir can hold the replica (DiskCapacityTracker).
#
#   ./pr35/run.sh              this list
#   ./pr35/run.sh N [side]     run scenario N (side = pr | base; default pr). It switches :9090 to the cell it needs.
#   ./pr35/run.sh restore      scratch topic off the lab, mini cluster down, :9090 back to PR #20's v2-plain
#
# Scenarios 1-2 run on the JBOD lab as it is; 3-6 on the tmpfs mini cluster (pr35/mini/, one real filesystem per log dir,
# ./pr35/mini.sh). Every scenario EXECUTES, but only scratch data moves: lab-pr35-x on the lab, the mini cluster's own topics.
# Results and their meaning: pr35/README.md.
. "$(dirname "$0")/../lib.sh"
PRN=35; . "$LAB/prkit.sh"
MK() { docker exec -i cclab35-kafka1 /opt/kafka/bin/"$@"; }
MINI="python3 $PD/mini.py"
GREP='Deferring|fits the disk|Describing the log dirs|Starting [0-9]+ (inter|intra)|Executor will execute|Finished tasks|wait for the replicas|Execution (failed|succeeded)|stop the ongoing'

list() {
  cat <<'EOF'
  1  lab: RF1->RF2 of the 20 MB scratch topic lab-pr35-x (one inter-broker move)   ~3 min  EXECUTES (scratch)  [pr|base]
  2  lab: rebalance_disk scoped to lab-pr35-x (one intra-broker move)              ~2 min  EXECUTES (scratch)  [pr]
  3  mini: capacity OVERSTATED (2000 MB vs 250 MB tmpfs), RF1->RF3 onto a full b3  ~5 min  EXECUTES            [pr|base]
       base: ENOSPC, b3's log dir offline (resets the mini cluster afterwards)
  4  mini: the PR's own example -- B off b3:d1, m* into it (205 + 60 > 250 MB)     ~5 min  EXECUTES            [pr|base]
       base: ENOSPC, B and s offline + the executor NPE (resets the mini cluster afterwards)
  5  mini: scenario 4 with Kafka's default log.segment.delete.delay.ms=60000        ~6 min  EXECUTES            [pr]
  6  mini: scenario 5, stop_proposal_execution while m* is deferred                ~5 min  EXECUTES            [pr]
EOF
}

# One execution, with a 0.5 s df watcher on each named dir of the mini cluster: exec_run <name> <query> [b:dir ...]
exec_run() {
  local name="$1" q="$2"; shift 2
  local X="$D/exec/$name"; mkdir -p "$X"; rm -f "$X/stop" "$X"/watch-*.txt
  local w; for w in "$@"; do $MINI watch "${w%%:*}" "${w#*:}" "$X/stop" "$X/watch-b${w%%:*}-${w#*:}.txt" & done
  sleep 2
  local off; off=$(log_offset)
  echo "  POST $(date +%T): $(execute_once "$X/response.json" "$q&dryrun=false")"
  sleep 3
  if wait_idle "${LIMIT:-300}" >/dev/null; then echo "  executor idle at $(date +%T)"; else echo "  executor STILL $(exec_state) after ${LIMIT:-300} s"; fi
  sleep 2; touch "$X/stop"; wait
  log_since "$off" > "$X/cc.log"
  short < "$X/cc.log" | grep -E "$GREP" | cut -c1-260 | sed 's/^/    /'
  for w in "$@"; do echo "  -- b${w%%:*}:${w#*:} (df, every 0.5 s)"; sed 's/^/     /' "$X/watch-b${w%%:*}-${w#*:}.txt"; done
}
dry() {  # dry <name> <query>
  echo "  dry run: $(fetch "$D/dry/$1.json" "$2&verbose=true&dryrun=true")"; python3 "$PD/plan.py" "$D/dry/$1.json" | sed 's/^/  /'
}
mini_cell() {  # mini_cell <side> <cell> <layout>
  docker ps --format '{{.Names}}' | grep -q cclab35-kafka1 || ./pr35/mini.sh up
  "$PD/cc.sh" "$1" "$2" | tail -1
  $MINI layout "$3" | grep -E '^  b|FATAL'
  wait_model_ready 6 600 | tail -1
  sleep 30   # the windows must cover the layout's final sizes, not the fill in progress
  assert_cell "$1-$2"
}
offline_check() {
  docker logs --since 5m cclab35-kafka3 2>&1 | grep -E 'No space left|are offline due to failure' | cut -c1-200 | sed 's/^/  KAFKA: /' || true
}

lab_scratch() {
  if ! K kafka-topics.sh --bootstrap-server kafka1:9092 --list 2>/dev/null | grep -qx lab-pr35-x; then
    K kafka-topics.sh --bootstrap-server kafka1:9092 --create --topic lab-pr35-x --replica-assignment 1 --config segment.bytes=8388608 >/dev/null
    K kafka-producer-perf-test.sh --topic lab-pr35-x --num-records 2048 --record-size 10240 --throughput -1 \
      --producer-props bootstrap.servers=kafka1:9092 acks=1 >/dev/null
    echo "  created lab-pr35-x: 1 partition, RF1 on broker 1, 20 MB"
  else
    # back to RF1 on broker 1 (a previous scenario 1 made it RF2)
    echo '{"version":1,"partitions":[{"topic":"lab-pr35-x","partition":0,"replicas":[1]}]}' \
      | docker compose exec -T kafka1 bash -c 'cat > /tmp/pr35-rf1.json'
    K kafka-reassign-partitions.sh --bootstrap-server kafka1:9092 --reassignment-json-file /tmp/pr35-rf1.json --execute >/dev/null 2>&1 || true
    local i; for i in $(seq 1 30); do inflight || break; sleep 2; done
  fi
  K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic lab-pr35-x 2>/dev/null | grep 'Partition:' | sed 's/^\s*/  /'
}

s1() {  # lab, inter-broker
  local side="${1:-pr}"; hr; echo "1 [$side] lab: RF1 -> RF2 of lab-pr35-x"
  "$PD/cc.sh" "$side" lab | tail -1; lab_scratch
  wait_model_ready $((NPARTS + 1)) 600 | tail -1; assert_cell "$side-lab"
  local q="topic_configuration?topic=lab-pr35-x&replication_factor=2&goals=RackAwareGoal&skip_hard_goal_check=true&json=true"
  dry "1-$side" "$q"; exec_run "1-$side" "$q"
  K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic lab-pr35-x 2>/dev/null | grep 'Partition:' | sed 's/^\s*/  after: /'
}
s2() {  # lab, intra-broker
  local side="${1:-pr}"; hr; echo "2 [$side] lab: rebalance_disk that can only move lab-pr35-x"
  "$PD/cc.sh" "$side" lab | tail -1; lab_scratch
  wait_model_ready $((NPARTS + 1)) 600 | tail -1; assert_cell "$side-lab"
  local q="rebalance?rebalance_disk=true&excluded_topics=%5E%28big%7Chot%7Cidle%7C__.%2A%7Clab-pr30.%2A%29%24&json=true"
  dry "2-$side" "$q"
  local only; only=$(python3 -c "import json; d=json.load(open('$D/dry/2-$side.json')); print(sorted({p['topicPartition']['topic'] for p in d.get('proposals') or []}))")
  [ "$only" = "['lab-pr35-x']" ] || { echo "  the plan moves $only, not only lab-pr35-x: NOT executing"; return; }
  exec_run "2-$side" "$q"
}
s3() {
  local side="${1:-pr}"; hr; echo "3 [$side] mini: overstated capacity, RF1 -> RF3 of t0 (100 MB) + t1 (20 MB) onto a full broker 3"
  mini_cell "$side" mini-over full3
  local q="topic_configuration?topic=t0%7Ct1&replication_factor=3&goals=RackAwareGoal&skip_hard_goal_check=true&json=true"
  dry "3-$side" "$q"; LIMIT=120 exec_run "3-$side" "$q" 3:d1 3:d2 3:d3
  $MINI status; offline_check
  if [ "$(exec_state)" != NO_TASK_IN_PROGRESS ]; then
    echo "  stopping the stuck execution"; curl -sS -X POST -o /dev/null "$CC/stop_proposal_execution"; wait_idle 180 >/dev/null || true
  fi
  [ "$side" = base ] && { echo "  resetting the mini cluster (a log dir failed)"; ./pr35/mini.sh reset | tail -1; }
}
s4() {
  local side="${1:-pr}"; hr; echo "4 [$side] mini: B off b3:d1 while m* moves into it"
  ./pr35/mini.sh reset | tail -1   # a fresh cluster: log.segment.delete.delay.ms back to the brokers' 1000
  mini_cell "$side" mini-true intra3
  local q="rebalance?rebalance_disk=true&json=true"
  dry "4-$side" "$q"; LIMIT=120 exec_run "4-$side" "$q" 3:d1 3:d3
  $MINI status | grep -E 'dir|b3'; offline_check
  [ "$side" = base ] && { echo "  resetting the mini cluster (a log dir failed)"; ./pr35/mini.sh reset | tail -1; }
}
delay60() {
  MK kafka-configs.sh --bootstrap-server kafka1:9092 --entity-type brokers --entity-default --alter --add-config log.segment.delete.delay.ms=60000 >/dev/null
  echo "  log.segment.delete.delay.ms=60000 (cluster default, dynamic) on the mini cluster"
}
s5() {
  hr; echo "5 [pr] mini: scenario 4 with log.segment.delete.delay.ms=60000"
  ./pr35/mini.sh reset | tail -1; mini_cell pr mini-true intra3; delay60
  local q="rebalance?rebalance_disk=true&json=true"
  dry 5-pr "$q"; LIMIT=300 exec_run 5-pr "$q" 3:d1 3:d3
}
s6() {
  hr; echo "6 [pr] mini: stop while m* waits for B's old copy to be deleted"
  ./pr35/mini.sh reset | tail -1; mini_cell pr mini-true intra3; delay60
  local q="rebalance?rebalance_disk=true&json=true" X="$D/exec/6-pr" off i t0
  dry 6-pr "$q"; mkdir -p "$X"; off=$(log_offset)
  echo "  POST $(date +%T): $(execute_once "$X/response.json" "$q&dryrun=false")"
  for i in $(seq 1 90); do log_since "$off" | grep -q 'wait for the replicas replaced' && break; sleep 1; done
  sleep 5; echo "  stop at $(date +%T)"; t0=$(date +%s)
  curl -sS -X POST -o /dev/null "$CC/stop_proposal_execution"; wait_idle 120 >/dev/null || true
  echo "  idle $(( $(date +%s) - t0 )) s after the stop"
  log_since "$off" > "$X/cc.log"; short < "$X/cc.log" | grep -E "$GREP" | cut -c1-260 | sed 's/^/    /'
  $MINI status | grep -E 'dir|b3'
}
restore() {
  hr; echo "restore"
  if K kafka-topics.sh --bootstrap-server kafka1:9092 --list 2>/dev/null | grep -qx lab-pr35-x; then
    K kafka-topics.sh --bootstrap-server kafka1:9092 --delete --topic lab-pr35-x >/dev/null 2>&1 || true; echo "  deleted lab-pr35-x"
  fi
  ./pr35/mini.sh down | tail -1
  "$LAB/pr20/cc.sh" v2 plain | tail -1
  echo "  :9090: $(lsof -p "$(cc_pid)" -a -d 1 2>/dev/null | awk 'NR>1{print $NF}')"
}

case "${1:-}" in
  "") list ;;
  1) s1 "${2:-pr}" ;;
  2) s2 "${2:-pr}" ;;
  3) s3 "${2:-pr}" ;;
  4) s4 "${2:-pr}" ;;
  5) s5 ;;
  6) s6 ;;
  restore) restore ;;
  *) list; exit 1 ;;
esac
