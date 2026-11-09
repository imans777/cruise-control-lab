#!/usr/bin/env bash
# Phase F integrations on experiment-all: Cruise Control is killed (kill -9) mid-execution and restarted on its state, through
# pr15v2's cells (v = resume off; va = resume off, PR #13's adjuster on), with the tip copy $BUILDS_DIR/cc-ea-lab serving.
#
#   ./experiment-all/sF.sh         both (~15 min, EXECUTES); output also in experiment-all/runs/sF-<sha>.log
#   ./experiment-all/sF.sh 1|2     one of them
#
#   1  (Integration PR#15 -> PR#26) a disk rebalance with log_dir_throttle=5 MB/s, killed while the log-dir moves run: the
#      persisted throttle record (<state file>.throttles) carries each broker's original log dir throttle across the restart,
#      and afterwards no broker keeps the execution's rate (without it the rate stays for good, see #26's own javadoc)
#   2  (Integration PR#15 -> PR#13) a replication factor increase with NO replication_throttle and no default: only the
#      adjuster throttles it. Killed mid-move, restarted (resume off): the cleanup removes the adjuster's rates and the
#      throttled replicas (without it #15 persisted a null throttle and skipped them)
EA=${EA_PRE35:-$BUILDS_DIR/cc-ea-lab}
export EA_REPO="$EA" EA_REPLACES="$BUILDS_DIR/cc-pr15-v2"
. "$(dirname "$0")/../lib.sh"
PRN=15v2; . "$LAB/prkit.sh"
SHA=$(git -C "$EA" rev-parse --short=8 HEAD)
OD="$LAB/experiment-all/runs/sF-$SHA"; mkdir -p "$OD"
OUT="$LAB/experiment-all/runs/sF-$SHA${1:+-$1}.log"
STATEF="$EA/fileStore/executionState.json"
THR="$STATEF.throttles"
verdict() { if eval "$2"; then echo "  PASS  $1"; else echo "  FAIL  $1"; fi; }
logdir_line() {  # the per-broker log dir throttle of every broker, one line
  local b out=""
  for b in 1 2 3; do
    out="$out b$b=$(K kafka-configs.sh --bootstrap-server kafka1:9092 --describe --entity-type brokers --entity-name $b 2>/dev/null \
      | { grep -o 'replica.alter.log.dirs.io.max.bytes.per.second=[0-9]*' || true; } | head -1 | cut -d= -f2)"
  done
  echo "${out# }"
}
rates_line() {  # replication throttled rates and replicas, one line
  throttles --json | python3 -c 'import json,sys
d=json.load(sys.stdin)
b=" ".join("b%s=%s/%s" % (k, v.get("leader.replication.throttled.rate", "-"), v.get("follower.replication.throttled.rate", "-")) for k, v in sorted(d.get("brokers", {}).items())) or "none"
t=" ".join("%s:%s" % (k, ",".join(sorted(set(",".join(v.values()).split(","))))) for k, v in sorted(d.get("topics", {}).items())) or "none"
print("rates[%s] replicas[%s]" % (b, t))'
}
cell_up() {  # cell_up <cell> [restart]: serve the cell; "restart" starts it on the state left behind
  if [ "${2:-}" = restart ]; then RESTART=1 KEEP_STATE=1 FORCE=1 "$LAB/pr15v2/cc.sh" "$1" 2>&1 | { grep -E 'answering|FATAL|NEVER' || true; } | sed 's/^/    /'
  else rm -f "$STATEF" "$STATEF".*; RESTART=1 "$LAB/pr15v2/cc.sh" "$1" 2>&1 | { grep -E 'answering|FATAL|NEVER' || true; } | sed 's/^/    /'; fi
}
recovered() {  # recovered <limit s>: the state file gone and the executor idle
  local t0; t0=$(date +%s)
  while [ $(( $(date +%s) - t0 )) -lt "$1" ]; do
    [ ! -f "$STATEF" ] && [ "$(exec_state)" = NO_TASK_IN_PROGRESS ] && { echo "    recovered after $(( $(date +%s) - t0 ))s"; return 0; }
    sleep 5
  done
  echo "    NOT recovered after $1 s: executor $(exec_state), state file $([ -f "$STATEF" ] && echo present || echo gone)"; return 1
}

s1() {
  hr; echo "1  (15->26) kill -9 during a disk rebalance with log_dir_throttle: the original log dir throttles come back"; hr
  ./throttle.sh 4 > /dev/null 2>&1 || true   # no operator log-dir throttle: the originals are "none"
  cell_up v; warm
  echo "    log dir throttles before: [$(logdir_line)]"
  local res; res=$(execute_once "$OD/s1-exec.json" "rebalance?rebalance_disk=true&dryrun=false&log_dir_throttle=5242880")
  echo "    POSTed once: HTTP ${res%% *}  user-task-id ${res##* }"
  local i; for i in $(seq 1 60); do [ "$(exec_state)" = INTRA_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS ] && break; sleep 2; done
  sleep 15
  local during; during=$(logdir_line)
  echo "    during the execution (state $(exec_state)): log dir throttles [$during]"
  cc_kill9
  local thr_after_kill; thr_after_kill=$(cat "$THR" 2>/dev/null || echo none)
  echo "    killed; $THR: $(echo "$thr_after_kill" | head -c 300)"
  echo "    after the kill: log dir throttles [$(logdir_line)]"
  local loff; loff=$(log_offset)
  cell_up v restart
  recovered 900 || true
  for i in $(seq 1 60); do [ -f "$THR" ] || break; sleep 5; done
  local after; after=$(logdir_line)
  echo "    after the recovery: log dir throttles [$after], $THR $([ -f "$THR" ] && echo present || echo gone)"
  log_since "$loff" | { grep -aE 'Restoring the log dir throttles of brokers|Recovered the throttles retained' || true; } | tail -3 | short | cut -c1-220 | sed 's/^/    /'
  verdict "1a the execution throttled the log-dir moves ([$during])" "echo '$during' | grep -q '=5242880'"
  verdict "1b the persisted record carried the log dir throttles across the kill" "echo '$thr_after_kill' | grep -q logDirThrottles"
  verdict "1c after the recovery no broker keeps the execution's rate" "! echo '$after' | grep -q '=5242880'"
  verdict "1d and the record is gone once restored" "[ ! -f '$THR' ]"
  wait_idle 900 > /dev/null || true
}

s2() {
  hr; echo "2  (15->13) kill -9 during an execution throttled only by the adjuster: its throttles are removed after the restart"; hr
  ./pr30/run.sh reset > /dev/null 2>&1 || true
  ./pr30/run.sh prep 2>&1 | tail -2 | sed 's/^/    /'
  cell_up va; warm
  echo "    throttles before: $(rates_line)"
  local res; res=$(execute_once "$OD/s2-exec.json" "topic_configuration?topic=lab-pr30-.*&replication_factor=3&goals=RackAwareGoal&skip_hard_goal_check=true&dryrun=false&concurrent_partition_movements_per_broker=10&json=true")
  echo "    POSTed once (no replication_throttle): HTTP ${res%% *}  user-task-id ${res##* }"
  local i during=""; for i in $(seq 1 90); do
    during=$(rates_line)
    inflight && echo "$during" | grep -q 'rates\[b' && break; sleep 1
  done
  echo "    in flight: [$(reassignments | awk -F: '/: replicas:/{print $1}' | tr '\n' ' ')]  $during"
  cc_kill9
  echo "    killed; state file $([ -f "$STATEF" ] && echo present || echo gone); throttles: $(rates_line)"
  cell_up va restart
  recovered 900 || true
  local t0; t0=$(date +%s); while [ $(( $(date +%s) - t0 )) -lt 120 ] && ! rates_line | grep -q '^rates\[none\]'; do sleep 5; done
  local after; after=$(rates_line)
  echo "    after the recovery: $after"
  verdict "2a the adjuster throttled the execution without a replication throttle ($during)" "echo '$during' | grep -q 'rates\[b'"
  verdict "2b after the recovery no broker keeps a throttled rate" "echo '$after' | grep -q '^rates\[none\]'"
  verdict "2c and no topic keeps throttled replicas of the execution (the operator's 99:2 marker stays)" \
          "echo '$after' | grep -q 'replicas\[none\]\|replicas\[lab-pr30-slow:99:2\]'"
  ./pr30/run.sh reset > /dev/null 2>&1 || true
}

{
  hr; echo "Phase F on experiment-all $SHA ($(basename "$EA")) -- kill -9 and restart"; hr
  case "${1:-all}" in
    1) s1 ;;
    2) s2 ;;
    *) s1; s2 ;;
  esac
  reset_lab > /dev/null 2>&1 || true
} 2>&1 | tee "$OUT"
