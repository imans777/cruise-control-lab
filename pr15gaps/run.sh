#!/usr/bin/env bash
# #15 gaps 1-7, 9, 12 (2026-11-04) on the JBOD lab -- old build (o*) vs new build (n*), one scenario per gap.
#
#   ./pr15gaps/run.sh             the scenarios, numbered
#   ./pr15gaps/run.sh N old|new   one scenario on one side (cells in ./pr15gaps/cc.sh)
#   ./pr15gaps/run.sh N           both sides, old first
#   ./pr15gaps/run.sh rN          a regression scenario (pr15v2's), new build only
#   ./pr15gaps/run.sh clearstate | resetpair
#
# Rig: pr15v2's / pr30's scratch pair -- topic_configuration RF 2 -> 3 adds a replica on broker 3 to lab-pr30-fast (done at
# once) and lab-pr30-slow (~146 MB, still moving when things happen). Scenario 2 adds lab-pr30-mid (~60 MB); 8 moves a
# replica between the disks of a broker; 9-10 run PR #39's queued disk rebalance on the stacked layout.
# Every scenario ends on one VERDICT line: executor idle, nothing in flight, no throttle but slow's 99:2 marker, no state file.
. "$(dirname "$0")/../lib.sh"
PRN=15gaps; . "$LAB/prkit.sh"
export PRN
PAIR="python3 $LAB/pr30/pair.py"
RACE="python3 $LAB/pr30/race.py"
NEW=$BUILDS_DIR/cc-ea-p15g
OLD=$BUILDS_DIR/cc-ea-lab-pr40
MID=lab-pr30-mid
OTHER=lab-pr15v2-other
CUR=n
STATEF="$NEW/fileStore/executionState.json"

set_cell() { CUR="$1"; case "$1" in o*) STATEF="$OLD/fileStore/executionState.json" ;; *) STATEF="$NEW/fileStore/executionState.json" ;; esac; }

REQ() {  # REQ <throttle B/s, or - for none> [concurrency] [topics]
  local thr=""; [ "$1" != - ] && thr="&replication_throttle=$1"
  echo "topic_configuration?topic=${3:-lab-pr30-.*}&replication_factor=3&goals=RackAwareGoal&skip_hard_goal_check=true&dryrun=false${thr}&concurrent_partition_movements_per_broker=${2:-10}&json=true"
}
SLOW_MOVING=('Finished tasks: \[.*lab-pr30-fast-0' 'Executor will execute 0 task')

state_line() {
  [ -f "$STATEF" ] || { echo "state[none]"; return 0; }
  python3 - "$STATEF" <<'PY'
import collections, json, sys, time
d = json.load(open(sys.argv[1]))
c = collections.Counter(t.get("state") for t in d.get("tasks", []) if t.get("type") == "INTER_BROKER_REPLICA_ACTION")
ci = collections.Counter(t.get("state") for t in d.get("tasks", []) if t.get("type") == "INTRA_BROKER_REPLICA_ACTION")
inp = [f"{t['topic']}-{t['partition']}" for t in d.get("tasks", []) if t.get("state") == "IN_PROGRESS"]
p = d.get("parameters", {})
adj = p.get("replicationThrottleAdjuster") or ("adjusted=%s disabled=%s" % (p.get("replicationThrottleAdjusted"), p.get("replicationThrottleAdjustmentDisabled")))
age = (time.time() * 1000 - d.get("lastUpdateTimeMs", 0)) / 1000
q = p.get("queuedExecution")
print("state[%s %s resume=%s checkpoint=%.0fs-ago inter{%s}%s in-progress=%s adjuster=%s%s]" % (str(d.get("uuid", "?"))[:8],
      d.get("executorState"), d.get("resumeCount"), age, ",".join(f"{k}={v}" for k, v in sorted(c.items())),
      (" intra{%s}" % ",".join(f"{k}={v}" for k, v in sorted(ci.items()))) if ci else "", inp, adj,
      (" queued=%s%s" % (q, "+params" if p.get("queuedExecutionParameters") else "")) if q else ""))
PY
}
state_field() {  # state_field <python expr on d>
  [ -f "$STATEF" ] || { echo "-"; return 0; }
  python3 -c "import json,sys; d=json.load(open(sys.argv[1])); print($1)" "$STATEF" 2>/dev/null || echo "-"
}
thr_line() {
  throttles --json | python3 -c 'import json,sys
d=json.load(sys.stdin)
b=" ".join("b%s=%s/%s" % (k, v.get("leader.replication.throttled.rate", "-"), v.get("follower.replication.throttled.rate", "-")) for k, v in sorted(d.get("brokers", {}).items())) or "none"
t=" ".join("%s:%s" % (k, ",".join(sorted(set(",".join(v.values()).split(","))))) for k, v in sorted(d.get("topics", {}).items())) or "none"
dd=" DEFAULT=%s" % d["broker_default"] if d.get("broker_default") else ""
print("rates[%s] replicas[%s]%s" % (b, t, dd))'
}
CLEAN_THR="rates[none] replicas[lab-pr30-slow:99:2]"
inflight_parts() { reassignments | awk -F: '/: replicas:/{print $1}' | tr '\n' ' ' | sed 's/ $//'; }
pair_line() { $PAIR status | sed 's/^ *//; s/ throttle=.*//' | tr '\n' ' '; }
cluster() { echo "in flight [$(inflight_parts)]  $(thr_line)  $(state_line)"; }
rec_line() {
  curl -s -m 10 "$CC/state?substates=executor&json=true" | python3 -c 'import json,sys
e=json.load(sys.stdin)["ExecutorState"]; r=e.get("recovery") or {}
keys=("status","reasonNotResumed","queuedExecutionResumed","queuedExecutionNotResumed","divergences","tasksByRecoveryAction","inFlightPartitionMovements","inFlightLogDirMovements","keptThrottles","error")
print("executor %s | recovery %s" % (e["state"], {k: r[k] for k in keys if k in r} if r else "-"))' 2>/dev/null || echo "executor UNREACHABLE"
}
# The inter-broker task counts /state reports, and the user task of the execution in /user_tasks.
progress_line() {
  curl -s -m 10 "$CC/state?substates=executor&json=true" | python3 -c 'import json,sys
e=json.load(sys.stdin)["ExecutorState"]
s=e.get("numFinishedPartitionMovements"), e.get("numTotalPartitionMovements"), e.get("numInProgressPartitionMovements")
print("progress: finished/total %s/%s, in progress %s; user task id %s, self-healing id %s" % (s[0], s[1], s[2], e.get("triggeredUserTaskId"), e.get("triggeredSelfHealingTaskId")))' 2>/dev/null || echo "progress: -"
}
user_task_line() {  # user_task_line <uuid>
  curl -s -m 10 "$CC/user_tasks?json=true" | python3 -c 'import json,sys
u=sys.argv[1]; ts=[t for t in json.load(sys.stdin).get("userTasks", []) if t.get("UserTaskId") == u]
print("user_tasks: %s" % ("; ".join("%s %s" % (t.get("Status"), t.get("RequestURL", "")[:110]) for t in ts) or "NOT LISTED"))' "$1" 2>/dev/null || echo "user_tasks: -"
}

need() {
  [ "$(cell)" = "$1" ] && return 0
  ./pr15gaps/cc.sh "$1" 2>&1 | { grep -E 'answering|FATAL|NEVER' || true; } | sed 's/^/  /'
  [ "$(cell)" = "$1" ] || { echo "  FATAL: :9090 is not '$1'"; exit 1; }
}
restart() {  # restart <cell>: start it on whatever state file is there -- the restart under test
  RESTART=1 KEEP_STATE=1 ./pr15gaps/cc.sh "$1" 2>&1 | { grep -E 'answering|FATAL|NEVER' || true; } | sed 's/^/  /'
  [ "$(cell)" = "$1" ] || { echo "  FATAL: :9090 did not come back as '$1'"; exit 1; }
}
recov() { python3 "$LAB/pr15v2/recov.py" "$(cur_out)" "${1:-20}" || true; }
post() {
  local res; res=$(execute_once "$D/exec/$1.json" "$2")
  UUID=${res##* }; echo "  POST: HTTP ${res%% *} uuid $UUID"
}
idle_wait() {
  local secs; if secs=$(wait_idle "$1"); then echo "  idle after ${secs}s"; else echo "  STILL $(exec_state) after ${secs}s"; return 1; fi
}
recovered() {  # recovered <limit s>: the state file gone, the executor idle, nothing in flight
  local t0 dt; t0=$(date +%s)
  while :; do
    dt=$(( $(date +%s) - t0 ))
    if [ ! -f "$STATEF" ] && [ "$(exec_state)" = NO_TASK_IN_PROGRESS ] && ! inflight; then
      echo "  recovery over after ${dt}s"; return 0
    fi
    [ "$dt" -ge "$1" ] && { echo "  recovery NOT over after ${dt}s: $(rec_line); $(cluster)"; return 1; }
    sleep 3
  done
}
settle() {  # settle <limit s> [expected throttles]: poll until clean (or the limit), then one VERDICT line
  local t0 bad want="${2:-$CLEAN_THR}"; t0=$(date +%s)
  while :; do
    bad=""
    [ "$(exec_state)" = NO_TASK_IN_PROGRESS ] || bad="$bad executor=$(exec_state)"
    [ -z "$(inflight_parts)" ] || bad="$bad in-flight=[$(inflight_parts)]"
    [ "$(thr_line)" = "$want" ] || bad="$bad throttles=$(thr_line)"
    [ ! -f "$STATEF" ] || bad="$bad state-file=$(state_line)"
    [ -z "$bad" ] && break
    [ $(( $(date +%s) - t0 )) -ge "${1:-60}" ] && break
    sleep 5
  done
  echo "  pair: $(pair_line)"
  echo "  $(rec_line)"
  if [ -z "$bad" ]; then echo "  VERDICT [$CUR] nothing dangling"; else echo "  VERDICT [$CUR] DANGLING:$bad"; fi
}
slow_moving() {  # wait until fast is done and slow is in flight
  RACE_LIMIT=300 $RACE "$POST_OFF" mark "${SLOW_MOVING[@]}" | sed 's/^/  /' || true
  sleep 3
}
kill_mid_move() {  # kill_mid_move <tag> <rate|-> [concurrency]: POST, then kill -9 the moment slow is in flight
  post "$1" "$(REQ "$2" "${3:-10}")"
  slow_moving
  [ -f "$STATEF" ] && cp "$STATEF" "$D/exec/$1-state-at-kill.json"
  echo "  at the kill: $(state_line)"
  cc_kill9
  echo "  dead CC: $(cluster)"
}
stop_execution() {
  local t0 code; t0=$(date +%s)
  code=$(curl -s -m 30 -X POST -o /dev/null -w '%{http_code}' "$CC/stop_proposal_execution?json=true")
  echo "  stop_proposal_execution: HTTP $code"
  idle_wait 300 || true
  echo "  idle $(( $(date +%s) - t0 ))s after the stop"
}
admin() {  # admin <query>: POST admin?<query>, print the answer
  curl -s -m 30 -X POST "$CC/admin?$1&json=true" | python3 -c 'import json,sys
d=json.load(sys.stdin); print("  admin: " + " | ".join(str(v)[:200] for k, v in d.items() if k != "version"))' 2>/dev/null || echo "  admin: no answer"
}
slow_b3_mb() {  # the size of slow's replica (or future) on broker 3, MB
  K kafka-log-dirs.sh --bootstrap-server kafka1:9092 --describe --broker-list 3 --topic-list lab-pr30-slow 2>/dev/null | tail -1 \
    | python3 -c 'import json,sys
try:
  d=json.load(sys.stdin); s=[p["size"] for b in d["brokers"] for l in b["logDirs"] for p in l["partitions"] if p["partition"]=="lab-pr30-slow-0"]
  print(max(s) // 1048576 if s else 0)
except Exception: print("?")'
}
log_grep() {  # log_grep <offset> <regex> [n]
  log_since "$1" | grep -aE "$2" | short | cut -c1-260 | sed 's/^/    /' | head -"${3:-8}" || true
}
header() { hr; echo "[$CUR] #15 gaps scenario $1"; hr; POST_OFF=$(log_offset); }

# ------------------------------------------------------------------ scenarios
s1() {
  header "1  (gap 1) max.age 60 s; slow moves 95 s with no task change, then kill -9: is the restart within the age?"
  post "s1-$CUR" "$(REQ 102400)"
  slow_moving
  local t0; t0=$(date +%s)
  echo "  slow in flight at 100 KB/s; no task changes from now on. The state file every 30 s:"
  local i; for i in 1 2 3; do sleep 30; echo "    +$(( $(date +%s) - t0 ))s $(state_line)"; done
  sleep 5
  cc_kill9
  restart "$CUR"
  echo "  right after the restart: $(rec_line)"
  if [ "$(exec_state)" = RECOVERING_INTERRUPTED_EXECUTION ]; then echo "  -> NOT resumed (cleanup); stopping the cleanup"; else echo "  -> resumed; stopping it"; fi
  stop_execution
  echo "  recovery lines:"; recov 10
  settle 90
}

mid_topic() {  # the third scratch topic of scenario 2 (~60 MB on [1,2]), created before the gate so the model has it
  K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic "$MID" >/dev/null 2>&1 && return 0
  K kafka-topics.sh --bootstrap-server kafka1:9092 --create --topic "$MID" --replica-assignment 1:2 --config retention.ms=-1 \
    --config retention.bytes=-1 --config segment.bytes=33554432 >/dev/null 2>&1
  docker compose exec -T kafka1 bash -c "/opt/kafka/bin/kafka-producer-perf-test.sh --topic $MID --num-records 600 --record-size 102400 --throughput -1 --producer-props bootstrap.servers=kafka1:9092 acks=all" 2>/dev/null | tail -1 | sed 's/^/  mid filled: /'
}
mid_repin() {  # mid back to [1,2]
  local j="{\"version\":1,\"partitions\":[{\"topic\":\"$MID\",\"partition\":0,\"replicas\":[1,2]}]}"
  docker compose exec -T kafka1 bash -c "echo '$j' > /tmp/pr15g-mid.json && /opt/kafka/bin/kafka-reassign-partitions.sh --bootstrap-server kafka1:9092 --reassignment-json-file /tmp/pr15g-mid.json --execute --additional" >/dev/null 2>&1 || true
  local i; for i in $(seq 1 60); do reassignments | grep -q "^$MID-0:" || break; sleep 2; done
}
s2() {
  header "2  (gap 2) max.count 1; kill -9, resume, a task completes, kill -9 again: resumed a second time?"
  # slow and mid only, one movement at a time (both add a replica on broker 3), 2 MB/s: mid ~30 s, slow ~75 s.
  post "s2-$CUR" "$(REQ 2097152 1 'lab-pr30-(slow%7Cmid)')"
  inprog() { state_field '",".join(t["topic"] for t in d["tasks"] if t["state"]=="IN_PROGRESS")'; }
  local t0 first n; t0=$(date +%s)
  until first=$(inprog) && [ -n "$first" ] && [ "$first" != - ]; do
    [ $(( $(date +%s) - t0 )) -ge 300 ] && { echo "  nothing went in progress: $(state_line)"; break; }; sleep 1; done
  sleep 5
  echo "  kill #1 at: $(state_line)"; cc_kill9
  restart "$CUR"
  echo "  restart #1: $(rec_line)"
  # The resumed run completes the adopted movement and starts the other one.
  t0=$(date +%s)
  until n=$(inprog) && [ -n "$n" ] && [ "$n" != - ] && [ "$n" != "$first" ]; do
    [ $(( $(date +%s) - t0 )) -ge 400 ] && { echo "  the other movement never started: $(state_line)"; break; }; sleep 1; done
  sleep 5
  echo "  after a task completed in the resumed run: $(state_line)"
  echo "  kill #2 at: $(state_line)"; cc_kill9
  restart "$CUR"
  echo "  restart #2: $(rec_line)"
  if [ "$(exec_state)" = RECOVERING_INTERRUPTED_EXECUTION ]; then echo "  -> NOT resumed (cleanup)"; else echo "  -> resumed again"; fi
  recovered 600 || stop_execution
  echo "  recovery lines:"; recov 12
  settle 90
  mid_repin
}

s3() {
  header "3  (gap 3) SIGTERM mid-move, resume ON: is slow left to Kafka (still copying while CC is down) and adopted?"
  post "s3-$CUR" "$(REQ 1048576)"
  slow_moving
  sleep 10
  echo "  before the SIGTERM: slow on b3 $(slow_b3_mb) MB; $(state_line)"
  cc_term
  echo "  CC down: $(cluster)"
  sleep 20
  echo "  20 s later, CC still down: slow on b3 $(slow_b3_mb) MB; in flight [$(inflight_parts)]"
  echo "  shutdown lines:"; log_grep "$POST_OFF" 'left to Kafka|Leaving the in-flight|Shutdown executor may take long|marked as dead|rollback|Retaining the persisted' 6
  restart "$CUR"
  echo "  right after the restart: $(rec_line)"
  echo "  slow on b3 $(slow_b3_mb) MB"
  recovered 400 || true
  echo "  recovery lines:"; recov 14
  settle 90
}

s4() {
  header "4  (gap 3, unchanged) SIGTERM mid-move, resume OFF: stopped and rolled back at the shutdown, as before"
  post "s4-$CUR" "$(REQ 1048576)"
  slow_moving
  echo "  before the SIGTERM: slow on b3 $(slow_b3_mb) MB; $(state_line)"
  cc_term
  echo "  CC down: $(cluster)"
  echo "  shutdown lines:"; log_grep "$POST_OFF" 'left to Kafka|Leaving the in-flight|Shutdown executor may take long|Stopped:|Retaining the persisted' 6
  restart "$CUR"
  recovered 300 || true
  echo "  recovery lines:"; recov 10
  settle 90
}

s5() {
  header "5  (gap 4) adjuster on, no replication_throttle; kill -9 mid-move: does the resumed run keep the adjusted rates?"
  post "s5-$CUR" "$(REQ -)"
  slow_moving
  sleep 5
  local before; before=$(thr_line)
  echo "  rates before the kill: $before"
  echo "  adjuster state persisted: $(state_field 'd.get("adjuster")')"
  cc_kill9
  echo "  rates while CC is down: $(thr_line)"
  restart "$CUR"
  sleep 12
  echo "  rates after the restart:  $(thr_line)"
  echo "  restart lines:"; log_grep "$POST_OFF" 'continues from the replication throttles|continues the concurrency adjustment|start brokers at|starts brokers at' 4
  recovered 600 || stop_execution
  settle 90
}

s6() {
  header "6  (gap 5) admin changes concurrency 10 -> 1 and the progress interval 5 s -> 7 s mid-run; kill -9: kept?"
  post "s6-$CUR" "$(REQ 1048576 10)"
  slow_moving
  admin "concurrent_partition_movements_per_broker=1&execution_progress_check_interval_ms=7000"
  sleep 3
  echo "  persisted: concurrency $(state_field 'd["parameters"].get("interBrokerPartitionMovementConcurrency")'), interval $(state_field 'd["parameters"].get("executionProgressCheckIntervalMs")')"
  cc_kill9
  restart "$CUR"
  echo "  the resumed run starts with:"; log_grep "$POST_OFF" 'Initialize ExecutionConcurrencyManager with requested|ExecutionProgressCheckInterval has reset' 4
  recovered 400 || true
  settle 90
}

s7() {
  header "7  (gap 6) adjuster config ON, switched OFF before the start, throttle 1 MB/s; kill -9: does the 1 MB/s hold?"
  admin "replication_throttle_adjustment=false"
  post "s7-$CUR" "$(REQ 1048576)"
  slow_moving
  echo "  persisted: $(state_line)"
  echo "  rates before the kill: $(thr_line)"
  cc_kill9
  restart "$CUR"
  echo "  restart lines:"; log_grep "$POST_OFF" 'disabling it again|disabled for the whole|disabled during the execution' 3
  echo "  waiting 45 s for adjuster runs (interval 30 s in this cell) ..."; sleep 45
  echo "  rates 45 s after the restart: $(thr_line)"
  log_grep "$POST_OFF" 'Concurrency adjuster changed the replication throttle' 3
  recovered 400 || stop_execution
  admin "replication_throttle_adjustment=true"
  settle 90
}

s8() {
  header "8  (gap 7) resume OFF, cleanup timeout 60 s; kill -9 mid log-dir copy: does the cleanup supervise the copy?"
  q_reset
  local q="rebalance?rebalance_disk=true&excluded_topics=lab-pr.*&log_dir_throttle=1048576&dryrun=false&json=true"
  local code; code=$(fetch "$D/dry/s8-dry.json" "${q/dryrun=false/dryrun=true}")
  python3 -c 'import json,sys; s=json.load(open(sys.argv[1])).get("summary",{}); print("  dry run: %s intra-broker moves, %s MB" % (s.get("numIntraBrokerReplicaMovements"), s.get("intraBrokerDataToMoveMB")))' "$D/dry/s8-dry.json" 2>/dev/null || echo "  dry run HTTP $code"
  post "s8-$CUR" "$q"
  local t0; t0=$(date +%s)
  until [ -n "$(futures)" ]; do [ $(( $(date +%s) - t0 )) -ge 180 ] && break; sleep 1; done
  sleep 8
  echo "  futures: $(futures | tr '\n' ' ')"
  echo "  log dir throttle: $(K kafka-configs.sh --bootstrap-server kafka1:9092 --describe --entity-type brokers 2>/dev/null | grep -o 'replica.alter.log.dirs.io.max.bytes.per.second=[0-9]*' | sort | uniq -c | tr '\n' ' ')"
  echo "  at the kill: $(state_line)"
  cc_kill9
  restart "$CUR"
  sleep 8; echo "  8 s after the restart: $(rec_line)"
  echo "  futures: $(futures | tr '\n' ' ')"
  recovered 200 || true
  echo "  after the cleanup: futures [$(futures | tr '\n' ' ')]"
  echo "  log dir throttle: $(K kafka-configs.sh --bootstrap-server kafka1:9092 --describe --entity-type brokers 2>/dev/null | grep -o 'replica.alter.log.dirs.io.max.bytes.per.second=[0-9]*' | sort | uniq -c | tr '\n' ' ')"
  echo "  recovery lines:"; recov 14
  log_grep "$POST_OFF" 'in-flight log dir movement|Restoring the log dir throttles' 6
  local i; for i in $(seq 1 120); do [ -z "$(futures)" ] && break; sleep 5; done
  echo "  futures at the end: [$(futures | tr '\n' ' ')]"
  settle 60
}

q_reset() { ./pr1/run.sh reset >/dev/null 2>&1 || true; warm >/dev/null; }
s9() {
  header "9  (gap 9) queue_rebalance_disk, kill -9 mid-rebalance: does the restart queue the disk rebalance again?"
  q_reset
  post "s9-$CUR" "rebalance?queue_rebalance_disk=true&excluded_topics=(lab-pr.*%7C__.*)&dryrun=false&replication_throttle=10485760&json=true"
  local t0; t0=$(date +%s)
  until [ "$(state_field 'sum(t["state"]=="IN_PROGRESS" for t in d["tasks"])')" -ge 1 ] 2>/dev/null; do
    [ $(( $(date +%s) - t0 )) -ge 300 ] && break; sleep 1; done
  sleep 5
  echo "  at the kill: $(state_line)"
  cc_kill9
  restart "$CUR"
  echo "  right after the restart: $(rec_line)"
  echo "  $(user_task_line "$UUID")"
  local i; for i in $(seq 1 360); do [ "$(exec_state)" = NO_TASK_IN_PROGRESS ] && break; sleep 5; done
  echo "  idle: $(exec_state); $(user_task_line "$UUID")"
  log_grep "$POST_OFF" 'queued REBALANCE_DISK|Starting the queued|Starting [0-9]+ (inter|intra)-broker|execution is (finished|stopped)' 10
  fetch "$D/dry/s9-disk-after.json" "rebalance?rebalance_disk=true&dryrun=true&json=true" >/dev/null
  python3 -c 'import json,sys; s=json.load(open(sys.argv[1])).get("summary",{}); print("  disk plan now: %s intra-broker moves" % s.get("numIntraBrokerReplicaMovements"))' "$D/dry/s9-disk-after.json" 2>/dev/null || true
  settle 120
}

s10() {
  header "10 (gap 9) queue_rebalance_disk, kill -9 after the rebalance, before the disk rebalance starts: started after the restart?"
  q_reset
  post "s10-$CUR" "rebalance?queue_rebalance_disk=true&excluded_topics=(lab-pr.*%7C__.*)&dryrun=false&json=true"
  local t0 st moved=0; t0=$(date +%s)
  # The hand-off: the rebalance completed, the executor is reserved for the queued disk rebalance, which waits for the load monitor --
  # i.e. GENERATING_PROPOSALS_FOR_EXECUTION again after the rebalance moved something (both builds; the old one names no queued type).
  # Polled tightly (curl only): on a 3-broker lab the hand-off lasts well under a second.
  while :; do
    st=$(curl -s -m 2 "$CC/state?substates=executor&json=true" 2>/dev/null | grep -o '"state":"[A-Z_]*"' | head -1 || true)
    case "$st" in *_TASK_IN_PROGRESS*|*STARTING_EXECUTION*) moved=1 ;; *GENERATING_PROPOSALS_FOR_EXECUTION*) [ "$moved" = 1 ] && break ;; esac
    [ $(( $(date +%s) - t0 )) -ge 400 ] && { echo "  never saw the hand-off"; break; }
  done
  echo "  at the kill (hand-off): $(exec_state); $(state_line)"
  cc_kill9
  restart "$CUR"
  echo "  right after the restart: $(rec_line)"
  echo "  $(user_task_line "$UUID")"
  local i; for i in $(seq 1 360); do [ "$(exec_state)" = NO_TASK_IN_PROGRESS ] && break; sleep 5; done
  echo "  idle: $(exec_state); $(user_task_line "$UUID")"
  log_grep "$POST_OFF" 'queued REBALANCE_DISK|queued after it|Starting the queued|Starting [0-9]+ intra-broker|execution is (finished|stopped)' 8
  settle 120
}

s11() {
  header "11 (gap 12) kill -9 mid-move, resume on: progress counts, execution id, start time, /user_tasks after the restart"
  post "s11-$CUR" "$(REQ 1048576)"
  slow_moving
  echo "  before the kill: $(progress_line)"
  echo "  $(user_task_line "$UUID")"
  echo "  slow's task in the file: $(state_field '[(t.get("executionId"), t["startTimeMs"]) for t in d["tasks"] if t["topic"]=="lab-pr30-slow"]')"
  cc_kill9
  restart "$CUR"
  sleep 3
  echo "  after the restart:  $(progress_line)"
  echo "  $(user_task_line "$UUID")"
  echo "  slow's task in the file: $(state_field '[(t.get("executionId"), t["startTimeMs"]) for t in d["tasks"] if t["topic"]=="lab-pr30-slow"]')"
  recovered 400 || true
  echo "  finished: $(user_task_line "$UUID")"
  settle 90
}

# --- regressions: pr15v2's scenarios, unchanged expectations, on the new build
other_topic() {
  K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic "$OTHER" >/dev/null 2>&1 && return 0
  K kafka-topics.sh --bootstrap-server kafka1:9092 --create --topic "$OTHER" --replica-assignment 1:2 >/dev/null 2>&1
  sleep 3; echo "  created $OTHER on [1,2]"
}
move_other() {
  local j="{\"version\":1,\"partitions\":[{\"topic\":\"$OTHER\",\"partition\":0,\"replicas\":[$1]}]}"
  docker compose exec -T kafka1 bash -c "echo '$j' > /tmp/pr15g-move.json && /opt/kafka/bin/kafka-reassign-partitions.sh --bootstrap-server kafka1:9092 --reassignment-json-file /tmp/pr15g-move.json --execute --additional" >/dev/null 2>&1 || true
  local i; for i in $(seq 1 40); do reassignments | grep -q "^$OTHER-0:" || break; sleep 2; done
}
age_state() {
  python3 - "$STATEF" "$1" <<'PY'
import json, sys, time
p, secs = sys.argv[1], int(sys.argv[2])
d = json.load(open(p)); d["lastUpdateTimeMs"] = int(time.time() * 1000) - secs * 1000
json.dump(d, open(p, "w")); print("  state file aged: lastUpdateTimeMs = now - %d s" % secs)
PY
}
r2()  { header "r2  kill -9 mid-move (resume off): cleanup waits, cleans"; kill_mid_move "r2" 1048576; restart "$CUR"; echo "  $(rec_line)"; recovered 400 || true; recov 10; settle 60; }
r3()  { header "r3  kill -9 mid-move (resume on): resumed, slow adopted"; kill_mid_move "r3" 1048576; restart "$CUR"; echo "  $(rec_line)"; recovered 500 || true; recov 12; settle 60; }
r5()  { header "r5  DIVERGED while CC is down (resume on): not resumed"; other_topic; kill_mid_move "r5" 1048576; move_other 1,3; restart "$CUR"; echo "  $(rec_line)"; recovered 400 || true; recov 10; settle 60
        K kafka-topics.sh --bootstrap-server kafka1:9092 --delete --topic "$OTHER" >/dev/null 2>&1 || true; }
r8()  { header "r8  slow in flight during the cleanup; stop cancels it"; kill_mid_move "r8" 102400; restart "$CUR"; sleep 10; echo "  $(rec_line)"; stop_execution; recov 10; settle 60; }
r10() { header "r10 the state is 2 h old (resume on): not resumed"; kill_mid_move "r10" 1048576; age_state 7200; restart "$CUR"; echo "  $(rec_line)"; recovered 400 || true; recov 8; settle 60; }
r11() { header "r11 stop on a RESUMED execution"; kill_mid_move "r11" 102400; restart "$CUR"; sleep 10; echo "  $(rec_line)"; stop_execution; recov 10; settle 60; }

# ------------------------------------------------------------------ driver
clearstate() { rm -f "$NEW/fileStore/executionState.json"* "$OLD/fileStore/executionState.json"*; }
reset_pair() {
  docker compose start kafka3 >/dev/null 2>&1 || true; wait_for_brokers >/dev/null || true
  throttles default off >/dev/null 2>&1 || true
  [ -n "$(inflight_parts)" ] && $PAIR cancel >/dev/null
  $PAIR repin >/dev/null; $PAIR clean >/dev/null
  clearstate
  local sd; for sd in $(stray_dirs); do rm -rf "${LAB:?}/$sd"; done
  [ "$(thr_line)" = "$CLEAN_THR" ] || echo "  WARNING after reset-pair: $(thr_line)"
}
gate() {  # gate <cell> [pair]: the cell on :9090, nothing left over; for the pair scenarios, the model proposes the 2 pair moves
  local c="$1" i code
  set_cell "$c"
  [ -f "$STATEF" ] && { echo "  FATAL: $STATEF exists (./pr15gaps/run.sh clearstate)"; exit 1; }
  need "$c"
  [ "$(exec_state)" = NO_TASK_IN_PROGRESS ] || { echo "  FATAL: executor $(exec_state)"; exit 1; }
  inflight && { echo "  FATAL: in flight: $(inflight_parts)"; exit 1; }
  [ "${2:-pair}" = pair ] || return 0
  [ "$(thr_line)" = "$CLEAN_THR" ] || { echo "  FATAL: throttles are not clean: $(thr_line)"; exit 1; }
  local q; q=$(REQ 1048576 | sed 's/dryrun=false/dryrun=true/')
  for i in $(seq 1 40); do
    code=$(fetch "$D/dry/gate.json" "$q")
    [ "$code" = 200 ] && python3 -c 'import json,sys; sys.exit(0 if json.load(open(sys.argv[1]))["summary"].get("numReplicaMovements") == int(sys.argv[2]) else 1)' "$D/dry/gate.json" "${GATE_MOVES:-2}" && return 0
    sleep 15
  done
  echo "  FATAL: the gate dry run never proposed exactly ${GATE_MOVES:-2} moves (last HTTP $code)"; exit 1
}
cell_for() {  # cell_for <scenario> <old|new>
  local p; case "$2" in old) p=o ;; *) p=n ;; esac
  case "$1" in
    1) echo "${p}a" ;; 2) echo "${p}c" ;; 3|6|11) echo "${p}r" ;; 4) echo "$p" ;; 5|7) echo "${p}j" ;; 8) echo "${p}t" ;; 9|10) echo "${p}q" ;;
    r2|r8) echo n ;; r3|r5|r10|r11) echo nr ;;
  esac
}
run_one() {  # run_one <scenario> <old|new>
  local n="$1" c kind=pair; c=$(cell_for "$n" "$2"); mkdir -p "$D/exec" "$D/dry"
  case "$n" in 8|9|10) kind=layout ;; esac
  local fn="s$n"; case "$n" in r*) fn="$n" ;; esac
  if [ "$n" = 2 ]; then mid_topic; export GATE_MOVES=3; else unset GATE_MOVES; fi
  { gate "$c" "$kind"; "$fn"; reset_pair; } 2>&1 | tee "$D/$fn-$c.log"
  # Other scenarios plan for the pair only: the third topic goes once scenario 2 is done.
  [ "$n" != 2 ] || [ "$2" = old ] || K kafka-topics.sh --bootstrap-server kafka1:9092 --delete --topic "$MID" >/dev/null 2>&1 || true
}

usage() {
  cat <<TXT
#15 gaps -- new $(git -C $NEW rev-parse --short=8 HEAD) ($BUILDS_DIR/cc-ea-p15g)  vs  old $(git -C $OLD rev-parse --short=8 HEAD) ($BUILDS_DIR/cc-ea-lab-pr40)
  :9090 is serving: $(cell)     pair: $(pair_line)
  ./pr15gaps/run.sh N [old|new]   (both sides when omitted: old, then new)

   1  gap 1   max.age 60 s, slow moves 95 s without a task change, kill -9            a   resumed? (old: no)
   2  gap 2   max.count 1, kill / resume / a task completes / kill                     c   resumed twice? (old: no)
   3  gap 3   SIGTERM mid-move, resume on                                              r   slow left to Kafka, adopted (old: rolled back)
   4  gap 3   SIGTERM mid-move, resume off                                             -   rolled back, as before
   5  gap 4   adjuster on, kill -9: the resumed run's rates                            j   kept (old: 0.2 x max)
   6  gap 5   admin concurrency 10 -> 1, interval 5 -> 7 s, kill -9                    r   kept (old: 10 / 5 s)
   7  gap 6   adjuster off before the start, config on, kill -9                        j   1 MB/s holds (old: adjuster back on)
   8  gap 7   resume off, kill -9 mid log-dir copy, cleanup timeout 60 s               t   waited for, then cancelled (old: unsupervised)
   9  gap 9   queue_rebalance_disk, kill -9 mid-rebalance                              q   disk phase queued again (old: dropped)
  10  gap 9   queue_rebalance_disk, kill -9 at the hand-off                            q   disk phase started (old: lost)
  11  gap 12  kill -9 mid-move: counts, ids, start time, /user_tasks                   r   kept (old: restart from 0)
  r2 r3 r5 r8 r10 r11   pr15v2's scenarios on the new build (regressions)
TXT
}

case "${1:-}" in
  [1-9]|1[01])
    case "${2:-both}" in
      old|new) run_one "$1" "$2" ;;
      both) run_one "$1" old; run_one "$1" new ;;
    esac ;;
  r2|r3|r5|r8|r10|r11) run_one "$1" new ;;
  clearstate) clearstate; echo "  state files cleared" ;;
  resetpair) reset_pair; echo "  pair: $(pair_line)  $(thr_line)" ;;
  *) usage ;;
esac
