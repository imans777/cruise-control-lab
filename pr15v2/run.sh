#!/usr/bin/env bash
# PR #15 v2 -- the fixes of 2026-10-28 (resume guards, visible + stoppable cleanup, throttle value-match),
# rebased on main. Build: $BUILDS_DIR/cc-pr15-v2, branch pr15-fixes.   https://github.com/imans777/cruise-control/pull/15
#
#   ./pr15v2/run.sh            the scenarios, numbered
#   ./pr15v2/run.sh N          run scenario N on its cell
#   ./pr15v2/run.sh all        1-11
#   ./pr15v2/run.sh clearstate delete the state file
#   ./pr15v2/run.sh reset      delete the scratch topics, back to the clean START
#
# Same rig as ./pr15x30: only the scratch pair moves (topic_configuration RF 2 -> 3, a replica on broker 3 each);
# `fast` is done at the first progress check, `slow` (~146 MB) is still moving when things happen. Scenario 5 also
# uses a third scratch topic, lab-pr15v2-other (1 partition on [1,2]), that no plan moves.
# Every scenario ends on one VERDICT line: executor idle, nothing in flight, no throttle but slow's foreign 99:2
# marker, no state file. Anything else is DANGLING.
. "$(dirname "$0")/../lib.sh"
PRN=15v2; . "$LAB/prkit.sh"
export PRN
PAIR="python3 $LAB/pr30/pair.py"
RACE="python3 $LAB/pr30/race.py"
REPO=$BUILDS_DIR/cc-pr15-v2
# experiment-all/run.sh serves its build in place of this worktree (start-cc.sh's EA_REPO/EA_REPLACES): the state file is there then.
SREPO="$REPO"; if [ -n "${EA_REPO:-}" ] && [ "${EA_REPLACES:-}" = "$REPO" ]; then SREPO="$EA_REPO"; fi
STATEF="$SREPO/fileStore/executionState.json"
OTHER=lab-pr15v2-other
CUR=v

REQ() {  # REQ <throttle B/s> [concurrency]
  echo "topic_configuration?topic=lab-pr30-.*&replication_factor=3&goals=RackAwareGoal&skip_hard_goal_check=true&dryrun=false&replication_throttle=$1&concurrent_partition_movements_per_broker=${2:-10}&json=true"
}
SLOW_MOVING=('Finished tasks: \[.*lab-pr30-fast-0' 'Executor will execute 0 task')

state_line() {
  [ -f "$STATEF" ] || { echo "state[none]"; return 0; }
  python3 - "$STATEF" <<'PY'
import collections, json, sys
d = json.load(open(sys.argv[1]))
c = collections.Counter(t.get("state") for t in d.get("tasks", []) if t.get("type") == "INTER_BROKER_REPLICA_ACTION")
inp = [f"{t['topic']}-{t['partition']}" for t in d.get("tasks", []) if t.get("state") == "IN_PROGRESS"]
f = d.get("outsideExecutionFingerprint") or {}
print("state[v%s %s %s resume=%s cleanupOnly=%s inter{%s} in-progress=%s outside=%s]" % (d.get("version"), str(d.get("uuid", "?"))[:8],
      d.get("executorState"), d.get("resumeCount"), d.get("cleanupOnly", False), ",".join(f"{k}={v}" for k, v in sorted(c.items())), inp,
      f.get("numReplicasByBroker")))
PY
}
thr_line() {  # every throttle on the cluster, one line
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
# The executor state and its recovery block, one line.
rec_line() {
  curl -s -m 10 "$CC/state?substates=executor&json=true" | python3 -c 'import json,sys
e=json.load(sys.stdin)["ExecutorState"]; r=e.get("recovery") or {}
keys=("status","reasonNotResumed","divergences","tasksByRecoveryAction","inFlightPartitionMovements","keptThrottles","error")
print("executor %s | recovery %s" % (e["state"], {k: r[k] for k in keys if k in r} if r else "-"))' 2>/dev/null || echo "executor UNREACHABLE"
}

need() {
  [ "$(cell)" = "$1" ] && return 0
  ./pr15v2/cc.sh "$1" 2>&1 | { grep -E 'answering|FATAL|NEVER' || true; } | sed 's/^/  /'
  [ "$(cell)" = "$1" ] || { echo "  FATAL: :9090 is not '$1'"; exit 1; }
}
restart() {  # restart <cell> on whatever state file is there -- the restart under test
  RESTART=1 KEEP_STATE=1 ./pr15v2/cc.sh "$1" 2>&1 | { grep -E 'answering|FATAL|NEVER' || true; } | sed 's/^/  /'
  [ "$(cell)" = "$1" ] || { echo "  FATAL: :9090 did not come back as '$1'"; exit 1; }
}
recov() { python3 "$PD/recov.py" "$(cur_out)" "${1:-20}" || true; }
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
slow_done() { local i; for i in $(seq 1 $(( ${1:-180} / 3 ))); do inflight || return 0; sleep 3; done; return 1; }
# THE check. settle <limit s> [expected throttles]: poll until clean (or the limit), then one VERDICT line.
settle() {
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
kill_mid_move() {  # kill_mid_move <tag> <rate>: POST, then kill -9 the moment slow is in flight
  post "$1" "$(REQ "$2")"
  RACE_LIMIT=300 $RACE "$POST_OFF" mark "${SLOW_MOVING[@]}" | sed 's/^/  /' || true
  sleep 3
  [ -f "$STATEF" ] && cp "$STATEF" "$D/exec/$1-state-at-kill.json"
  echo "  at the kill: $(state_line)"
  cc_kill9
  echo "  dead CC: $(cluster)"
}
try_new_execution() {  # a NEW execution while the recovery holds the executor: must be refused, and say why
  local code; code=$(curl -s -m 30 -X POST -o "$D/exec/new-during-recovery.json" -w '%{http_code}' "$CC/$(REQ 2097152)")
  echo "  a NEW execution POSTed now: HTTP $code -- $(python3 -c 'import json,sys
try: print(json.load(open(sys.argv[1])).get("errorMessage","")[:260])
except Exception: print(open(sys.argv[1]).read()[:260])' "$D/exec/new-during-recovery.json")"
}
stop_execution() {  # POST stop_proposal_execution, print how long until the executor is idle
  local t0 code; t0=$(date +%s)
  code=$(curl -s -m 30 -X POST -o /dev/null -w '%{http_code}' "$CC/stop_proposal_execution?json=true")
  echo "  stop_proposal_execution: HTTP $code"
  idle_wait 120 || true
  echo "  idle $(( $(date +%s) - t0 ))s after the stop"
}
other_topic() {  # the third scratch topic (no plan moves it): create on [1,2] if absent
  K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic "$OTHER" >/dev/null 2>&1 && return 0
  K kafka-topics.sh --bootstrap-server kafka1:9092 --create --topic "$OTHER" --replica-assignment 1:2 >/dev/null 2>&1
  sleep 3; echo "  created $OTHER on [1,2]"
}
move_other() {  # move_other <replicas e.g. 1,3>: an operator's kafka-reassign-partitions, waited for
  local j="{\"version\":1,\"partitions\":[{\"topic\":\"$OTHER\",\"partition\":0,\"replicas\":[$1]}]}"
  docker compose exec -T kafka1 bash -c "echo '$j' > /tmp/pr15v2-move.json && /opt/kafka/bin/kafka-reassign-partitions.sh --bootstrap-server kafka1:9092 --reassignment-json-file /tmp/pr15v2-move.json --execute --additional" >/dev/null 2>&1 || true
  local i; for i in $(seq 1 40); do reassignments | grep -q "^$OTHER-0:" || break; sleep 2; done
  echo "  $OTHER-0 now on [$(K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic "$OTHER" 2>/dev/null | awk '/Replicas:/{for(i=1;i<=NF;i++) if($i=="Replicas:") print $(i+1)}')]"
}
age_state() {  # age_state <seconds>: make the state file look that much older (lastUpdateTimeMs)
  python3 - "$STATEF" "$1" <<'PY'
import json, sys, time
p, secs = sys.argv[1], int(sys.argv[2])
d = json.load(open(p)); d["lastUpdateTimeMs"] = int(time.time() * 1000) - secs * 1000
json.dump(d, open(p, "w")); print("  state file aged: lastUpdateTimeMs = now - %d s" % secs)
PY
}
header() { hr; echo "[$CUR] PR #15 v2 scenario $1"; hr; POST_OFF=$(log_offset); }

# ------------------------------------------------------------------ scenarios
s1() {
  header "1  CONTROL: an ordinary throttled execution -- the state file (v2, with the outside fingerprint) comes and goes"
  post "s1-$CUR" "$(REQ 4194304 1)"
  sleep 8; echo "  mid-execution: $(state_line)"
  idle_wait 400 || true
  settle 60
}

s2() {
  header "2  kill -9 mid-move, restart (resume OFF): the cleanup is an ongoing execution -- visible, refuses new ones, then cleans"
  kill_mid_move "s2-$CUR" 1048576
  restart "$CUR"
  echo "  right after the restart: $(rec_line)"
  try_new_execution
  recovered 400 || true
  echo "  recovery lines:"; recov
  settle 60
}

s3() {
  header "3  kill -9 mid-move, restart (resume ON), cluster unchanged: resumed, slow ADOPTED, finished"
  kill_mid_move "s3-$CUR" 1048576
  restart "$CUR"
  echo "  right after the restart: $(rec_line)"
  try_new_execution
  recovered 500 || true
  echo "  recovery lines:"; recov 18
  settle 60
}

s4() {
  header "4  SIGTERM mid-move, restart (resume ON): rolled back at shutdown, slow re-run after the restart"
  post "s4-$CUR" "$(REQ 1048576)"
  RACE_LIMIT=300 $RACE "$POST_OFF" mark "${SLOW_MOVING[@]}" | sed 's/^/  /' || true
  sleep 3; echo "  at the SIGTERM: $(state_line)"
  cc_term
  echo "  after exit: $(cluster)"
  restart "$CUR"
  echo "  right after the restart: $(rec_line)"
  recovered 500 || true
  echo "  recovery lines:"; recov 18
  settle 60
}

s5() {
  header "5  the cluster DIVERGED while CC was down: an operator moves a replica outside the plan; resume ON must refuse"
  other_topic
  kill_mid_move "s5-$CUR" 1048576
  echo "  while Cruise Control is down, an operator moves $OTHER-0 from [1,2] to [1,3]:"
  move_other 1,3
  restart "$CUR"
  echo "  right after the restart: $(rec_line)"
  recovered 400 || true
  echo "  recovery lines:"; recov 14
  echo "  slow was NOT resumed -- pair: $(pair_line)"
  settle 60
  # An empty topic has DISK = 0 in the model, which the lab's modelcheck gate (pr15/run.sh) refuses -- delete it.
  K kafka-topics.sh --bootstrap-server kafka1:9092 --delete --topic "$OTHER" >/dev/null 2>&1 || true
}

s6() {
  header "6  an operator changes broker 1's rates while CC is down: the cleanup (resume off) keeps them, removes the rest"
  kill_mid_move "s6-$CUR" 1048576
  echo "  INTRUSIVE: an operator sets broker 1's leader+follower rates to 10 MB/s (removed at the end)"
  K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type brokers --entity-name 1 \
      --add-config leader.replication.throttled.rate=10485760,follower.replication.throttled.rate=10485760 >/dev/null 2>&1
  sleep 3; echo "  now: $(thr_line)"
  restart "$CUR"
  recovered 400 || true
  echo "  recovery lines:"; recov 14
  settle 60 "rates[b1=10485760/10485760] replicas[lab-pr30-slow:99:2]"
  K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type brokers --entity-name 1 \
      --delete-config leader.replication.throttled.rate,follower.replication.throttled.rate >/dev/null 2>&1 || true
  echo "  the operator's rates removed again: $(thr_line)"
}

s7() {
  header "7  an operator's cluster-wide DEFAULT rate at recovery (#15 as first tested wedged here forever)"
  kill_mid_move "s7-$CUR" 2097152
  echo "  INTRUSIVE: a cluster-wide default replication throttle of 2 MB/s (removed at the end)"
  throttles default 2097152 | tail -1 | sed 's/^/  /'
  local t0; t0=$(date +%s)
  restart "$CUR"
  recovered 400 || true
  echo "  the cleanup took $(( $(date +%s) - t0 ))s from the restart; recovery lines:"; recov 16
  echo "  the default, still the operator's: $(thr_line)"
  throttles default off >/dev/null 2>&1 || true
  settle 60
}

s8() {
  header "8  a SLOW in-flight move during the cleanup: visible, a new execution refused, then stop_proposal_execution cancels it"
  kill_mid_move "s8-$CUR" 102400
  restart "$CUR"
  sleep 10; echo "  10 s after the restart: $(rec_line)"
  try_new_execution
  stop_execution
  echo "  recovery lines:"; recov 14
  settle 60
}

s9() {
  header "9  a SLOW in-flight move, cleanup timeout 60 s (cell vt): the cleanup cancels it by itself"
  kill_mid_move "s9-$CUR" 102400
  local t0; t0=$(date +%s)
  restart "$CUR"
  sleep 10; echo "  10 s after the restart: $(rec_line)"
  recovered 200 || true
  echo "  over $(( $(date +%s) - t0 ))s after the restart; recovery lines:"; recov 14
  settle 60
}

s10() {
  header "10 the state is 2 h old (resume ON): too old to resume -- cleaned up instead"
  kill_mid_move "s10-$CUR" 1048576
  age_state 7200
  restart "$CUR"
  echo "  right after the restart: $(rec_line)"
  recovered 400 || true
  echo "  recovery lines:"; recov 10
  settle 60
}

s11() {
  header "11 stop_proposal_execution on a RESUMED execution (resume ON, slow adopted at a low throttle)"
  kill_mid_move "s11-$CUR" 102400
  restart "$CUR"
  sleep 10; echo "  10 s after the restart: $(rec_line)"
  try_new_execution
  stop_execution
  echo "  recovery lines:"; recov 14
  echo "  pair after the stop: $(pair_line)"
  settle 60
}

s12() {
  header "12 kill -9; Kafka finishes slow; kafka3 DOWN at the restart: broker 3's rate is reported, not dropped silently (KNOWN LIMIT)"
  kill_mid_move "s12-$CUR" 2097152
  slow_done 180 && echo "  Kafka finished slow unsupervised: $(cluster)"
  echo "  INTRUSIVE: stopping kafka3 (started again in this scenario)"; docker compose stop kafka3 >/dev/null 2>&1
  restart "$CUR"
  recovered 200 || true
  echo "  recovery lines:"; recov 12
  echo "  after the recovery, kafka3 still down: $(cluster)"
  docker compose start kafka3 >/dev/null 2>&1; wait_for_brokers >/dev/null || true; ./elect.sh >/dev/null 2>&1 || true
  sleep 15; echo "  kafka3 back: $(thr_line)"
  settle 10
}

# ------------------------------------------------------------------ driver
clearstate() { rm -f "$STATEF" "$STATEF.tmp" "$STATEF.corrupt"; }
reset_pair() {
  docker compose start kafka3 >/dev/null 2>&1 || true; wait_for_brokers >/dev/null || true
  throttles default off >/dev/null 2>&1 || true
  [ -n "$(inflight_parts)" ] && $PAIR cancel >/dev/null
  $PAIR repin >/dev/null; $PAIR clean >/dev/null
  clearstate
  local sd; for sd in $(stray_dirs); do rm -rf "${LAB:?}/$sd"; done
  [ "$(thr_line)" = "$CLEAN_THR" ] || echo "  WARNING after reset-pair: $(thr_line)"
}
gate() {
  local c="$1" i code
  CUR="$c"
  [ -f "$STATEF" ] && { echo "  FATAL: $STATEF exists (./pr15v2/run.sh clearstate)"; exit 1; }
  need "$c"
  [ "$(exec_state)" = NO_TASK_IN_PROGRESS ] || { echo "  FATAL: executor $(exec_state)"; exit 1; }
  inflight && { echo "  FATAL: in flight: $(inflight_parts)"; exit 1; }
  [ "$(thr_line)" = "$CLEAN_THR" ] || { echo "  FATAL: throttles are not clean: $(thr_line)"; exit 1; }
  local q; q=$(REQ 1048576 | sed 's/dryrun=false/dryrun=true/')
  for i in $(seq 1 40); do
    code=$(fetch "$D/dry/gate.json" "$q")
    [ "$code" = 200 ] && python3 -c 'import json,sys; sys.exit(0 if json.load(open(sys.argv[1]))["summary"].get("numReplicaMovements") == 2 else 1)' "$D/dry/gate.json" && return 0
    sleep 15
  done
  echo "  FATAL: the gate dry run never proposed exactly the 2 pair moves (last HTTP $code)"; exit 1
}
cell_for() { case "$1" in 3|4|5|10|11) echo vr ;; 9) echo vt ;; *) echo v ;; esac; }
run_one() { local n="$1" c; c=$(cell_for "$n"); mkdir -p "$D/exec" "$D/dry"; { gate "$c"; "s$n"; reset_pair; } 2>&1 | tee "$D/s$n-$c.log"; }

usage() {
  cat <<TXT
PR #15 v2 -- $(git -C $REPO rev-parse --short=8 HEAD) on $(git -C $REPO rev-parse --abbrev-ref HEAD) ($BUILDS_DIR/cc-pr15-v2)
  :9090 is serving: $(cell)    switch: ./pr15v2/cc.sh v|vr|vt     pair: $(pair_line)
  Every scenario ends on VERDICT: nothing dangling | DANGLING: <what>.

   1  CONTROL: ordinary throttled execution; the v2 state file comes and goes                     v   ~3 min
   2  kill -9 mid-move (resume off): cleanup visible, new execution refused, then clean           v   ~5 min  KILL
   3  kill -9 mid-move (resume on), cluster unchanged: resumed, slow adopted                      vr  ~5 min  KILL
   4  SIGTERM mid-move (resume on): rolled back at shutdown, re-run after the restart              vr  ~6 min  TERM
   5  DIVERGED: an operator moves a replica outside the plan while CC is down -> no resume        vr  ~5 min  KILL
   6  an operator's broker rates set while CC is down are KEPT by the cleanup                     v   ~5 min  KILL
   7  an operator's cluster-wide DEFAULT rate at recovery: no wedge                               v   ~4 min  DEFAULT
   8  slow in-flight move during the cleanup: visible, refused, stop cancels it                   v   ~4 min  KILL STOP
   9  slow in-flight move, cleanup timeout 60 s: cancelled by itself                              vt  ~4 min  KILL
  10  the state is 2 h old (resume on): not resumed                                               vr  ~4 min  KILL
  11  stop_proposal_execution on a RESUMED execution                                              vr  ~4 min  KILL STOP
  12  kafka3 DOWN at the restart: broker 3's rate reported (known limit, needs #30's record)       v   ~5 min  KAFKA3

  ./pr15v2/run.sh N | all | clearstate | reset
TXT
}

case "${1:-}" in
  [1-9]|1[0-2]) run_one "$1" ;;
  all) for n in 1 2 3 4 5 6 7 8 9 10 11; do run_one $n || echo "  scenario $n FAILED"; done ;;
  clearstate) clearstate; echo "  state file cleared" ;;
  resetpair) reset_pair; echo "  pair: $(pair_line)  $(thr_line)" ;;
  reset) reset_pair; $PAIR delete; K kafka-topics.sh --bootstrap-server kafka1:9092 --delete --topic "$OTHER" >/dev/null 2>&1 || true; reset_lab ;;
  *) usage ;;
esac
