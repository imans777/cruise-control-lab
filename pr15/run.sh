#!/usr/bin/env bash
# PR #15 "Persist execution state and recover interrupted executions after restart"
#   https://github.com/imans777/cruise-control/pull/15     head cbd09850, base b2bea48e
#
#   ./pr15/run.sh            the scenarios, numbered
#   ./pr15/run.sh N          run one (it switches :9090 to the cell it needs by itself)
#   ./pr15/run.sh all        1..11 in order (~3 h)
#   ./pr15/run.sh reset      back to the clean START baseline (throttles, layout, state file)
#   ./pr15/run.sh clearstate remove the PR's state file(s), keeping a copy in runs/
#
# What the PR does, in one paragraph. FileExecutionStateStore (on by default) writes the
# running execution -- uuid, request parameters, proposals, every task's state -- to
# fileStore/executionState.json, write-ahead before each batch is submitted to Kafka, and
# deletes it when the execution ends. A crash or a graceful shutdown leaves it behind. At
# startup Executor.recoverInterruptedExecution() reconciles it against the cluster
# (COMPLETED / ADOPT / PENDING / ...) and then, by default, waits for the execution's
# in-flight reassignments and removes its leftover replication throttles; with
# resume.interrupted.execution.on.startup=true it re-runs the remaining tasks under the
# same uuid instead, adopting moves Kafka is still making. No REST change at all.
#
# How each crash is A/B'd: ONE execution, killed once; the BASE build is started first on
# the wreck (it ignores the file), observed, and only then is the PR cell started with
# KEEP_STATE=1 on the same file. That makes base-vs-PR the same crash, not two crashes.
. "$(dirname "$0")/../lib.sh"
PRN=15; . "$LAB/prkit.sh"
STATEPY="$PD/state.py"
DEFAULT_STATE=${PR15_REPO:-$BUILDS_DIR/cc-pr15}/fileStore/executionState.json
export STATE_PATH=${STATE_PATH:-$DEFAULT_STATE}
THR=4194304   # 4 MB/s: above the ~3 MB/s floor for a `hot` move at C=1 (HARNESS throttle floor)
# excluded_topics REPLACES topics.excluded.from.partition.movement (__.*), so __.* must be named again
PLAN_Q="goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big%7Cidle%7C__.%2A"

# ---------------------------------------------------------------- helpers
need() {  # need <cell> -- switch :9090 to it unless it is already serving
  [ "$(cell)" = "$1" ] && return 0
  ./pr15/cc.sh "$1" | sed 's/^/  /' ; [ "$(cell)" = "$1" ] || { echo "  FATAL: could not start cell $1"; exit 1; }
}
go() {  # go <cell> -- switch, printing only the outcome; KEEP_STATE/RESTART/FORCE pass through
  ./pr15/cc.sh "$1" 2>&1 | { grep -E 'answering|already on|NEVER|FATAL|expected|Exception|cannot be' || true; } | sed 's/^/  /'
  case "$1" in badclass|emptypath) return 0 ;; esac
  [ "$(cell)" = "$1" ] || { echo "  FATAL: cell $1 is not serving"; exit 1; }
}
# The lines PR #15 writes, from the console .out of ONE start (both the executor logger
# and OPERATION_LOG reach the console; kafkacruisecontrol.log never sees OPERATION_LOG).
recovery() {
  grep -aE 'interrupted execution|Interrupted execution|Recovering the|Recovered task states|Not resuming|Resuming the execution|Adopted [0-9]+|adopted inter-broker|Retaining the persisted|Failed to (persist|load|parse|delete|reconcile|resume)|Skip deleting|Skip recovering|LAB-EXECUTOR|resumed execution|Removing leftover|Removing replica movement throttles|Starting [0-9]+ (inter|intra)-broker|Starting [0-9]+ leadership|Executor shutdown completed|Shutdown executor|Cannot start a new execution|External agent' \
    "${1:-$(cur_out)}" 2>/dev/null | short | cut -c1-420 | sed 's/^/    /' || true   # none is an answer
}
thr_line() {  # the throttle configs on the cluster, one line
  throttles --json | python3 -c 'import json,sys
d=json.load(sys.stdin)
b=" ".join("b%s=%s" % (k, v.get("leader.replication.throttled.rate", "-")) for k, v in sorted(d.get("brokers", {}).items())) or "none"
t=" ".join("%s:%s" % (k, ",".join(sorted(set(",".join(v.values()).split(","))))) for k, v in sorted(d.get("topics", {}).items())) or "none"
dd=" DEFAULT=%s" % d["broker_default"] if d.get("broker_default") else ""
print("rates[%s] replicas[%s]%s" % (b, t, dd))'
}
inflight_parts() { reassignments | awk -F: '/: replicas:/{print $1}' | tr '\n' ' '; }
pulse() {  # one line of everything that matters, for watching a recovery happen
  local sf="${STATE_PATH:-$DEFAULT_STATE}"
  printf '  %s exec=%-38s inflight=[%s] %s file=%s\n' "$(date +%T)" "$(exec_state)" "$(inflight_parts)" "$(thr_line)" \
    "$([ -f "$sf" ] && python3 -c "import hashlib;print(hashlib.sha256(open('$sf','rb').read()).hexdigest()[:8])" 2>/dev/null || echo none)"
}
pulses() { local n="$1" every="$2" i; for i in $(seq 1 "$n"); do pulse; sleep "$every"; done; }
watch_state() {  # watch_state <dir> <secs> -- background copier of every version
  mkdir -p "$1"; python3 "$STATEPY" watch "$1" "$2" > "$1.txt" 2>&1 &
}
# trigger <spec> <KILL|TERM|none> <copy> [limit s] -- wait until the live file satisfies
# <spec> (state.py cond), copy it, record Kafka's view, then signal. Prints the in-flight
# tasks the file listed at that moment.
trigger() {
  local spec="$1" sig="$2" copy="$3" limit="${4:-600}" t0 got
  t0=$(date +%s)
  until got=$(python3 "$STATEPY" cond "$spec"); do
    [ $(( $(date +%s) - t0 )) -ge "$limit" ] && { echo "  FATAL: '$spec' never held within ${limit}s; exec=$(exec_state)"; return 1; }
    sleep 0.3
  done
  cp "${STATE_PATH:-$DEFAULT_STATE}" "$copy" 2>/dev/null || true
  echo "  trigger '$spec' held after $(( $(date +%s) - t0 ))s; file lists IN_PROGRESS: [$got]"
  echo "  Kafka in flight: [$(inflight_parts)]   $(thr_line)"
  case "$sig" in KILL) cc_kill9 ;; TERM) cc_term ;; none) : ;; esac
}
probe_plan() {  # probe_plan <out> <query> -> "<moves> <MB>" from a json dry run
  local code; code=$(fetch "$1" "$2&json=true")
  [ "$code" = 200 ] || { echo "0 0 http$code"; return; }
  python3 -c 'import json,sys; s=json.load(open(sys.argv[1]))["summary"]; print(s.get("numReplicaMovements",0), int(s.get("dataToMoveMB",0)), s.get("numIntraBrokerReplicaMovements",0), s.get("numLeaderMovements",0))' "$1"
}
wait_dry() {  # wait_dry <query> -- until a dry run answers 200 (demote/remove_disks need 1 window)
  local i code
  for i in $(seq 1 40); do
    code=$(fetch "$D/dry/probe.json" "$1&json=true"); [ "$code" = 200 ] && return 0; sleep 15
  done
  echo "  FATAL: '$1' never answered 200 (last $code)"; return 1
}
ensure_displaced() {  # ensure_displaced <min moves> -- an inter-broker plan for ReplicaDistributionGoal
  local min="${1:-2}" r
  r=$(probe_plan "$D/dry/plan.json" "rebalance?dryrun=true&$PLAN_Q&verbose=true")
  if [ "${r%% *}" -ge "$min" ] 2>/dev/null; then echo "  plan available: $r (moves MB intra leaders)"; return 0; fi
  # pr29/displace.py ends with kafka-reassign-partitions --verify, which DELETES throttle
  # configs: assert there are none first, or a leftover is wiped and read as cleaned.
  [ "$(thr_line)" = "rates[none] replicas[none]" ] || { echo "  FATAL: throttles set before displacing: $(thr_line)"; exit 1; }
  echo "  displacing hot:3 idle:2 onto one broker (pr29/displace.py) for an inter-broker plan"
  python3 "$LAB/pr29/displace.py" hot:3 idle:2 | tail -2 | sed 's/^/    /'
  local i; for i in $(seq 1 30); do
    sleep 15
    r=$(probe_plan "$D/dry/plan.json" "rebalance?dryrun=true&$PLAN_Q&verbose=true")
    [ "${r%% *}" -ge "$min" ] 2>/dev/null && { echo "  plan available: $r (moves MB intra leaders)"; return 0; }
  done
  echo "  FATAL: no inter-broker plan with >= $min moves"; exit 1
}
leaders_of() { leaders | awk -v b="$1" '{split($2,l,"="); if (l[2]==b) n++} END{print n+0}'; }
clearstate() {
  local f; for f in "$DEFAULT_STATE" "$DEFAULT_STATE.tmp" "$DEFAULT_STATE.corrupt" "$D"/altstate/sub/executionState.json*; do
    [ -e "$f" ] || continue; chmod 600 "$f" 2>/dev/null || true
    mkdir -p "$D/cleared"; cp "$f" "$D/cleared/$(basename "$f").$(date +%H%M%S)" 2>/dev/null || true; rm -f "$f"; echo "  removed $f"
  done
}
header() { hr; echo "[$(cell)] PR #15 scenario $1"; hr; }

# ---------------------------------------------------------------- scenarios
s1() {
  header "1  startup with no execution: the recovery check, bad state files, invalid store config"
  local S="$D/s1"; mkdir -p "$S"; clearstate
  echo "a) a clean start of the PR build"
  RESTART=1 ./pr15/cc.sh pr | sed 's/^/  /'
  get "$S/state-pr.json" "state?substates=executor&json=true" >/dev/null; echo "  /state: $(cat "$S/state-pr.json")"
  recovery; echo "  fileStore: $(ls $BUILDS_DIR/cc-pr15/fileStore | tr '\n' ' ')   git status: $(git -C $BUILDS_DIR/cc-pr15 status --short | wc -l | tr -d ' ') changed"
  local kind
  for kind in garbage version99 unreadable; do
    hr; echo "$kind state file"
    ./pr15/cc.sh term | sed 's/^/  /'
    python3 "$STATEPY" corrupt "$kind" | sed 's/^/  /'
    [ "$kind" != unreadable ] && cp "$DEFAULT_STATE" "$S/planted-$kind.json"
    KEEP_STATE=1 go pr
    recovery
    ls -l $BUILDS_DIR/cc-pr15/fileStore/ | { grep -v README || true; } | sed 's/^/    fileStore: /'
    [ -f "$DEFAULT_STATE.corrupt" ] && { cp "$DEFAULT_STATE.corrupt" "$S/corrupt-after-$kind"; echo "    .corrupt == planted: $(cmp -s "$DEFAULT_STATE.corrupt" "$S/planted-$kind.json" && echo yes || echo NO)"; }
  done
  hr; echo "e) the same file made readable: an EMPTY but valid v1 state (0 proposals, 0 tasks)"
  ./pr15/cc.sh term | sed 's/^/  /'
  chmod 600 "$DEFAULT_STATE"; python3 "$STATEPY" corrupt empty | sed 's/^/  /'; cp "$DEFAULT_STATE" "$S/planted-empty.json"
  KEEP_STATE=1 go pr
  sleep 8; recovery; echo "  file after: $([ -f "$DEFAULT_STATE" ] && echo PRESENT || echo deleted)"
  rm -f "$DEFAULT_STATE.corrupt"
  hr; echo "f) executor.state.store.class=lab.NoSuchStore on the PR (must fail fast)"
  ./pr15/cc.sh badclass | sed 's/^/  /'
  hr; echo "g) executor.state.file.path= (empty) on the PR (must fail fast)"
  ./pr15/cc.sh emptypath | sed 's/^/  /'
  hr; echo "h) the BASE with all three keys, the class invalid and resume=true (must ignore them)"
  go basebad
  get "$S/state-basebad.json" "state?substates=executor&json=true" >/dev/null
  echo "  /state: $(cat "$S/state-basebad.json")   identical to the PR's: $(cmp -s "$S/state-pr.json" "$S/state-basebad.json" && echo yes || echo NO)"
  echo "  recovery lines on base (expect none):"; recovery
  { grep -aiE "isn't a known config|NoSuchStore" "$(cur_out)" || echo "    (no mention of the keys at all)"; } | head -3 | sed 's/^/    /'
}

s2() {
  header "2  a demotion killed -9 in its LEADERSHIP phase; resume=true restarts at once and finishes it"
  cat <<'TXT'
  Measured on START: demote_broker submits ALL its reorders in one batch, so there is no
  instant with some reorders done and others pending -- the kill has to land in the leadership
  phase. And Kafka's auto leader rebalance (auto.leader.rebalance.enable=true, checked every
  60 s here) elects the new preferred leaders by itself once the reorders are done, so a base
  window before the restart would let Kafka finish the job and hide the resume. The restart is
  therefore immediate; scenario 3 is the arm WITH a base window.
TXT
  local S="$D/s2"; mkdir -p "$S"; clearstate
  RESTART=1 go resume
  wait_dry "demote_broker?brokerid=1&dryrun=true" || return 1
  echo "  broker 1 leads $(leaders_of 1) partitions now"
  watch_state "$S/versions" 600
  local res; res=$(execute_once "$S/post.json" "demote_broker?brokerid=1&dryrun=false&concurrent_leader_movements=1&execution_progress_check_interval_ms=10000&reason=pr15-s2&json=true")
  echo "  POSTed demote_broker 1: HTTP ${res%% *} uuid ${res##* }"
  trigger leader:2 KILL "$S/state-at-kill.json" 300 || return 1
  echo "  broker 1 leads $(leaders_of 1) at the kill"
  hr; echo "  PR resume cell on the same file, immediately"
  KEEP_STATE=1 go resume
  get "$S/state-first.json" "state?substates=executor&json=true&verbose=true" >/dev/null
  python3 -c 'import json,sys; e=json.load(open(sys.argv[1]))["ExecutorState"]; print("  first /state:", {k: e.get(k) for k in ("state","triggeredUserTaskId","triggeredSelfHealingTaskId","triggeredTaskReason","recentlyDemotedBrokers")})' "$S/state-first.json"
  get "$S/user_tasks.json" "user_tasks?json=true" >/dev/null
  echo "  uuid listed in /user_tasks after the restart: $(grep -c "${res##* }" "$S/user_tasks.json")"
  local secs; secs=$(wait_idle 300) && echo "  resumed execution idle after ${secs}s" || echo "  STILL $(exec_state) after ${secs}s"
  recovery
  get "$S/state-end.json" "state?substates=executor&json=true" >/dev/null
  echo "  end: broker 1 leads $(leaders_of 1); recentlyDemotedBrokers=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["ExecutorState"].get("recentlyDemotedBrokers","<absent>"))' "$S/state-end.json"); file: $([ -f "$DEFAULT_STATE" ] && echo PRESENT || echo deleted)"
  sleep 2; python3 "$STATEPY" table "$S/versions" | tail -8
}

s3() {
  header "3  graceful SIGTERM in a demotion's LEADERSHIP phase: the retain branch, then resume declines"
  local S="$D/s3"; mkdir -p "$S"; clearstate
  RESTART=1 go resume   # fresh: no demotion history
  wait_dry "demote_broker?brokerid=2&dryrun=true" || return 1
  echo "  broker 2 leads $(leaders_of 2) partitions now"
  watch_state "$S/versions" 600
  local res; res=$(execute_once "$S/post.json" "demote_broker?brokerid=2&dryrun=false&concurrent_leader_movements=1&execution_progress_check_interval_ms=10000&reason=pr15-s3&json=true")
  echo "  POSTed demote_broker 2: HTTP ${res%% *} uuid ${res##* }"
  trigger leader:1 TERM "$S/state-at-term.json" 400 || return 1
  echo "  lines of the dying start:"; recovery "$(ls -t "$D"/logs/cc-resume-*.out | head -1)"
  python3 "$STATEPY" show | sed 's/^/  /'
  hr; echo "  BASE window, 90 s"
  go base
  sleep 90; echo "  base: broker 2 leads $(leaders_of 2)"
  hr; echo "  PR resume cell on the retained file"
  KEEP_STATE=1 go resume
  sleep 10; local secs; secs=$(wait_idle 300) || true
  recovery
  echo "  end: broker 2 leads $(leaders_of 2); file: $([ -f "$DEFAULT_STATE" ] && echo PRESENT || echo deleted)"
}

pick_intra_disk() {  # a (broker, disk) holding >= 2 big replicas and no internal-topic replica
  K kafka-log-dirs.sh --bootstrap-server kafka1:9092 --describe 2>/dev/null | tail -1 | python3 -c 'import json,sys
d=json.load(sys.stdin); best=None
for b in d["brokers"]:
  for ld in b["logDirs"]:
    ps=[p["partition"] for p in ld["partitions"]]
    if any(p.startswith("__") for p in ps): continue
    nb=sum(p.startswith("big-") for p in ps)
    if nb>=2 and (best is None or nb>best[0]): best=(nb, b["broker"], ld["logDir"], " ".join(sorted(ps)))
print("%s %s %s" % (best[1], best[2], best[3]) if best else "")'
}
s4() {
  header "4  intra-broker remove_disks killed mid-copy: base window, then resume adopts the future"
  local S="$D/s4"; mkdir -p "$S"; clearstate
  [ -z "$(futures)" ] || { echo "  FATAL: future replicas already present: $(futures)"; return 1; }
  local pick b dir; pick=$(pick_intra_disk); b=${pick%% *}; dir=$(echo "$pick" | awk '{print $2}')
  [ -n "$pick" ] || { echo "  FATAL: no disk with >=2 big replicas and no internal replica"; return 1; }
  echo "  emptying b$b $dir, which holds: ${pick#* * }"
  need resume
  ./throttle.sh 2 | tail -1 | sed 's/^/  /'
  wait_dry "remove_disks?brokerid_and_logdirs=$b-$dir&dryrun=true" || { ./throttle.sh 4 >/dev/null; return 1; }
  python3 -c 'import json,sys; s=json.load(open(sys.argv[1]))["summary"]; print("  dry run: %s intra-broker, %s inter-broker moves, %s MB" % (s.get("numIntraBrokerReplicaMovements"), s.get("numReplicaMovements"), s.get("intraBrokerDataToMoveMB")))' "$D/dry/probe.json"
  modelok
  watch_state "$S/versions" 1800
  local res; res=$(execute_once "$S/post.json" "remove_disks?brokerid_and_logdirs=$b-$dir&dryrun=false&reason=pr15-s4&json=true")
  echo "  POSTed remove_disks b$b $dir: HTTP ${res%% *} uuid ${res##* }"
  local t0; t0=$(date +%s)
  until python3 "$STATEPY" cond intra:1 >/dev/null && \
        [ "$(du -sm "$LAB"/b"$b"/d*/*-future 2>/dev/null | awk '{s+=$1} END{print s+0}')" -ge 150 ]; do
    [ $(( $(date +%s) - t0 )) -ge 1500 ] && { echo "  FATAL: never reached 1 completed + 150 MB future"; return 1; }
    sleep 1
  done
  cp "$DEFAULT_STATE" "$S/state-at-kill.json"
  echo "  1 intra task COMPLETED and a future of $(du -sm "$LAB"/b"$b"/d*/*-future | awk '{print $1"MB "$2}' | sed "s|$LAB/||")"
  cc_kill9
  ./throttle.sh 1 | tail -1 | sed 's/^/  /'    # 2 MB/s: keep the copy in flight across two restarts
  hr; echo "  BASE window, 90 s; the future replica as Kafka reports it:"
  go base
  local i; for i in 1 2 3; do sleep 30; echo "    $(date +%T) $(futures | tr '\n' ';')"; done
  hr; echo "  PR resume cell on the same file"
  KEEP_STATE=1 go resume
  ./throttle.sh 3 | tail -1 | sed 's/^/  /'
  local secs; secs=$(wait_idle 900) && echo "  idle after ${secs}s" || echo "  STILL $(exec_state)"
  for i in $(seq 1 30); do [ -z "$(futures)" ] && break; sleep 10; done
  recovery
  echo "  left on b$b $dir: $(K kafka-log-dirs.sh --bootstrap-server kafka1:9092 --describe --broker-list "$b" 2>/dev/null | tail -1 | python3 -c "import json,sys; d=json.load(sys.stdin); print(' '.join(p['partition'] for b in d['brokers'] for l in b['logDirs'] if l['logDir']=='$dir' for p in l['partitions']) or 'nothing')")"
  echo "  file: $([ -f "$DEFAULT_STATE" ] && echo PRESENT || echo deleted); futures: $(futures | wc -l | tr -d ' ')"
  ./throttle.sh 4 | tail -1 | sed 's/^/  /'
}

s5() {
  header "5  an absolute executor.state.file.path, persist failures on an unwritable dir, Noop opt-out"
  local S="$D/s5" ALT="$D/altstate/sub"; mkdir -p "$S"; clearstate; rm -rf "$D/altstate"; mkdir -p "$D/altstate"
  go altpath
  echo "  startup:"; recovery
  wait_dry "demote_broker?brokerid=1&dryrun=true" || return 1
  STATE_PATH="$ALT/executionState.json" watch_state "$S/versions" 600
  local res; res=$(execute_once "$S/post.json" "demote_broker?brokerid=1&dryrun=false&concurrent_leader_movements=1&execution_progress_check_interval_ms=10000&reason=pr15-s5&json=true")
  echo "  POSTed demote_broker 1: HTTP ${res%% *}"
  local t0; t0=$(date +%s)
  until [ -f "$ALT/executionState.json" ] && grep -q LEADER_MOVEMENT_TASK_IN_PROGRESS "$ALT/executionState.json" 2>/dev/null; do
    [ $(( $(date +%s) - t0 )) -ge 300 ] && { echo "  FATAL: never reached the leadership phase"; return 1; }; sleep 0.3
  done
  echo "  leadership phase: $(ls -l "$ALT/executionState.json" | awk '{print $1}') at $ALT; chmod 500 on the directory now"
  chmod 500 "$ALT"
  local secs; secs=$(wait_idle 300) && echo "  demotion idle after ${secs}s; broker 1 leads $(leaders_of 1)"
  echo "  persist WARNs: $(grep -ac 'Failed to persist the execution state' "$(cur_out)")  alerts: $(grep -ac 'LAB-EXECUTOR-ALERT.*failed to persist' "$(cur_out)")"
  recovery | { grep -E 'persist|delete' || true; } | head -5
  echo "  left behind at the alt path: $(ls "$ALT" | tr '\n' ' ')"
  chmod 700 "$ALT"
  hr; echo "  restart altpath on what was left: a FINISHED demotion"
  KEEP_STATE=1 RESTART=1 go altpath
  sleep 8; recovery
  hr; echo "  Noop store with a state file present at the default path"
  local v; v=$(ls "$S"/versions/v*.json | head -3 | tail -1); cp "$v" "$DEFAULT_STATE"; chmod 600 "$DEFAULT_STATE"
  local before; before=$(shasum -a 256 "$DEFAULT_STATE" | cut -c1-12)
  KEEP_STATE=1 go noop
  sleep 5; recovery
  echo "  planted file sha before $before after $(shasum -a 256 "$DEFAULT_STATE" | cut -c1-12)"
  clearstate; rm -rf "$D/altstate"
}

s6() {
  header "6  CONTROL: an uninterrupted throttled rebalance and a user stop, base then PR"
  local arm S
  for arm in base pr; do
    S="$D/s6-$arm"; mkdir -p "$S"; clearstate
    need "$arm"; echo "  warming up ($arm)"; warm; modelok
    ensure_displaced 2; cp "$D/dry/plan.json" "$S/plan.json"
    [ "$arm" = pr ] && watch_state "$S/versions" 1500
    throttles watch 1200 "$S/throttles.jsonl" > /dev/null 2>&1 &
    local sampler=$!
    local res; res=$(execute_once "$S/post1.json" "rebalance?dryrun=false&$PLAN_Q&replication_throttle=$THR&concurrent_partition_movements_per_broker=1&reason=pr15-s6&json=true")
    echo "  [$arm] POST 1: HTTP ${res%% *} uuid ${res##* }"
    local t0; t0=$(date +%s)
    until [ "$(curl -s "$CC/state?substates=executor&json=true" | python3 -c 'import json,sys; print(json.load(sys.stdin)["ExecutorState"].get("numFinishedPartitionMovements",0))' 2>/dev/null)" -ge 1 ] 2>/dev/null && inflight; do
      [ $(( $(date +%s) - t0 )) -ge 600 ] && break; sleep 1
    done
    echo "  [$arm] 1 movement finished and another in flight [$(inflight_parts)] -> stop_proposal_execution"
    curl -sS -X POST -o "$S/stop.json" -w '  stop HTTP %{http_code}\n' "$CC/stop_proposal_execution"
    local secs; secs=$(wait_idle 300) && echo "  [$arm] idle ${secs}s after the stop; in flight [$(inflight_parts)]; $(thr_line); file $([ -f "$DEFAULT_STATE" ] && echo PRESENT || echo none)"
    # The model needs valid windows again first: sampling is paused while an execution runs, and
    # an execution + stop longer than the 5 x 20 s history leaves 0 valid windows (measured: the
    # second POST answered 500 NotEnoughValidWindowsException). Not a build difference.
    # wait_model_ready is NOT enough here: /state's monitor counters look ready while the
    # request itself still finds 0 valid windows (measured twice). Gate on the request's own
    # dry run answering 200 instead.
    local g; for g in $(seq 1 40); do [ "$(fetch "$D/dry/gate.json" "rebalance?dryrun=true&$PLAN_Q&json=true")" = 200 ] && break; sleep 15; done
    echo "  [$arm] model usable again after $((g * 15))s"
    res=$(execute_once "$S/post2.json" "rebalance?dryrun=false&$PLAN_Q&replication_throttle=16777216&concurrent_partition_movements_per_broker=10&reason=pr15-s6b&json=true")
    echo "  [$arm] POST 2 (finish it, 16 MB/s, C=10): HTTP ${res%% *}"
    secs=$(wait_idle 900) && echo "  [$arm] idle after ${secs}s" || echo "  [$arm] STILL $(exec_state)"
    echo "  [$arm] end: $(thr_line); file $([ -f "$DEFAULT_STATE" ] && echo PRESENT || echo none); in flight [$(inflight_parts)]"
    get "$S/user_tasks.json" "user_tasks?json=true" >/dev/null
    kill $sampler 2>/dev/null || true
    [ "$arm" = pr ] && { sleep 2; echo "  versions:"; python3 "$STATEPY" table "$S/versions" | sed 's/^/  /'; }
    [ "$arm" = base ] && echo "  base wrote nothing under $BUILDS_DIR/cc-pr10-base/fileStore: $(ls $BUILDS_DIR/cc-pr10-base/fileStore 2>/dev/null | grep -vc README) file(s)"
  done
}

s7() {
  header "7  kill -9 mid-movement, default recovery: base window, then the PR on the same crash"
  local S="$D/s7"; mkdir -p "$S"; clearstate
  need pr; warm; modelok
  ensure_displaced 2
  watch_state "$S/versions" 900
  local res; res=$(execute_once "$S/post.json" "rebalance?dryrun=false&$PLAN_Q&replication_throttle=$THR&concurrent_partition_movements_per_broker=1&reason=pr15-s7&json=true")
  echo "  POST: HTTP ${res%% *} uuid ${res##* }"
  local t0; t0=$(date +%s)
  until inflight; do [ $(( $(date +%s) - t0 )) -ge 300 ] && { echo "  FATAL: nothing went in flight"; return 1; }; sleep 1; done
  cp "$DEFAULT_STATE" "$S/state-at-kill.json"; cp "$S/state-at-kill.json" "$D/s7-state-at-kill.json"
  local fl; fl=$(inflight_parts)
  echo "  in flight in Kafka: [$fl]; the file lists IN_PROGRESS: [$(python3 -c 'import json,sys; print(" ".join("%s-%s" % (t["topic"], t["partition"]) for t in json.load(open(sys.argv[1]))["tasks"] if t["state"]=="IN_PROGRESS"))' "$S/state-at-kill.json")]  <- write-ahead"
  cc_kill9
  echo "  with Cruise Control dead: $(thr_line)"
  hr; echo "  BASE window, 3 min"
  go base
  pulses 9 20
  hr; echo "  the PR cell on the same file"
  KEEP_STATE=1 go pr
  pulses 24 5
  recovery
}

s8() {
  header "8  stale and conflicting state files: operator throttles, an unrelated move, a STOPPING state"
  local S="$D/s8" IN="$D/s7-state-at-kill.json"; mkdir -p "$S"
  [ -f "$IN" ] || { echo "  FATAL: needs $IN from scenario 7"; return 1; }
  clearstate
  oper() {
    local b; for b in 1 2 3; do K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type brokers --entity-name $b \
      --add-config leader.replication.throttled.rate=10485760,follower.replication.throttled.rate=10485760 >/dev/null; done
    K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type topics --entity-name hot --add-config 'leader.replication.throttled.replicas=[99:1]' >/dev/null
  }
  echo "a) operator throttles set AFTER the crash (10 MB/s on every broker, hot:99:1); BASE first"
  python3 "$STATEPY" plant "$IN" | head -1 | sed 's/^/  /'; oper; echo "  $(thr_line)"
  go base; sleep 120; echo "  base after 2 min: $(thr_line)"
  echo "b) the PR cell on the same stale file"
  KEEP_STATE=1 go pr; sleep 90
  echo "  PR after 90 s: $(thr_line)"; recovery
  throttles clean >/dev/null
  hr; echo "c) resume=true while an UNRELATED reassignment is in flight"
  python3 "$STATEPY" plant "$IN" | head -1 | sed 's/^/  /'
  ./pr15/cc.sh term | sed 's/^/  /'
  python3 "$PD/external.py" start "$IN"
  sleep 3; echo "  in flight: [$(inflight_parts)]  $(thr_line)"
  KEEP_STATE=1 go resume
  pulses 8 15; recovery
  python3 "$PD/external.py" stop; throttles clean >/dev/null
  hr; echo "d) SYNTHETIC: the same file with executorState=STOPPING_EXECUTION, resume=true"
  python3 "$STATEPY" plant "$IN" executorState=STOPPING_EXECUTION | { grep executorState || true; } | sed 's/^/  /'
  KEEP_STATE=1 RESTART=1 go resume
  sleep 30; recovery
  throttles clean >/dev/null; clearstate
}

s9() {
  header "9  a cluster-wide DEFAULT throttle at recovery: does the startup cleanup converge?"
  local S="$D/s9" IN="$D/s7-state-at-kill.json"; mkdir -p "$S"
  [ -f "$IN" ] || { echo "  FATAL: needs $IN from scenario 7"; return 1; }
  ./pr15/cc.sh term | sed 's/^/  /'
  throttles default 2097152 | tail -1 | sed 's/^/  /'
  python3 "$STATEPY" plant "$IN" | head -1 | sed 's/^/  /'
  local roff; roff=$(python3 "$LAB/pr25/rpcs.py" offset)
  KEEP_STATE=1 go pr
  sleep 120
  echo "  after 2 min:"; recovery
  "${JAVA_HOME:+$JAVA_HOME/bin/}jstack" "$(cc_pid)" > "$S/jstack.txt" 2>&1 || true
  echo "  ProposalExecutor stack:"; awk '/ProposalExecutor/{f=1} f&&/^$/{exit} f' "$S/jstack.txt" | { grep -E 'at com.linkedin' || true; } | head -8 | sed 's/^/    /'
  python3 "$LAB/pr25/rpcs.py" timeline "$roff" 2>/dev/null | tail -8 | sed 's/^/    /'
  wait_dry "demote_broker?brokerid=3&dryrun=true" || true
  local res; res=$(execute_once "$S/post.json" "demote_broker?brokerid=3&dryrun=false&reason=pr15-s9&json=true")
  echo "  POSTed an UNTHROTTLED demote_broker 3 behind it: HTTP ${res%% *} uuid ${res##* }"
  local i; for i in $(seq 1 10); do echo "  $(date +%T) exec=$(exec_state) broker3 leads $(leaders_of 3) file=$(python3 -c "import json;print(json.load(open('$DEFAULT_STATE'))['uuid'][:8])" 2>/dev/null || echo none)"; sleep 30; done
  hr; echo "  restore: default off, kill -9, restart (it now recovers the DEMOTE's state)"
  throttles default off | tail -1 | sed 's/^/  /'
  cc_kill9
  KEEP_STATE=1 go pr; sleep 20; recovery | tail -6
  throttles clean >/dev/null; echo "  $(thr_line)"
}

freeze() {  # freeze <topic-partition> -- rate 0 on every broker of that proposal
  local tp="$1" bs b
  bs=$(python3 -c 'import json,sys; d=json.load(open(sys.argv[1]))
t, p = sys.argv[2].rsplit("-", 1); p = int(p)
for x in d["proposals"]:
  if x["topic"]==t and x["partition"]==p:
    ids=lambda rs: {r["brokerId"] if isinstance(r, dict) else r for r in rs}   # persisted replicas are {"brokerId": n}
    print(" ".join(str(b) for b in sorted(ids(x["oldReplicas"])|ids(x["newReplicas"]))))' "${STATE_PATH:-$DEFAULT_STATE}" "$tp")
  for b in $bs; do K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type brokers --entity-name "$b" \
    --add-config leader.replication.throttled.rate=0,follower.replication.throttled.rate=0 >/dev/null; done
  echo "  froze $tp: rate 0 on brokers [$bs]"
}
s10() {
  header "10 a FROZEN in-flight move across restarts: the default wait, SIGTERM in the wait, resume adopts it"
  local S="$D/s10"; mkdir -p "$S"; clearstate
  RESTART=1 go pr
  warm; modelok; ensure_displaced 3
  watch_state "$S/versions" 3000
  local res; res=$(execute_once "$S/post.json" "rebalance?dryrun=false&$PLAN_Q&replication_throttle=$THR&concurrent_partition_movements_per_broker=1&replica_movement_strategies=PrioritizeSmallReplicaMovementStrategy&reason=pr15-s10&json=true")
  echo "  POST: HTTP ${res%% *} uuid ${res##* }"
  # the move must be in flight in KAFKA, not only listed IN_PROGRESS in the file (a small move can
  # finish between the file's write and the freeze) -- so wait for both at once
  local X="" t0; t0=$(date +%s)
  while :; do
    X=$(python3 "$STATEPY" cond completed:1 2>/dev/null | tr ' ' '\n' | head -1 || true)
    if [ -n "$X" ] && inflight_parts | tr ' ' '\n' | grep -qx "$X"; then break; fi
    [ $(( $(date +%s) - t0 )) -ge 900 ] && { echo "  FATAL: never saw a COMPLETED move followed by one in flight in Kafka"; return 1; }
    sleep 0.5
  done
  cp "$DEFAULT_STATE" "$S/state-x.json"; echo "  1 move done, $X in flight in Kafka and IN_PROGRESS in the file"
  freeze "$X"
  local n0; n0=$(ls "$S/versions" | wc -l | tr -d ' ')
  sleep 60; echo "  60 s frozen with Cruise Control alive: $(( $(ls "$S/versions" | wc -l) - n0 )) new version(s) (~12 ticks)"
  cp "$DEFAULT_STATE" "$S/state-at-kill.json"; cc_kill9
  hr; echo "  BASE window, 2 min"
  go base; pulses 4 30
  hr; echo "  PR default cell: the cleanup should WAIT for $X, removing nothing meanwhile"
  KEEP_STATE=1 go pr; pulses 8 15; recovery
  hr; echo "  SIGTERM during the wait"
  ./pr15/cc.sh term | sed 's/^/  /'; recovery "$(ls -t "$D"/logs/cc-pr-*.out | head -1)" | tail -4
  echo "  file sha: $(shasum -a 256 "$DEFAULT_STATE" | cut -c1-12)  at kill: $(shasum -a 256 "$S/state-at-kill.json" | cut -c1-12)"
  hr; echo "  resume cell: adopt $X, re-apply its throttle, run the pending moves"
  KEEP_STATE=1 go resume
  get "$S/state-first.json" "state?substates=executor&json=true&verbose=true" >/dev/null
  python3 -c 'import json,sys; e=json.load(open(sys.argv[1]))["ExecutorState"]; print("  first /state:", {k: e.get(k) for k in ("state","triggeredUserTaskId","triggeredSelfHealingTaskId","triggeredTaskReason")})' "$S/state-first.json"
  local t0; t0=$(date +%s); local Y=""
  while [ $(( $(date +%s) - t0 )) -lt 600 ]; do
    pulse; local fl; fl=$(inflight_parts)
    case " $fl " in *" $X "*) : ;; *) Y=$(echo "$fl" | tr ' ' '\n' | { grep . || true; } | head -1); [ -n "$Y" ] && break ;; esac
    sleep 10
  done
  echo "  $X done; next in flight: ${Y:-none}"
  recovery
  res=$(execute_once "$S/post-b.json" "rebalance?dryrun=false&$PLAN_Q&reason=pr15-s10b")
  echo "  a NEW rebalance POST during the resumed run: HTTP ${res%% *} -- $(head -c 300 "$S/post-b.json")"
  if [ -n "$Y" ]; then freeze "$Y"; fi
  hr; echo "  SIGTERM during the RESUMED inter-broker run"
  ./pr15/cc.sh term | sed 's/^/  /'
  recovery "$(ls -t "$D"/logs/cc-resume-*.out | head -1)" | tail -5
  python3 "$STATEPY" show | sed 's/^/  /'
  echo "  in flight: [$(inflight_parts)]  $(thr_line)   (left for scenario 11)"
}

s11() {
  header "11 a NEW request while the cleanup waits: auto.stop cancels the move, the state slot is overwritten"
  local S="$D/s11"; mkdir -p "$S"
  [ -f "$DEFAULT_STATE" ] || { echo "  FATAL: needs the state file scenario 10 retained"; return 1; }
  KEEP_STATE=1 go pr; sleep 15; recovery
  wait_dry "demote_broker?brokerid=3&dryrun=true" || return 1
  watch_state "$S/versions" 600
  local res; res=$(execute_once "$S/post.json" "demote_broker?brokerid=3&dryrun=false&reason=pr15-s11&json=true")
  echo "  POSTed demote_broker 3: HTTP ${res%% *} uuid ${res##* }  $(head -c 200 "$S/post.json")"
  pulses 10 6
  local secs; secs=$(wait_idle 400) && echo "  idle after ${secs}s"
  recovery
  echo "  end: $(thr_line); in flight [$(inflight_parts)]; file $([ -f "$DEFAULT_STATE" ] && echo PRESENT || echo deleted); broker 3 leads $(leaders_of 3)"
  sleep 2; python3 "$STATEPY" table "$S/versions" | sed 's/^/  /'
}

s12() {  # the adopted log-dir move must be monitored to its end (fork #15 comment 6503515803)
  local tag; tag=$(basename "${PR15_REPO:-$BUILDS_DIR/cc-pr15}")
  header "12  remove_disks killed when nothing is PENDING; the adopted copy kept at 2 MB/s through the resume [$tag]"
  local S="$D/s12-$tag"; rm -rf "$S"; mkdir -p "$S"; clearstate
  [ -z "$(futures)" ] || { echo "  FATAL: future replicas already present: $(futures)"; return 1; }
  local pick b dir; pick=$(pick_intra_disk); b=${pick%% *}; dir=$(echo "$pick" | awk '{print $2}')
  [ -n "$pick" ] || { echo "  FATAL: no disk with >=2 big replicas and no internal replica"; return 1; }
  echo "  emptying b$b $dir, which holds: ${pick#* * }"
  # The cell name is the same for every build: restart unless :9090 already runs THIS repo.
  if [ "$(cell)" = resume ] && grep -q "^repo	${PR15_REPO:-$BUILDS_DIR/cc-pr15}$" "$STAMP"; then :; else RESTART=1 go resume; fi
  awk -F'\t' '$1=="repo"||$1=="sha"{print "  "$1" "$2}' "$STAMP"
  ./throttle.sh 3 | tail -1 | sed 's/^/  /'    # 20 MB/s until the kill
  wait_dry "remove_disks?brokerid_and_logdirs=$b-$dir&dryrun=true" || { ./throttle.sh 4 >/dev/null; return 1; }
  python3 -c 'import json,sys; s=json.load(open(sys.argv[1]))["summary"]; print("  dry run: %s intra-broker, %s inter-broker moves, %s MB" % (s.get("numIntraBrokerReplicaMovements"), s.get("numReplicaMovements"), s.get("intraBrokerDataToMoveMB")))' "$D/dry/probe.json"
  modelok
  watch_state "$S/versions" 1800
  local res; res=$(execute_once "$S/post.json" "remove_disks?brokerid_and_logdirs=$b-$dir&dryrun=false&reason=pr15-s12&json=true")
  echo "  POSTed remove_disks b$b $dir: HTTP ${res%% *} uuid ${res##* }"
  # Kill once no intra task is PENDING and a future of >= 60 MB is copying: every remaining move is then an adopted one.
  local t0 fut; t0=$(date +%s)
  while :; do
    [ $(( $(date +%s) - t0 )) -ge 900 ] && { echo "  FATAL: never reached 0 PENDING + a 60 MB future"; ./throttle.sh 4 >/dev/null; return 1; }
    if python3 - "$DEFAULT_STATE" <<'Q' 2>/dev/null; then
import json, sys
t = [x for x in json.load(open(sys.argv[1]))["tasks"] if x["type"] == "INTRA_BROKER_REPLICA_ACTION"]
sys.exit(0 if t and not any(x["state"] == "PENDING" for x in t) and any(x["state"] == "IN_PROGRESS" for x in t) else 1)
Q
      fut=$(futures | awk '{sub("MB","",$4); if ($4+0 >= 60) print}')
      [ -n "$fut" ] && break
    fi
    sleep 1
  done
  cp "$DEFAULT_STATE" "$S/state-at-kill.json"
  echo "  at the kill: $(python3 -c 'import collections,json,sys; print(dict(collections.Counter(x["state"] for x in json.load(open(sys.argv[1]))["tasks"])))' "$S/state-at-kill.json"); futures: $(futures | tr '\n' ';')"
  cc_kill9
  ./throttle.sh 1 | tail -1 | sed 's/^/  /'    # 2 MB/s: the adopted copy outlives several progress checks
  hr; echo "  resume cell on the same file; every 5 s: executor state, intra tasks by state, futures"
  KEEP_STATE=1 RESTART=1 go resume
  local idle_at="" fut_at_idle="" st line
  t0=$(date +%s)
  while [ $(( $(date +%s) - t0 )) -lt 900 ]; do
    st=$(curl -s -m 10 "$CC/state?substates=executor&json=true" | python3 -c 'import json,sys
e=json.load(sys.stdin)["ExecutorState"]; print(e["state"], e.get("numInProgressIntraBrokerPartitionMovements", "-"), e.get("numFinishedIntraBrokerPartitionMovements", "-"), e.get("numTotalIntraBrokerPartitionMovements", "-"))' 2>/dev/null || echo UNREACHABLE)
    fut=$(futures | tr '\n' ';')
    line="$(date +%T) executor ${st%% *} intra in-progress/finished/total ${st#* } | futures [${fut}]"
    echo "    $line" | tee -a "$S/timeline.txt"
    if [ "${st%% *}" = NO_TASK_IN_PROGRESS ] && [ -z "$idle_at" ]; then idle_at=$(date +%T); fut_at_idle="$fut"; fi
    [ -n "$idle_at" ] && [ -z "$fut" ] && break
    sleep 5
  done
  recovery
  grep -aE 'Finished tasks: .*INTRA|Starting [0-9]+ (inter|intra)|intra-broker partition movements completed' "$(cur_out)" | short | cut -c1-260 | sed 's/^/    /'
  echo "  executor idle at ${idle_at:-NEVER}; futures at that moment: [${fut_at_idle}]"
  if [ -n "$idle_at" ] && [ -z "$fut_at_idle" ]; then echo "  VERDICT [$tag] the execution ended only after Kafka finished the adopted copy"
  else echo "  VERDICT [$tag] BUG: the execution ended while Kafka was still copying [${fut_at_idle}]"; fi
  echo "  left on b$b $dir: $(K kafka-log-dirs.sh --bootstrap-server kafka1:9092 --describe --broker-list "$b" 2>/dev/null | tail -1 | python3 -c "import json,sys; d=json.load(sys.stdin); print(' '.join(p['partition'] for b in d['brokers'] for l in b['logDirs'] if l['logDir']=='$dir' for p in l['partitions']) or 'nothing')")"
  echo "  file: $([ -f "$DEFAULT_STATE" ] && echo PRESENT || echo deleted)"
  ./throttle.sh 4 | tail -1 | sed 's/^/  /'
}

usage() {
  cat <<TXT
PR #15 -- persist the execution, recover it after a restart   (head cbd09850, base b2bea48e)
  :9090 is serving: $(cell)          switch: ./pr15/cc.sh pr|resume|noop|altpath|base|basebad
  state file: $( [ -f "$DEFAULT_STATE" ] && echo "PRESENT ($DEFAULT_STATE)" || echo none)

   1  startup, no execution: idle start, corrupt / v99 / unreadable / empty files,
      invalid store class and empty path (PR fails fast), base ignores the keys   ~12 min
   2  demotion killed -9 in its LEADERSHIP phase; resume=true finishes it        ~8 min   EXECUTES
   3  SIGTERM in a demotion's LEADERSHIP phase: the retain branch; resume declines ~10 min  EXECUTES
   4  remove_disks killed mid-copy; base window; resume ADOPTS the future replica  ~20 min  EXECUTES
   5  absolute state path, unwritable dir mid-run (persist failures), Noop store    ~10 min  EXECUTES
   6  CONTROL: throttled rebalance + user stop on base then PR; file lifecycle      ~35 min  EXECUTES
   7  kill -9 mid-movement: base leaves throttles, PR waits then removes them       ~15 min  EXECUTES
   8  stale files: operator throttles, an unrelated move, a STOPPING state          ~12 min  (needs 7)
   9  cluster-wide DEFAULT throttle at recovery: does the cleanup converge?          ~12 min  (needs 7)
  10  a FROZEN move across restarts: wait, SIGTERM in the wait, resume adopts it     ~30 min  EXECUTES
  11  a new request while the cleanup waits (continues from 10)                      ~10 min  EXECUTES
  12  remove_disks killed with nothing PENDING; adopted copy at 2 MB/s through the
      resume: does the execution end before Kafka finishes it?  (PR15_REPO=...)     ~15 min  EXECUTES

  ./pr15/run.sh N | all | reset | clearstate
TXT
}

case "${1:-}" in
  [1-9]|10|11|12) "s$1" ;;
  all) for n in 1 2 3 4 5 6 7 8 9 10 11; do "s$n" || echo "  scenario $n FAILED"; [ "$n" -le 5 ] && reset_lab >/dev/null; done; reset_lab ;;
  reset) clearstate; reset_lab ;;
  clearstate) clearstate ;;
  *) usage ;;
esac
