#!/usr/bin/env bash
# PR #17 "Support dynamically changing replication and log dir throttles of an
# ongoing execution" -- the scenarios, numbered.
#   https://github.com/imans777/cruise-control/pull/17
#
#   ./pr17/run.sh        list them
#   ./pr17/run.sh 1      run one
#   ./pr17/run.sh reset  clear every throttle and restore the designed START layout
#
# PR #17 adds two parameters to the `admin` endpoint and NO config key, so no dry
# run reaches any of it: every scenario here is a real dryrun=false execution that
# gets its throttle changed from a second request while it runs. The inter-broker
# scenarios go through Executor#interBrokerMoveReplicas (ReplicationThrottleHelper),
# the intra-broker ones through Executor#intraBrokerMoveReplicas
# (LogDirThrottleHelper) -- the PR touches both and they share nothing.
#
# Which build answers :9090 decides what a scenario MEANS:
#   ./pr17/cc.sh pr | prdef | base
. "$(dirname "$0")/../lib.sh"
export PR=17
D="$LAB/pr17/runs"
mkdir -p "$D"/{dry,exec,logs}

# Inter-broker rates. START is above the floor below which a throttled move never
# finishes -- throttle >= 6 x C x W (HARNESS.md); with W ~= 500 KB/s for a `hot`
# partition and C=1 that is 3 MB/s, so 6 leaves headroom while still being 20x
# slower than the unthrottled path. RAISE is the number the admin request moves it to.
R_START=6291456        # 6 MB/s
R_RAISE=33554432       # 32 MB/s
# Intra-broker rates. 2 MB/s on 3342 MB of planned moves is ~9 minutes, which is a
# comfortable window to change the rate in; 20 MB/s then finishes it.
L_START=2097152        # 2 MB/s
L_RAISE=20971520       # 20 MB/s
L_OPERATOR=3145728     # 3 MB/s, set BY HAND to stand in for an operator's own value

variant() { cat "$LAB/pr17/.running-variant" 2>/dev/null || echo none; }

# The stamp says what THIS cell started; the process says what is actually serving
# :9090. The lab is shared and every cc.sh pkills any session's CC (HARNESS.md).
serving_repo() {
  local pid; pid=$(pgrep -f 'java.*KafkaCruiseControlMain' | head -1)
  [ -z "$pid" ] && { echo none; return; }
  # The -cp is a colon-joined list, so take the FIRST worktree path in it: the
  # earlier sed grabbed the whole classpath and basename then saw several words.
  ps -o command= -p "$pid" | tr ' :' '\n\n' | sed -n 's#^\($BUILDS_DIR/[^/]*\)/cruise-control/build.*#\1#p' \
    | head -1 | xargs -r basename
}

need_variant() {  # need_variant <pr|prdef|base|any>
  local want="$1" have; have=$(variant)
  local repo; repo=$(serving_repo)
  case "$want:$repo" in
    any:*) ;;
    pr:cc-pr17|prdef:cc-pr17|slowtick:cc-pr17|base:cc-pr26) ;;
    pr:cc-ea-lab*|prdef:cc-ea-lab*|slowtick:cc-ea-lab*) ;;  # experiment-all serving as the PR side (experiment-all/run.sh)
    *) echo "FATAL: :9090 is served by '$repo' (stamp says '$have'), this scenario needs '$want'."
       echo "       Run: ./pr17/cc.sh $want"; exit 1 ;;
  esac
  if [ "$want" != any ] && [ "$have" != "$want" ]; then
    echo "FATAL: the stamp says variant '$have' but this scenario needs '$want'."
    echo "       Run: ./pr17/cc.sh $want"; exit 1
  fi
}

fetch() {  # fetch <outfile> <query> -- DRY RUNS ONLY; poll while 202, stop at 200
  local out="$1" q="$2" code id i=0
  code=$(curl -sS -X POST -D /tmp/pr17.h -o "$out" -w '%{http_code}' "$CC/$q")
  id=$(awk 'tolower($1)=="user-task-id:"{print $2}' /tmp/pr17.h | tr -d '\r')
  while [ "$code" = "202" ] && [ $i -lt 100 ]; do
    sleep 3; i=$((i + 1))
    code=$(curl -sS -X POST -H "User-Task-ID: $id" -o "$out" -w '%{http_code}' "$CC/$q")
  done
  echo "$code"
}

# POST an execution EXACTLY ONCE: re-POSTing the same URL after the task finishes
# starts a SECOND execution (measured; HARNESS.md).
execute_once() {  # execute_once <outfile> <query> -> "<status> <task-id>"
  local out="$1" q="$2" code id
  code=$(curl -sS -X POST -D /tmp/pr17e.h -o "$out" -w '%{http_code}' "$CC/$q")
  id=$(awk 'tolower($1)=="user-task-id:"{print $2}' /tmp/pr17e.h | tr -d '\r')
  echo "$code $id"
}

admin() {  # admin <query-without-endpoint> -> prints "HTTP <code>" then the body
  local q="$1" out; out=$(mktemp)
  local code; code=$(curl -sS -X POST -o "$out" -w '%{http_code}' "$CC/admin?$q")
  echo "  POST admin?$q  ->  HTTP $code"
  # The bodies have no trailing newline, so `sed` would run the next line of output
  # into the last line of this one.
  sed 's/^/       /' "$out" | sed -n '1,12p'
  printf '\n'
  rm -f "$out"
}

exec_state() {
  curl -sS -m 5 "$CC/state?substates=executor&json=true" 2>/dev/null \
    | python3 -c 'import json,sys
try: print(json.load(sys.stdin)["ExecutorState"]["state"])
except Exception: print("UNREACHABLE")' 2>/dev/null || echo UNREACHABLE
}

wait_exec_done() {  # wait_exec_done <limit s> -> prints elapsed seconds
  local limit="${1:-900}" t0; t0=$(date +%s)
  while :; do
    [ "$(exec_state)" = NO_TASK_IN_PROGRESS ] && { echo "$(( $(date +%s) - t0 ))"; return 0; }
    [ $(( $(date +%s) - t0 )) -ge "$limit" ] && { echo "$(( $(date +%s) - t0 ))"; return 1; }
    sleep 3
  done
}

log_offset() { wc -c < "$LAB/logs/kafkacruisecontrol.log" 2>/dev/null | tr -d ' '; }
log_since() { tail -c "+$(( ${1:-1} ))" "$LAB/logs/kafkacruisecontrol.log" 2>/dev/null || true; }
throttle_log() {  # what the two helpers say they did
  log_since "$1" | grep -E 'rebalance throttle|log dir throttle|Setting (leader|follower)\.replication|throttled replicas on|Removing replica movement throttles|Restoring replica\.alter|Skip restoring|Skip updating|Updating log dir throttle|is updated to|not updated|Failed to (update|set|restore)' || true
}

set_logdir_throttle_by_hand() {  # <bytes|off> <broker...>
  local val="$1"; shift
  for b in "$@"; do
    if [ "$val" = off ]; then
      K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type brokers --entity-name "$b" \
        --delete-config replica.alter.log.dirs.io.max.bytes.per.second >/dev/null
    else
      K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type brokers --entity-name "$b" \
        --add-config "replica.alter.log.dirs.io.max.bytes.per.second=$val" >/dev/null
    fi
  done
}

state_throttles() {  # what /state says is in force -- the fields this PR's review added
  curl -sS -m 10 "$CC/state?substates=executor&verbose=true&json=true" 2>/dev/null \
    | python3 -c 'import json,sys
e = json.load(sys.stdin)["ExecutorState"]
keys = ("ongoingReplicationThrottle", "ongoingLogDirThrottleByBroker")
found = {k: e[k] for k in keys if k in e}
print("    state:", e.get("state"), " ", found if found else "(no throttle reported)")' 2>&1 | sed -n '1,4p'
}

show_repl_throttles() {  # the raw rate lines, so a format change cannot print nothing
  K kafka-configs.sh --bootstrap-server kafka1:9092 --describe --entity-type brokers 2>/dev/null \
    | grep -oE "(leader|follower)\.replication\.throttled\.rate=[0-9]+" | sort | uniq -c \
    | tr '\n' ' ' | sed 's/^/    /'
  printf '\n'
}

show_logdir_throttles() {
  K kafka-configs.sh --bootstrap-server kafka1:9092 --describe --entity-type brokers 2>/dev/null \
    | grep -E "Dynamic configs for broker|replica.alter.log.dirs" | sed 's/^/    /' \
    | grep -B0 . || echo "    (none)"
}

reset_layout() {
  hr; echo "  restoring the designed START layout (./topics.sh --no-prefill)"
  echo "  clearing throttles first -- a log dir throttle also slows the lab's own re-pin"
  set_logdir_throttle_by_hand off 1 2 3 2>/dev/null || true
  ./pr25/throttles.py clean >/dev/null 2>&1 || true
  ./topics.sh --no-prefill 2>&1 | tail -6 | sed 's/^/    /'
  ./elect.sh 2>&1 | tail -2 | sed 's/^/    /'
  clear_retention_stall 1.6 2>&1 | tail -2 | sed 's/^/    /' || true
}

# A plan taken while Cruise Control's model disagrees with the cluster is not a
# plan: the first run of scenario 4 hit the Kafka 3.7.2 stale per-logdir size
# metric (big-0 reporting DISK=0), the usage goal produced ZERO proposals, and the
# execution went from GENERATING_PROPOSALS to NO_TASK_IN_PROGRESS in 8 s -- which
# reads exactly like "the throttle did nothing". So this is a gate, not a warning.
require_model_agrees() {
  # Two different disagreements, and only one of them is fatal here.
  #  - A partition with DISK = 0 is the Kafka 3.7.2 stale per-logdir size metric.
  #    It does NOT heal on its own, it silently shrinks a whole log dir in the
  #    model, and it can zero out the plan: the first run of scenario 4 went from
  #    GENERATING_PROPOSALS to NO_TASK_IN_PROGRESS in 8 s with 0 tasks, which reads
  #    exactly like "the throttle did nothing". Abort and name the remedy.
  #  - A SIZE drift is the model lagging live produce and a retention trim. DISK
  #    uses latest() per window, so it catches up within a window or two. Wait for
  #    it; if it persists it is tolerable for a throttle scenario (what is under
  #    test is the executor, not which replica the goal picks), but record it.
  local i out
  for i in $(seq 1 16); do
    if ./modelcheck.sh -q >/dev/null 2>&1; then
      echo "  model agrees with the cluster"
      return 0
    fi
    # `out=$(cmd)` with a failing cmd ABORTS the script under errexit, and silently:
    # the first attempt at this gate exited 1 printing nothing at all.
    out=$(./modelcheck.sh 2>&1 || true)
    if printf '%s\n' "$out" | grep -q "DISK = 0"; then
      echo "FATAL: a zero-size partition in the model -- any plan taken now is wrong."
      printf '%s\n' "$out" | grep -E "DISK = 0" | sed 's/^/       /'
      echo "       Remedy (HARNESS.md): docker compose restart kafka<leader of that partition>,"
      echo "       then ./elect.sh, wait ~90s, re-run. Nothing was executed."
      exit 1
    fi
    [ "$i" = 1 ] && echo "  model sizes still lagging the cluster; waiting (up to 4 min)"
    sleep 15
  done
  echo "  NOTE: the model's log dir SIZES still lag the cluster after 4 min:"
  printf '%s\n' "$out" | grep -E "DISAGREES" | sed 's/^/       /'
  echo "       No zero-size partition, so the imbalance the goal acts on is intact."
  echo "       Proceeding -- what is under test is the executor's throttle path."
}

ensure_displaced() {  # ensure_displaced [min-moves]
  # A plan of ONE move is not a scenario: 17/17/18 replicas against a [17.0, 17.7]
  # band produces exactly one, the inter-broker phase is then over in ~4 s, and the
  # admin request lands after it (measured on the first scenario 8 run). Ask for a
  # minimum.
  local want="${1:-4}"
  # `stacked` is replica-count symmetric by design, so without a displacement
  # ReplicaDistributionGoal answers NO-ACTION and no inter-broker move exists.
  # `idle` must be excluded as well as `big`, or the goal picks the zero-byte
  # replicas and the execution moves no DATA at all (HARNESS.md).
  local code moves
  code=$(fetch "$D/dry/probe.txt" "rebalance?dryrun=true&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big%7Cidle")
  moves=$(sed -n 's/^Optimization has \([0-9]*\) inter-broker replica.*/\1/p' "$D/dry/probe.txt" | sed -n '1,1p')
  if [ "${moves:-0}" -ge "$want" ] 2>/dev/null; then
    echo "  inter-broker plan available: $moves move(s)"; return 0
  fi
  echo "  only ${moves:-0} move(s) planned, want >= $want; displacing (pr29/displace.py hot:3 idle:2)"
  python3 "$LAB/pr29/displace.py" hot:3 idle:2 || exit 1
  local i
  for i in $(seq 1 20); do
    sleep 15
    code=$(fetch "$D/dry/probe.txt" "rebalance?dryrun=true&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big%7Cidle")
    moves=$(sed -n 's/^Optimization has \([0-9]*\) inter-broker replica.*/\1/p' "$D/dry/probe.txt" | sed -n '1,1p')
    [ "${moves:-0}" -ge "$want" ] 2>/dev/null && { echo "  plan available after $((i*15))s: $moves move(s)"; return 0; }
  done
  echo "FATAL: the model never offered an inter-broker move (see HARNESS.md on the band)"; exit 1
}

# The body of a scenario that changes a throttle mid-execution: POST the execution
# once, hand the timeline to watch.py (which fires the admin request itself, so the
# moment is recorded in the same series as the rates it changes), then report what
# the helpers logged and what the cluster carries afterwards.
#   run_mid <tag> <mode logdir|repl> <exec-query> <update-bytes> <at-s> <limit-s>
run_mid() {
  local tag="$1" mode="$2" q="$3" upd="$4" at="$5" limit="${6:-1200}"
  local loff; loff=$(log_offset)
  echo "  request: $q"
  python3 -u "$LAB/pr17/watch.py" --mode "$mode" ${upd:+--update "$upd"} --at "$at" \
    --timeout "$limit" --label "$tag" > "$D/exec/$tag-timeline.txt" 2>&1 &
  local watcher=$!
  sleep 1
  local res; res=$(execute_once "$D/exec/$tag.body" "$q")
  echo "  POSTed once: HTTP ${res%% *}  user-task-id ${res##* }"
  local rc=0; wait $watcher || rc=$?
  sed 's/^/  /' "$D/exec/$tag-timeline.txt"
  [ "$rc" = 2 ] && echo "  (watcher timed out with the execution still running)"
  hr; echo "  what the throttle helpers logged:"
  throttle_log "$loff" | sed -E 's/^\[[^]]*\] /    /' | sed -n '1,30p'
  echo "  saved: $D/exec/$tag-{timeline.txt,body}"
  return 0
}

s1() { # ---------------------------------------------------------------------
  # CONC=1 (default) serializes the moves: one executor round per move, and each round
  # pays a full setThrottles/clearThrottles cycle over 3 brokers and the topics, one
  # entity at a time. On Kafka 3.7.2 that is ~70 s per round against ~3 s of copying,
  # so raising the throttle barely moves the total -- which is a true reading of the
  # unbatched helper, not of the data path. CONC=5 puts every move in ONE round so the
  # config cost is paid once and the raise is visible end to end.
  local conc="${CONC:-1}"
  need_variant pr
  hr; echo "[$(variant)] 1  raise the replication throttle of a RUNNING inter-broker rebalance"
  cat <<'TXT'
  The headline case. A throttled inter-broker rebalance is started at 6 MB/s --
  slow enough that it takes minutes -- and 25 s in, `admin?replication_throttle`
  asks for 32 MB/s. What has to be true: the two broker rate configs change on the
  brokers participating in the IN-PROGRESS movements (not just for the next batch),
  the data moves faster afterwards, the execution finishes, and nothing is left
  behind on any broker or topic once it does.
TXT
  ensure_displaced
  echo "  replication throttles before (must be empty):"; ./pr25/throttles.py | sed 's/^/  /'
  echo "  concurrent_partition_movements_per_broker=$conc  (CONC=5 to put every move in one round)"
  run_mid "s1-raise-c$conc" repl "rebalance?dryrun=false&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big%7Cidle&replication_throttle=$R_START&concurrent_partition_movements_per_broker=$conc" "$R_RAISE" 25 1200
  hr; echo "  replication throttles after:"; ./pr25/throttles.py | sed 's/^/  /'
}

s2() { # ---------------------------------------------------------------------
  need_variant slowtick
  hr; echo "[$(variant)] 2  throttle an inter-broker rebalance that was started WITHOUT one"
  cat <<'TXT'
  The case the PR description calls out: "it also works for an execution that was
  started without a throttle". The helper then exists with a null rate and
  setThrottles() is a no-op, so the admin request has to both install the rate and
  set the topic-level throttled.replicas configs for the movements already in
  flight -- and the executor still has to remove all of them at the end, even
  though the execution never asked for a throttle.
TXT
  ensure_displaced
  echo "  replication throttles before (must be empty):"; ./pr25/throttles.py | sed 's/^/  /'
  run_mid s2-fromnone repl "rebalance?dryrun=false&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big%7Cidle&concurrent_partition_movements_per_broker=1" "$R_RAISE" 8 1200
  hr; echo "  replication throttles after:"; ./pr25/throttles.py | sed 's/^/  /'
}

s3() { # ---------------------------------------------------------------------
  need_variant pr
  hr; echo "[$(variant)] 3  replication_throttle=0 on a live execution -- what zero means"
  cat <<'TXT'
  ParameterUtils#requestedReplicationThrottle accepts 0 (it only rejects
  negatives, matching the start-of-execution parameter), while the log dir
  throttle refuses anything below 1. Kafka reads 0 as a quota of zero bytes per
  second, so this asks whether an operator can stall a running rebalance with one
  request -- and whether it recovers when the rate is put back. The scenario sets
  0, watches, then restores 32 MB/s so the execution can finish.
TXT
  ensure_displaced
  run_mid s3-zero repl "rebalance?dryrun=false&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big%7Cidle&replication_throttle=$R_RAISE&concurrent_partition_movements_per_broker=1" 0 20 90 || true
  hr; echo "  rates on the brokers while the throttle is 0:"; ./pr25/throttles.py | sed 's/^/  /'
  echo "  putting it back to 32 MB/s so the execution can finish"
  admin "replication_throttle=$R_RAISE"
  local secs; if secs=$(wait_exec_done 900); then echo "  executor idle after a further ${secs}s"
  else echo "  STILL $(exec_state) after ${secs}s"; fi
  hr; echo "  replication throttles after:"; ./pr25/throttles.py | sed 's/^/  /'
}

s4() { # ---------------------------------------------------------------------
  need_variant pr
  hr; echo "[$(variant)] 4  raise the LOG DIR throttle of a running disk rebalance (2 -> 20 MB/s)"
  cat <<'TXT'
  The intra-broker half, which is the part no released Cruise Control can do at
  all: `replica.alter.log.dirs.io.max.bytes.per.second` is a dynamic broker config
  that only PR #26 ever sets, and only when the execution starts. Here a
  rebalance_disk is started at 2 MB/s -- ~9 minutes for the 3342 MB `stacked`
  plan -- and 45 s in the rate is raised to 20 MB/s. The host's future-replica
  curve is the proof: during an intra-broker execution the executor's own counters
  do not move at all until the batch ends (HARNESS.md).
TXT
  reset_layout
  wait_model_ready || true
  require_model_agrees
  echo "  log dir throttles before:"; show_logdir_throttles
  run_mid s4-raise logdir "rebalance?dryrun=false&rebalance_disk=true&log_dir_throttle=$L_START" "$L_RAISE" 45 1800
  hr; echo "  log dir throttles after:"; show_logdir_throttles
  ./status.sh 2>&1 | sed -n '/placement vs/,$p' | sed -n '1,6p' | sed 's/^/  /'
}

s5() { # ---------------------------------------------------------------------
  need_variant pr
  hr; echo "[$(variant)] 5  no log_dir_throttle at start, an operator value underneath"
  cat <<'TXT'
  Two claims in one run, and the one most exposed to the rebase onto PR #26:
   - the execution starts with NO log_dir_throttle, so LogDirThrottleHelper holds a
     null rate and has throttled nobody; the admin request has to throttle the
     brokers of the in-progress tasks from scratch;
   - brokers 1 and 3 carry an operator's own 3 MB/s beforehand (set by hand, not by
     Cruise Control) and broker 2 carries nothing. After the execution, 1 and 3
     must be back at 3 MB/s and 2 must have no per-broker value -- even though
     Cruise Control's rate arrived mid-execution rather than at the start.
  The operator value is also what makes the moves slow enough to catch: with no
  throttle at all this rig moves >111 MB/s and the whole plan is gone in ~30 s.
TXT
  reset_layout
  wait_model_ready || true
  require_model_agrees
  echo "  setting an operator value by hand: 3 MB/s on brokers 1 and 3, nothing on 2"
  set_logdir_throttle_by_hand "$L_OPERATOR" 1 3
  show_logdir_throttles
  run_mid s5-operator logdir "rebalance?dryrun=false&rebalance_disk=true" "$L_RAISE" 20 1800
  hr; echo "  log dir throttles after (b1 and b3 must be back at $L_OPERATOR, b2 absent):"
  show_logdir_throttles
  echo "  cleaning up the hand-set values"
  set_logdir_throttle_by_hand off 1 3
}

s6() { # ---------------------------------------------------------------------
  need_variant pr
  hr; echo "[$(variant)] 6  the no-op paths: no execution, and the wrong phase"
  cat <<'TXT'
  The PR's stated semantics: an update with nothing to update is a no-op that says
  so, matching the other dynamic `admin` settings. Three readings --
   a) no execution at all;
   b) during an INTRA-broker execution, a replication_throttle update (there is no
      inter-broker movement to re-throttle);
   c) during that same execution, both parameters at once -- the log dir half must
      take effect while the replication half reports the no-op.
TXT
  echo "  executor is currently: $(exec_state)"
  hr; echo "  a) nothing running"
  admin "replication_throttle=$R_RAISE"
  admin "log_dir_throttle=$L_RAISE"
  hr; echo "  b+c) during an intra-broker execution"
  reset_layout
  wait_model_ready || true
  require_model_agrees
  local res; res=$(execute_once "$D/exec/s6.body" "rebalance?dryrun=false&rebalance_disk=true&log_dir_throttle=$L_START")
  echo "  POSTed once: HTTP ${res%% *}  user-task-id ${res##* }"
  local i
  for i in $(seq 1 40); do
    [ "$(exec_state)" != NO_TASK_IN_PROGRESS ] && break
    sleep 1
  done
  echo "  executor is now: $(exec_state)"
  admin "replication_throttle=$R_RAISE"
  admin "replication_throttle=$R_RAISE&log_dir_throttle=$L_RAISE"
  echo "  log dir throttles now (should be the 20 MB/s the second request asked for):"
  show_logdir_throttles
  local secs; if secs=$(wait_exec_done 1800); then echo "  executor idle after ${secs}s"
  else echo "  STILL $(exec_state) after ${secs}s"; fi
  echo "  log dir throttles after:"; show_logdir_throttles
}

s7() { # ---------------------------------------------------------------------
  need_variant any
  hr; echo "[$(variant)] 7  validation, and the A/B against the build without the feature"
  cat <<'TXT'
  No execution needed: this is the parameter layer. On the PR build the two
  parameters must be accepted and validated (log_dir_throttle >= 1,
  replication_throttle >= 0, neither falling back to its default config); on the
  BASE build (PR #26's head) the same requests must be REJECTED as invalid
  parameters rather than silently ignored -- run ./pr17/cc.sh base and repeat.
TXT
  echo "  executor is currently: $(exec_state)  (these are parameter checks, not executions)"
  for q in "log_dir_throttle=0" "log_dir_throttle=-1" "log_dir_throttle=abc" "log_dir_throttle=1" \
           "replication_throttle=-1" "replication_throttle=0" "replication_throttle=$R_RAISE" \
           "replication_throttle=$R_RAISE&log_dir_throttle=$L_RAISE" \
           "concurrent_partition_movements_per_broker=1&replication_throttle=$R_RAISE"; do
    admin "$q"
  done
}

s8() { # ---------------------------------------------------------------------
  need_variant slowtick
  hr; echo "[$(variant)] 8  throttle an unthrottled execution, then STOP it -- who removes the throttle?"
  cat <<'TXT'
  The exposure this PR newly reaches. ReplicationThrottleHelper#clearThrottles is
  called only INSIDE the executor's round loop (Executor#interBrokerMoveReplicas),
  and on a stop the loop exits without another round -- so throttles belonging to
  movements that were still in flight are removed by nobody. That is a known gap
  (PR #30 exists to close it), but until this PR it could only be reached on an
  execution the operator had THROTTLED on purpose. Now an `admin` request can
  install throttles on an execution that was started without any, so a cluster
  nobody asked to throttle can be left throttled.
  Sequence: start an unthrottled inter-broker rebalance, set 6 MB/s 8 s in, stop the
  execution ~12 s later, and read what the cluster still carries.
TXT
  ensure_displaced
  echo "  replication throttles before (must be empty):"; ./pr25/throttles.py | sed 's/^/  /'
  local loff; loff=$(log_offset)
  python3 -u "$LAB/pr17/watch.py" --mode repl --update "$R_START" --at 8 --timeout 240 \
    --label s8-stop > "$D/exec/s8-stop-timeline.txt" 2>&1 &
  local watcher=$!
  sleep 1
  local res; res=$(execute_once "$D/exec/s8-stop.body" "rebalance?dryrun=false&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big%7Cidle&concurrent_partition_movements_per_broker=1")
  echo "  POSTed once: HTTP ${res%% *}  user-task-id ${res##* }"
  # Wait until the update has landed (the watcher prints it), then stop.
  local i
  for i in $(seq 1 60); do
    grep -q "POST admin" "$D/exec/s8-stop-timeline.txt" 2>/dev/null && break
    sleep 1
  done
  echo "  the update has landed; throttles on the cluster right now:"
  ./pr25/throttles.py | sed 's/^/    /'
  sleep 12
  echo "  stopping the execution"
  curl -sS -X POST "$CC/stop_proposal_execution" | sed 's/^/    /'
  printf '\n'
  local secs; if secs=$(wait_exec_done 600); then echo "  executor idle after ${secs}s"
  else echo "  STILL $(exec_state) after ${secs}s"; fi
  wait $watcher 2>/dev/null || true
  sed 's/^/  /' "$D/exec/s8-stop-timeline.txt"
  hr; echo "  what the helper logged:"
  throttle_log "$loff" | sed -E 's/^\[[^]]*\] /    /' | sed -n '1,25p'
  hr; echo "  THROTTLES AFTER THE STOP -- anything here was left behind:"
  ./pr25/throttles.py | sed 's/^/  /'
}

s9() { # ---------------------------------------------------------------------
  need_variant prdef
  hr; echo "[$(variant)] 9  does a dynamic change survive into the NEXT execution?"
  cat <<'TXT'
  The scope question. `default.replication.throttle=4194304` is configured, so an
  execution started with no parameter is throttled by the CONFIG. Raise it to 32 MB/s
  mid-flight, let it finish, then start a SECOND execution with no parameter and read
  the rate that appears on the brokers:
    4194304  -> the dynamic change was scoped to the execution it was aimed at
    33554432 -> it leaked, and an operator's one-off correction became the new default
  Also checks the other half of "an absent parameter means no change requested": an
  `admin` request carrying only a concurrency change must leave the throttle alone.
TXT
  echo "  configured defaults in this variant:"
  grep -E '^default\.(replication|log\.dir)\.throttle' "$LAB/pr17/overlays/prdef.properties" | sed 's/^/    /'
  ensure_displaced
  echo "  replication throttles before (must be empty):"; ./pr25/throttles.py | sed 's/^/  /'
  run_mid s9-first repl "rebalance?dryrun=false&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big%7Cidle&concurrent_partition_movements_per_broker=1" "$R_RAISE" 20 1800
  hr; echo "  after the FIRST execution:"; ./pr25/throttles.py | sed 's/^/  /'
  hr; echo "  now a second execution, again with no replication_throttle parameter"
  ensure_displaced
  local res; res=$(execute_once "$D/exec/s9-second.body" "rebalance?dryrun=false&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big%7Cidle&concurrent_partition_movements_per_broker=1")
  echo "  POSTed once: HTTP ${res%% *}  user-task-id ${res##* }"
  local i
  for i in $(seq 1 40); do
    [ "$(exec_state)" != NO_TASK_IN_PROGRESS ] && break
    sleep 1
  done
  echo "  executor is now: $(exec_state)"
  # Sample for a while: the rate is set one broker at a time, once per round.
  # NOT a sed over ./pr25/throttles.py: the first version of this loop used a pattern
  # with the wrong leading-space count, printed seven BLANK lines where the rate was in
  # fact set, and read exactly like "the config was never applied".
  for i in $(seq 1 8); do
    sleep 6
    show_repl_throttles
  done
  hr; echo "  and an admin request that carries ONLY a concurrency change:"
  admin "concurrent_partition_movements_per_broker=2"
  echo "  rates right after it (must be unchanged):"; ./pr25/throttles.py | sed 's/^/  /'
  local secs; if secs=$(wait_exec_done 1800); then echo "  executor idle after ${secs}s"
  else echo "  STILL $(exec_state) after ${secs}s"; fi
  hr; echo "  after the SECOND execution:"; ./pr25/throttles.py | sed 's/^/  /'
}

s10() { # --------------------------------------------------------------------
  need_variant pr
  hr; echo "[$(variant)] 10  log_dir_throttle=null removes the throttle, and /state reports what is in force"
  cat <<'TXT'
  The review resolutions, on a real cluster. A disk rebalance is started at 2 MB/s;
  then
   - GET /state?substates=executor must report ongoingLogDirThrottleByBroker, so an
     operator can read the rate in force instead of describing broker configs;
   - POST admin?log_dir_throttle=null must restore every broker's own value WHILE the
     movements continue, and the state field must go away with it;
   - the moves must then run unthrottled (the host curve jumps), and a second removal
     must be reported as a no-op;
   - a later update must still work, because a removal leaves the helper open.
TXT
  reset_layout
  wait_model_ready || true
  require_model_agrees
  echo "  log dir throttles before:"; show_logdir_throttles
  local loff; loff=$(log_offset)
  local res; res=$(execute_once "$D/exec/s10.body" "rebalance?dryrun=false&rebalance_disk=true&log_dir_throttle=$L_START")
  echo "  POSTed once: HTTP ${res%% *}  user-task-id ${res##* }"
  local i
  for i in $(seq 1 60); do
    [ "$(exec_state)" = INTRA_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS ] && break
    sleep 1
  done
  echo "  executor is now: $(exec_state)"
  hr; echo "  a) the state API reports the throttle in force:"
  state_throttles
  hr; echo "  b) remove it while the movements continue:"
  admin "log_dir_throttle=null"
  echo "  log dir throttles right after (each broker back to its own value -- none here):"
  show_logdir_throttles
  echo "  the state API must no longer report one:"
  state_throttles
  hr; echo "  c) a second removal is a no-op:"
  admin "log_dir_throttle=null"
  hr; echo "  d) and the execution can be throttled again afterwards:"
  admin "log_dir_throttle=$L_RAISE"
  state_throttles
  local secs; if secs=$(wait_exec_done 1800); then echo "  executor idle after ${secs}s"
  else echo "  STILL $(exec_state) after ${secs}s"; fi
  echo "  log dir throttles after the execution:"; show_logdir_throttles
  hr; echo "  what the helpers logged:"
  throttle_log "$loff" | sed -E 's/^\[[^]]*\] /    /' | sed -n '1,25p'
}

reset_all() {
  hr; echo "reset: clear every throttle, restore the designed START layout"
  set_logdir_throttle_by_hand off 1 2 3 2>/dev/null || true
  ./pr25/throttles.py clean 2>&1 | tail -3 | sed 's/^/  /' || true
  reset_layout
  hr; echo "throttles now:"; ./pr25/throttles.py | sed 's/^/  /'; show_logdir_throttles
}

usage() {
  cat <<TXT
PR #17 -- dynamic replication and log dir throttles. Serving :9090: $(serving_repo) (variant $(variant))

  ./pr17/cc.sh pr | prdef | slowtick | base     pick the build+config first

  1  raise the replication throttle of a running inter-broker rebalance   [pr]
  2  throttle an inter-broker rebalance that was started WITHOUT one  [slowtick]
  3  replication_throttle=0 on a live execution -- what zero means        [pr]
  4  raise the log dir throttle of a running disk rebalance (2->20 MB/s)  [pr]
  5  no log_dir_throttle at start, an operator value underneath           [pr]
  6  the no-op paths: no execution, and the wrong phase                   [pr]
  7  validation, and the A/B against the base build                       [any]
  8  throttle an unthrottled execution, then STOP it -- who removes it? [slowtick]
  9  does a dynamic change survive into the NEXT execution?               [prdef]
 10  log_dir_throttle=null removes it, and /state reports what is in force     [pr]

  reset   clear every throttle and restore the designed START layout
TXT
}

need_docker
require_profile_built
case "${1:-}" in
  1) s1 ;; 2) s2 ;; 3) s3 ;; 4) s4 ;; 5) s5 ;; 6) s6 ;; 7) s7 ;; 8) s8 ;; 9) s9 ;; 10) s10 ;;
  reset) reset_all ;;
  *) usage ;;
esac
