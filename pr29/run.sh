#!/usr/bin/env bash
# PR #29 "Report in-flight progress, rate and remaining time of partition
# movements, and alert on stuck movements" -- the scenarios, numbered.
#   https://github.com/imans777/cruise-control/pull/29
#
#   ./pr29/run.sh        list them
#   ./pr29/run.sh 1      run one
#   ./pr29/run.sh reset  put the cluster back to the designed START layout
#
# PR #29 is an EXECUTOR change, so unlike PR #3/#10 nothing here is a dry run:
# every scenario needs a real dryrun=false execution that lasts long enough to be
# sampled, which is what ./throttle.sh provides. Which build answers :9090 decides
# what a scenario means, so each one declares the side it needs:
#   ./pr29/cc.sh pr | base | notrack | stuck | slowcheck
. "$(dirname "$0")/../lib.sh"
export PR=29
D="$LAB/pr29/runs"
mkdir -p "$D"/{dry,exec,logs}

side() {  # which build+overlay is serving :9090
  local repo ov; repo=$(cut -f1 "$LAB/cc/.running-build" 2>/dev/null || echo none)
  ov=$(grep -m1 '^overlay:' "$D/logs/cc-"*.out 2>/dev/null | head -1)
  case "$(basename "$repo")" in
    cc-pr29) echo pr ;;
    cc-ea-lab*) echo pr ;;   # experiment-all serving in place of the PR build (experiment-all/run.sh)
    cc-base) echo base ;;
    *)       echo "other:$(basename "$repo")" ;;
  esac
}

# The running overlay, read from the merged file start-cc.sh actually wrote --
# not from which cc.sh was last typed.
running_cfg() {  # running_cfg <key>
  grep -E "^$1=" "$LAB/cc/cruisecontrol-lab.properties" 2>/dev/null | tail -1 | cut -d= -f2
}

need_side() {  # need_side <pr|base|any>
  local want="$1" have; have=$(side)
  [ "$want" = any ] && return 0
  [ "$have" = "$want" ] && return 0
  echo "FATAL: :9090 is serving '$have', this scenario needs '$want'."
  echo "       Run: ./pr29/cc.sh $want"
  exit 1
}

need_tracking() {  # need_tracking <true|false>
  local want="$1" have; have=$(running_cfg partition.movement.progress.tracking.enabled)
  [ "$have" = "$want" ] && return 0
  echo "FATAL: the running config has partition.movement.progress.tracking.enabled=${have:-<unset>},"
  echo "       this scenario needs $want."
  exit 1
}

fetch() {  # fetch <outfile> <query> -- DRY RUNS ONLY; poll while 202, stop at 200
  local out="$1" q="$2" code id i=0
  code=$(curl -sS -X POST -D /tmp/pr29.h -o "$out" -w '%{http_code}' "$CC/$q")
  id=$(awk 'tolower($1)=="user-task-id:"{print $2}' /tmp/pr29.h | tr -d '\r')
  while [ "$code" = "202" ] && [ $i -lt 100 ]; do
    sleep 3; i=$((i + 1))
    code=$(curl -sS -X POST -H "User-Task-ID: $id" -o "$out" -w '%{http_code}' "$CC/$q")
  done
  echo "$code"
}

# POST an execution EXACTLY ONCE. Re-POSTing the same URL after the task
# completes starts a SECOND execution (measured; HARNESS.md), so the progress is
# read from /state afterwards and never by re-sending the request.
execute_once() {  # execute_once <outfile> <query> -> prints "<status> <task-id>"
  local out="$1" q="$2" code id
  code=$(curl -sS -X POST -D /tmp/pr29e.h -o "$out" -w '%{http_code}' "$CC/$q")
  id=$(awk 'tolower($1)=="user-task-id:"{print $2}' /tmp/pr29e.h | tr -d '\r')
  echo "$code $id"
}

throttle_mb() {  # the log-dir move throttle in MB/s, or empty
  local r
  r=$(K kafka-configs.sh --bootstrap-server kafka1:9092 --describe --entity-type brokers \
        --entity-name 1 2>/dev/null | tr ',' '\n' \
      | sed -n 's/.*replica.alter.log.dirs.io.max.bytes.per.second=\([0-9]*\).*/\1/p' | head -1)
  # `[ -n "$r" ] && python3 ...` as the LAST line of a function returns 1 when the
  # test is false, and lib.sh sets `errexit`, so with no throttle set this killed
  # the caller silently -- which is what ate two resets before it was found.
  [ -n "$r" ] || return 0
  python3 -c "print(f'{$r / 1048576:.3f}')"
}

set_throttle() {  # set_throttle <bytes/s|off>
  if [ "$1" = off ]; then
    for b in 1 2 3; do
      K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type brokers \
        --entity-name "$b" --delete-config replica.alter.log.dirs.io.max.bytes.per.second >/dev/null 2>&1
    done
  else
    for b in 1 2 3; do
      K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type brokers \
        --entity-name "$b" --add-config "replica.alter.log.dirs.io.max.bytes.per.second=$1" >/dev/null 2>&1
    done
  fi
  echo "  log-dir move throttle now: $(throttle_mb) MB/s"
}

alerts_since() {  # alerts_since <byte offset of logs/kafkacruisecontrol.log>
  # Never truncate a log4j-held file to get a clean slice (HARNESS.md): record an
  # offset and stream from it.
  tail -c "+$(( ${1:-1} ))" "$LAB/logs/kafkacruisecontrol.log" 2>/dev/null \
    | grep -E 'LAB-EXECUTOR-ALERT|Slow tasks are detected' || true
}
log_offset() { wc -c < "$LAB/logs/kafkacruisecontrol.log" 2>/dev/null | tr -d ' '; }

reset_layout() {
  hr; echo "restoring the designed START layout"
  local thr; thr=$(throttle_mb)
  if [ -n "$thr" ]; then
    echo "  dropping the log-dir throttle for the re-pin (it IS a batch of log-dir moves:"
    echo "  3.3 GB at $thr MB/s is minutes, unthrottled it is under one), then putting it back"
    set_throttle off
  fi
  docker compose restart >/dev/null 2>&1
  wait_for_brokers >/dev/null || exit 1
  ./topics.sh --no-prefill 2>&1 | grep -E 'placement OK|leadership OK|FATAL' | sed 's/^/  /'
  # 2.0, not the 1.6 the other PRs use: PR #29 measures the PROGRESS of a move, not
  # whether a replica fits inside a band, so a hot replica sitting at 1.7x its cap
  # changes nothing here -- and waiting for 1.6x costs ten minutes per reset when
  # Kafka 3.7.2's post-move retention stall is slow to clear.
  clear_retention_stall 2.0
  wait_model_ready "$(python3 plan/placement.py topics | awk '{s+=$2} END{print s+0}')" || exit 1
  if [ -n "$thr" ]; then
    set_throttle "$(python3 -c "print(int($thr * 1048576))")"
  fi
  ./status.sh 2>&1 | sed -n '/placement vs/,/^---/p' | sed 's/^/  /'
}

at_start_layout() {
  # NOT `./status.sh | grep -q`: lib.sh sets `pipefail`, grep -q closes the pipe on
  # the first match, status.sh dies of SIGPIPE and the pipeline reports failure --
  # so a cluster that IS at the START layout was reset anyway, costing ten minutes.
  local out; out=$(./status.sh 2>&1) || true
  printf '%s\n' "$out" | grep -q 'placement OK'
}

# A throttled disk rebalance, watched. The body of scenarios 1, 2, 3 and 7 --
# they differ only in which build and overlay answers :9090.
watched_disk_rebalance() {  # watched_disk_rebalance <tag> <throttle bytes/s> [watch args...]
  local tag="$1" thr="$2"; shift 2
  at_start_layout || { echo "  the cluster is not at the START layout; resetting first"; reset_layout; }
  echo "  setting the log-dir move throttle so the execution can be sampled"
  set_throttle "$thr"
  local off; off=$(log_offset)
  # Every cc.sh switch restarts Cruise Control, and with NoopSampleStore the whole
  # warm-up repeats: asked too early the dry run is an HTTP 500 carrying
  # NotEnoughValidWindowsException ("only 0 valid windows"), not a 4xx, so it reads
  # like a server fault. Wait for the model before asking for a plan.
  wait_model_ready "$(python3 plan/placement.py topics | awk '{s+=$2} END{print s+0}')" || exit 1
  echo "  dry run first, to record the plan that is about to execute"
  local code; code=$(fetch "$D/dry/$tag.txt" "rebalance?rebalance_disk=true&dryrun=true&verbose=true")
  echo "  dry run HTTP $code, $(wc -l < "$D/dry/$tag.txt" | tr -d ' ') lines of plan"
  if [ "$code" != 200 ]; then
    echo "  FATAL: the dry run did not succeed; body:"; head -3 "$D/dry/$tag.txt" | sed 's/^/    /'; exit 1
  fi
  grep -E 'intra-broker partition movements|Provision' "$D/dry/$tag.txt" | head -3 | sed 's/^/    /' || true
  hr
  echo "  EXECUTING (dryrun=false), POSTed exactly once"
  local res; res=$(execute_once "$D/exec/$tag.body" "rebalance?rebalance_disk=true&dryrun=false")
  echo "  HTTP ${res%% *}  user-task-id ${res##* }"
  "$LAB/pr29/watch.py" -v --csv "$D/exec/$tag.csv" "$@" | tee "$D/exec/$tag.watch"
  hr
  echo "  alerts the notifier received during this execution:"
  alerts_since "$off" | sed 's/^/    /' | head -20
  echo "  (nothing above = no slow-task alert was raised)"
  echo "  saved: $D/exec/$tag.{csv,watch}"
}

s1() {  # ---------------------------------------------------------------------
  need_side pr; need_tracking true
  hr; echo "[pr] 1  does /state report in-flight progress of a throttled disk rebalance?"
  cat <<'TXT'
  The headline claim. On a 562 MB replica moving at a few MB/s the old executor
  reported finishedIntraBrokerDataMovement=0 for minutes and then jumped to the
  whole amount, because data was only ever accounted for at task COMPLETION.
  This scenario throttles log-dir moves to 5 MB/s, executes the disk rebalance
  the `stacked` profile always has available, and samples
    inProgressIntraBrokerMovedData / ...DataMovementRate / estimatedIntraBroker...
  plus the per-task movedDataInMB / totalDataToMoveInMB every 5 s -- against the
  FUTURE REPLICA SIZE from kafka-log-dirs, which is the same number measured from
  Kafka's side. Watch for: monotonic growth, moved<=total, rate ~= the throttle
  divided by the concurrent moves on that broker, and eta falling.
TXT
  watched_disk_rebalance s1-pr $((5 * 1048576)) --jmx
}

s2() {  # ---------------------------------------------------------------------
  need_side base
  hr; echo "[base] 2  the same execution on the merge base -- the A/B"
  cat <<'TXT'
  Identical overlay, identical throttle, build 24a555b6 (PR #29's exact merge
  base). Expect: no inProgress* fields at all in the executor state, the per-task
  entries carrying only state/proposal/brokerId, and finishedIntraBrokerDataMovement
  stepping in whole-partition jumps -- i.e. the '0 MB for minutes' this PR is
  about. The two new config keys are logged as 'supplied but isn't a known config'.
TXT
  watched_disk_rebalance s2-base $((5 * 1048576))
}

s3() {  # ---------------------------------------------------------------------
  need_side pr; need_tracking false
  hr; echo "[notrack] 3  partition.movement.progress.tracking.enabled=false"
  cat <<'TXT'
  The kill switch. Same build as scenario 1, tracking off: the executor must send
  no describeLogDirs for progress, report no rate, and behave like the base --
  except that inProgressIntraBrokerMovedData is still PRESENT in the response
  (reported as 0), since ExecutorState always puts the key. Worth knowing: a
  dashboard reading 0 cannot tell 'nothing moved yet' from 'tracking disabled'.
TXT
  watched_disk_rebalance s3-notrack $((5 * 1048576))
}

s4() {  # ---------------------------------------------------------------------
  need_side pr; need_tracking true
  [ "$(running_cfg task.execution.alerting.threshold.ms)" = 10000 ] || {
    echo "FATAL: this scenario needs the 'stuck' overlay (task.execution.alerting.threshold.ms=10000)."
    echo "       Run: ./pr29/cc.sh stuck"; exit 1; }
  hr; echo "[stuck] 4  does a stalled movement alert in seconds instead of hours?"
  cat <<'TXT'
  The second half of the PR. The old slow-task alert fired after
  estimated-partition-size / replica.movement.rate.alerting.threshold, i.e. after
  562 MB / 0.2 MB/s = 47 minutes for one lab replica (and ~59 days for the 500 GB
  partition in the issue). The new one fires when the OBSERVED rate is below the
  threshold and the task has been running longer than
  task.execution.alerting.threshold.ms (10 s here).
  Throttle: 10 KB/s = 0.0098 MB/s, far below the 0.2 MB/s intra-broker threshold,
  so every in-flight task should be reported stuck ~10 s after it starts, with
  moved_data:X/Y MB and data_movement_rate:0.000 MB/s in the alert. The execution
  is stopped afterwards -- at 10 KB/s it would take a day.
TXT
  at_start_layout || { echo "  the cluster is not at the START layout; resetting first"; reset_layout; }
  set_throttle $((10 * 1024))
  local off; off=$(log_offset)
  local res; res=$(execute_once "$D/exec/s4-stuck.body" "rebalance?rebalance_disk=true&dryrun=false")
  echo "  HTTP ${res%% *}  user-task-id ${res##* }"
  "$LAB/pr29/watch.py" -v --every 5 --for 90 --csv "$D/exec/s4-stuck.csv" | tee "$D/exec/s4-stuck.watch"
  hr; echo "  alerts raised:"
  alerts_since "$off" | sed 's/^/    /' | head -10
  hr; echo "  stopping the execution (10 KB/s would take a day) and resetting"
  curl -sS -X POST "$CC/stop_proposal_execution" | head -2 | sed 's/^/    /'
  set_throttle off
  reset_layout
}

s5() {  # ---------------------------------------------------------------------
  need_side pr; need_tracking true
  hr; echo "[pr] 5  inter-broker movement: progress, rate and eta under replication_throttle"
  cat <<'TXT'
  Everything above is the INTRA-broker path (alterReplicaLogDirs, future replicas).
  The inter-broker path is different code -- the moved data is the size of the
  replicas being CREATED on the destination brokers and the total comes from the
  current LEADER's size -- and it is the one the issue was filed about, because it
  is the one Cruise Control can throttle itself (replication_throttle).
  `hot` is RF=2 over 3 brokers, so every hot partition has exactly one broker
  WITHOUT a replica. This displaces one hot replica onto that broker with
  kafka-reassign-partitions (making the replica counts uneven), then asks Cruise
  Control to rebalance replica distribution at 1 MB/s and watches the move back.
TXT
  at_start_layout || { echo "  the cluster is not at the START layout; resetting first"; reset_layout; }
  python3 "$LAB/pr29/displace.py" || exit 1
  local off; off=$(log_offset)
  # The displacement is invisible to Cruise Control until its metadata and its
  # cluster model have caught up: asked immediately, the goal answered NO-ACTION
  # with "Balancedness Score Before (100.000)" against a cluster that was already
  # 15/16/21. So dry-run until a plan appears rather than racing it.
  local code attempt plan=0
  for attempt in 1 2 3 4 5 6; do
    code=$(fetch "$D/dry/s5-inter.txt" "rebalance?dryrun=true&verbose=true&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big%7Cidle")
    local moves; moves=$(sed -n 's/^Optimization has \([0-9]*\) inter-broker replica.*/\1/p' "$D/dry/s5-inter.txt" | head -1)
    echo "  dry run attempt $attempt: HTTP $code, ${moves:-?} inter-broker moves"
    [ "${moves:-0}" -gt 0 ] 2>/dev/null && { plan=1; break; }
    sleep 20
  done
  if [ "$plan" = 0 ]; then
    echo "  FATAL: ReplicaDistributionGoal still sees a balanced cluster after 2 minutes."
    echo "         Nothing to execute; the cluster is left displaced -- run ./pr29/run.sh reset."
    exit 1
  fi
  grep -E 'Optimization has|Provision Status' "$D/dry/s5-inter.txt" | head -2 | sed 's/^/    /'
  hr; echo "  EXECUTING at replication_throttle=1 MB/s, POSTed exactly once"
  local res; res=$(execute_once "$D/exec/s5-inter.body" \
    "rebalance?dryrun=false&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big%7Cidle&replication_throttle=1048576&concurrent_partition_movements_per_broker=1")
  echo "  HTTP ${res%% *}  user-task-id ${res##* }"
  "$LAB/pr29/watch.py" -v --every 5 --for 900 --csv "$D/exec/s5-inter.csv" | tee "$D/exec/s5-inter.watch"
  hr; echo "  alerts raised:"; alerts_since "$off" | sed 's/^/    /' | head -10
  reset_layout
}

s6() {  # ---------------------------------------------------------------------
  need_side pr; need_tracking true
  hr; echo "[pr] 6  stale progress vs stuck movement: a broker stops answering mid-move"
  cat <<'TXT'
  The PR claims a broker that fails to respond KEEPS its last known progress
  (rather than dropping to 0), and that dataMovementProgressUpdateTimeMs is what
  tells that apart from a genuinely stuck movement. This starts a 5 MB/s disk
  rebalance, waits until tasks are in flight, stops broker 3, and watches:
  broker 3's tasks should freeze with an ageing update time while brokers 1 and 2
  keep progressing. Then broker 3 comes back -- and note that on Kafka 3.7.2 its
  interrupted log-dir move RESUMES by itself after the restart (HARNESS.md), so
  the layout can keep changing after the executor goes idle.
TXT
  at_start_layout || { echo "  the cluster is not at the START layout; resetting first"; reset_layout; }
  set_throttle $((5 * 1048576))
  local off; off=$(log_offset)
  local res; res=$(execute_once "$D/exec/s6-stale.body" "rebalance?rebalance_disk=true&dryrun=false")
  echo "  HTTP ${res%% *}  user-task-id ${res##* }"
  ( sleep 45; echo ">>> stopping broker 3 now"; docker compose stop kafka3 >/dev/null 2>&1;
    sleep 90; echo ">>> starting broker 3 again"; docker compose start kafka3 >/dev/null 2>&1 ) &
  "$LAB/pr29/watch.py" -v --every 5 --for 420 --csv "$D/exec/s6-stale.csv" | tee "$D/exec/s6-stale.watch"
  wait
  hr; echo "  alerts raised:"; alerts_since "$off" | sed 's/^/    /' | head -10
  reset_layout
}

s7() {  # ---------------------------------------------------------------------
  need_side pr
  [ "$(running_cfg partition.movement.progress.check.interval.ms)" = 60000 ] || {
    echo "FATAL: this scenario needs the 'slowcheck' overlay (the SHIPPED 60 s interval)."
    echo "       Run: ./pr29/cc.sh slowcheck"; exit 1; }
  hr; echo "[slowcheck] 7  is partition.movement.progress.check.interval.ms honoured?"
  cat <<'TXT'
  The shipped default is 60 s while the execution progress check here is 5 s, so
  the progress must update every 12th tick and not more often. Read the
  dataMovementProgressUpdateTimeMs column: the gaps should be ~60 s, and
  movedDataInMB should sit still between them even though the copy is running.
  That is also the cost argument for the default -- one describeLogDirs round per
  minute per involved broker rather than one per tick.
TXT
  watched_disk_rebalance s7-slowcheck $((5 * 1048576))
}

s8() {  # ---------------------------------------------------------------------
  need_side any
  hr; echo "[any] 8  the two executor metrics, over JMX"
  cat <<'TXT'
  partition-data-movement-rate-MB (a Meter) and partition-movement-MB-per-second
  (a Gauge) are the only part of this PR that is invisible over HTTP: CC exports
  the dropwizard registry through JmxReporter in domain kafka.cruisecontrol and
  nothing else. Before this PR the Meter was marked with the ESTIMATED partition
  size when a movement finished, so it was flat at 0 during a long move and then
  jumped; now it is marked as data is observed to move. Run this during
  scenario 1 (it is also sampled inline there with --jmx).
TXT
  "${JAVA_HOME:+$JAVA_HOME/bin/}javac" -d "$LAB/pr29/jmx" "$LAB/pr29/jmx/LabJmx.java" || exit 1
  "$JAVA" -cp "$LAB/pr29/jmx" LabJmx 9099 Executor | sed 's/^/  /'
}

s9() {  # ---------------------------------------------------------------------
  need_side any
  hr; echo "[any] 9  what the executor notifier was handed"
  echo "  every slow-task alert in this lab's CC log (the default notifier would have"
  echo "  discarded all of them -- see pr29/notifier/lab/LabAlertLogNotifier.java):"
  grep -hE 'LAB-EXECUTOR-ALERT' "$LAB/logs/kafkacruisecontrol.log"* 2>/dev/null | tail -20 | sed 's/^/    /'
  echo "  ---"
  echo "  config in force: task.execution.alerting.threshold.ms=$(running_cfg task.execution.alerting.threshold.ms)"
  echo "                   intra.broker.replica.movement.rate.alerting.threshold=$(running_cfg intra.broker.replica.movement.rate.alerting.threshold)"
  echo "                   partition.movement.progress.tracking.enabled=$(running_cfg partition.movement.progress.tracking.enabled)"
  echo "                   partition.movement.progress.check.interval.ms=$(running_cfg partition.movement.progress.check.interval.ms)"
}

# --- the inter-broker pair: 10 sets it up, 11 executes it -------------------
# Split in two on purpose. Scenario 5 proved the setup is the hard part (Cruise
# Control priced three 62 MB replicas at 6 MB because its model had not yet seen
# them), and the execution is yours to trigger.
S10_THROTTLE=524288          # 0.5 MB/s, so ~186 MB lasts minutes, not seconds
S10_MIN_PLAN_MB=100          # a plan smaller than this means the model is stale

s10_request() {
  echo "rebalance?dryrun=false&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big%7Cidle&replication_throttle=$S10_THROTTLE&concurrent_partition_movements_per_broker=1"
}

s10() {  # ---------------------------------------------------------------------
  need_side any
  hr; echo "[any] 10  SET UP an inter-broker imbalance (does not execute)"
  cat <<'TXT'
  `stacked` is replica-count symmetric by design, so an inter-broker rebalance has
  nothing to do on it. This piles three `hot` followers AND the two missing `idle`
  replicas onto whichever broker is short of the most, taking it to about 23
  replicas against a mean of 17.3 -- well past ReplicaDistributionGoal's upper edge
  of mean x 1.10 = 19.1. Three hot alone only reaches 19, which is INSIDE the band
  and answers NO-ACTION (measured); the idle replicas add count without adding data.
  It then WAITS until Cruise Control's model has seen those replicas at full size.

  That wait is the whole point. Asked too early the goal priced three 62 MB
  replicas at 6 MB -- the stale PARTITION_SIZE behaviour ./modelcheck.sh exists
  for -- and the moves finished inside one progress check, so no rate and no ETA
  were ever reported. This refuses to hand over a plan until modelcheck agrees
  AND the plan is at least 100 MB.

  The cluster is LEFT DISPLACED when this finishes -- that is the scenario.
  ./pr29/run.sh reset puts it back.
TXT
  # Fast path: a previous run may already have displaced the cluster. Re-running
  # must not quietly reset it and start over -- check for a usable plan first.
  s10_plan() {  # -> "<moves> <MB>", empty on a non-200
    local code
    code=$(fetch "$D/dry/s10-inter.txt" "rebalance?dryrun=true&verbose=true&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big%7Cidle")
    [ "$code" = 200 ] || return 0
    sed -n 's/^Optimization has \([0-9]*\) inter-broker replica(\([0-9]*\) MB).*/\1 \2/p' "$D/dry/s10-inter.txt" | head -1
  }
  local got mb0
  got=$(s10_plan); mb0=$(echo "$got" | awk '{print $2+0}')
  if [ "${mb0:-0}" -ge "$S10_MIN_PLAN_MB" ] 2>/dev/null; then
    echo "  the cluster is ALREADY displaced and a plan of $got (moves MB) is available."
    echo "  skipping the displacement; run ./pr29/run.sh reset first if you want a fresh one."
  else
  at_start_layout || { echo "  the cluster is not at the START layout; resetting first"; reset_layout; }
  wait_model_ready "$(python3 plan/placement.py topics | awk '{s+=$2} END{print s+0}')" || exit 1
  python3 "$LAB/pr29/displace.py" hot:3 idle:2 || exit 1
  fi
  hr
  echo "  waiting for Cruise Control's model to see the displaced replicas at full size"
  local attempt code moves mb plan=0
  for attempt in $(seq 1 24); do
    if ./modelcheck.sh -q >/dev/null 2>&1; then
      code=$(fetch "$D/dry/s10-inter.txt" "rebalance?dryrun=true&verbose=true&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big%7Cidle")
      moves=$(sed -n 's/^Optimization has \([0-9]*\) inter-broker replica.*/\1/p' "$D/dry/s10-inter.txt" | head -1)
      mb=$(sed -n 's/^Optimization has [0-9]* inter-broker replica(\([0-9]*\) MB).*/\1/p' "$D/dry/s10-inter.txt" | head -1)
      echo "    attempt $attempt: model agrees, plan = ${moves:-?} moves / ${mb:-?} MB"
      if [ "${moves:-0}" -gt 0 ] 2>/dev/null && [ "${mb:-0}" -ge "$S10_MIN_PLAN_MB" ] 2>/dev/null; then plan=1; break; fi
    else
      echo "    attempt $attempt: model does not agree with the cluster yet"
    fi
    sleep 20
  done
  hr
  if [ "$plan" = 0 ]; then
    echo "  the model never produced a plan of at least $S10_MIN_PLAN_MB MB."
    echo "  Run ./modelcheck.sh to see which partitions read 0, and ./pr29/run.sh reset to undo."
    exit 1
  fi
  grep -E '^Optimization has|^Excluded Topics' "$D/dry/s10-inter.txt" | sed 's/^/  /'
  hr
  echo "  READY. The cluster is now unbalanced across brokers and the plan is real."
  echo
  echo "  To execute it and watch the progress fields, either:"
  echo "      ./pr29/run.sh 11                 # POSTs once and watches, all in one"
  echo "  or, in two terminals:"
  echo "      curl -s -X POST '$CC/$(s10_request)'"
  echo "      ./pr29/watch.py -v               # in the other terminal"
  echo
  echo "  replication_throttle=$S10_THROTTLE bytes/s ($(python3 -c "print(f'{$S10_THROTTLE/1048576:.2f}')") MB/s per broker), so ${mb} MB takes minutes."
  echo "  Afterwards: ./pr29/run.sh reset"
}

s11() {  # ---------------------------------------------------------------------
  need_side any
  hr; echo "[any] 11  EXECUTE the inter-broker rebalance set up by scenario 10"
  if at_start_layout; then
    echo "  FATAL: the cluster is at the designed START layout, so there is no"
    echo "         inter-broker imbalance to fix. Run ./pr29/run.sh 10 first."
    exit 1
  fi
  local off; off=$(log_offset)
  echo "  POSTing exactly once (re-POSTing an execution starts a SECOND one)"
  local res; res=$(execute_once "$D/exec/s11-inter.body" "$(s10_request)")
  echo "  HTTP ${res%% *}  user-task-id ${res##* }"
  "$LAB/pr29/watch.py" -v --every 5 --for 1800 --csv "$D/exec/s11-inter.csv" | tee "$D/exec/s11-inter.watch"
  hr; echo "  alerts raised during this execution:"
  alerts_since "$off" | sed 's/^/    /' | head -10
  echo "  (nothing above = no slow-task alert)"
  hr
  echo "  saved: $D/exec/s11-inter.{csv,watch}"
  echo "  the cluster is still displaced; ./pr29/run.sh reset restores it."
}

usage() {
  cat <<TXT
PR #29 -- in-flight partition movement progress, rate, eta and stuck-movement alerts
  https://github.com/imans777/cruise-control/pull/29

  :9090 is serving: $(side)   tracking=$(running_cfg partition.movement.progress.tracking.enabled)   check interval=$(running_cfg partition.movement.progress.check.interval.ms)ms
  log-dir move throttle: ${1:-$(throttle_mb) MB/s}

  1  [pr]        in-flight progress of a throttled disk rebalance, vs kafka-log-dirs
  2  [base]      the same execution on the merge base -- the A/B
  3  [notrack]   tracking disabled: the kill switch
  4  [stuck]     a stalled movement -- does it alert in seconds instead of 47 min?
  5  [pr]        the INTER-broker path, under Cruise Control's own replication_throttle
  6  [pr]        stale progress vs stuck: a broker stops answering mid-move
  7  [slowcheck] is the 60 s shipped check interval honoured?
  8  [any]       the two executor metrics, over JMX
  9  [any]       what the executor notifier was handed

  10 [any]       SET UP an inter-broker imbalance -- does not execute
  11 [any]       EXECUTE that inter-broker rebalance and watch the progress fields

  reset          put the cluster back to the designed START layout
  ./pr29/cc.sh pr | base | notrack | stuck | slowcheck     switch build+overlay
TXT
}

case "${1:-}" in
  1) s1 ;; 2) s2 ;; 3) s3 ;; 4) s4 ;; 5) s5 ;; 6) s6 ;; 7) s7 ;; 8) s8 ;; 9) s9 ;;
  10) s10 ;; 11) s11 ;;
  reset) reset_layout ;;
  *) usage ;;
esac
