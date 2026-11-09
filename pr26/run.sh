#!/usr/bin/env bash
# PR #26 "Add intra-broker goal violation detection and log dir throttling" -- the
# scenarios, numbered.   https://github.com/imans777/cruise-control/pull/26
#
#   ./pr26/run.sh        list them
#   ./pr26/run.sh 1      run one
#   ./pr26/run.sh reset  put the cluster back to the designed START layout
#
# The PR is two features plus a threshold fix, and each scenario needs a specific
# Cruise Control config, so every scenario declares the variant it wants and
# refuses to run against another one (./pr26/cc.sh <variant> switches).
#   detect  nodetect  nojbod  mult  defthrottle  selfheal  badthrottle
. "$(dirname "$0")/../lib.sh"
export PR=26
D="$LAB/pr26/runs"
mkdir -p "$D"/{dry,exec,logs}

side() {  # which build is serving :9090: 'pr' | 'base' | 'other:<name>'
  local repo; repo=$(cut -f1 "$LAB/cc/.running-build" 2>/dev/null || echo none)
  case "$(basename "$repo")" in
    cc-pr26)     echo pr ;;
    cc-ea-lab*)  echo pr ;;  # experiment-all serving as the PR side (experiment-all/run.sh)
    cc-pr7-base) echo base ;;
    *)           echo "other:$(basename "$repo")" ;;
  esac
}
variant() { cut -f2 "$LAB/pr26/.running-variant" 2>/dev/null || echo unknown; }

need() {  # need <variant>[|<variant>...] [pr|base|any]
  local want="$1" wside="${2:-pr}" have ok=0; have=$(variant)
  local IFS='|'
  for v in $want; do [ "$have" = "$v" ] && ok=1; done
  unset IFS
  if [ "$ok" = 0 ]; then
    echo "FATAL: :9090 was started with variant '$have', this scenario needs '$want'."
    echo "       Run: ./pr26/cc.sh ${want%%|*}"
    exit 1
  fi
  if [ "$wside" != any ] && [ "$(side)" != "$wside" ]; then
    echo "FATAL: :9090 is serving '$(side)', this scenario needs the '$wside' build."
    echo "       Run: SIDE=$wside ./pr26/cc.sh $want"
    exit 1
  fi
}

# A dry run or a refusal. Terminal is decided by the HTTP STATUS, never by the body.
fetch() {  # fetch <outfile> <query> -> prints the final HTTP status
  local out="$1" q="$2" code id i=0
  code=$(curl -sS -X POST -D /tmp/pr26.h -o "$out" -w '%{http_code}' "$CC/$q")
  id=$(awk 'tolower($1)=="user-task-id:"{print $2}' /tmp/pr26.h | tr -d '\r')
  while [ "$code" = "202" ] && [ $i -lt 60 ]; do
    sleep 3; i=$((i + 1))
    code=$(curl -sS -X POST -H "User-Task-ID: $id" -o "$out" -w '%{http_code}' "$CC/$q")
  done
  echo "$code"
}

# POST an execution EXACTLY ONCE and then watch the executor. Re-POSTing an
# execute URL does not fetch the old result, it starts a SECOND execution
# (HARNESS.md: it happened, two tasks of 15 moves).
execute_once() {  # execute_once <outfile> <query>
  local out="$1" q="$2" id
  curl -sS -m 120 -D /tmp/pr26x.h -o "$out" -X POST "$CC/$q" >/dev/null
  id=$(awk 'tolower($1)=="user-task-id:"{print $2}' /tmp/pr26x.h | tr -d '\r')
  [ -n "$id" ] || { echo "  FATAL: no User-Task-ID; refusing to re-POST an execution"; return 1; }
  echo "  task $id submitted with ONE POST; the executor is watched from here on"
}

goal_status() {  # goal_status <file>  -- what a dry-run response says it would do
  # The statuses live in goalSummary[], not in summary.goals. Both are printed:
  # a status alone is not the story, because for an intra-broker plan the
  # proposals render as [1, 3] -> [1, 3] with no log dir at all (HARNESS.md), and
  # FIXED means "was out of band and the plan fixes it" -- i.e. the goal acted.
  python3 -c "
import json, sys
d = json.load(open(sys.argv[1]))
for g in d.get('goalSummary', []) or []:
    print('      %-42s %s' % (g['goal'], g['status']))
s = d.get('summary', {})
print('      intra-broker moves: %s   data: %s MB   balancedness %s -> %s'
      % (s.get('numIntraBrokerReplicaMovements'), s.get('intraBrokerDataToMoveMB'),
         s.get('onDemandBalancednessScoreBefore'), s.get('onDemandBalancednessScoreAfter')))
" "$1"
}

# The lab runs with NoopSampleStore, so every Cruise Control restart starts the
# metric aggregator EMPTY. A dry run issued before the first window exists answers
# HTTP 500 NotEnoughValidWindowsException ("Window index (current: 0, oldest: 0)"),
# which reads like a PR bug and is not one. Worse for this PR: the intra-broker
# usage goal requires num.partition.metrics.windows VALID windows, which takes
# several minutes longer than the load monitor's own "windows ready" -- until then
# the detector skips the goal with a WARN and reports nothing, which is NOT the
# same as reporting no violation (pr26/anomalies.py tells the two apart).
# `warm` is NOT enough before asking for a PLAN. Twice in this PR's testing a dry
# run or an execution came back with 0 moves and an unchanged balancedness score on
# a visibly imbalanced cluster, because Cruise Control's model had a stale or
# missing per-logdir size (Kafka 3.7.2) -- which shrinks a disk, narrows the band
# with it, and makes every candidate move infeasible. ./modelcheck.sh settles it in
# one line, so no scenario that plans should start without it.
modelok() {
  local i
  for i in $(seq 1 40); do
    ./modelcheck.sh 2>&1 | grep -q 'model agrees' && { echo "  model agrees with the cluster"; return 0; }
    sleep 30
  done
  echo "  FATAL: Cruise Control's model still disagrees with the cluster after 20 min."
  ./modelcheck.sh 2>&1 | tail -6 | sed 's/^/    /'
  echo "  Bounce the leader of any zero-size partition and retry; do not read a plan taken now."
  exit 1
}

warm() { wait_model_ready "$(python3 plan/placement.py topics | awk '{s+=$2} END{print s+0}')" >/dev/null || exit 1; }

s1() {  # ---------------------------------------------------------------------
  need detect any
  warm
  hr; echo "[$(side)/$(variant)] 1  is a disk imbalance detected at all, with nothing configured?"
  cat <<'TXT'
  PR #26 commit 2. anomaly.detection.intra.broker.goals is NOT set here, so
  AnomalyDetectorUtils.getIntraBrokerDetectionGoals falls back to
  intra.broker.goals and detection is on by DEFAULT on any JBOD cluster -- worth
  knowing, because it is a behaviour change for every existing JBOD deployment
  that upgrades. self.healing.enabled=false, so a detection must be reported and
  nothing may execute.

  stacked holds d1=1663 d2=388 d3=104 d4=59 MB per broker against a 5.53% mean,
  so IntraBrokerDiskUsageDistributionGoal cannot miss it.
TXT
  hr; echo "  waiting for a detection cycle (interval 60s; the intra-broker usage goal"
  echo "  needs several minutes of windows after a restart before it is even evaluated)"
  ./pr26/anomalies.py --wait 600; local rc=$?
  [ $rc = 0 ] || { hr; echo "  NOT DETECTED (verdict code $rc) -- see $LAB/logs/kafkacruisecontrol.log"; return 1; }
  hr; echo "  and nothing executed:"
  curl -sS "$CC/state?substates=executor&json=true" | python3 -c 'import sys,json;print("      executor:",json.load(sys.stdin)["ExecutorState"]["state"])'
}

s2() {  # ---------------------------------------------------------------------
  need nodetect
  hr; echo "[$(side)/$(variant)] 2  the off switch: anomaly.detection.intra.broker.goals="
  cat <<'TXT'
  An EMPTY list must stop detection, while the same cluster is still JBOD and
  still imbalanced. This is the only way an operator who does not want the new
  behaviour can turn it off, so it has to work -- and the inter-broker check must
  be unaffected.
TXT
  hr
  ./pr26/anomalies.py --wait 180; local rc=$?
  case $rc in
    4) hr; echo "  off, and off for the right reason: empty goal list, no cycle work done at all" ;;
    0) hr; echo "  WRONG: a violation was reported with an empty detection goal list"; return 1 ;;
    *) hr; echo "  INCONCLUSIVE (verdict code $rc): nothing was detected, but not because of the"
       echo "  empty list -- do not read this as the off switch working"; return 1 ;;
  esac
}

s3() {  # ---------------------------------------------------------------------
  need nojbod
  hr; echo "[$(side)/$(variant)] 3  the JBOD gate: one DECLARED log dir, four real ones"
  cat <<'TXT'
  LoadMonitor.hasBrokerWithMultipleLogDirs() reads the declared capacity
  (capacityForBroker(...).diskCapacityByLogDir().size() > 1), not what the brokers
  report. So this is a non-JBOD cluster as far as Cruise Control is concerned,
  and the PR's claim is that such a cluster behaves exactly as it did before:
  no intra-broker detection, inter-broker detection untouched.
TXT
  hr
  ./pr26/anomalies.py --wait 180; local rc=$?
  case $rc in
    2) hr; echo "  the gate held, and said so itself" ;;
    0) hr; echo "  WRONG: violations detected on a cluster with one declared log dir"; return 1 ;;
    *) hr; echo "  INCONCLUSIVE (verdict code $rc): the intra-broker check was skipped for some"
       echo "  other reason than the JBOD gate"; return 1 ;;
  esac
  hr; echo "  Cruise Control's own reason, from the log (DEBUG=1 ./pr26/cc.sh nojbod to see it):"
  grep -h 'intra-broker goal violation detection' "$LAB/logs/kafkacruisecontrol.log" 2>/dev/null \
    | tail -3 | sed 's/^/      /' || true
  grep -qh 'intra-broker goal violation detection' "$LAB/logs/kafkacruisecontrol.log" 2>/dev/null \
    || echo "      (nothing logged: the skip line is DEBUG and this build runs at INFO)"
  hr; echo "  balancedness score (the PR says it is unchanged for non-JBOD):"
  curl -sS "$CC/state?substates=anomaly_detector&json=true" \
    | python3 -c 'import sys,json;s=json.load(sys.stdin)["AnomalyDetectorState"];print("      ",s.get("balancednessScore"))'
}

s4() {  # ---------------------------------------------------------------------
  need "mult|mult1"
  warm
  local v; v=$(variant)
  hr; echo "[$(side)/$v] 4  commit 3: the goal violation threshold multiplier"
  cat <<'TXT'
  An A/B inside the PR, because origin/main cannot be the other side: it has no
  intra-broker detection at all. Same build, same cluster, disk.balance.threshold
  =2.0 on both sides, and only goal.violation.distribution.threshold.multiplier
  differs (see overlays/mult.properties for the arithmetic):

    mult1  multiplier 1.0  detection band = manual band, 55 .. 1051 MB
                           -> d1 (1663 MB) is outside it: MUST be detected
    mult   multiplier 2.5  detection band widened to 0 .. 1797 MB
                           -> every disk inside: MUST be quiet, while a manual
                              rebalance_disk on the same cluster still acts

  Before commit 3 the goal ignored isTriggeredByGoalViolation, so both sides
  behaved like mult1 and the detector flagged near-empty disks.
TXT
  hr; echo "  a) the manual request, which must act on the imbalance either way:"
  local code; code=$(fetch "$D/dry/$v-manual.json" "rebalance?rebalance_disk=true&dryrun=true&verbose=true&json=true")
  echo "      HTTP $code"
  [ "$code" = "200" ] && goal_status "$D/dry/$v-manual.json"
  hr; echo "  b) the detector on the same cluster:"
  ./pr26/anomalies.py --wait 900; local rc=$?
  hr
  if [ "$v" = mult ]; then
    case $rc in
      1) echo "  multiplier 2.5: evaluated and QUIET while the manual request plans moves." ;;
      0) echo "  multiplier 2.5: flagged anyway -- the multiplier did not widen the band"; return 1 ;;
      3) echo "  INCONCLUSIVE: the goal never ran (load completeness). An unevaluated goal"
         echo "  reports no violation for a reason that has nothing to do with the threshold."
         echo "  It is intermittent on this rig -- rerun; see pr26/README.md."; return 1 ;;
      *) echo "  INCONCLUSIVE (verdict code $rc)"; return 1 ;;
    esac
  else
    case $rc in
      0) echo "  multiplier 1.0: DETECTED, as the unwidened band demands. Now run the other"
         echo "  side: ./pr26/cc.sh mult && ./pr26/run.sh 4" ;;
      1) echo "  multiplier 1.0: evaluated but quiet -- the band was not what the arithmetic says"; return 1 ;;
      3) echo "  INCONCLUSIVE: the goal never ran (load completeness); rerun"; return 1 ;;
      *) echo "  INCONCLUSIVE (verdict code $rc)"; return 1 ;;
    esac
  fi
}

s5() {  # ---------------------------------------------------------------------
  need detect
  warm
  modelok
  hr; echo "[$(side)/$(variant)] 5  EXECUTE: log_dir_throttle on the request"
  cat <<'TXT'
  Commit 1, the request-parameter path. No default.log.dir.throttle is set, so
  whatever appears on the brokers came from log_dir_throttle=5 MB/s. Watch for:
    * the config set on the brokers that move replicas between their own disks;
    * the measured copy rate near 5 MB/s per broker (it is enforced, not just accepted);
    * the config GONE afterwards -- the restore is in execute()'s finally.
TXT
  hr; ./throttle.sh | sed -n '2,6p'
  hr; execute_once "$D/exec/req-throttle.json" \
      "rebalance?rebalance_disk=true&dryrun=false&log_dir_throttle=5242880&json=true&reason=pr26-s5" || return 1
  ./pr26/watch.py --timeout 1800 | tee "$D/exec/req-throttle.watch"
}

s6() {  # ---------------------------------------------------------------------
  need defthrottle
  warm
  modelok
  hr; echo "[$(side)/$(variant)] 6  EXECUTE: default.log.dir.throttle, no request parameter"
  cat <<'TXT'
  The config-only path: the same throttle must be installed when nobody asks for
  it, which is what makes remove_disks executions throttled too (they go through
  the KafkaCruiseControl#executeProposals overload that reads the config).
TXT
  hr; execute_once "$D/exec/def-throttle.json" \
      "rebalance?rebalance_disk=true&dryrun=false&json=true&reason=pr26-s6" || return 1
  ./pr26/watch.py --timeout 1800 | tee "$D/exec/def-throttle.watch"
}

s7() {  # ---------------------------------------------------------------------
  need detect
  warm
  modelok
  hr; echo "[$(side)/$(variant)] 7  EXECUTE: a pre-existing throttle must be RESTORED, not deleted"
  cat <<'TXT'
  The failure this guards against is a lab-and-production classic: Cruise Control
  borrows a dynamic broker config, then hands it back wrong. Brokers 1 and 3 get
  9 MB/s by hand first and broker 2 gets nothing; the execution asks for 5 MB/s.
  Afterwards 1 and 3 must read 9 MB/s again and 2 must have no value at all.
TXT
  local CFG=replica.alter.log.dirs.io.max.bytes.per.second
  hr; echo "  setting 9 MB/s on brokers 1 and 3 by hand"
  for b in 1 3; do
    K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type brokers \
      --entity-name "$b" --add-config "$CFG=9437184" >/dev/null 2>&1 && echo "      broker $b set"
  done
  hr; execute_once "$D/exec/restore.json" \
      "rebalance?rebalance_disk=true&dryrun=false&log_dir_throttle=5242880&json=true&reason=pr26-s7" || return 1
  ./pr26/watch.py --timeout 2400 | tee "$D/exec/restore.watch"
  # The hand-set values must not be touched until the executor is idle: deleting them
  # mid-execution turns this into a test of the "changed during the execution" path
  # (Cruise Control then skips the restore, correctly) and the assertion below becomes
  # meaningless. That happened once; hence the wait.
  hr; echo "  waiting for the executor before asserting"
  for i in $(seq 1 180); do
    [ "$(curl -sS -m 5 "$CC/state?substates=executor&json=true" \
         | python3 -c 'import sys,json;print(json.load(sys.stdin)["ExecutorState"]["state"])')" \
      = NO_TASK_IN_PROGRESS ] && break
    sleep 10
  done
  hr; echo "  expected: b1=9437184  b2=<absent>  b3=9437184"
  ./throttle.sh | sed -n '2,6p'
  hr; echo "  removing the hand-set values again"
  for b in 1 3; do
    K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type brokers \
      --entity-name "$b" --delete-config "$CFG" >/dev/null 2>&1 || true
  done
}

s8() {  # ---------------------------------------------------------------------
  need selfheal
  hr; echo "[$(side)/$(variant)] 8  EXECUTE: self-healing, start to finish, by itself"
  cat <<'TXT'
  The whole loop with nobody driving it. self.healing.enabled is false and only
  self.healing.intra.broker.goal.violation.enabled is true, so anything that
  executes here was triggered by INTRA_BROKER_GOAL_VIOLATION and by nothing else.
  The fix uses self.healing.intra.broker.goals and is throttled by
  default.log.dir.throttle=5 MB/s.

  Read triggeredSelfHealingTaskId in the executor state: a self-healing execution
  has one and a user request does not.
TXT
  hr; echo "  waiting for the detector to fire and start a fix (several minutes: the"
  echo "  intra-broker usage goal is not even evaluated until its windows are valid)"
  ./pr26/watch.py --timeout 2400 | tee "$D/exec/selfheal.watch"; local rc=$?
  hr; echo "  who asked for this execution:"
  curl -sS "$CC/state?substates=executor&verbose=true&json=true" | python3 -c "
import sys, json
e = json.load(sys.stdin)['ExecutorState']
print('      triggeredSelfHealingTaskId:', e.get('triggeredSelfHealingTaskId'))
print('      triggeredUserTaskId       :', e.get('triggeredUserTaskId'))
print('      triggeredTaskReason       :', e.get('triggeredTaskReason'))
"
  hr; ./pr26/anomalies.py
  hr; echo "  and the self-healing lines from Cruise Control's own log:"
  grep -E "Self healing started|self-healing|INTRA_BROKER_GOAL_VIOLATION" "$LAB/logs/kafkacruisecontrol.log" \
    | tail -4 | sed 's/^/      /' || true
  [ $rc = 2 ] && { hr; echo "  the watcher timed out -- see the note it printed; a parked future replica"
                   echo "  (Kafka 3.7.2) stalls the last move and is not a PR #26 failure"; }
  return 0
}

s9() {  # ---------------------------------------------------------------------
  need detect
  hr; echo "[$(side)/$(variant)] 9  what the new parameter and the new config refuse"
  hr
  for v in 0 -1 abc 1; do
    printf '  log_dir_throttle=%-4s -> HTTP %s\n' "$v" \
      "$(fetch "$D/dry/param-$v.json" "rebalance?rebalance_disk=true&dryrun=true&log_dir_throttle=$v&json=true")"
    head -c 160 "$D/dry/param-$v.json" | tr '\n' ' ' | sed 's/^/      /'; echo
  done
  hr; echo "  and on an INTER-broker rebalance the parameter is accepted but inert:"
  printf '  rebalance_disk unset, log_dir_throttle=5242880 -> HTTP %s\n' \
    "$(fetch "$D/dry/param-inter.json" "rebalance?dryrun=true&log_dir_throttle=5242880&json=true")"
  hr; echo "  default.log.dir.throttle=0 must stop Cruise Control from starting:"
  echo "      run ./pr26/cc.sh badthrottle -- it should fail, and say 'null or [1,...]'"
}

s10() { # ---------------------------------------------------------------------
  hr; echo "[$(side)/$(variant)] 10  which endpoints this PR changed"
  ./apis.sh
}

s11() { # ---------------------------------------------------------------------
  need capdetect
  warm
  modelok
  hr; echo "[$(side)/$(variant)] 11  EXECUTE: detect on one goal list, fix with another"
  cat <<'TXT'
  The inter-broker side has had anomaly.detection.goals separate from
  self.healing.goals for years; this checks that the intra-broker pair works the
  same way, for the case an operator actually wants:

    anomaly.detection.intra.broker.goals = IntraBrokerDiskCapacityGoal
    self.healing.intra.broker.goals      = IntraBrokerDiskCapacityGoal,
                                           IntraBrokerDiskUsageDistributionGoal

  i.e. only wake up when a disk is over its capacity threshold, but once awake,
  balance the disks rather than doing the minimum. Declared capacity is 2000 MB
  per log dir here, so d1 (1663 MB) is over 0.8 x 2000 = 1600 MB.

  The verdict is in the LAYOUT, not the status: a capacity-only fix leaves d1 just
  under 1600 and the other three disks where they were; a fix that also used the
  usage goal flattens all four.
TXT
  hr; echo "  layout before:"
  ./status.sh 2>&1 | sed -n '/log dirs per broker/,/^---/p' | sed -n '2,6p'
  hr; ./pr26/watch.py --timeout 2400 | tee "$D/exec/capdetect.watch"
  hr; echo "  what the detector flagged, and with which goals the fix ran:"
  ./pr26/anomalies.py
  grep -E 'INTRA_BROKER_GOAL_VIOLATION detected|Self-healing started' "$LAB/logs/kafkacruisecontrol-operation.log" \
    "$LAB/logs/kafkacruisecontrol.log" 2>/dev/null | tail -3 | sed 's/^/      /' || true
  hr; echo "  layout after (all four disks flat => the usage goal shaped the plan):"
  ./status.sh 2>&1 | sed -n '/log dirs per broker/,/^---/p' | sed -n '2,6p'
}

s12() { # ---------------------------------------------------------------------
  need detect
  warm
  hr; echo "[$(side)/$(variant)] 12  a failed disk outranks this anomaly"
  cat <<'TXT'
  INTRA_BROKER_GOAL_VIOLATION has priority 6 -- the LOWEST of the seven types
  (BROKER_FAILURE 0, MAINTENANCE_EVENT 1, DISK_FAILURE 2, METRIC_ANOMALY 3,
  GOAL_VIOLATION 4, TOPIC_ANOMALY 5). And no anomaly except MAINTENANCE_EVENT
  stops an ongoing execution, so whichever fix starts first owns the executor and
  the other is postponed with a backoff.

  This takes a log dir away from broker 3 while the disks are imbalanced -- so a
  DISK_FAILURE and an intra-broker goal violation are both true at once -- and
  reads which one Cruise Control reports.
TXT
  hr; echo "  failing broker 3's d4"
  ./faildisk.sh 3 d4 2>&1 | tail -3 | sed 's/^/      /'
  local from; from=$(date "+%Y-%m-%d %H:%M")
  hr; echo "  two detection cycles with the disk down:"
  sleep 150
  # /state's recent*Violations are a HISTORY list, so anomalies.py can report a
  # violation that was detected BEFORE the disk failed. The verdict has to come from
  # what the detector did in THIS window, which is why the log is grepped by time.
  hr; echo "  what the detector did while the disk was down:"
  awk -v f="$from" '$0 >= "["f' "$LAB/logs/kafkacruisecontrol.log" \
    | grep -E 'Skipping anomaly detection because there are dead brokers|DISK_FAILURE detected|Detecting if IntraBroker' \
    | head -6 | sed 's/^/      /' || true
  local skipped=0 detected=0
  awk -v f="$from" '$0 >= "["f' "$LAB/logs/kafkacruisecontrol.log" \
    | grep -q 'Skipping anomaly detection because there are dead brokers' && skipped=1
  awk -v f="$from" '$0 >= "["f' "$LAB/logs/kafkacruisecontrol.log" \
    | grep -q 'Detecting if IntraBroker' && detected=1
  hr; echo "  for context, the anomaly history (NOT this cycle):"
  ./pr26/anomalies.py | sed 's/^/    /'
  hr; echo "  restoring the disk"
  ./faildisk.sh restore 2>&1 | tail -2 | sed 's/^/      /'
  hr
  if [ "$skipped" = 1 ] && [ "$detected" = 0 ]; then
    echo "  With one log dir offline, goal violation detection does not run AT ALL --"
    echo "  neither inter- nor intra-broker: getAnomalyDetectionStatus returns"
    echo "  SKIP_HAS_OFFLINE_REPLICAS before the detector looks at any goal. Only"
    echo "  DISK_FAILURE (priority 2) is reported. A disk over its capacity threshold"
    echo "  is therefore NOT acted on until the failed disk is dealt with."
  else
    echo "  unexpected: skipped=$skipped intra-broker-evaluated=$detected"
    return 1
  fi
}

s13() { # ---------------------------------------------------------------------
  need detect
  warm
  modelok
  hr; echo "[$(side)/$(variant)] 13  EXECUTE then kill -9: does the throttle dangle?"
  cat <<'TXT'
  PR #30 does this for the inter-broker replication throttle and PR #15 covers the
  crash case; this asks what the log dir throttle does. LogDirThrottleHelper keeps
  its record of borrowed values in memory and restores in execute()'s finally, so
  a clean exit is covered -- but a kill -9 has no finally, and
  replica.alter.log.dirs.io.max.bytes.per.second is a DYNAMIC broker config that
  survives broker restarts.

  Worse than dangling: after a restart the helper starts with an empty map, so the
  leftover value looks like an operator's own setting to the next execution, which
  will faithfully put it back.
TXT
  hr; execute_once "$D/exec/crash.json" \
      "rebalance?rebalance_disk=true&dryrun=false&log_dir_throttle=5242880&json=true&reason=pr26-s13" || return 1
  echo "  waiting for the throttle to be VISIBLE ON THE BROKERS, then killing -9"
  # Do NOT probe this with `./throttle.sh | grep MB/s`: its help text lists
  # "2 MB/s", "5 MB/s", "20 MB/s", so that grep matches on an unthrottled cluster
  # and the kill lands before setThrottles has run -- which is how this scenario
  # first "passed" while proving nothing. Count the config itself.
  local i n=0
  for i in $(seq 1 90); do
    n=$(docker compose exec -T kafka1 /opt/kafka/bin/kafka-configs.sh --bootstrap-server kafka1:9092 \
          --describe --entity-type brokers 2>/dev/null | grep -c 'replica.alter.log.dirs.io.max.bytes.per.second=' || true)
    [ "${n:-0}" -gt 0 ] && break
    sleep 2
  done
  if [ "${n:-0}" -eq 0 ]; then
    hr; echo "  the throttle never appeared -- not killing. Is the execution running?"
    return 1
  fi
  echo "      throttle present on $n broker(s) after $((i * 2))s"
  ./throttle.sh 2>/dev/null | sed -n '2,5p' | sed 's/^/      /'
  local pid; pid=$(pgrep -f 'java.*KafkaCruiseControlMain' | head -1)
  kill -9 "$pid" && echo "      kill -9 $pid at $(date +%H:%M:%S)"
  sleep 10
  hr; echo "  with Cruise Control gone, the brokers still say:"
  ./throttle.sh 2>/dev/null | sed -n '2,5p' | sed 's/^/      /'
  hr; echo "  and the future replicas keep copying at that rate, unsupervised:"
  ls -d "$LAB"/b*/d*/*-future 2>/dev/null | sed 's/^/      /' || echo "      none left"
}

reset_layout() {
  hr; echo "restoring the designed START layout"
  local thr
  thr=$(K kafka-configs.sh --bootstrap-server kafka1:9092 --describe --entity-type brokers \
          --entity-name 1 2>/dev/null | tr ',' '\n' \
        | sed -n 's/.*replica.alter.log.dirs.io.max.bytes.per.second=\([0-9]*\).*/\1/p' | head -1)
  if [ -n "$thr" ]; then
    echo "  NOTE: a log-dir move throttle is in force ($((thr / 1048576)) MB/s) and the re-pin is a"
    echo "  batch of log-dir moves -- expect minutes. ./throttle.sh 4 removes it."
  fi
  docker compose restart >/dev/null 2>&1
  wait_for_brokers >/dev/null || exit 1
  ./topics.sh --no-prefill 2>&1 | grep -E 'placement OK|leadership OK|FATAL' | sed 's/^/  /'
  clear_retention_stall 1.6
  wait_model_ready "$(python3 plan/placement.py topics | awk '{s+=$2} END{print s+0}')" || exit 1
  ./status.sh 2>&1 | sed -n '/log dirs per broker/,/^---/p' | sed 's/^/  /'
}

case "${1:-}" in
  1) s1 ;; 2) s2 ;; 3) s3 ;; 4) s4 ;; 5) s5 ;; 6) s6 ;; 7) s7 ;; 8) s8 ;; 9) s9 ;; 10) s10 ;;
  11) s11 ;; 12) s12 ;; 13) s13 ;;
  reset) reset_layout ;;
  "")
    hr; echo "PR #26  intra-broker goal violation detection + log dir throttling"
    echo "        :9090 = $(side) / $(variant)"
    hr
    cat <<'TXT'
  DETECTION (commit 2) -- read-only, nothing executes
   1  detect       a disk imbalance is detected with nothing configured   needs: detect
   2  nodetect     anomaly.detection.intra.broker.goals= turns it off     needs: nodetect
   3  nojbod       one declared log dir: the JBOD gate holds              needs: nojbod

  THRESHOLD (commit 3) -- read-only
   4  mult         the multiplier widens the detection band only   needs: mult1,
                then mult -- an A/B inside the PR, run both sides

  THROTTLE (commit 1) -- REAL executions, they move data
   5  req          log_dir_throttle=5 MB/s on the request                 needs: detect
   6  default      default.log.dir.throttle only, no parameter            needs: defthrottle
   7  restore      a pre-existing per-broker throttle survives            needs: detect

  SELF-HEALING (commit 2) -- REAL, and nobody asks for it
   8  selfheal     detected, fixed, throttled, unattended                 needs: selfheal

  VALIDATION / SURFACE -- read-only
   9  param        what log_dir_throttle and the config refuse            needs: detect
  10  apis         which endpoints the PR changed                         any

  REVIEW QUESTIONS -- added after the first round
  11  capdetect    detect on capacity, fix with capacity+usage   REAL, needs: capdetect
  12  diskfail     a failed disk outranks this anomaly           needs: detect
  13  crash        kill -9 mid-execution: the throttle dangles   REAL, needs: detect

  reset           put the cluster back to the designed START layout

  Switch config with ./pr26/cc.sh <variant>;  SIDE=base for origin/main (3cb54bb0).
  Scenarios 5-8 execute; 1-4, 9, 10 never do.  Results: pr26/README.md.

  Before concluding anything about DETECTION, run ./modelcheck.sh. A stale
  per-logdir size metric (Kafka 3.7.2) shrinks a disk in Cruise Control's model,
  narrows the band with it, and makes every candidate move infeasible -- the goal
  then reports no violation on a visibly imbalanced cluster.
TXT
    hr ;;
  *) echo "no such scenario: $1"; exit 1 ;;
esac
