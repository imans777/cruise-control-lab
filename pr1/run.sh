#!/usr/bin/env bash
# PR #1 "Support rebalancing disks broker by broker" -- the scenarios, numbered.
#   https://github.com/imans777/cruise-control/pull/1
#
#   ./pr1/run.sh        list them
#   ./pr1/run.sh 1      run one
#   ./pr1/run.sh reset  put the cluster back to the designed START layout
#
# Which build answers :9090 decides what a scenario MEANS, so every scenario
# declares the side it wants and refuses to run against the other one -- a
# capture labelled "pr" that was answered by the base build is a silently wrong
# A/B, and that has happened on this rig before (HARNESS.md).
#   ./pr1/cc.sh pr      PR head   3fa43697 (offline log dir check; scenarios 1-10 ran on 273eca63)
#   ./pr1/cc.sh base    merge base b2bea48e
. "$(dirname "$0")/../lib.sh"
export PR=1
D="$LAB/pr1/runs"
mkdir -p "$D"/{dry,exec,apis}

side() {  # which build is serving :9090, as 'pr' | 'base' | 'other'
  local repo; repo=$(cut -f1 "$LAB/cc/.running-build" 2>/dev/null || echo none)
  case "$(basename "$repo")" in
    cc-pr1)       echo pr ;;
    # ./experiment-all/run.sh serves the experiment-all copy in place of cc-pr1: it plays the PR side.
    cc-ea-lab*)   if [ "${EA_REPLACES:-}" = "$BUILDS_DIR/cc-pr1" ]; then echo pr; else echo "other:$(basename "$repo")"; fi ;;
    cc-pr10-base) echo base ;;
    *)            echo "other:$(basename "$repo")" ;;
  esac
}

need_side() {  # need_side <pr|base|any>
  local want="$1" have; have=$(side)
  [ "$want" = any ] && return 0
  [ "$have" = "$want" ] && return 0
  echo "FATAL: :9090 is serving '$have', this scenario needs '$want'."
  echo "       Run: ./pr1/cc.sh $want"
  exit 1
}

# An async response is terminal when the STATUS says so, not when the body looks
# finished: the plaintext progress report for /rebalance contains neither
# 'in progress' nor a JSON progress key, so a body test accepts it as the result.
# Poll while 202, stop at 200. Dry runs and refusals only -- never an execution.
fetch() {  # fetch <outfile> <query>   -> prints the final HTTP status
  local out="$1" q="$2" code id i=0
  code=$(curl -sS -X POST -D /tmp/pr1.h -o "$out" -w '%{http_code}' "$CC/$q")
  id=$(awk 'tolower($1)=="user-task-id:"{print $2}' /tmp/pr1.h | tr -d '\r')
  while [ "$code" = "202" ] && [ $i -lt 60 ]; do
    sleep 3; i=$((i + 1))
    code=$(curl -sS -X POST -H "User-Task-ID: $id" -o "$out" -w '%{http_code}' "$CC/$q")
  done
  echo "$code"
}

fetch_get() {  # fetch_get <outfile> <query>   -- /proposals and friends are GET endpoints
  local out="$1" q="$2" code id i=0
  code=$(curl -sS -G -D /tmp/pr1g.h -o "$out" -w '%{http_code}' "$CC/$q")
  id=$(awk 'tolower($1)=="user-task-id:"{print $2}' /tmp/pr1g.h | tr -d '\r')
  while [ "$code" = "202" ] && [ $i -lt 60 ]; do
    sleep 3; i=$((i + 1))
    code=$(curl -sS -G -H "User-Task-ID: $id" -o "$out" -w '%{http_code}' "$CC/$q")
  done
  echo "$code"
}

reset_layout() {
  hr; echo "restoring the designed START layout"
  # ./topics.sh --no-prefill re-pins replicas with alterReplicaLogDirs, i.e. with
  # exactly the moves ./throttle.sh slows down. After a full rebalance that is
  # ~3.3 GB, so a 5 MB/s throttle turns a sub-minute reset into an 11-minute one.
  # Say so rather than letting it look like a hang.
  local thr
  thr=$(K kafka-configs.sh --bootstrap-server kafka1:9092 --describe --entity-type brokers \
          --entity-name 1 2>/dev/null | tr ',' '\n' \
        | sed -n 's/.*replica.alter.log.dirs.io.max.bytes.per.second=\([0-9]*\).*/\1/p' | head -1)
  if [ -n "$thr" ]; then
    echo "  NOTE: a log-dir move throttle is in force ($((thr / 1048576)) MB/s), and the re-pin below"
    echo "  is a batch of log-dir moves -- expect minutes, not seconds. ./throttle.sh 4 removes it."
  fi
  # A restart first: every log-dir move leaves that broker's retention stalled on
  # Kafka 3.7.2, so without this the replicas keep growing across runs.
  docker compose restart >/dev/null 2>&1
  wait_for_brokers >/dev/null || exit 1
  ./topics.sh --no-prefill 2>&1 | grep -E 'placement OK|leadership OK|FATAL' | sed 's/^/  /'
  # The re-pin IS a batch of log-dir moves, so it re-arms the stall it just cleared.
  clear_retention_stall 1.6
  # Only DISK matters here -- both intra-broker goals in this PR's goal list read
  # Resource.DISK, which is the one resource taken from latest() rather than
  # averaged over the retained windows. So no I/O settle wait is needed, unlike
  # bench.sh: the model is usable as soon as the partitions are back.
  wait_model_ready "$(python3 plan/placement.py topics | awk '{s+=$2} END{print s+0}')" || exit 1
  ./status.sh 2>&1 | sed -n '/log dirs per broker/,/^---/p' | sed 's/^/  /'
}

s1() {  # ---------------------------------------------------------------------
  need_side any
  local tag; tag=$(side)
  hr; echo "[$tag] 1  does destination_broker_ids scope a disk rebalance?"
  cat <<'TXT'
  PR #1's first half. On the merge base destination_broker_ids is READ for a disk
  rebalance (RebalanceRunnable passes it into OptimizationOptions) but no
  intra-broker goal ever looks at it: both override brokersToBalance() as
  new TreeSet<>(clusterModel.aliveBrokers()). So the base build plans moves on
  every alive broker whatever you ask for. The PR routes both goals through
  GoalUtils.aliveBrokersForIntraBrokerGoal(model, requestedIds).

  Read the verdict off the per-log-dir load tables, not the proposals: an
  intra-broker proposal prints [2, 3, 1] -> [2, 3, 1] with no log dir at all.
TXT
  for spec in "full:" "b2:2" "b13:1,3" "b3:3"; do
    local name="${spec%%:*}" ids="${spec#*:}" q
    q="rebalance?rebalance_disk=true&dryrun=true&verbose=true&json=true"
    [ -n "$ids" ] && q="$q&destination_broker_ids=$ids"
    printf '  %-5s destination_broker_ids=%-6s -> HTTP %s\n' "$name" "${ids:-<unset>}" \
           "$(fetch "$D/dry/$tag-$name.json" "$q")"
  done
  hr
  # The expectation IS the A/B. On the merge base the parameter is inert in disk
  # mode, so every one of these must plan moves on all three brokers; on the PR
  # each one must plan moves on exactly the brokers asked for. Writing it this way
  # means a base run that came back scoped -- or a PR run that came back
  # cluster-wide -- fails loudly instead of being read off by eye.
  local rc=0
  for spec in "full:1,2,3" "b2:2" "b13:1,3" "b3:3"; do
    local name="${spec%%:*}" expect="${spec#*:}"
    [ "$tag" = base ] && expect="1,2,3"
    ./pr1/scope.py --expect "$expect" "$D/dry/$tag-$name.json" || rc=1
  done
  if [ "$tag" = base ]; then
    hr; echo "  base: destination_broker_ids is inert in disk mode -- all four requests planned"
    echo "  the same cluster-wide 6 moves. Both intra-broker goals override"
    echo "  brokersToBalance() as new TreeSet<>(clusterModel.aliveBrokers()), so nothing"
    echo "  in the optimizer ever reads OptimizationOptions.requestedDestinationBrokerIds()."
  fi
  return $rc
}

s2() {  # ---------------------------------------------------------------------
  need_side any
  local tag; tag=$(side)
  hr; echo "[$tag] 2  rebalance_disk_broker_by_broker: is it accepted only where it means something?"
  cat <<'TXT'
  ParameterUtils.isRebalanceDiskBrokerByBroker() throws UserRequestException
  unless rebalance_disk=true, and RebalanceParameters adds the name to
  CASE_INSENSITIVE_PARAMETER_NAMES -- for REBALANCE only. So:
    rebalance_disk=true + flag            accepted
    flag alone                            400, "requires rebalance_disk"
    /proposals + flag                     400, unrecognized parameter (not a REBALANCE param)
  On the base build every one of these is 400 "Unrecognized endpoint parameters",
  which is the whole point of running this on both sides: a 400 is only evidence
  if you read WHICH 400 it is.
TXT
  local rows=(
    "with-disk-mode|rebalance?rebalance_disk=true&rebalance_disk_broker_by_broker=true&dryrun=true"
    "flag-alone|rebalance?rebalance_disk_broker_by_broker=true&dryrun=true"
    "flag-false-alone|rebalance?rebalance_disk_broker_by_broker=false&dryrun=true"
    "disk-false-flag-true|rebalance?rebalance_disk=false&rebalance_disk_broker_by_broker=true&dryrun=true"
    "mixed-case|rebalance?rebalance_disk=true&REBALANCE_DISK_BROKER_BY_BROKER=true&dryrun=true"
    "bad-value|rebalance?rebalance_disk=true&rebalance_disk_broker_by_broker=maybe&dryrun=true"
    "GET proposals-flag|proposals?rebalance_disk=true&rebalance_disk_broker_by_broker=true"
    "GET proposals-scope|proposals?rebalance_disk=true&destination_broker_ids=2&verbose=true&json=true"
    "GET proposals-full|proposals?rebalance_disk=true&verbose=true&json=true"
  )
  for row in "${rows[@]}"; do
    local name="${row%%|*}" q="${row#*|}" code
    # A row whose name starts with "GET " is a GET endpoint; POSTing it answers
    # 404 "Unrecognized endpoint", which reads like a missing feature.
    if [ "${name#GET }" != "$name" ]; then
      name="${name#GET }"
      code=$(fetch_get "$D/dry/$tag-param-$name.txt" "$q")
    else
      code=$(fetch "$D/dry/$tag-param-$name.txt" "$q")
    fi
    printf '  %-22s HTTP %-4s %s\n' "$name" "$code" \
      "$(head -c 300 "$D/dry/$tag-param-$name.txt" | tr '\n' ' ' | sed 's/  */ /g' | cut -c1-150)"
  done
  hr; echo "  does the scope reach /proposals too? (PR #1 documents it in proposals.yaml)"
  ./pr1/scope.py --expect 2     "$D/dry/$tag-param-proposals-scope.txt" 2>/dev/null || true
  ./pr1/scope.py --expect 1,2,3 "$D/dry/$tag-param-proposals-full.txt"  2>/dev/null || true
}

s3() {  # ---------------------------------------------------------------------
  need_side any
  local tag; tag=$(side)
  hr; echo "[$tag] 3  an overloaded broker OUTSIDE the scope: does it still fail the request?"
  cat <<'TXT'
  IntraBrokerDiskCapacityGoal.initGoalState() sanity-checks every broker it is
  about to balance and throws OptimizationFailureException
    "[IntraBrokerDiskCapacityGoal] Insufficient disk capacity at broker N
     (Utilization U, Allowed Capacity A)"
  with an UNDER_PROVISIONED recommendation when allowed < used. The PR narrows
  that loop to the requested brokers, so a broker nobody asked about can no
  longer veto the request.

  The lever is declared capacity, not data: disks come only from the capacity
  file (Broker.java), so pr1/capacity-tightcap.json leaves brokers 2 and 3 at
  10000 MB per disk and gives BROKER 1 four 600 MB disks -- 2400 MB total,
  allowed 1920 at disk.capacity.threshold=0.8, against ~2120 MB of real data.
  Nothing on Kafka's side changes; this is one CC restart.
TXT
  need_side any
  [ "$(grep -c 'capacity-tightcap' "$LAB/cc/cruisecontrol-lab.properties")" -gt 0 ] || {
    echo; echo "  this scenario needs the tight capacity file. Start the side you want with:"
    echo "    OVERLAY_SRC=pr1/overlays/overlay-pr1-tightcap.properties ./pr1/cc.sh $tag"
    exit 1
  }
  for spec in "tight-full:" "tight-scope3:3" "tight-scope23:2,3" "tight-scope1:1"; do
    local name="${spec%%:*}" ids="${spec#*:}" q code
    q="rebalance?rebalance_disk=true&dryrun=true&verbose=true&json=true"
    [ -n "$ids" ] && q="$q&destination_broker_ids=$ids"
    code=$(fetch "$D/dry/$tag-$name.json" "$q")
    printf '  %-13s destination_broker_ids=%-6s -> HTTP %s\n' "$name" "${ids:-<unset>}" "$code"
  done
  hr
  # On the base build every request is refused, because initGoalState() sanity-checks
  # every alive broker whatever was asked for. On the PR only the requests whose scope
  # CONTAINS broker 1 are refused; the others are planned normally.
  local rc=0
  if [ "$tag" = base ]; then
    for name in tight-full tight-scope3 tight-scope23 tight-scope1; do
      ./pr1/scope.py --expect refused "$D/dry/$tag-$name.json" || rc=1
    done
    echo "  base: broker 1 vetoes every disk rebalance, including the ones scoped to"
    echo "  brokers 2 and 3 -- and the UNDER_PROVISIONED recommendation tells the"
    echo "  operator to add a broker to fix a broker they did not ask about."
  else
    ./pr1/scope.py --expect refused "$D/dry/$tag-tight-full.json"   || rc=1
    ./pr1/scope.py --expect 3       "$D/dry/$tag-tight-scope3.json" || rc=1
    ./pr1/scope.py --expect 2,3     "$D/dry/$tag-tight-scope23.json" || rc=1
    ./pr1/scope.py --expect refused "$D/dry/$tag-tight-scope1.json" || rc=1
  fi
  return $rc
}

s4() {  # ---------------------------------------------------------------------
  need_side pr
  hr; echo "[pr] 4  EXECUTE broker by broker  (dryrun=false)"
  echo "  the PR's second half, and the only claim no dry run can settle."
  reset_layout
  ./pr1/execute.py bbb-full --broker-by-broker
}

s5() {  # ---------------------------------------------------------------------
  need_side any
  local tag; tag=$(side)
  hr; echo "[$tag] 5  EXECUTE in parallel  (dryrun=false, no flag)"
  cat <<'TXT'
  The control for scenario 4 -- and, run straight after it without restarting
  Cruise Control, also the test that ExecutionTaskManager.clear() really resets
  _intraBrokerMovementsBrokerByBroker: if it did not, this run would still be
  serial even though the flag is absent.
TXT
  reset_layout
  ./pr1/execute.py "par-full-$tag"
}

s6() {  # ---------------------------------------------------------------------
  need_side pr
  hr; echo "[pr] 6  EXECUTE broker by broker, scoped to one broker  (dryrun=false)"
  echo "  both halves of the PR at once: only broker 2's disks should change at all."
  reset_layout
  ./pr1/execute.py bbb-scope2 --broker-by-broker --scope 2
  hr; echo "  what actually moved, read back from Kafka:"
  clear_retention_stall 1.6
  ./status.sh 2>&1 | sed -n '/log dirs per broker/,/^---/p' | sed 's/^/  /'
}

s7() {  # ---------------------------------------------------------------------
  need_side pr
  hr; echo "[pr] 7  handoff cost: how much does serializing actually add?"
  cat <<'TXT'
  Broker-by-broker can only hand over on an execution progress tick, so the dead
  time between brokers is bounded by execution.progress.check.interval.ms (10 s
  here). Same execution, same plan, tick cut to its 5 s floor via the per-request
  execution_progress_check_interval_ms -- the difference is the handoff overhead.
TXT
  reset_layout
  ./pr1/execute.py bbb-fasttick --broker-by-broker --progress-ms 5000
}

s8() {  # ---------------------------------------------------------------------
  need_side any
  local tag; tag=$(side)
  hr; echo "[$tag] 8  broker 3 can never be balanced: is a rebalance of broker 1 FIXED or VIOLATED?"
  cat <<'TXT'
  The status of an intra-broker goal is cluster-wide and binary, and it is decided
  in updateGoalState(), which iterates brokersToBalance() -- the very method this PR
  narrows to the requested brokers. So scoping a disk rebalance does not only narrow
  what MOVES, it narrows what COUNTS as success, and that is worth knowing before
  someone wires an alert to the status.

  The scenario declares broker 3's d4 at 600 MB (pr1/capacity-b3stuck.json), which
  puts that one disk permanently outside the band with no layout that can fix it,
  while brokers 1 and 2 stay fixable. Expected:
    base : every request VIOLATED -- it checks all three brokers whatever you asked
    PR   : scope 1 or 1,2 -> FIXED;  no scope or scope 3 -> VIOLATED
TXT
  if ! grep -q 'capacity-b3stuck' "$LAB/cc/cruisecontrol-lab.properties"; then
    echo; echo "  this scenario needs its capacity file. Start the side you want with:"
    echo "    OVERLAY_SRC=pr1/overlays/overlay-pr1-b3stuck.properties ./pr1/cc.sh $tag"
    exit 1
  fi
  hr; echo "  is the scenario real? (exhaustive, not a guess)"
  K kafka-log-dirs.sh --bootstrap-server kafka1:9092 --describe 2>/dev/null \
    | tail -1 > "$LAB/reassign/logdirs.json"
  ./pr1/bands.py | sed -n '/broker [0-9]/,$p' | grep -E "broker [0-9]|FEASIBLE|INFEASIBLE|UNDECIDED|never reach"
  hr
  # The status is flaky by nature -- one marginal disk flips it -- so tally repeats
  # rather than reporting a single run. TRIALS=5 ./pr1/run.sh 8 for more.
  local n="${TRIALS:-3}"
  echo "  $n dry runs per case, tallying IntraBrokerDiskUsageDistributionGoal's status"
  for spec in "no-scope:" "scope1:1" "scope12:1,2" "scope3:3" "scope13:1,3"; do
    local name="${spec%%:*}" ids="${spec#*:}" q out i
    q="rebalance?rebalance_disk=true&dryrun=true&verbose=true&json=true"
    [ -n "$ids" ] && q="$q&destination_broker_ids=$ids"
    local tally=""
    for i in $(seq 1 "$n"); do
      out="$D/dry/$tag-b3stuck-$name.json"
      fetch "$out" "$q" >/dev/null
      tally="$tally $(python3 "$LAB/pr1/status.py" "$out")"
    done
    printf '  %-9s destination_broker_ids=%-6s ->%s\n' "$name" "${ids:-<unset>}" "$tally"
  done
  hr
  echo "  the plan each case produced (last run of each):"
  for name in no-scope scope1 scope12 scope3 scope13; do
    printf '  %-9s ' "$name"
    python3 "$LAB/pr1/status.py" --plan "$D/dry/$tag-b3stuck-$name.json"
  done
}

s9() {  # ---------------------------------------------------------------------
  need_side pr
  hr; echo "[pr] 9  the DESTINATION DISK dies while a move is in flight  (dryrun=false)"
  cat <<'TXT'
  Broker 1's two moves target d3 and d4, so chmod 000 on d3 kills one in-flight
  task and leaves its sibling copying. Injected the moment a task is actually
  IN_PROGRESS on broker 1, not on a timer -- a timer races the progress tick.
  Restores the disk afterwards.
TXT
  reset_layout
  ./pr1/execute.py failmid-disk --broker-by-broker --live --fail disk:1:d3 --timeout 1200 --stall 240
  hr; echo "  restoring the disk (chmod back + restart that broker)"
  ./faildisk.sh restore 2>&1 | tail -2
}

s10() {  # --------------------------------------------------------------------
  need_side pr
  hr; echo "[pr] 10  the ACTIVE BROKER goes offline while a move is in flight  (dryrun=false)"
  cat <<'TXT'
  The question broker-by-broker makes sharp: if the one broker currently allowed to
  move data disappears, do the others ever start? Stops kafka1 once a task is in
  flight on it, then brings it back. Watch for Kafka finishing the abandoned copies
  by itself after the restart -- the move intent lives in the future-replica
  directory on disk, not in Cruise Control.
TXT
  reset_layout
  ./pr1/execute.py failmid-broker --broker-by-broker --live --fail broker:1 --timeout 1200 --stall 240
  hr; echo "  restarting broker 1 and waiting for any resumed log-dir moves"
  docker compose start kafka1 >/dev/null 2>&1
  wait_for_brokers >/dev/null || true
  local i n
  for i in $(seq 1 40); do
    K kafka-log-dirs.sh --bootstrap-server kafka1:9092 --describe 2>/dev/null \
      | tail -1 > "$LAB/reassign/logdirs.json"
    n=$(python3 -c "
import json
d = json.load(open('$LAB/reassign/logdirs.json'))
print(sum(1 for b in d['brokers'] for ld in b['logDirs'] for p in ld['partitions'] if p.get('isFuture')))")
    echo "    futures pending: $n"
    [ "$n" = "0" ] && break
    sleep 20
  done
  python3 plan/placement.py verify "$LAB/reassign/logdirs.json" | tail -1
}

s11() {  # --------------------------------------------------------------------
  need_side pr
  hr; echo "[pr] 11  OFFLINE LOG DIR: a disk rebalance that moves replicas on its broker is refused  (dryrun=false)"
  cat <<'TXT'
  Kafka refuses every replica movement between the disks of a broker while any of its
  log dirs is offline (KafkaStorageException). Before 3fa43697 such an execution started
  and every task on that broker went DEAD within milliseconds (seen on the real 3.7.2
  cluster, 2026-10-31). Fails broker 3's d4, then:
    a) dry run, broker 3 only     -> still plans moves (dry runs are not checked)
    b) EXECUTE, broker 3 only     -> refused at once with the remedy, executor stays free
    c) EXECUTE, all brokers       -> refused too, because the plan moves disks on broker 3
    d) EXECUTE, brokers 1,2 only  -> runs to completion
  Restores the disk afterwards (chmod back + restart broker 3).
TXT
  reset_layout
  hr; echo "  failing broker 3's d4"
  ./faildisk.sh 3 d4 2>&1 | tail -2 | sed 's/^/  /'
  local i
  for i in $(seq 1 30); do
    curl -sS -m 10 "$CC/kafka_cluster_state?json=true" 2>/dev/null \
      | grep -q '"3":\["/var/lib/kafka/d4"\]' && break
    sleep 2
  done
  echo "  Cruise Control sees it offline after ~$((i * 2)) s"
  # The model refreshes its disk state on the next load build, so give the dry run a model
  # that already knows d4 is DEAD rather than one built just before the failure.
  sleep 15

  hr; echo "  a) dry run, destination_broker_ids=3"
  fetch "$D/dry/offline-scope3.json" "rebalance?rebalance_disk=true&dryrun=true&destination_broker_ids=3&json=true&verbose=true" >/dev/null
  python3 "$LAB/pr1/status.py" --plan "$D/dry/offline-scope3.json"

  local spec name q code
  for spec in "b:scope3:3" "c:all:"; do
    name="${spec#*:}"; name="${name%%:*}"
    q="rebalance?rebalance_disk=true&dryrun=false&json=true"
    [ -n "${spec##*:}" ] && q="$q&destination_broker_ids=${spec##*:}"
    hr; echo "  ${spec%%:*}) EXECUTE, destination_broker_ids=${spec##*:}"
    code=$(fetch "$D/exec/offline-$name.json" "$q")
    echo "    HTTP $code"
    python3 - "$D/exec/offline-$name.json" <<'PY'
import json, sys, textwrap
try:
    d = json.load(open(sys.argv[1]))
except ValueError:
    print("    (not JSON)"); sys.exit()
msg = d.get("errorMessage", "")
print(textwrap.fill(msg.split("\n")[0][:600], 100, initial_indent="    ", subsequent_indent="    ") if msg
      else "    NO ERROR -- the execution was accepted")
PY
    curl -sS -m 10 "$CC/state?substates=executor&json=true" \
      | python3 -c "import json,sys; e=json.load(sys.stdin)['ExecutorState']; print('    executor:', e['state'])"
  done
  hr; echo "  no future replica was created on broker 3:"
  K kafka-log-dirs.sh --bootstrap-server kafka1:9092 --describe --broker-list 3 2>/dev/null | tail -1 \
    | python3 -c "
import json, sys
d = json.load(sys.stdin)
n = sum(1 for b in d['brokers'] for ld in b['logDirs'] for p in ld['partitions'] if p.get('isFuture'))
print('    futures on broker 3:', n)"

  hr; echo "  d) EXECUTE, destination_broker_ids=1,2  (the workaround the error names)"
  ./pr1/execute.py offline-scope12 --scope 1,2

  hr; echo "  restoring the disk (chmod back + restart broker 3)"
  ./faildisk.sh restore 2>&1 | tail -2
}

case "${1:-}" in
  1) s1 ;; 2) s2 ;; 3) s3 ;; 4) s4 ;; 5) s5 ;; 6) s6 ;; 7) s7 ;; 8) s8 ;; 9) s9 ;; 10) s10 ;; 11) s11 ;;
  reset) reset_layout ;;
  "")
    hr; echo "PR #1  Support rebalancing disks broker by broker        :9090 = $(side)"
    hr
    cat <<'TXT'
  1  scope            destination_broker_ids on a disk rebalance      dry run, either side
  2  validation       where rebalance_disk_broker_by_broker is legal  dry run, either side
  3  overloaded       an out-of-scope broker over its capacity        dry run, needs the tightcap overlay
  4  execute bbb      EXECUTE broker by broker + per-broker timeline  REAL, PR only
  5  execute parallel EXECUTE with no flag (control, and clear())     REAL, either side
  6  execute scoped   EXECUTE broker by broker, scoped to broker 2    REAL, PR only
  7  handoff cost     the same, at the 5 s progress-tick floor         REAL, PR only

  8  status scope     broker 3 unbalanceable: is scope-1 FIXED or VIOLATED?  dry run, needs the b3stuck overlay

  9  fail disk        destination disk dies mid-move                  REAL, PR only
 10  fail broker       the active broker dies mid-move                  REAL, PR only
 11  offline log dir   rebalance_disk on a broker with an offline disk   REAL (refused), PR only

  reset              put the cluster back to the designed START layout

  Switch sides with ./pr1/cc.sh pr | ./pr1/cc.sh base.
  Scenarios 4-7 run a real rebalance; 1-3 never do.
TXT
    hr ;;
  *) echo "no such scenario: $1"; exit 1 ;;
esac
