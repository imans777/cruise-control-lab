#!/usr/bin/env bash
# PR #13 x PR #9, scenario 2: scenario 1's moves onto broker 3, plus a client traffic SURGE on broker 3
# while they run -- the headroom shrinks mid-execution.
#
#   ./pr13x9/surge.sh surge <arm>    (same arms and modes as ./pr13x9/run.sh)
#
# Arms -- which PR is in effect -- and the Cruise Control mode each one needs (./pr13x9/cc.sh <mode>):
#   none  neither PR: adjuster off, default strategy                        (mode off)
#   p9    PR #9 alone: adjuster off, ThrottleAware strategy                 (mode off)
#   p13   PR #13 alone: adjuster on, default strategy                       (mode on)
#   both  both, with the admission wiring: adjuster on, ThrottleAware       (mode on)
#   asis  both, cherry-picked without the wiring: adjuster on, ThrottleAware (mode asis)
. "$(dirname "$0")/../lib.sh"
# lib.sh sets errexit/pipefail; the summaries grep for lines that may not exist.
set +o errexit +o pipefail
D="$LAB/pr13x9/runs"
mkdir -p "$D"/{dry,exec,logs}

EXCL="__.%2A%7Cbig%7Cidle%7Csolo%7Cburst%7Clagt"
GOALS="goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=$EXCL&destination_broker_ids=3"
STRATEGY="replica_movement_strategies=ThrottleAwareRoundRobinBrokerReplicaMovementStrategy"
THROTTLE="${THROTTLE:-2097152}"     # what an operator asked for: 2 MB/s
CONCURRENCY="${CONCURRENCY:-5}"
B3_NW_IN_KB=3500

mode_needed() { case "$1" in none|p9) echo off ;; p13|both) echo on ;; asis) echo asis ;; *) echo "?" ;; esac; }
live_mode() {
  local pid out
  pid=$(pgrep -f 'java.*KafkaCruiseControlMain' | head -1)
  out=$(lsof -p "${pid:-0}" -a -d 1 2>/dev/null | awk 'NR>1{print $NF}')
  case "$out" in "$LAB/pr13x9/runs/logs/cc-"*.out) basename "$out" .out | sed 's/^cc-//' ;; *) echo "none-of-ours" ;; esac
}

fetch() {  # fetch <outfile> <query> -- DRY RUNS ONLY
  local out="$1" q="$2" code id i=0
  code=$(curl -sS -X POST -D /tmp/x9.h -o "$out" -w '%{http_code}' "$CC/$q")
  id=$(awk 'tolower($1)=="user-task-id:"{print $2}' /tmp/x9.h | tr -d '\r')
  while [ "$code" = "202" ] && [ $i -lt 100 ]; do
    sleep 3; i=$((i + 1))
    code=$(curl -sS -X POST -H "User-Task-ID: $id" -o "$out" -w '%{http_code}' "$CC/$q")
  done
  echo "$code"
}

execute_once() {  # POST an execution exactly once
  local out="$1" q="$2" code id
  code=$(curl -sS -X POST -D /tmp/x9e.h -o "$out" -w '%{http_code}' "$CC/$q")
  id=$(awk 'tolower($1)=="user-task-id:"{print $2}' /tmp/x9e.h | tr -d '\r')
  echo "$code $id"
}

log_offset() { wc -c < "$LAB/logs/kafkacruisecontrol.log" 2>/dev/null | tr -d ' '; }
log_since() { tail -c "+$(( ${1:-1} ))" "$LAB/logs/kafkacruisecontrol.log" 2>/dev/null || true; }

restore() {
  hr; echo "restore: START layout, no throttles"
  ./pr25/throttles.py clean >/dev/null 2>&1 || true
  ./pr13/run.sh reset 2>&1 | grep -E 'leadership OK|retention|brokers:|topics:|restarting' | sed 's/^/  /'
  # The reset can restart brokers (topics.sh, the Kafka 3.7.2 JBOD log-dir bug). Their replicas then catch
  # up unthrottled and leadership drifts, which would pollute the measurement: wait until nothing is
  # under-replicated, re-elect the preferred leaders, and let the traffic settle.
  local i urp
  for i in $(seq 1 60); do
    urp=$(K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --under-replicated-partitions 2>/dev/null | grep -c Topic || true)
    [ "${urp:-1}" = 0 ] && break
    sleep 5
  done
  echo "  under-replicated partitions after the reset: ${urp:-?} (waited $((i*5)) s)"
  ./elect.sh 2>&1 | tail -1 | sed 's/^/  /'
  sleep 30
}

displace_off_b3() {
  # From START, take every `hot` replica off broker 3 (followers of hot-1/7, leaders of hot-2/5/8),
  # unthrottled, so that a rebalance restricted to destination broker 3 moves ~5 of them back at once.
  hr; echo "displacing every hot replica off broker 3"
  cat > "$LAB/reassign/x9-displace.json" <<'JSON'
{"version":1,"partitions":[
 {"topic":"hot","partition":1,"replicas":[2,1]},
 {"topic":"hot","partition":7,"replicas":[2,1]},
 {"topic":"hot","partition":2,"replicas":[1,2]},
 {"topic":"hot","partition":5,"replicas":[2,1]},
 {"topic":"hot","partition":8,"replicas":[1,2]}]}
JSON
  docker compose cp "$LAB/reassign/x9-displace.json" kafka1:/tmp/x9-displace.json >/dev/null
  K kafka-reassign-partitions.sh --bootstrap-server kafka1:9092 --reassignment-json-file /tmp/x9-displace.json --execute 2>&1 \
    | grep -E 'Successfully|Error|Exception' | sed 's/^/  /'
  local i
  for i in $(seq 1 60); do
    sleep 5
    K kafka-reassign-partitions.sh --bootstrap-server kafka1:9092 --reassignment-json-file /tmp/x9-displace.json --verify 2>/dev/null \
      | grep -q 'is still in progress' || { echo "  displacement complete after $((i*5))s"; return 0; }
  done
  echo "FATAL: displacement did not complete"; exit 1
}

probe_plan() {  # wait until the model offers >= 4 moves onto broker 3
  local i moves
  for i in $(seq 1 30); do
    fetch "$D/dry/probe.txt" "rebalance?dryrun=true&$GOALS" >/dev/null
    moves=$(sed -n 's/^Optimization has \([0-9]*\) inter-broker replica.*/\1/p' "$D/dry/probe.txt" | sed -n '1,1p')
    [ "${moves:-0}" -ge 4 ] 2>/dev/null && { echo "  plan available after $((i*15))s: $moves move(s) onto broker 3"; return 0; }
    sleep 15
  done
  echo "FATAL: no plan with >= 4 moves onto broker 3"; exit 1
}

summarize() {  # summarize <tag> <log offset>
  local tag="$1" loff="$2"
  hr; echo "  [$tag] what happened"
  echo "  admissions per planning call (Executor will execute N task(s)):"
  log_since "$loff" | grep 'Executor will execute' \
    | sed -E 's/^\[[0-9-]+ ([0-9:]+),[0-9]+\].*Executor will execute ([0-9]+) task.*/    \1  \2/' | head -20
  echo "  movements completed (time  done/total):"
  log_since "$loff" | grep -E 'inter-broker partition movements completed' \
    | sed -E 's/^\[[0-9-]+ ([0-9:]+),[0-9]+\].*: ([0-9]+\/[0-9]+) \(.*/    \1  \2/' | head -20
  echo "  escalations:"
  log_since "$loff" | grep -E 'made no progress for' \
    | sed -E 's/^\[[0-9-]+ ([0-9:]+),[0-9]+\] [A-Z]+ The movement of ([^ ]+) .*raised from ([0-9]+) to ([0-9]+).*/    \1  \2  \3 -> \4/' | head -20
  echo "  broker 3 follower throttle changes (adjuster):"
  log_since "$loff" | grep -E 'Concurrency adjuster changed the replication throttle of broker 3 ' \
    | sed -E 's/^\[[0-9-]+ ([0-9:]+),[0-9]+\].*follower: ([0-9]+) -> ([0-9]+) bytes\/sec\)\.?.*/    \1  F \2 -> \3/' | head -30
  echo "  warnings from either PR:"
  log_since "$loff" | grep -E 'WARN .*(replication throttle|need a|cannot catch up|exceeds)' | cut -c1-220 | sed 's/^/    /' | head -8
  echo "  execution end:"
  log_since "$loff" | grep -E 'Execution (succeeded|failed)|Inter-broker partition movements stopped' | cut -c1-260 | sed 's/^/    /'
}

converge() {  # converge <arm>
  local arm="${1:?arm: none|p9|p13|both|asis}" want have
  want=$(mode_needed "$arm"); have=$(live_mode)
  if [ "$arm" = both ] && [ "$have" = mixed ]; then
    B3_NW_IN_KB=100000   # mixed: the same code at the brokers' normal capacity (cc/capacity-jbod.json)
  elif [ "$want" != "$have" ]; then
    echo "FATAL: arm '$arm' needs ./pr13x9/cc.sh $want (live: $have)"
    [ "$arm" = both ] && echo "       or ./pr13x9/cc.sh mixed: the same code with broker 3 at its normal capacity"
    exit 1
  fi
  local tag="surge${SURGE_AT:-120}-$arm-$THROTTLE"
  [ "$have" = mixed ] && tag="${tag/-$arm-/-mixed-$arm-}"
  hr; echo "[$arm] 2  hot moves onto broker 3, and a client traffic surge on broker 3 while they run"
  cat <<TXT
  Scenario 1's ~4 hot moves onto broker 3 (declared NW_IN ${B3_NW_IN_KB} KB/s), concurrency $CONCURRENCY,
  replication_throttle=$THROTTLE. At ${SURGE_AT:-120} s a producer adds ~2 MB/s for ${SURGE_SECS:-300} s to 'burst', a one-replica
  topic on broker 3: its inbound headroom drops from ~2.3 MB/s to ~0.3 MB/s while movements are in flight.
TXT
  restore
  displace_off_b3
  wait_model_ready >/dev/null || true
  # Broker metrics are 20 s windows: give the model ~5 of them to see broker 3 without its hot replicas,
  # or the headroom it computes still includes the traffic the displacement just took away.
  echo "  waiting 100 s for the broker metrics to reflect the displacement"; sleep 100
  probe_plan
  local q="rebalance?dryrun=false&$GOALS&concurrent_partition_movements_per_broker=$CONCURRENCY&replication_throttle=$THROTTLE"
  case "$arm" in p9|both|asis) q="$q&$STRATEGY" ;; esac
  echo "  creating 'burst' (1 partition, one replica, on broker 3):"
  K kafka-topics.sh --bootstrap-server kafka1:9092 --create --if-not-exists --topic burst --replica-assignment 3 \
    --config retention.bytes=67108864 --config segment.bytes=8388608 2>&1 | sed 's/^/    /'
  echo "  throttles before (must be empty):"; ./pr25/throttles.py | sed 's/^/    /'
  echo "  request: $q"
  local loff; loff=$(log_offset)
  python3 -u "$LAB/pr13x9/nic.py" --interval 3 > "$D/exec/$tag-nic.txt" 2>&1 &
  local nic=$!
  python3 -u "$LAB/pr13/watch.py" --label "$tag" --timeout "${TIMEOUT:-1500}" --stop-after "${STOP_AFTER:-900}" \
    > "$D/exec/$tag-timeline.txt" 2>&1 &
  local watcher=$!
  sleep 1
  ( sleep "${SURGE_AT:-120}"; echo "surge START $(date +%H:%M:%S)"
    docker compose exec -T kafka1 /opt/kafka/bin/kafka-producer-perf-test.sh --topic burst \
      --num-records $(( 200 * ${SURGE_SECS:-300} )) --record-size 10240 --throughput 200 \
      --producer-props bootstrap.servers=kafka1:9092 acks=1 linger.ms=5 2>&1 | tail -1
    echo "surge END   $(date +%H:%M:%S)" ) > "$D/exec/$tag-surge.txt" 2>&1 &
  local surger=$!
  local res; res=$(execute_once "$D/exec/$tag.body" "$q")
  echo "  POSTed once: HTTP ${res%% *}  user-task-id ${res##* }"
  sed -n 's/^\(Optimization has .*\)/  plan: \1/p' "$D/exec/$tag.body" | sed -n '1,1p'
  wait $watcher || true
  wait $surger 2>/dev/null || true
  echo "  the surge:"; sed 's/^/    /' "$D/exec/$tag-surge.txt"
  K kafka-topics.sh --bootstrap-server kafka1:9092 --delete --topic burst --if-exists >/dev/null 2>&1 || true
  kill -TERM $nic 2>/dev/null; wait $nic 2>/dev/null || true
  grep -E 'STOPPED|ended|succeeded|stopped' "$D/exec/$tag-timeline.txt" | tail -3 | sed 's/^/  /'
  summarize "$tag" "$loff"
  echo "  broker NICs during the execution:"; sed -n '/NIC summary/,$p' "$D/exec/$tag-nic.txt" | sed 's/^/  /'
  # Broker 3's declared NW_IN (3500 KB/s, or 100000 KB/s in mixed); the adjuster's target is 0.8 of it.
  awk -v cap="$(awk -v k="$B3_NW_IN_KB" 'BEGIN { printf "%.3f", k / 1024 }')" '/^[0-9:]+ b1/ { n++; v = $(NF-2); if (v > cap) over++; if (v > 0.8 * cap) above++ }
       END { if (n) printf "  broker 3 inbound: %d samples, %d%% above the 0.8 target (%.2f MB/s), %d%% above its declared capacity (%.2f MB/s)\n", n, 100*above/n, 0.8*cap, 100*over/n, cap }' \
    "$D/exec/$tag-nic.txt"
  echo "  saved: $D/exec/$tag-{timeline,nic}.txt"
  ./pr25/throttles.py clean >/dev/null 2>&1 || true
}

case "${1:-}" in
  surge) converge "${2:-}" ;;
  restore) restore ;;
  *) sed -n '2,6p' "$0" ;;
esac
