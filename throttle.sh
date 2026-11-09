#!/usr/bin/env bash
# Slow down log-dir (disk-to-disk) moves so an execution can be watched.
#
#   ./throttle.sh        what the throttle is on every broker, and what it means
#   ./throttle.sh 1      2 MB/s    one 562 MB replica ~4.7 min   a 6-move rebalance ~28 min
#   ./throttle.sh 2      5 MB/s    one 562 MB replica ~1.9 min   a 6-move rebalance ~11 min
#   ./throttle.sh 3      20 MB/s   one 562 MB replica ~28 s      a 6-move rebalance ~3 min
#   ./throttle.sh 4      off
#   ./throttle.sh 5      measure it: move one real replica between log dirs and time it
#
# WHY THIS IS NOT A CRUISE CONTROL SETTING. Cruise Control's replication_throttle
# parameter cannot slow these moves, and not because of a Kafka version: in
# Executor.java the ReplicationThrottleHelper is constructed and used only inside
# interBrokerMoveReplicas(), never in intraBrokerMoveReplicas(), and all it sets is
#   leader.replication.throttled.rate / follower.replication.throttled.rate
#   leader.replication.throttled.replicas / follower.replication.throttled.replicas
# which Kafka enforces in the leader/follower replication quota managers that drive
# ReplicaFetcherThread -- inter-broker traffic. A log-dir move is done by
# ReplicaAlterLogDirsThread, which answers to a DIFFERENT quota manager with its own
# config, and Cruise Control never sets it:
#
#   replica.alter.log.dirs.io.max.bytes.per.second     (dynamic, per broker)
#
# That is what this script sets, with kafka-configs.sh, on all three brokers. It is
# accepted on Kafka 3.7.2 as a DYNAMIC_BROKER_CONFIG (checked), and item 5 measures
# whether it is actually enforced rather than merely accepted -- which is the thing
# worth knowing, since PR #1's motivation is that disk-to-disk moves cannot be
# throttled below Kafka 3.9.
#
# Three things to know before leaving it on:
#   * It is a DYNAMIC config, stored in the cluster metadata, so it SURVIVES broker
#     restarts and ./stop.sh. It stays until ./throttle.sh 4 removes it.
#   * It throttles only log-dir moves. Producers, consumers and inter-broker
#     replication are untouched, so the lab's load keeps running at its usual rate.
#   * It also slows the lab's own reset, because ./topics.sh --no-prefill re-pins
#     replicas with exactly these moves. After a full rebalance that is ~3.3 GB:
#     about 11 minutes at 5 MB/s instead of under a minute. ./pr1/run.sh reset
#     warns when a throttle is set.
. "$(dirname "$0")/lib.sh"
need_docker

CFG=replica.alter.log.dirs.io.max.bytes.per.second
BROKERS="1 2 3"
# The replica item 5 moves back and forth. big-1 is 562 MB, the largest thing in the
# lab, so the timing is dominated by the copy rather than by anything else.
T_TOPIC=big
T_PART=1
T_DIRS="/var/lib/kafka/d1 /var/lib/kafka/d3"

kcfg() { K kafka-configs.sh --bootstrap-server kafka1:9092 "$@"; }

rate_of() {  # rate_of <broker> -> bytes/s, or empty
  kcfg --describe --entity-type brokers --entity-name "$1" 2>/dev/null \
    | tr ',' '\n' | sed -n "s/.*$CFG=\([0-9]*\).*/\1/p" | head -1
}

status() {
  hr; echo "log-dir move throttle  ($CFG)"
  local any=0
  for b in $BROKERS; do
    local r; r=$(rate_of "$b")
    if [ -n "$r" ]; then
      any=1
      python3 -c "
r = $r / 1048576.0
print('  broker $b   %6.1f MB/s   one 562 MB replica: %5.1f s   a 6-move / 3342 MB rebalance: %4.1f min broker by broker' % (r, 562.5 / r, 3342 / r / 60))"
    else
      echo "  broker $b   unthrottled"
    fi
  done
  [ "$any" = 0 ] && echo "  (nothing set: a 562 MB move finishes in a few seconds, which is why an execution is hard to watch)"
  hr
  echo "  the moving threads: num.replica.alter.log.dirs.threads=$(kcfg --describe --entity-type brokers --entity-name 1 --all 2>/dev/null | sed -n 's/.*num.replica.alter.log.dirs.threads=\([^ ]*\).*/\1/p' | head -1) (null = one per log dir)"
  echo "  the quota window:   $(kcfg --describe --entity-type brokers --entity-name 1 --all 2>/dev/null | sed -n 's/.*\(alter.log.dirs.replication.quota.window.size.seconds=[0-9]*\).*/\1/p' | head -1)"
  hr
  cat <<'TXT'
  1  2 MB/s     one 562 MB replica ~4.7 min    a 6-move rebalance ~28 min
  2  5 MB/s     one 562 MB replica ~1.9 min    a 6-move rebalance ~11 min
  3  20 MB/s    one 562 MB replica ~28 s       a 6-move rebalance ~3 min
  4  off
  5  measure it (moves one real replica and times it; ends on the designed layout)

  While an execution runs:  watch -n2 './status.sh | sed -n /executor/,$p'  or
    curl -s 'localhost:9090/kafkacruisecontrol/state?substates=executor&verbose=true'
TXT
}

set_rate() {  # set_rate <bytes per second>
  hr; echo "setting $CFG=$1 on brokers $BROKERS"
  for b in $BROKERS; do
    kcfg --alter --entity-type brokers --entity-name "$b" --add-config "$CFG=$1" >/dev/null 2>&1 \
      && echo "  broker $b set" || echo "  broker $b FAILED"
  done
  echo "  dynamic config: survives broker restarts, and slows ./topics.sh --no-prefill too"
}

clear_rate() {
  hr; echo "removing $CFG from brokers $BROKERS"
  for b in $BROKERS; do
    kcfg --alter --entity-type brokers --entity-name "$b" --delete-config "$CFG" >/dev/null 2>&1 \
      && echo "  broker $b cleared" || echo "  broker $b FAILED"
  done
}

# One timed log-dir move of one real replica, with whatever throttle is in force.
# Reports the growth curve of the future replica, so the measured rate can be
# compared against the configured one -- "accepted" and "enforced" are different
# claims and only this tells them apart.
measure() {
  local leg=0
  while :; do
    leg=$((leg + 1))
    python3 "$LAB/plan/logdir_move.py" "$T_TOPIC" "$T_PART" $T_DIRS || return 1
    # Stop once the live placement matches the designed one again. The first leg
    # moves the replica off its designed dir (or back onto it, if a previous run
    # left it off), so this is either one leg or two.
    K kafka-log-dirs.sh --bootstrap-server kafka1:9092 --describe 2>/dev/null \
      | tail -1 > "$LAB/reassign/logdirs.json"
    if python3 "$LAB/plan/placement.py" verify "$LAB/reassign/logdirs.json" >/dev/null 2>&1; then
      echo "  placement is back to the designed layout after $leg leg(s)"
      return 0
    fi
    [ "$leg" -ge 2 ] && { echo "  WARNING: placement still off-design; run ./pr1/run.sh reset"; return 0; }
    echo "  that leg moved the replica off its designed log dir; moving it back"
  done
}

case "${1:-}" in
  "")  status ;;
  1)   set_rate 2097152;  status ;;
  2)   set_rate 5242880;  status ;;
  3)   set_rate 20971520; status ;;
  4)   clear_rate;        status ;;
  5)   measure ;;
  *)   echo "usage: ./throttle.sh [1|2|3|4|5]   (no argument = status)"; exit 1 ;;
esac
