#!/usr/bin/env bash
# Kafka-level A/B of item 30's stall, no Cruise Control: does a new follower catch up under Cruise Control's throttle lists?
#
#   ./experiment-all/k421/throttle_ab.sh [rate ...]     default rates: 1048576 2097152, DUR=240 s each
#
# hot-0 (replicas [1,2], leader 1, written at ~0.5 MB/s) moves to [1,3]: the leader stays, broker 3 is added, broker 2 (in sync)
# is removed. Throttles exactly as experiment-all 8eac0099 set them in item 30: the rate on every broker (leader + follower),
# leader.replication.throttled.replicas = old + new replicas, follower.replication.throttled.replicas = the added replica only (fix 1).
# Kafka records the in-sync follower's bytes against the leader's quota too, so the new follower gets rate - W at most while the
# log grows by W: at 1 MB/s that is ~0 net on paper, on any Kafka version. Every broker rate it touches is put back as it was;
# the move is cancelled (or completes) and the START layout is restored.
. "$(dirname "$0")/../../lib.sh"
need_docker
RATES=("${@:-1048576 2097152}"); [ $# -eq 0 ] && RATES=(1048576 2097152)
DUR="${DUR:-240}"
OUT="$LAB/experiment-all/k421/throttle-ab-${IMG#apache/kafka:}.txt"
CFG() { K kafka-configs.sh --bootstrap-server kafka1:9092 "$@" 2>/dev/null; }
rate_of() { CFG --entity-type brokers --entity-name "$1" --describe | /usr/bin/grep -oE "$2\.replication\.throttled\.rate=[0-9]+" | head -1 | cut -d= -f2; }
size_on() {  # size_on <broker>: MB of hot-0 (not future) on that broker, 0 if absent
  K kafka-log-dirs.sh --bootstrap-server kafka1:9092 --describe --broker-list "$1" --topic-list hot 2>/dev/null | tail -1 | python3 -c '
import json,sys
d=json.load(sys.stdin); s=0
for b in d["brokers"]:
    for ld in b["logDirs"]:
        for p in ld["partitions"]:
            if p["partition"]=="hot-0" and not p.get("isFuture"): s=max(s,p["size"])
print(round(s/1048576,1))'
}
in_progress() { K kafka-reassign-partitions.sh --bootstrap-server kafka1:9092 --list 2>/dev/null | /usr/bin/grep -q '^hot-0:'; }

# What we will overwrite, to put back exactly.
# bash 3.2 (macOS): no associative arrays -- S_<broker>_<side>
for b in 1 2 3; do for s in leader follower; do eval "S_${b}_${s}='$(rate_of $b $s)'"; done; done
restore_rates() {
  for b in 1 2 3; do
    local add="" del=""
    for s in leader follower; do
      eval "v=\${S_${b}_${s}}"; if [ -n "$v" ]; then add+="${add:+,}$s.replication.throttled.rate=$v"; else del+="${del:+,}$s.replication.throttled.rate"; fi
    done
    [ -n "$add" ] && CFG --alter --entity-type brokers --entity-name $b --add-config "$add" >/dev/null
    [ -n "$del" ] && { CFG --alter --entity-type brokers --entity-name $b --delete-config "$del" >/dev/null || true; }
  done
}
trap 'restore_rates' EXIT

{
echo "### throttle A/B on $IMG, $(date '+%F %T'): hot-0 [1,2] -> [1,3], CC's lists; saved rates: $(for b in 1 2 3; do for s in leader follower; do eval "v=\${S_${b}_${s}}"; printf 'b%s.%s=%s ' $b $s "${v:-none}"; done; done)"
[ "$(K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic hot 2>/dev/null | /usr/bin/grep -E 'Partition: 0\b' | /usr/bin/grep -oE 'Replicas: [0-9,]+')" = "Replicas: 1,2" ] \
  || { echo "FATAL: hot-0 is not at [1,2] (START)"; exit 1; }
for T in "${RATES[@]}"; do
  echo "--- rate $T B/s"
  for b in 1 2 3; do CFG --alter --entity-type brokers --entity-name $b --add-config "leader.replication.throttled.rate=$T,follower.replication.throttled.rate=$T" >/dev/null; done
  CFG --alter --entity-type topics --entity-name hot --add-config "leader.replication.throttled.replicas=[0:1,0:2,0:3],follower.replication.throttled.replicas=0:3" >/dev/null
  echo '{"version":1,"partitions":[{"topic":"hot","partition":0,"replicas":[1,3]}]}' > "$LAB/reassign/k421-ab.json"
  docker compose cp "$LAB/reassign/k421-ab.json" kafka1:/tmp/k421-ab.json >/dev/null 2>&1
  K kafka-reassign-partitions.sh --bootstrap-server kafka1:9092 --reassignment-json-file /tmp/k421-ab.json --execute >/dev/null
  t0=$(date +%s); done_at=""
  while :; do
    t=$(( $(date +%s) - t0 ))
    if ! in_progress; then done_at=$t; echo "  t=${t}s  COMPLETE (leader $(size_on 1) MB, new replica $(size_on 3) MB)"; break; fi
    echo "  t=${t}s  new replica on b3: $(size_on 3) MB   leader b1: $(size_on 1) MB   isr: $(K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic hot 2>/dev/null | /usr/bin/grep -E 'Partition: 0\b' | /usr/bin/grep -oE 'Isr: [0-9,]+')"
    [ "$t" -ge "$DUR" ] && break
    sleep 20
  done
  if [ -z "$done_at" ]; then
    echo "  NOT complete after ${DUR}s -> cancel"
    K kafka-reassign-partitions.sh --bootstrap-server kafka1:9092 --reassignment-json-file /tmp/k421-ab.json --cancel >/dev/null 2>&1 || true
  fi
  CFG --alter --entity-type topics --entity-name hot --delete-config "leader.replication.throttled.replicas,follower.replication.throttled.replicas" >/dev/null || true  # --cancel removes them itself
  restore_rates
  for _ in $(seq 1 30); do in_progress || break; sleep 2; done
  # back to [1,2] for the next rate (a completed move is reverted here)
  ./topics.sh --no-prefill >/dev/null 2>&1; ./elect.sh >/dev/null 2>&1
  echo "  restored: $(K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic hot 2>/dev/null | /usr/bin/grep -E 'Partition: 0\b' | /usr/bin/grep -oE 'Replicas: [0-9,]+')"
done
echo "### end $(date +%T); broker rates now: $(for b in 1 2 3; do printf 'b%s L=%s F=%s  ' $b "$(rate_of $b leader)" "$(rate_of $b follower)"; done)"
} 2>&1 | tee -a "$OUT"
