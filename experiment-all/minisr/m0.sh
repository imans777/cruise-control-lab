#!/usr/bin/env bash
# M0 -- min.insync.replicas=2 at the Kafka level, no Cruise Control. Run once per Kafka version (./kver.sh), compare the outputs.
#
#   a. where min ISR can be set (topic / cluster default / per broker) and what a topic's describeConfigs returns -- that is
#      exactly what Cruise Control reads (TopicMinIsrCache, kafka_cluster_state)
#   b. a follower drops out of an RF 2 / minISR 2 partition (its broker paused 45 s): does the high watermark keep moving for an
#      acks=1 producer? (KIP-966 / ELR: it should stop on 4.x.) What does acks=all get?
#   c. RF below min ISR: an RF 1 topic with min ISR 2, and an RF 2 -> 1 decrease (what #5 does): is new data readable?
#
# Scratch topics lab-m0-*, deleted at the end; every config it sets is removed again. Output: m0-<data set>.txt next to it.
cd "$(dirname "$0")/../.." && . ./lib.sh
set -u +e   # every step runs: a refused config is a result, not an abort
set +o pipefail
OUT="$LAB/experiment-all/minisr/m0-$KSET.txt"
exec > >(tee "$OUT") 2>&1

cleanup() {
  docker unpause cclab-kafka3 >/dev/null 2>&1 || true
  docker rm -f cclab-m0-prod >/dev/null 2>&1 || true
}
trap cleanup EXIT

say() { echo "$(date +%T) $*"; }
topic_line() { K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic "$1" 2>/dev/null | /usr/bin/grep -E 'Partition: ' | sed 's/^[[:space:]]*//; s/[[:space:]]\+/ /g'; }
hwm() { K kafka-get-offsets.sh --bootstrap-server kafka1:9092 --topic "$1" --time -1 2>/dev/null | awk -F: '{print $3}'; }
cfg_minisr() {  # the min.insync.replicas a topic's describeConfigs returns, with its source
  K kafka-configs.sh --bootstrap-server kafka1:9092 --entity-type topics --entity-name "$1" --describe --all 2>/dev/null \
    | /usr/bin/grep -E '^\s*min.insync.replicas=' | sed 's/^[[:space:]]*//' | cut -c1-160
}
produce() {  # produce <topic> <records> <acks> -- a burst at 100 rec/s, prints the summary / errors
  docker run --rm --network "$NET" "$IMG" /opt/kafka/bin/kafka-producer-perf-test.sh --topic "$1" --num-records "$2" \
    --record-size 200 --throughput 100 --producer-props bootstrap.servers="$BS_INT" acks="$3" linger.ms=20 \
    request.timeout.ms=5000 delivery.timeout.ms=12000 2>&1 | /usr/bin/grep -E 'records sent|Exception|ERROR|NOT_ENOUGH|NotEnough' \
    | sort | uniq -c | sed 's/^/      /' | cut -c1-200 | tail -4
}
mk() { K kafka-topics.sh --bootstrap-server kafka1:9092 --create --topic "$1" --replica-assignment "$2" --config min.insync.replicas="$3" 2>&1 | sed 's/^/    /' | tail -2; }
del() { K kafka-topics.sh --bootstrap-server kafka1:9092 --delete --if-exists --topic "$1" >/dev/null 2>&1 || true; }

hr; say "M0 on $KSET ($IMG)"
K kafka-features.sh --bootstrap-server kafka1:9092 describe 2>/dev/null | /usr/bin/grep -E 'eligible|metadata.version' | tr '\t' ' ' | sed 's/^/  /'
for t in lab-m0-hw lab-m0-rf1 lab-m0-dec; do del "$t"; done; sleep 3

hr; say "a. where min ISR can be set, and what a topic's describeConfigs returns (= what Cruise Control reads)"
echo "  hot, as configured (server.properties: min.insync.replicas=1):"; echo "    $(cfg_minisr hot)"
echo "  per-broker dynamic value on broker 1:"
K kafka-configs.sh --bootstrap-server kafka1:9092 --entity-type brokers --entity-name 1 --alter --add-config min.insync.replicas=2 2>&1 | sed 's/^/    /' | cut -c1-220 | tail -2
echo "    hot now: $(cfg_minisr hot)"
K kafka-configs.sh --bootstrap-server kafka1:9092 --entity-type brokers --entity-name 1 --alter --delete-config min.insync.replicas >/dev/null 2>&1 || true
# ELR (4.x) keeps a cluster-level value and refuses to remove it: put back what was there, delete only if there was nothing.
CL0=$(K kafka-configs.sh --bootstrap-server kafka1:9092 --entity-type brokers --entity-default --describe 2>/dev/null \
  | /usr/bin/grep -oE '^\s*min.insync.replicas=[0-9]+' | tr -d ' ' | cut -d= -f2)
restore_cluster_minisr() {
  if [ -n "$CL0" ]; then
    K kafka-configs.sh --bootstrap-server kafka1:9092 --entity-type brokers --entity-default --alter --add-config min.insync.replicas="$CL0" >/dev/null 2>&1
  else
    K kafka-configs.sh --bootstrap-server kafka1:9092 --entity-type brokers --entity-default --alter --delete-config min.insync.replicas 2>&1 \
      | /usr/bin/grep -E 'Caused' | sed 's/^/    delete: /' | cut -c1-200
  fi
}
echo "  cluster-wide default (--entity-default; before: ${CL0:-none}):"
K kafka-configs.sh --bootstrap-server kafka1:9092 --entity-type brokers --entity-default --alter --add-config min.insync.replicas=2 2>&1 | sed 's/^/    /' | cut -c1-220 | tail -2
sleep 3; echo "    hot now: $(cfg_minisr hot)"
echo "    removing it (ELR refuses):"
K kafka-configs.sh --bootstrap-server kafka1:9092 --entity-type brokers --entity-default --alter --delete-config min.insync.replicas 2>&1 \
  | /usr/bin/grep -E 'Caused|Completed' | sed 's/^/      /' | cut -c1-200
restore_cluster_minisr
sleep 3; echo "    put back (${CL0:-none}), hot: $(cfg_minisr hot)"

hr; say "b. RF 2 / minISR 2, leader 1, follower 3; follower's broker paused 45 s; acks=1 producer at 100 rec/s"
mk lab-m0-hw 1:3 2; sleep 5
echo "  topic: $(cfg_minisr lab-m0-hw)"
docker run -d --name cclab-m0-prod --network "$NET" "$IMG" /opt/kafka/bin/kafka-producer-perf-test.sh --topic lab-m0-hw \
  --num-records 1000000000 --record-size 200 --throughput 100 --producer-props bootstrap.servers="$BS_INT" acks=1 linger.ms=20 >/dev/null
sleep 15
sample() { printf '  %s %-7s HWM %-6s | %s\n' "$(date +%T)" "$1" "$(hwm lab-m0-hw)" "$(topic_line lab-m0-hw | sed 's/Topic: lab-m0-hw //; s/Partition: 0 //')"; }
for _ in 1 2; do sample before; sleep 5; done
docker pause cclab-kafka3 >/dev/null; say "  kafka3 paused"
for _ in $(seq 1 8); do sleep 5; sample paused; done
echo "  acks=all burst while paused (50 records):"; produce lab-m0-hw 50 all
docker unpause cclab-kafka3 >/dev/null; say "  kafka3 back"
for _ in $(seq 1 8); do sleep 5; sample back; done
echo "  producer (acks=1) over the whole run:"; docker logs cclab-m0-prod 2>&1 | /usr/bin/grep -cE 'Exception|ERROR' | sed 's/^/    error lines: /'
docker logs --tail 1 cclab-m0-prod 2>&1 | sed 's/^/    last: /' | cut -c1-160
docker rm -f cclab-m0-prod >/dev/null

hr; say "c1. RF 1 with min ISR 2"
mk lab-m0-rf1 1 2; sleep 5
echo "  $(topic_line lab-m0-rf1)"
echo "  acks=1, 200 records:"; produce lab-m0-rf1 200 1
echo "  HWM: $(hwm lab-m0-rf1)   (200 = readable)"
echo "  acks=all, 20 records:"; produce lab-m0-rf1 20 all

hr; say "c2. RF 2 -> 1 decrease of an RF 2 / min ISR 2 topic (what an RF change to 1 does)"
mk lab-m0-dec 1:2 2; sleep 5
echo "  acks=1, 200 records:"; produce lab-m0-dec 200 1; echo "  HWM $(hwm lab-m0-dec)"
echo '{"version":1,"partitions":[{"topic":"lab-m0-dec","partition":0,"replicas":[1]}]}' \
  | docker compose exec -T kafka1 sh -c 'cat > /tmp/m0-dec.json && /opt/kafka/bin/kafka-reassign-partitions.sh --bootstrap-server kafka1:9092 --reassignment-json-file /tmp/m0-dec.json --execute' 2>&1 | tail -1 | sed 's/^/  /'
sleep 10; echo "  $(topic_line lab-m0-dec)"
echo "  acks=1, 200 more records:"; produce lab-m0-dec 200 1
echo "  HWM $(hwm lab-m0-dec)   (400 = readable)"

hr; say "cleanup"
for t in lab-m0-hw lab-m0-rf1 lab-m0-dec; do del "$t"; done
K kafka-configs.sh --bootstrap-server kafka1:9092 --entity-type brokers --entity-default --describe 2>/dev/null | sed 's/^/  cluster default configs: /' | cut -c1-200
say "M0 done -> $OUT"
