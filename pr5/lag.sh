#!/usr/bin/env bash
# Make broker 2 a LAGGING (online, out-of-ISR) follower of lab-pr5-lag-<side>, and keep it lagging.
#
#   ./pr5/lag.sh base|pr     set it up for that side's copy of the topic
#   ./pr5/lag.sh off         remove the quota (./pr25/throttles.py clean), let it catch up, elect
#
# Order matters:
#   1. the 0 replication quota is written FIRST -- a broker-config write is routed to that broker,
#      so it cannot be written while kafka2 is paused. leader/follower.replication.throttled.rate=0
#      on brokers 1-3 and throttled.replicas='*' on this topic only: a quota of 0 is a hard stop
#      for a replica not in ISR (HARNESS, measured), and in-sync replicas are exempt, so nothing
#      else on the cluster is slowed.
#   2. a producer writes ~60 MB to the topic over ~60 s;
#   3. 10 s in, kafka2 is PAUSED for 20 s -- longer than broker.session.timeout.ms (9 s), so it is
#      fenced and dropped from every ISR -- then unpaused;
#   4. every other partition catches up unthrottled; this topic's broker-2 replicas cannot.
# INTRUSIVE: kafka2 is paused for 20 s (RF2 partitions with a replica on 2 run on one replica).
. "$(dirname "$0")/../lib.sh"
SIDE="${1:?usage: pr5/lag.sh base|pr|off}"
if [ "$SIDE" = off ]; then
  python3 pr25/throttles.py clean | sed 's/^/  /'
  for i in $(seq 1 60); do
    [ -z "$(K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --under-replicated-partitions 2>/dev/null)" ] && break; sleep 5
  done
  ./elect.sh >/dev/null 2>&1 || true
  echo "  quota removed; under-replicated: $(K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --under-replicated-partitions 2>/dev/null | grep -c Partition: || true)"
  exit 0
fi
T="lab-pr5-lag-$SIDE"
[ "$(python3 pr25/throttles.py --json | python3 -c 'import json,sys; d=json.load(sys.stdin); print(len(d["brokers"])+len(d["topics"]))')" = 0 ] \
  || { echo "  FATAL: throttles already set: $(python3 pr25/throttles.py)"; exit 1; }
echo "  1. 0 quota on brokers 1-3, '*' on $T"
K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type topics --entity-name "$T" \
  --add-config 'leader.replication.throttled.replicas=*,follower.replication.throttled.replicas=*' >/dev/null
for b in 1 2 3; do K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type brokers --entity-name $b \
  --add-config leader.replication.throttled.rate=0,follower.replication.throttled.rate=0 >/dev/null; done
python3 pr25/throttles.py | sed 's/^/     /'
echo "  2. producer: ~60 MB into $T over ~60 s"
docker compose exec -T -d kafka1 /opt/kafka/bin/kafka-producer-perf-test.sh --topic "$T" --num-records 6000 \
  --record-size 10240 --throughput 100 --producer-props bootstrap.servers=kafka1:9092,kafka3:9092 acks=1
sleep 10
echo "  3. INTRUSIVE: pausing kafka2 for 20 s"
docker pause cclab-kafka2 >/dev/null; sleep 20; docker unpause cclab-kafka2 >/dev/null
wait_for_brokers >/dev/null || exit 1
echo "  4. waiting until the only under-replicated partitions are $T's"
for i in $(seq 1 60); do
  urp=$(K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --under-replicated-partitions 2>/dev/null | grep -oE 'Topic: \S+' | sort -u | awk '{print $2}' | tr '\n' ' ' || true)
  [ "$(echo $urp)" = "$T" ] && break; sleep 5
done
echo "     under-replicated topics: [$urp]"
sleep 50   # let the producer finish, so the lag stops growing
K kafka-log-dirs.sh --bootstrap-server kafka1:9092 --describe --topic-list "$T" 2>/dev/null | tail -1 | python3 -c 'import json,sys
d=json.load(sys.stdin); s={}
for b in d["brokers"]:
  for l in b["logDirs"]:
    for p in l["partitions"]: s.setdefault(p["partition"],{})[b["broker"]]=p["size"]/1048576
for tp,v in sorted(s.items()): print("     %s sizes %s  broker-2 lag %.0f MB" % (tp, {k: round(x) for k,x in sorted(v.items())}, max(v.values())-v.get(2,0)))'
./elect.sh >/dev/null 2>&1 || true
K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic "$T" 2>/dev/null | grep Partition: | awk '{print "     "$0}'
