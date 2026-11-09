#!/usr/bin/env bash
# Steady-state load: one producer per non-empty topic, plus N consumer groups
# per topic. Consumer groups are what put NW_OUT on the hot leaders' disk.
#
# Knobs (via env or .env): RATE_SCALE divides every produce rate.
. "$(dirname "$0")/lib.sh"

# Resource ceiling for the load generators, added by ./limits.sh. Capping memory
# also shrinks each JVM's default heap (it sizes from what the container can see).
LOAD_LIMITS="${LOAD_LIMITS:---cpus 0.3 --memory 350m}"
need_docker
require_profile_built

./stop-load.sh >/dev/null 2>&1 || true

hr; echo "starting producers (record size ${RECORD_SIZE}B, RATE_SCALE=$RATE_SCALE)"
while read -r topic records throughput; do
  [ "$throughput" = "0" ] && { echo "  $topic: no producer (stays empty)"; continue; }
  rate=$(( throughput / RATE_SCALE ))
  [ "$rate" -lt 1 ] && rate=1
  docker run -d $LOAD_LIMITS --name "cclab-prod-$topic" --network "$NET" \
    --log-opt max-size=10m --log-opt max-file=2 "$IMG" \
    /opt/kafka/bin/kafka-producer-perf-test.sh \
      --topic "$topic" --num-records 1000000000 \
      --record-size "$RECORD_SIZE" --throughput "$rate" \
      --producer-props bootstrap.servers="$BS_INT" acks=1 linger.ms=100 \
        compression.type=none batch.size=262144 >/dev/null
  echo "  $topic: $rate rec/s  (~$(( rate * RECORD_SIZE / 1024 )) KB/s)"
done < <(python3 plan/placement.py prefill)

hr; echo "starting consumer groups"
# Each group reads from the tail. A group replaying from earliest would read
# gigabytes off disk and badly distort NW_OUT.
python3 - <<'PY' > /tmp/cclab-groups
import sys
sys.path.insert(0, 'plan')
from placement import TOPICS
for t, v in TOPICS.items():
    for g in range(v["groups"]):
        print(f"{t} {g}")
PY
if [ ! -s /tmp/cclab-groups ]; then
  echo "  none configured"
else
  while read -r topic g; do
    docker run -d $LOAD_LIMITS --name "cclab-cons-$topic-$g" --network "$NET" \
      --log-opt max-size=10m --log-opt max-file=2 "$IMG" sh -c \
      "/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server $BS_INT \
         --topic $topic --group lab-$topic-$g \
         --consumer-property auto.offset.reset=latest \
         --property print.value=false --property print.key=false >/dev/null 2>&1" >/dev/null
    echo "  $topic group lab-$topic-$g"
  done < /tmp/cclab-groups
fi

hr
docker ps --filter name=cclab- --format '{{.Names}}\t{{.Status}}'
hr
echo "load running. Next: ./start-cc.sh, then wait ~2-3 min and run ./diskio.sh"
