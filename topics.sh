#!/usr/bin/env bash
# Create the four test topics, pin every replica to its intended log dir, then
# pre-fill until each partition reaches its retention cap.
#
#   ./topics.sh              create + pin + verify + pre-fill  (~15-20 min)
#   ./topics.sh --no-prefill create + pin + verify only        (~1-2 min)
#
# All of the topology comes from plan/placement.py -- edit that to change the
# scenario.
. "$(dirname "$0")/lib.sh"
need_docker
require_profile_built

PREFILL=1
[ "${1:-}" = "--no-prefill" ] && PREFILL=0


# ---------------------------------------------------------------- create
hr; echo "creating topics"
while read -r topic parts retention assignment; do
  # retention.bytes is enforced by deleting whole SEGMENTS, so a replica settles
  # up to one segment above its cap. Keep segments at 1/8 of the cap (floor 8 MB):
  # the previous fixed 64 MB let a 100 MB topic hold 164 MB, which destroyed the
  # size ratios the stacked profile depends on. Note a per-topic segment.bytes is
  # a DYNAMIC_TOPIC_CONFIG and overrides log.segment.bytes in server.properties.
  seg=$(( retention / 8 )); [ "$seg" -lt 8388608 ] && seg=8388608
  K kafka-topics.sh --bootstrap-server kafka1:9092 --create --if-not-exists \
    --topic "$topic" --replica-assignment "$assignment" \
    --config segment.bytes="$seg" \
    --config retention.bytes="$retention" \
    --config retention.ms=-1 \
    --config cleanup.policy=delete \
    --config compression.type=uncompressed 2>&1 | grep -vE '^(WARNING|$)' || true
  echo "  $topic: $parts partitions, retention.bytes=$retention, segment.bytes=$seg, assignment=$assignment"
done < <(python3 plan/placement.py topics)

# --------------------------------------------------------------- pin dirs
# Kafka picks a log dir by partition count, which would scatter the hot leaders
# and destroy the hotspot. The replica sets are already right, so this
# reassignment only issues alterReplicaLogDirs. Run BEFORE any real data exists.
#
# Kafka 3.7.2 caveat: with many alterReplicaLogDirs in flight, the KRaft JBOD
# promotion path throws
#   NullPointerException at ReplicaAlterLogDirsThread.updateReassignmentState
#   (ReplicaAlterLogDirsThread.scala:119), from maybePromoteFutureReplica
# and the future replica is never promoted -- the move stays pending forever and
# re-issuing it does nothing. A broker restart finishes the pending moves on
# startup, so that is the recovery here.
hr; echo "pinning replicas to log dirs"
python3 plan/placement.py reassign > reassign/placement.json
docker compose cp reassign/placement.json kafka1:/tmp/placement.json >/dev/null

pinned=0
for attempt in 1 2 3; do
  K kafka-reassign-partitions.sh --bootstrap-server kafka1:9092 \
    --reassignment-json-file /tmp/placement.json --execute 2>&1 \
    | grep -E 'Successfully started log directory moves|Error|Exception' | tail -1 || true

  printf '  attempt %s: waiting for moves to settle ' "$attempt"
  for i in $(seq 1 15); do
    if check_placement; then pinned=1; break; fi
    printf .
    sleep 2
  done
  [ "$pinned" = "1" ] && { echo " ok"; break; }

  echo " still pending"
  python3 - <<'PY'
import json
d = json.load(open('reassign/logdirs.json'))
for b in d['brokers']:
    for ld in b['logDirs']:
        f = [p['partition'] for p in ld['partitions'] if p.get('isFuture')]
        if f:
            print(f"    pending future replicas on broker {b['broker']} {ld['logDir']}: {', '.join(sorted(f))}")
PY
  echo "  restarting brokers to complete the pending log-dir moves (Kafka 3.7.2 JBOD bug)"
  docker compose restart kafka1 kafka2 kafka3 >/dev/null 2>&1
  wait_for_brokers || exit 1
  if check_placement; then pinned=1; echo "  ok after restart"; break; fi
done

hr
python3 plan/placement.py verify reassign/logdirs.json || {
  echo
  echo "FATAL: replicas are not on their intended log dirs after 3 attempts."
  echo "       Compare reassign/logdirs.json with: python3 plan/placement.py expect"
  exit 1
}

# ------------------------------------------------------------- leadership
# A restart above (or any broker restart) fails leadership over to the other
# replica, which would move the hot leaders off broker 1 and flatten the
# hotspot, since a follower contributes NW_IN but no NW_OUT.
hr; echo "restoring preferred leadership"
./elect.sh

if [ "$PREFILL" = "0" ]; then
  hr; echo "skipped pre-fill (--no-prefill). Run ./topics.sh to fill, or ./load.sh"
  exit 0
fi

# ------------------------------------------------------------- pre-fill
# Sequential, so the laptop stays usable and virtiofs is not saturated. Each
# topic is overshot ~15% past its cap and retention trims it back.
hr; echo "pre-filling (sequential; this is the slow part)"
while read -r topic records throughput; do
  [ "$records" = "0" ] && { echo "  $topic: intentionally left empty"; continue; }
  echo "  $topic: $records records x ${RECORD_SIZE}B at ${PREFILL_THROUGHPUT} rec/s"
  K kafka-producer-perf-test.sh --topic "$topic" --num-records "$records" \
    --record-size "$RECORD_SIZE" --throughput "$PREFILL_THROUGHPUT" \
    --producer-props bootstrap.servers=kafka1:9092 acks=1 linger.ms=50 \
      compression.type=none batch.size=262144 2>&1 | tail -1
done < <(python3 plan/placement.py prefill)

hr; echo "restoring preferred leadership (pre-fill can trigger failovers)"
./elect.sh

hr; echo "waiting for retention to trim to the target sizes"
sleep 20
check_placement && echo "placement still correct after pre-fill" \
  || python3 plan/placement.py verify reassign/logdirs.json || true
hr
du -sh b1 b2 b3
hr; echo "topics.sh done. Next: ./load.sh, then ./start-cc.sh"
