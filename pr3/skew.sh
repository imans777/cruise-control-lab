#!/usr/bin/env bash
# Give a NORMAL (non-disk) rebalance something to do.
#
#   ./pr3/skew.sh            skew replicas across brokers
#   ./pr3/skew.sh --show     just print the per-broker replica counts
#   (to undo: ./topics.sh --no-prefill  -- it re-pins every replica to the designed
#    broker AND log dir, which is exactly the pre-skew state)
#
# Why this is needed. The `stacked` profile is balanced ACROSS brokers by construction
# -- `big` is RF=3 with one replica on every broker, `hot` is 18 replicas over 3
# brokers, `idle` is 12 over 3 -- so every inter-broker goal is already satisfied and
# `rebalance` (without rebalance_disk) answers NO-ACTION with zero proposals. That is
# a useless control case for "is the non-disk path still intact?": an empty proposal
# list cannot show that inter-broker proposals carry no log dirs.
#
# So move a few FOLLOWERS onto broker 1. The `idle` replicas are 0 bytes, so the first
# two moves are instant and already break ReplicaDistributionGoal's count balance; the
# two `hot` followers add ~120 MB and real NW_IN, which also tilts the network goals.
# Only partitions whose replicas live on brokers 2 and 3 are touched, so no partition
# ends up with two replicas on one broker, and rack-awareness still holds (one broker
# per rack, see config/bN/server.properties).
. "$(dirname "$0")/../lib.sh"
require_profile_built
need_docker

counts() {
  K kafka-log-dirs.sh --bootstrap-server kafka1:9092 --describe 2>/dev/null | tail -1 \
    > reassign/logdirs.json
  python3 - reassign/logdirs.json <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
for b in sorted(d["brokers"], key=lambda x: x["broker"]):
    n = sum(1 for ld in b["logDirs"] for p in ld["partitions"] if not p.get("isFuture"))
    lab = sum(1 for ld in b["logDirs"] for p in ld["partitions"]
              if not p.get("isFuture") and not p["partition"].startswith("__"))
    print(f"  broker {b['broker']}: {n:3d} replicas ({lab} of them lab topics)")
PY
}

hr; echo "replica counts per broker BEFORE"; counts

if [ "${1:-}" = "--show" ]; then exit 0; fi

# leader FIRST in each list, so preferred leadership does not move -- only the
# follower is relocated onto broker 1.
cat > reassign/skew.json <<'JSON'
{"version":1,"partitions":[
 {"topic":"idle","partition":2,"replicas":[2,1],"log_dirs":["any","any"]},
 {"topic":"idle","partition":5,"replicas":[3,1],"log_dirs":["any","any"]},
 {"topic":"hot","partition":1,"replicas":[2,1],"log_dirs":["any","any"]},
 {"topic":"hot","partition":7,"replicas":[2,1],"log_dirs":["any","any"]}
]}
JSON
docker compose cp reassign/skew.json kafka1:/tmp/skew.json >/dev/null
hr; echo "moving idle-2, idle-5, hot-1, hot-7 followers onto broker 1"
K kafka-reassign-partitions.sh --bootstrap-server kafka1:9092 \
  --reassignment-json-file /tmp/skew.json --execute 2>&1 | tail -3

printf '  waiting for the reassignment to complete '
for _ in $(seq 1 60); do
  if K kafka-reassign-partitions.sh --bootstrap-server kafka1:9092 \
       --reassignment-json-file /tmp/skew.json --verify 2>/dev/null \
       | grep -q 'Reassignment of partition .* is still in progress'; then
    printf .; sleep 5
  else
    echo " done"; break
  fi
done

./elect.sh >/dev/null 2>&1 || true
hr; echo "replica counts per broker AFTER"; counts
hr
echo "now a non-disk rebalance has work to do:"
echo "  BUILD=pr ./pr3/run.sh nondisk pr-skew"
echo "undo with: ./topics.sh --no-prefill"
