#!/usr/bin/env bash
# Bring up the 3-broker, 3-log-dir KRaft cluster and prepare internal topics.
. "$(dirname "$0")/lib.sh"
need_docker

# If the data on disk belongs to a different scenario, stop the old containers
# and wipe before touching anything.
ensure_profile_clean

mkdir -p libs logs reassign
for b in b1 b2 b3; do
  mkdir -p "$b/meta"
  for d in $(disk_list); do mkdir -p "$b/$d"; done
done

# Free-space pre-flight. ./topics.sh writes ~30 GB on disk (see README > Footprint:
# du exceeds the logical size because retention.bytes is enforced at 64 MB segment
# granularity). Refuse early rather than wedge the brokers on a full volume.
need_gb="${NEED_FREE_GB:-$(python3 plan/placement.py footprint)}"
free_gb=$(free_gb "$LAB")
echo "free disk: ${free_gb} GB (want >= ${need_gb} for a full ./topics.sh run)"
if [ "$free_gb" -lt "$need_gb" ]; then
  echo "FATAL: not enough free space. ./disk.sh shows what is using it; ./disk.sh --prune reclaims logs."
  echo "       To build a smaller scenario, halve the size_mb values in plan/placement.py."
  echo "       To proceed anyway: NEED_FREE_GB=$free_gb ./setup.sh"
  exit 1
fi

# 1. One stable cluster id, reused across restarts. Changing it would invalidate
#    already-formatted log dirs.
if ! grep -q '^CLUSTER_ID=' .env 2>/dev/null; then
  CID=$(docker run --rm "$IMG" /opt/kafka/bin/kafka-storage.sh random-uuid | tr -d '\r\n')
  cat >> .env <<EOT
CLUSTER_ID=$CID
EOT
  echo "generated CLUSTER_ID=$CID"
fi
# Persist the profile next to CLUSTER_ID so later manual commands (./load.sh,
# ./diskio.sh, ./bench.sh) pick it up without an env var. lib.sh sources .env
# before defaulting PROFILE, so this wins over the default but not over an
# explicit PROFILE=... on the command line.
grep -q '^PROFILE=' .env 2>/dev/null \
  && sedi "s|^PROFILE=.*|PROFILE=$PROFILE|" .env \
  || echo "PROFILE=$PROFILE" >> .env
. ./.env
echo "using CLUSTER_ID=$CLUSTER_ID"

# 2b. Render the disk-count-dependent files from $NDISKS. These three MUST agree:
#     log.dirs (what the broker reports via describeLogDirs), the capacity file
#     (ClusterModel.createReplica throws "Missing disk information for disk ..."
#     on any mismatch), and placement.py's DISKS.
logdirs=$(for d in $(disk_list); do printf '/var/lib/kafka/%s,' "$d"; done | sed 's/,$//')
for b in 1 2 3; do
  sedi "s|^log.dirs=.*|log.dirs=$logdirs|" "config/b$b/server.properties"
done
python3 - "$NDISKS" <<'CAPEOF'
import json, sys
n = int(sys.argv[1])
p = "cc/capacity-jbod.json"
c = json.load(open(p))
# Every entry, not just [0]: the file lists broker -1 AND brokers 1-3 explicitly
# (LoadMonitor.clusterCapacity() never falls back to the -1 default), so rendering
# only the first one would leave the real brokers on a stale disk list.
for entry in c["brokerCapacities"]:
    entry["capacity"]["DISK"] = {f"/var/lib/kafka/d{i}": "10000" for i in range(1, n + 1)}
json.dump(c, open(p, "w"), indent=2)
print(f"  log.dirs and capacity-jbod.json rendered for {n} disks")
CAPEOF

# 2. The metrics reporter jar the brokers load. Both builds emit identical
#    reporter bytecode, so either checkout works.
ensure_build "$REPO_PR"
jar=$(ls -t "$REPO_PR"/cruise-control-metrics-reporter/build/libs/cruise-control-metrics-reporter*.jar 2>/dev/null | head -1)
[ -n "${jar:-}" ] || { echo "FATAL: no reporter jar. Run: (cd $REPO_PR && ./gradlew jar copyDependantLibs)"; exit 1; }
cp -f "$jar" libs/cruise-control-metrics-reporter.jar
echo "reporter jar: $jar"

# 3. Boot
CLUSTER_ID="$CLUSTER_ID" docker compose up -d

# 4. Wait for all three brokers to be reachable
echo -n "waiting for 3 brokers "
n=0
for i in $(seq 1 90); do
  n=$(docker compose exec -T kafka1 /opt/kafka/bin/kafka-broker-api-versions.sh \
        --bootstrap-server kafka1:9092 2>/dev/null | grep -c '(id: ' || true)
  [ "${n:-0}" -ge 3 ] && { echo " ok ($n)"; break; }
  printf .
  sleep 2
done
if [ "${n:-0}" -lt 3 ]; then
  echo; echo "FATAL: only $n broker(s) came up."; docker compose logs --tail=60; exit 1
fi

# 5. HARD ASSERT that JBOD took effect, i.e. /mnt/shared/config was honoured.
#    Without this the whole scenario silently degrades to single-disk brokers.
hr
dirs=$(K kafka-log-dirs.sh --bootstrap-server kafka1:9092 --describe 2>/dev/null | tail -1)
for d in $(disk_list); do
  c=$(printf '%s' "$dirs" | grep -o "/var/lib/kafka/$d\"" | wc -l | tr -d ' ')
  if [ "$c" != "3" ]; then
    echo "FATAL: expected /var/lib/kafka/$d on 3 brokers, saw $c."
    echo "       The image probably ignored /mnt/shared/config; fall back to KAFKA_* env vars."
    exit 1
  fi
done
echo "JBOD ok: $NDISKS log dirs ($(disk_list)) present on all 3 brokers"

# 6. __CruiseControlMetrics pinned to brokers 2 and 3 ONLY.
#    Both its writes and Cruise Control's reads of it would otherwise add I/O to
#    broker 1's disks: GoalUtils.diskIORate() sums every replica on a disk,
#    including ones excluded from movement.
hr
K kafka-topics.sh --bootstrap-server kafka1:9092 --create --if-not-exists \
  --topic __CruiseControlMetrics --replica-assignment 2:3,3:2 \
  --config retention.bytes=33554432 --config segment.bytes=8388608 \
  --config retention.ms=1800000 --config cleanup.policy=delete
K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic __CruiseControlMetrics
hr
mark_profile_built
echo "setup.sh done (profile '$PROFILE', $NDISKS log dirs). Next: ./topics.sh"
