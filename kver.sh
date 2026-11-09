#!/usr/bin/env bash
# Which Kafka the lab runs. Each version has its own data set -- b1-b3, .env (CLUSTER_ID, PROFILE, KAFKA_IMAGE),
# the profile / failed-disk stamps and the reporter jar its brokers load -- and the versions not running wait,
# untouched, in kdata/<version>/. Switching never deletes anything: it parks one set and brings the other back.
#
#   ./kver.sh          which version runs, which are parked
#   ./kver.sh 4.2.1    switch the lab to Kafka 4.2.1 (first time: builds its START layout, ~20 min)
#   ./kver.sh 3.7.2    back to the original lab
#   ./kver.sh 3.7.2-fresh   a second, separate data set of the same version (<version>-<tag>; first time: builds it)
#
# A first build loads the reporter jar of REPORTER_REPO (default $BUILDS_DIR/cc-ea-lab, experiment-all).
# Cruise Control is stopped by the switch; start the cell you want afterwards (e.g. ./pr2/cc.sh fix).
. "$(dirname "$0")/lib.sh"

SET=(b1 b2 b3 .env .built-profile .failed-disks libs/cruise-control-metrics-reporter.jar)
cur=$KSET
want=${1:-}
wantv=${want%%-*}   # the Kafka version of the wanted set

if [ -z "$want" ]; then
  echo "running: $cur ($(docker ps --filter name=cclab-kafka --format '{{.Image}}' | sort -u | tr '\n' ' '))"
  for d in kdata/*/; do [ -d "$d" ] && echo "parked:  $(basename "$d") ($(du -sh "$d" | cut -f1))"; done
  echo "switch:  ./kver.sh <version>   e.g. ./kver.sh 4.2.1"
  exit 0
fi
[ "$want" = "$cur" ] && { echo "the lab already runs $cur"; exit 0; }
need_docker

# Never park a cluster under a running execution: the CC that owns it would lose its brokers mid-move.
st=$(curl -sS -m 5 "$CC/state?substates=executor&json=true" 2>/dev/null || true)
if [ -n "$st" ] && ! echo "$st" | /usr/bin/grep -q NO_TASK_IN_PROGRESS; then
  echo "FATAL: an execution is running on :9090 -- stop it first ($(echo "$st" | cut -c1-120))"; exit 1
fi

hr; echo "parking the $cur data set in kdata/$cur/"
./stop.sh >/dev/null
mkdir -p "kdata/$cur/libs"
for f in "${SET[@]}"; do [ -e "$f" ] && mv "$f" "kdata/$cur/$f"; done

wait_brokers() {
  echo -n "waiting for 3 brokers "
  for _ in $(seq 1 90); do
    n=$(K kafka-broker-api-versions.sh --bootstrap-server kafka1:9092 2>/dev/null | /usr/bin/grep -c '(id: ' || true)
    [ "${n:-0}" -ge 3 ] && { echo " ok"; return 0; }
    printf .; sleep 2
  done
  echo; echo "FATAL: the brokers did not come up"; docker compose logs --tail=40; exit 1
}
light_load() {
  # Producers only (2026-11-06: the consumers made the laptop slow).
  ./load.sh >/dev/null
  docker ps -a --filter name=cclab-cons- -q | xargs -r docker rm -f >/dev/null
}

if [ -d "kdata/$want" ]; then
  hr; echo "bringing back the $want data set"
  for f in "${SET[@]}"; do [ -e "kdata/$want/$f" ] && mv "kdata/$want/$f" "$f"; done
  rm -rf "kdata/$want"
  . ./.env
  # Docker Desktop's file sharing can serve the OLD directory for a while after the renames (2026-11-08: kafka1 read
  # 3.7.2's meta.properties and refused to start). Start only once a throwaway container sees this set's cluster id everywhere.
  echo -n "waiting for the bind mounts to show cluster $CLUSTER_ID "
  for i in $(seq 1 30); do
    seen=$(for b in b1 b2 b3; do docker run --rm -v "$LAB/$b:/x:ro" "$IMG" sh -c 'cat /x/*/meta.properties' 2>/dev/null; done \
      | /usr/bin/grep '^cluster.id=' | sort -u)
    [ "$seen" = "cluster.id=$CLUSTER_ID" ] && { echo " ok"; break; }
    printf .; sleep 2
  done
  [ "$seen" = "cluster.id=$CLUSTER_ID" ] || { echo; echo "FATAL: the mounts still show: $seen"; exit 1; }
  docker compose up -d
  wait_brokers
  light_load
  ./elect.sh | tail -2
else
  hr; echo "first run of $want: building a fresh Kafka $wantv cluster (profile $PROFILE)"
  docker image inspect "apache/kafka:$wantv" >/dev/null 2>&1 || docker pull "apache/kafka:$wantv"
  printf 'KAFKA_IMAGE=apache/kafka:%s\nPROFILE=%s\n' "$wantv" "$PROFILE" > .env
  [ "$want" != "$wantv" ] && echo "KAFKA_SET=$want" >> .env
  REPO_PR="${REPORTER_REPO:-$BUILDS_DIR/cc-ea-lab}" ./setup.sh
  ./topics.sh
  # __consumer_offsets: the 3.7.2 lab has it from its consumer days, and the drivers count it (23 partitions = 18 + 2
  # __CruiseControlMetrics + 3). The light load has no consumer, so one short group creates it.
  K kafka-console-consumer.sh --bootstrap-server kafka1:9092 --topic idle --group lab-offsets-init --timeout-ms 15000 \
    >/dev/null 2>&1 || true
  light_load
  ./elect.sh | tail -2
fi
hr
echo "the lab runs $want ($(docker ps --filter name=cclab-kafka --format '{{.Image}}' | sort -u | tr '\n' ' ')); Cruise Control is stopped"
