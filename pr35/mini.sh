#!/usr/bin/env bash
# PR #35's mini cluster (pr35/mini/compose.yml): 3 brokers x 3 log dirs, each dir its own 250 MB tmpfs.
#   ./pr35/mini.sh up       start it (idempotent) + the __CruiseControlMetrics topic
#   ./pr35/mini.sh down     stop and remove it (tmpfs data is gone; nothing of the main lab is touched)
#   ./pr35/mini.sh reset    down + up: an empty cluster, fresh filesystems
#   ./pr35/mini.sh status   per dir: tmpfs size/used/free (df) next to Kafka's replicas (= ./pr35/mini.py status)
set -euo pipefail
M="$(cd "$(dirname "$0")" && pwd)/mini"
. "$M/../../lib.sh"   # BUILDS_DIR, ensure_build
DC() { docker compose -p cclab35 -f "$M/compose.yml" "$@"; }
MK() { docker exec -i cclab35-kafka1 /opt/kafka/bin/"$@"; }
up() {
  # The brokers load PR #35's own metrics reporter: copied from its build the first time.
  if [ ! -f "$M/reporter.jar" ]; then
    ensure_build "$BUILDS_DIR/cc-pr35"
    cp "$(ls "$BUILDS_DIR"/cc-pr35/cruise-control-metrics-reporter/build/libs/cruise-control-metrics-reporter*.jar | head -1)" "$M/reporter.jar"
  fi
  DC up -d 2>&1 | grep -vE '^\s*$' | sed 's/^/  /' || true
  local i
  for i in $(seq 1 60); do
    [ "$(MK kafka-broker-api-versions.sh --bootstrap-server kafka1:9092 2>/dev/null | grep -c '^kafka[0-9]:9092')" = 3 ] && break
    sleep 2
  done
  echo "  brokers answering: $(MK kafka-broker-api-versions.sh --bootstrap-server kafka1:9092 2>/dev/null | grep -c '^kafka[0-9]:9092' || true)/3"
  if ! MK kafka-topics.sh --bootstrap-server kafka1:9092 --list 2>/dev/null | grep -qx __CruiseControlMetrics; then
    MK kafka-topics.sh --bootstrap-server kafka1:9092 --create --topic __CruiseControlMetrics --replica-assignment 1 \
      --config retention.ms=1800000 --config segment.bytes=1048576 >/dev/null
    echo "  created __CruiseControlMetrics (RF1, b1, 30 min retention)"
  fi
}
case "${1:-status}" in
  up) up ;;
  down) DC down 2>&1 | sed 's/^/  /' ;;
  reset) DC down 2>&1 | sed 's/^/  /'; up ;;
  status) python3 "$M/../mini.py" status ;;
  *) sed -n 2,7p "$0"; exit 1 ;;
esac
