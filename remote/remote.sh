#!/usr/bin/env bash
# Cruise Control (a lab build) against a REAL Kafka cluster you reach through `ssh -D <port>`, on http://localhost:9095
# (REST + the UI, if UI_DIST is set). The lab's :9090 and its cluster are not touched.
#
#   BOOTSTRAP_IP=<any broker's IP> ./remote.sh      menu        ... ./remote.sh N      run item N
#
# Settings (environment or local.env): BOOTSTRAP_IP (required), BOOTSTRAP_PORT (9092), SOCKS_PORT (11111),
# BUILD (the build to run, default $BUILDS_DIR/cc-ea-lab), UI_DIST (a built cruise-control-ui dist/, optional),
# NW_KBPS (NW_IN/NW_OUT capacity probe writes into capacity.json, KB/s). Cruise Control's own settings for that
# cluster go in remote.properties (created from remote.properties.example on the first start; gitignored).
#
# How it reaches the cluster: Kafka clients ignore Java's SOCKS settings and the brokers advertise raw IPs, so CC runs in
# a container (remote-cc) whose lo carries those IPs; Relay.java listens on each ip:port and pipes it through the ssh -D
# proxy (host.docker.internal:$SOCKS_PORT). Nothing runs on the remote side.
#
# Read-only by itself: Noop sample store, self-healing off, a state dir of its own. Rebalances still default to
# dryrun=true -- but a dryrun=false request WOULD move data on the real cluster.
. "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/../lib.sh"   # BUILDS_DIR, JAVA_HOME, ensure_build

HERE="$LAB/remote"
BOOTSTRAP_IP="${BOOTSTRAP_IP:-}"
BOOTSTRAP_PORT="${BOOTSTRAP_PORT:-9092}"
SOCKS_PORT="${SOCKS_PORT:-11111}"
CC_PORT=9095
BUILD="${BUILD:-$BUILDS_DIR/cc-ea-lab}"
UI_DIST="${UI_DIST:-}"
# NW_IN/NW_OUT capacity written to capacity.json by item 5, in KB/s. Not discoverable from Kafka: 1250000 = 10 Gbit/s.
NW_KBPS="${NW_KBPS:-1250000}"
NAME=remote-cc
IMAGE=apache/kafka:3.7.2
URL="http://localhost:$CC_PORT/kafkacruisecontrol"

menu() {
  cat <<EOF
Cruise Control against a real cluster (${BOOTSTRAP_IP:-BOOTSTRAP_IP not set}:$BOOTSTRAP_PORT via ssh -D $SOCKS_PORT), on :$CC_PORT

  1  start     (build $(git -C "$BUILD" rev-parse --short HEAD 2>/dev/null || echo "$(basename "$BUILD"), not built yet")${UI_DIST:+, UI at http://localhost:$CC_PORT/})
  2  status    (container, load windows, executor)
  3  log       (follow kafkacruisecontrol.log)
  4  stop
  5  probe     (brokers + log-dir sizes, read-only; rewrites capacity.json)
EOF
}

die() { echo "FATAL: $*" >&2; exit 1; }

targets() {
  [ -n "$BOOTSTRAP_IP" ] || die "set BOOTSTRAP_IP to any broker's IP (on the command line or in local.env)."
  nc -z 127.0.0.1 "$SOCKS_PORT" 2>/dev/null || die "nothing listens on 127.0.0.1:$SOCKS_PORT -- start your ssh -D $SOCKS_PORT first."
  python3 -I "$HERE/brokers.py" "$BOOTSTRAP_IP" "$BOOTSTRAP_PORT" "$SOCKS_PORT"
}

compile() {
  local cp; cp="$(ls "$BUILD"/cruise-control/build/dependant-libs/kafka-clients-*.jar | head -1)"
  if [ ! -f "$HERE/classes/Relay.class" ] || [ -n "$(find "$HERE/src" -newer "$HERE/classes/Relay.class")" ]; then
    mkdir -p "$HERE/classes"
    "${JAVA_HOME:+$JAVA_HOME/bin/}javac" --release 17 -cp "$cp" -d "$HERE/classes" "$HERE"/src/*.java
  fi
}

# Keep relay.log bounded across runs: one rotation at 50 MB.
rotate_relay_log() {
  local f="$HERE/logs/relay.log"
  [ -f "$f" ] && [ "$(wc -c < "$f")" -gt 52428800 ] && mv -f "$f" "$f.1"
  return 0
}

# docker run "${DOCKER_ARGS[@]}" with the broker IPs ($1) on lo and the relay up, then the shell command $2.
run_with_relay() {
  local setup="for t in $1; do ip addr add \${t%:*}/32 dev lo 2>/dev/null || true; done
java -cp /remote/classes Relay host.docker.internal:$SOCKS_PORT $1 >> /remote/logs/relay.log 2>&1 &
sleep 1"
  local ui=(); [ -n "$UI_DIST" ] && ui=(-v "$UI_DIST":/ui:ro)
  docker run "${DOCKER_ARGS[@]}" --user root --cap-add NET_ADMIN \
    -v "$BUILD":/cc:ro -v "$HERE":/remote ${ui[@]+"${ui[@]}"} -v "$LAB/cc/log4j2-lab.properties":/log4j2.properties:ro \
    --entrypoint sh "$IMAGE" -c "$setup
$2"
}

probe() {
  local t; t="$(targets)"; echo "brokers: $t"   # the cluster first: no build is made for a cluster that is not there
  ensure_build "$BUILD"
  compile; mkdir -p "$HERE/logs"; rotate_relay_log
  DOCKER_ARGS=(--rm --name "$NAME-probe")
  run_with_relay "$t" "java -cp '/remote/classes:/cc/cruise-control/build/dependant-libs/*' Probe ${t// /,} /remote/capacity.json $NW_KBPS"
  echo "NW_IN/NW_OUT set to $NW_KBPS KB/s for every broker (rerun with NW_KBPS=<KB/s> ./remote.sh 5 to change)."
}

start() {
  if docker ps --format '{{.Names}}' | grep -qx "$NAME"; then echo "already running: $URL (./remote.sh 4 to stop)"; return; fi
  docker rm -f "$NAME" >/dev/null 2>&1 || true
  local t; t="$(targets)"; echo "brokers: $t"   # the cluster first: no build is made for a cluster that is not there
  ensure_build "$BUILD"
  if [ ! -f "$HERE/remote.properties" ]; then
    cp "$HERE/remote.properties.example" "$HERE/remote.properties"
    echo "created remote/remote.properties from the example (gitignored): your settings for this cluster go there."
  fi
  compile; mkdir -p "$HERE/logs" "$HERE/state" "$HERE/work"; rotate_relay_log
  [ -f "$HERE/capacity.json" ] || probe
  { cat "$BUILD/config/cruisecontrol.properties" "$HERE/remote.properties"
    echo "bootstrap.servers=${t// /,}"; } > "$HERE/cruisecontrol-remote.properties"
  printf '%s\t%s\n' "$BUILD" "$(git -C "$BUILD" rev-parse --short HEAD)" > "$HERE/.running-build"
  DOCKER_ARGS=(-d --name "$NAME" --memory 1400m --cpus 1 -p "127.0.0.1:$CC_PORT:$CC_PORT" -w /remote/work)
  run_with_relay "$t" "exec java -Xmx1G -server -XX:+UseG1GC -XX:MaxGCPauseMillis=20 -XX:InitiatingHeapOccupancyPercent=35 \
  -XX:+DisableExplicitGC -Djava.awt.headless=true -Dlog4j.configurationFile=file:/log4j2.properties -Dkafka.logs.dir=/remote/logs \
  -cp '/cc/cruise-control/build/dependant-libs/*:/cc/cruise-control/build/libs/*' \
  com.linkedin.kafka.cruisecontrol.KafkaCruiseControlMain /remote/cruisecontrol-remote.properties $CC_PORT" >/dev/null
  printf 'starting'
  for _ in $(seq 1 60); do
    curl -sf -m 5 "$URL/state?substates=executor" >/dev/null 2>&1 && { echo; status; return; }
    docker ps --format '{{.Names}}' | grep -qx "$NAME" || { echo; docker logs --tail 30 "$NAME"; die "container exited."; }
    printf '.'; sleep 5
  done
  echo; die "no answer on :$CC_PORT after 5 min -- ./remote.sh 3 for the log."
}

status() {
  docker ps -a --filter "name=^$NAME\$" --format 'container: {{.Status}}' | grep . || { echo "container: not running"; return; }
  echo "build:     $(cut -f2 "$HERE/.running-build" 2>/dev/null) ($BUILD)"
  local w; w="$(grep -E '^num\.partition\.metrics\.windows=' "$HERE/cruisecontrol-remote.properties" | tail -1 | cut -d= -f2)"
  curl -sf -m 20 "$URL/state?substates=monitor,executor&json=true" | python3 -I -c '
import json, sys
s = json.load(sys.stdin); m = s["MonitorState"]; e = s["ExecutorState"]
print("monitor:   %s, %s/%s windows, %.1f%% of %s partitions covered (load is ready at 100%%)" % (m["state"], m.get("numMonitoredWindows"),
      sys.argv[1], m.get("monitoringCoveragePct", 0), m.get("numTotalPartitions")))
print("executor:  %s" % e["state"])' "$w" || echo "REST:      no answer yet"
  echo "${UI_DIST:+UI:        http://localhost:$CC_PORT/      }REST: $URL/"
}

case "${1:-}" in
  1) start ;;
  2) status ;;
  3) tail -n 40 -F "$HERE/logs/kafkacruisecontrol.log" ;;
  4) docker stop -t 30 "$NAME" >/dev/null 2>&1 || true; docker rm "$NAME" >/dev/null 2>&1 || true; echo "stopped." ;;
  5) probe ;;
  *) menu ;;
esac
