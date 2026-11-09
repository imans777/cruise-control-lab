#!/usr/bin/env bash
# Stop / start Docker's Linux VM from the command line.
#
#   ./engine.sh status     what is running and what it costs
#   ./engine.sh stop       stop the VM  (frees the RAM/CPUs it reserves)
#   ./engine.sh start      bring it back
#   ./engine.sh quit       stop the VM *and* quit Docker Desktop itself
#
# Docker Desktop on macOS only. Why this exists: it was written for an install
# whose dashboard never opened (the window binary died at once; see "Docker
# Desktop on macOS" in HARNESS.md), so there was no Stop/Quit button to click,
# while a VM that nothing is using still holds everything set in Settings >
# Resources. This drives the control socket the window would have used, which
# also makes stopping and starting the VM scriptable on a healthy install:
#
#   POST /engine/stop   stop the VM, leave the ~60 MB backend running
#   POST /engine/start  start it again
#   POST /app/quit      quit Docker Desktop entirely
#
# A GET on one of them answers 405 Method Not Allowed, not 404: that is how to
# check a route exists without firing it. After `quit`, `./engine.sh start` runs
# `open -a Docker` to get the backend back; the engine starts fine without the
# dashboard.
. "$(dirname "$0")/lib.sh"

SOCK="$HOME/Library/Containers/com.docker.docker/Data/backend.sock"

# Take the HTTP code from curl itself, and never let a non-2xx kill the script
# (lib.sh sets errexit). /engine/stop and /engine/start can take tens of
# seconds, hence the long timeout; liveness uses probe() instead.
api() {
  local code
  code=$(curl -s -m 120 --unix-socket "$SOCK" -X "$1" "http://localhost$2" \
    -o /tmp/cclab-engine.out -w '%{http_code}' 2>/dev/null) || true
  echo "${code:-000}"
}
# Liveness only. NOT /engine/state: that one streams status events and would
# sit there until the timeout.
probe() {
  local code
  code=$(curl -s -m 5 --unix-socket "$SOCK" "http://localhost/settings" -o /dev/null \
    -w '%{http_code}' 2>/dev/null) || true
  echo "${code:-000}"
}
backend_up()   { [ -S "$SOCK" ] && [ "$(probe)" = "200" ]; }
backend_down() { ! backend_up; }
# NOT `docker info`: with the backend up but the VM stopped, the CLI does not
# fail -- it waits, forever (it hung this script for 5 minutes before this was
# bounded). Ping the engine's own socket with a timeout instead.
DOCKER_SOCK="${DOCKER_SOCK:-$HOME/.docker/run/docker.sock}"
engine_up() {
  local code
  for sk in "$DOCKER_SOCK" /var/run/docker.sock; do
    [ -S "$sk" ] || continue
    code=$(curl -s -m 3 --unix-socket "$sk" http://localhost/_ping \
             -o /dev/null -w '%{http_code}' 2>/dev/null) || true
    [ "${code:-000}" = "200" ] && return 0
  done
  return 1
}
engine_down()  { ! engine_up; }
# Guarded by engine_up for the same reason: `docker ps` hangs, not fails, while
# the VM is stopped.
cclab_running() {
  engine_up || { echo 0; return 0; }
  { docker ps -q --filter name=cclab- 2>/dev/null || true; } | wc -l | tr -d ' '
}

# What the VM holds while idle is the *configured* reservation, not the resident
# size ps prints for com.docker.virtualization (13 MB -- the guest's memory is
# mapped into the VM, not resident in that process).
reserved() {
  python3 - "$HOME/Library/Group Containers/group.com.docker/settings.json" <<'PY' 2>/dev/null || true
import json, sys
s = json.load(open(sys.argv[1]))
print(f"  reservation: {s.get('memoryMiB','?')} MiB RAM, {s.get('cpus','?')} CPUs, "
      f"{s.get('swapMiB','?')} MiB swap")
PY
}

wait_until() {  # wait_until <seconds> <predicate-function>
  local deadline=$(( SECONDS + $1 )); shift
  until "$@"; do [ "$SECONDS" -ge "$deadline" ] && return 1; printf .; sleep 2; done
  return 0
}

case "${1:-status}" in

status)
  hr; echo "Docker Desktop"
  if [ -S "$SOCK" ]; then
    backend_up && echo "  backend:        running (control socket answers)" \
               || echo "  backend:        socket present but not answering"
  else
    echo "  backend:        NOT running (no control socket)"
  fi
  if engine_up; then
    echo "  engine:         running -- $(docker ps -q 2>/dev/null | wc -l | tr -d ' ') container(s), $(cclab_running) of them cclab-"
    reserved
  else
    echo "  engine:         stopped (reserving nothing)"
  fi
  pgrep -f KafkaCruiseControlMain >/dev/null \
    && echo "  cruise-control: running on :9090" \
    || echo "  cruise-control: not running"
  hr
  ;;

stop)
  n=$(cclab_running)
  if [ "$n" != "0" ] && [ "${2:-}" != "--force" ]; then
    echo "refusing: $n cclab container(s) still running."
    echo "Stopping the VM under a live broker is a power cut on bind-mounted log"
    echo "segments. Use ./stop.sh --engine (orderly), or --force to override."
    exit 1
  fi
  backend_up || { echo "Docker Desktop's backend is not running -- nothing to stop."; exit 0; }
  engine_up  || { echo "engine already stopped."; exit 0; }
  printf 'stopping the Docker VM '
  code=$(api POST /engine/stop)
  case "$code" in 200|202|204) ;; *)
    echo; echo "POST /engine/stop -> HTTP $code"; head -c 200 /tmp/cclab-engine.out; echo; exit 1 ;;
  esac
  wait_until 120 engine_down && echo " stopped." \
    || { echo; echo "WARNING: still answering after 120s -- see ./engine.sh status"; exit 1; }
  reserved | sed 's/reservation:/freed (was reserving):/'
  echo "start it again with: ./engine.sh start"
  ;;

start)
  if [ ! -S "$SOCK" ]; then
    echo "backend not running -- launching Docker Desktop (the engine starts even if no window appears)"
    open -a Docker
    printf 'waiting for the control socket '
    wait_until 120 backend_up && echo " up." || { echo " TIMED OUT"; exit 1; }
  fi
  if engine_up; then echo "engine already running."; exit 0; fi
  printf 'starting the Docker VM '
  code=$(api POST /engine/start)
  case "$code" in 200|202|204) ;; *)
    echo; echo "POST /engine/start -> HTTP $code"; head -c 200 /tmp/cclab-engine.out; echo; exit 1 ;;
  esac
  wait_until 180 engine_up && echo " up." || { echo " TIMED OUT"; exit 1; }
  echo "the cluster data is still in b1/b2/b3, so no ./setup.sh is needed:"
  echo "  docker compose up -d && ./load.sh && ./start-cc.sh"
  ;;

quit)
  "$0" stop "${2:-}" || exit 1
  printf 'quitting Docker Desktop '
  api POST /app/quit >/dev/null
  wait_until 60 backend_down && echo " done." \
    || { echo; echo "(backend still up -- harmless, it is ~60 MB)"; }
  echo "bring it back with: ./engine.sh start"
  ;;

*)
  sed -n '2,7p' "$0" | sed 's/^# \{0,1\}//'
  exit 1
  ;;
esac
