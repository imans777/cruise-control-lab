#!/usr/bin/env bash
# Tear the lab down. Data under b1/b2/b3 is kept unless you pass --wipe.
#
#   ./stop.sh                    load + Cruise Control + containers
#   ./stop.sh --wipe             ... and delete the formatted log dirs
#   ./stop.sh --engine           ... and stop Docker's Linux VM as well
#   ./stop.sh --engine --quit    ... and quit Docker Desktop entirely
#
# --engine (Docker Desktop) is the one that gives the host its memory back: the
# containers are only as costly as the VM they run in, and that VM keeps reserving
# its configured RAM/CPUs for as long as it is up. It is a separate flag and
# not the default because starting the VM again costs a couple of minutes.
# Order matters -- containers first, VM last: stopping the VM under a live
# broker is a power cut on bind-mounted log segments.
. "$(dirname "$0")/lib.sh"

WIPE=0 ENGINE=0 QUIT=0
for a in "$@"; do
  case "$a" in
    --wipe)   WIPE=1 ;;
    --engine) ENGINE=1 ;;
    --quit)   ENGINE=1; QUIT=1 ;;
    *) echo "unknown option: $a"; sed -n '3,7p' "$0" | sed 's/^# \{0,1\}//'; exit 1 ;;
  esac
done

./stop-load.sh || true
pkill -f KafkaCruiseControlMain 2>/dev/null && echo "Cruise Control stopped" || echo "Cruise Control was not running"
docker compose down || true
hr
if [ "$WIPE" = "1" ]; then
  for b in b1 b2 b3; do
    rm -rf "$b"/meta/*
    # every dN that exists, not just the current NDISKS -- a profile switch can
    # leave a formatted d4 behind, and a stale meta.properties breaks the next format
    for d in "$b"/d*; do [ -d "$d" ] && rm -rf "$d"/*; done
  done
  # The wiped data set keeps its Kafka version and name (./kver.sh): only KAFKA_IMAGE and KAFKA_SET survive the wipe.
  img=$(/usr/bin/grep -E '^KAFKA_(IMAGE|SET)=' .env 2>/dev/null || true)
  rm -f .env .built-profile
  [ -n "$img" ] && echo "$img" > .env
  echo "data wiped and .env removed; the next ./setup.sh will reformat from scratch"
else
  du -sh b1 b2 b3 2>/dev/null
  echo "data kept. Pass --wipe to delete it, and 'docker rmi $IMG' to reclaim the image."
fi

if [ "$ENGINE" = "1" ]; then
  hr
  if [ "$QUIT" = "1" ]; then ./engine.sh quit; else ./engine.sh stop; fi
else
  hr
  echo "Docker's VM is still up and still reserving its RAM/CPUs."
  echo "Add --engine to stop it too, or run ./engine.sh stop now."
fi
