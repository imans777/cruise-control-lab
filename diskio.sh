#!/usr/bin/env bash
# Per-disk I/O report: what IntraBrokerDiskIORateDistributionGoal actually sees.
#
# Joins `kafka-log-dirs.sh --describe` (replica -> log dir, and real sizes) with
# Cruise Control's /partition_load (per-partition NW_IN / NW_OUT, KB/s).
# /partition_load reports the LEADER's load; a follower's load is the leader's
# with NW_OUT cleared, so a follower contributes only NW_IN -- exactly
# GoalUtils.replicaDiskIORate.
#
#   ./diskio.sh          read weight 1.0
#   ./diskio.sh 0.3      read weight 0.3
#   ./diskio.sh --expect print the intended layout instead of the live one
. "$(dirname "$0")/lib.sh"

if [ "${1:-}" = "--expect" ]; then
  exec python3 plan/placement.py expect "${2:-1.0}"
fi
W="${1:-$READ_WEIGHT}"
need_docker

K kafka-log-dirs.sh --bootstrap-server kafka1:9092 --describe 2>/dev/null \
  | tail -1 > reassign/logdirs.json

if ! curl -sf "$CC/partition_load?json=true&entries=1000" -o /tmp/cclab-partload.json; then
  echo "FATAL: could not reach $CC/partition_load -- is Cruise Control running?"
  exit 1
fi
if ! python3 -c 'import json,sys; d=json.load(open("/tmp/cclab-partload.json")); sys.exit(0 if d.get("records") else 1)' 2>/dev/null; then
  echo "Cruise Control has no partition load yet. Response was:"
  python3 -m json.tool /tmp/cclab-partload.json 2>/dev/null | head -20 || cat /tmp/cclab-partload.json
  echo
  echo "If this says NotEnoughValidWindows, wait for the warm-up"
  echo "(num.partition.metrics.windows x partition.metrics.window.ms = 5 x 20s)."
  exit 1
fi

python3 plan/placement.py diskio reassign/logdirs.json /tmp/cclab-partload.json "$W"
hr
echo "designed STARTING layout (deliberately unbalanced):  ./diskio.sh --expect $W"
