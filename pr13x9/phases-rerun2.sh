#!/usr/bin/env bash
# Scenario 2 for p13 again with the surge at 40 s: at 120 s its 3 movements (all started at once) had just finished.
cd "$(dirname "$0")/.." || exit 1
sleep 5
while pgrep -f 'pr13x9/phases-rerun.sh' >/dev/null || pgrep -f 'pr13x9/phases-surge.sh' >/dev/null; do sleep 20; done
mode() { echo "== $(date +%T) cc.sh $1"; ./pr13x9/cc.sh "$1" > pr13x9/runs/logs/cc-switch-$1.txt 2>&1 || { echo "cc.sh $1 FAILED"; exit 1; }; }
echo "== $(date +%T) cc.sh on"; ./pr13x9/cc.sh on > pr13x9/runs/logs/cc-switch-on.txt 2>&1 || exit 1
echo "== $(date +%T) surge40 p13 throttle 2097152"
SURGE_AT=40 THROTTLE=2097152 STOP_AFTER=780 ./pr13x9/surge40.sh surge p13 > pr13x9/runs/surge40-p13-2097152.out 2>&1
echo "== $(date +%T) surge40 p13 throttle 2097152 done"
echo "== $(date +%T) RERUN2 ALL DONE"
