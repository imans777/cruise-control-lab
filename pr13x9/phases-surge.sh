#!/usr/bin/env bash
# PR #13 x PR #9, scenario 2 ("surge"): arms p13, both, p9 at replication_throttle 2 MB/s. ~45 min.
cd "$(dirname "$0")/.." || exit 1
while pgrep -f 'pr13x9/phases.sh' >/dev/null; do sleep 20; done
mode() { echo "== $(date +%T) cc.sh $1"; ./pr13x9/cc.sh "$1" > pr13x9/runs/logs/cc-switch-$1.txt 2>&1 || { echo "cc.sh $1 FAILED"; exit 1; }; }
arm() { echo "== $(date +%T) surge $1 throttle $2"; THROTTLE="$2" STOP_AFTER="${3:-780}" ./pr13x9/surge.sh surge "$1" > "pr13x9/runs/surge-$1-$2.out" 2>&1; echo "== $(date +%T) surge $1 throttle $2 done"; }
mode on;  arm p13 2097152; arm both 2097152 900
mode off; arm p9 2097152
echo "== $(date +%T) SURGE ALL DONE"
