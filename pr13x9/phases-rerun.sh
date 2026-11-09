#!/usr/bin/env bash
# Reruns of scenario 1 case B (400 KB/s) for p9 and both: their first runs started minutes after the reset had
# restarted brokers (topics.sh, JBOD log-dir bug), whose catch-up traffic polluted the NIC numbers.
cd "$(dirname "$0")/.." || exit 1
while pgrep -f 'pr13x9/phases-surge.sh' >/dev/null || pgrep -f 'pr13x9/phases.sh' >/dev/null; do sleep 20; done
mode() { echo "== $(date +%T) cc.sh $1"; ./pr13x9/cc.sh "$1" > pr13x9/runs/logs/cc-switch-$1.txt 2>&1 || { echo "cc.sh $1 FAILED"; exit 1; }; }
arm() { echo "== $(date +%T) rerun $1 throttle $2"; THROTTLE="$2" STOP_AFTER="${3:-660}" ./pr13x9/run2.sh converge "$1" > "pr13x9/runs/rerun-converge-$1-$2.out" 2>&1; echo "== $(date +%T) rerun $1 throttle $2 done"; }
mode off; arm p9 409600
mode on;  arm both 409600 900
echo "== $(date +%T) RERUN ALL DONE"
