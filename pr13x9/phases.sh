#!/usr/bin/env bash
# PR #13 x PR #9, scenario 1 ("converge") for every arm. ~2 h.
#   case A: the operator's replication_throttle is too HIGH for broker 3 (6 MB/s vs ~2.3 MB/s of headroom)
#   case B: it is too LOW for the partitions (400 KB/s, below their ~500 KB/s write rate)
cd "$(dirname "$0")/.." || exit 1
mode() { echo "== $(date +%T) cc.sh $1"; ./pr13x9/cc.sh "$1" > pr13x9/runs/logs/cc-switch-$1.txt 2>&1 || { echo "cc.sh $1 FAILED"; exit 1; }; }
arm() { echo "== $(date +%T) $1 throttle $2"; THROTTLE="$2" STOP_AFTER="${3:-660}" ./pr13x9/run.sh converge "$1" > "pr13x9/runs/converge-$1-$2.out" 2>&1; echo "== $(date +%T) $1 throttle $2 done"; }
HIGH=6291456; LOW=409600
mode on;   arm p13 $HIGH; arm both $HIGH 900
mode asis; arm asis $HIGH
mode off;  arm none $HIGH; arm p9 $HIGH; arm none $LOW; arm p9 $LOW
mode on;   arm both $LOW 900
echo "== $(date +%T) ALL DONE"
