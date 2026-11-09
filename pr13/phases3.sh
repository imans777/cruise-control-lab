#!/usr/bin/env bash
# Round 4 (need floor, escalation, capacity-scaled step, debounced stress brake).
cd "$(dirname "$0")/.." || exit 1
O=pr13/runs/phases3; mkdir -p "$O"
run() { echo "== $(date +%T) $1 s$2"; STOP_AFTER="${3:-}" ./pr13/run.sh "$2" > "$O/$1-s$2.out" 2>&1; echo "== $(date +%T) $1 s$2 done"; }
switch() { echo "== $(date +%T) cc.sh $1"; ./pr13/cc.sh "$1" > "$O/cc-$1.out" 2>&1 || { echo "cc.sh $1 FAILED"; exit 1; }; }
switch v2limit;  run v2limit 13 900
switch v2hetero; run v2hetero 14 480
switch v2;       run v2 1 420
echo "== $(date +%T) ALL DONE"
