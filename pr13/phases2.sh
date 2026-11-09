#!/usr/bin/env bash
# Final regression on the last v2 build (fixed-delay adjuster): s11 (missed sampling rounds) and s9 (MinISR brake, catch-up bursts).
cd "$(dirname "$0")/.." || exit 1
O=pr13/runs/phases2; mkdir -p "$O"
echo "== $(date +%T) cc.sh v2"; ./pr13/cc.sh v2 > "$O/cc-v2.out" 2>&1 || { echo "cc.sh FAILED"; exit 1; }
echo "== $(date +%T) s11"; STOP_AFTER=300 ./pr13/run.sh 11 > "$O/v2-s11.out" 2>&1; echo "== $(date +%T) s11 done"
echo "== $(date +%T) s9";  STOP_AFTER=540 ./pr13/run.sh 9  > "$O/v2-s9.out" 2>&1;  echo "== $(date +%T) s9 done"
echo "== $(date +%T) ALL DONE"
