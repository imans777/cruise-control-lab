#!/usr/bin/env bash
# both, case A (6 MB/s), with run2.sh's settled reset: in the first run the headroom read at the first admissions
# was stale (min-clamped to 1 MB/s), so every movement went alone.
cd "$(dirname "$0")/.." || exit 1
sleep 5
while pgrep -f 'pr13x9/phases-rerun2.sh' >/dev/null; do sleep 20; done
echo "== $(date +%T) rerun both throttle 6291456"
THROTTLE=6291456 STOP_AFTER=900 ./pr13x9/run2.sh converge both > pr13x9/runs/rerun-converge-both-6291456.out 2>&1
echo "== $(date +%T) rerun both throttle 6291456 done"
echo "== $(date +%T) RERUN3 ALL DONE"
