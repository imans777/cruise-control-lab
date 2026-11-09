#!/usr/bin/env bash
# Restart Cruise Control for one cell of the PR #10 A/B: one build, one
# disk.balance.threshold, one logging level. Backgrounded and waited for, so a
# driver can walk the grid without a second terminal.
#
#   ./pr10/cc.sh base 1.0           # merge base b2bea48e, threshold 1.0
#   ./pr10/cc.sh pr   1.0           # PR head 21c8c8fd, same threshold
#   ./pr10/cc.sh pr   1.4 trace     # + AbstractGoal at TRACE (swap tracing)
#   OVERLAY_SRC=pr10/overlays/overlay-pr10-swap.properties ./pr10/cc.sh base 1.4
#
# The threshold is appended AFTER pr10/overlays/overlay-pr10.properties, which is
# the one overlay both sides share -- java.util.Properties lets the last
# definition win, so this is the only thing that differs between cells.
. "$(dirname "$0")/../lib.sh"

SIDE="${1:?usage: pr10/cc.sh <base|pr> <threshold> [debug|trace]}"
THR="${2:?missing threshold}"
LEVEL="${3:-debug}"

# base -> the PR's exact merge base; c1 -> only the PR's FIRST commit, i.e. the
# busy-loop fix WITHOUT the one-way-swap fix; pr -> the PR head, both fixes.
# c1 exists to attribute an outcome to one of the two fixes rather than to "the
# PR": on the swap scenario the two have very different effects.
case "$SIDE" in
  base) REPO=$BUILDS_DIR/cc-pr10-base ;;
  c1)   REPO=$BUILDS_DIR/cc-pr10-c1 ;;
  pr)   REPO=$BUILDS_DIR/cc-pr10 ;;
  *)    echo "FATAL: side must be 'base', 'c1' or 'pr'"; exit 1 ;;
esac

SRC="${OVERLAY_SRC:-pr10/overlays/overlay-pr10.properties}"
OV="$LAB/pr10/runs/.overlay-$SIDE-$THR.properties"
cat "$LAB/$SRC" > "$OV"
printf '\n# appended by pr10/cc.sh\ndisk.balance.threshold=%s\n' "$THR" >> "$OV"

ensure_build "$REPO"   # builds it first if it is not there yet
pkill -f KafkaCruiseControlMain >/dev/null 2>&1 || true
# Jetty needs :9090 released before the next process binds it.
for i in $(seq 1 30); do pgrep -f KafkaCruiseControlMain >/dev/null || break; sleep 1; done

mkdir -p "$LAB/pr10/runs/logs"
OUT="$LAB/pr10/runs/logs/cc-$SIDE-thr$THR.out"
REPO="$REPO" OVERLAY="$OV" LOG4J="$LAB/pr10/log4j2-$LEVEL.properties" \
  nohup "$LAB/start-cc.sh" > "$OUT" 2>&1 &

echo "starting $SIDE (repo $REPO) at disk.balance.threshold=$THR, log4j=$LEVEL"
for i in $(seq 1 90); do
  sleep 2
  curl -sS -m 5 -o /dev/null "$CC/state?substates=analyzer" 2>/dev/null && { echo "  :9090 answering after $((i*2))s"; break; }
done
grep -E 'repo:|overlay:|log4j:|disk.balance.threshold' "$OUT" | head -6
