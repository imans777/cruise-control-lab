#!/usr/bin/env bash
# Put one of PR #8's three builds on :9090, with one of its capacity configs.
#
#   ./pr8/cc.sh pr                     PR #8 head 0114606a, lab default capacity
#   ./pr8/cc.sh base phantom           merge base b2bea48e, capacity-phantom.json
#   ./pr8/cc.sh nogoalfix tight        PR #8 minus the goal fix, capacity-tight-b3.json
#
# Builds:
#   base       b2bea48e  $BUILDS_DIR/cc-pr8-nogoalfix/..  PR #8's exact merge base (shared with PR #2/#10)
#   pr         0114606a  $BUILDS_DIR/cc-pr8               PR #8 head
#   nogoalfix  76f189e7  $BUILDS_DIR/cc-pr8-nogoalfix     PR #8 with ONLY the IntraBrokerDiskCapacityGoal
#                                                    change reverted -- lab-only, never pushed. It
#                                                    answers "is that part of the PR load-bearing?"
#   rebased    117bb801  $BUILDS_DIR/cc-pr8-rebase        the same four commits rebased (--signoff) onto
#                                                    current upstream main: what would be submitted
#
# A restart costs the 100 s metric warm-up, so this is a no-op when the build and
# the capacity config already on :9090 are the ones asked for. FORCE=1 restarts anyway.
. "$(dirname "$0")/../lib.sh"

SIDE="${1:?usage: pr8/cc.sh <base|pr|nogoalfix|rebased> [default|phantom|tight|nod4]}"
CAP="${2:-default}"

case "$SIDE" in
  base)      REPO=$BUILDS_DIR/cc-pr10-base ;;
  pr)        REPO=$BUILDS_DIR/cc-pr8 ;;
  nogoalfix) REPO=$BUILDS_DIR/cc-pr8-nogoalfix ;;
  rebased)   REPO=$BUILDS_DIR/cc-pr8-rebase ;;
  *) echo "FATAL: build must be base, pr, nogoalfix or rebased"; exit 1 ;;
esac
case "$CAP" in
  default) SRC=pr8/overlays/overlay-pr8.properties ;;
  phantom) SRC=pr8/overlays/overlay-pr8-phantom.properties ;;
  tight)   SRC=pr8/overlays/overlay-pr8-tight.properties ;;
  nod4)    SRC=pr8/overlays/overlay-pr8-nod4.properties ;;
  *) echo "FATAL: capacity must be default, phantom, tight or nod4"; exit 1 ;;
esac

STAMP="$LAB/cc/.running-pr8"
WANT="$SIDE	$CAP"
if [ "${FORCE:-0}" != "1" ] && [ -f "$STAMP" ] && [ "$(cat "$STAMP")" = "$WANT" ] \
   && pgrep -f KafkaCruiseControlMain >/dev/null; then
  echo "already on :9090: build $SIDE, capacity $CAP (FORCE=1 to restart anyway)"
  exit 0
fi

ensure_build "$REPO"   # builds it first if it is not there yet
pkill -f KafkaCruiseControlMain >/dev/null 2>&1 || true
for i in $(seq 1 30); do pgrep -f KafkaCruiseControlMain >/dev/null || break; sleep 1; done
rm -f "$STAMP"

mkdir -p "$LAB/pr8/runs/logs"
OUT="$LAB/pr8/runs/logs/cc-$SIDE-$CAP.out"
REPO="$REPO" OVERLAY="$LAB/$SRC" nohup "$LAB/start-cc.sh" > "$OUT" 2>&1 &

echo "starting build '$SIDE' ($REPO) with capacity '$CAP'"
for i in $(seq 1 120); do
  sleep 2
  curl -sS -m 5 -o /dev/null "$CC/state?substates=analyzer" 2>/dev/null \
    && { echo "  :9090 answering after $((i * 2))s"; break; }
done
printf '%s\n' "$WANT" > "$STAMP"
grep -E '^(repo|overlay):' "$OUT" | sed 's/^/  /'
