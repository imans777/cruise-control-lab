#!/usr/bin/env bash
# Restart Cruise Control on one side of the PR #2 A/B. Backgrounded and waited
# for, so a driver can switch sides without a second terminal.
#
#   ./pr2/cc.sh pr     # PR head 02ba9cfb
#   ./pr2/cc.sh base   # merge base b2bea48e (= PR #2's exact base)
#   ./pr2/cc.sh head   # PR #2 head bb47dc91, with the outage overlay
#   ./pr2/cc.sh fix    # PR #2 + the no-response fix, with the outage overlay
#
# One overlay serves both sides: PR #2 adds no config key.
. "$(dirname "$0")/../lib.sh"

SIDE="${1:?usage: pr2/cc.sh <base|pr|head|fix>}"
case "$SIDE" in
  base) REPO=$BUILDS_DIR/cc-pr10-base ;;   # b2bea48e, PR #2's merge base
  pr)   REPO=$BUILDS_DIR/cc-pr2 ;;         # 02ba9cfb, PR #2 head
  head) REPO=$BUILDS_DIR/cc-pr2-head ;;    # bb47dc91, PR #2 head before the no-response fix
  fix)  REPO=$BUILDS_DIR/cc-pr2-dead ;;    # PR #2 + the no-response fix
  *)    echo "FATAL: side must be base, pr, head or fix"; exit 1 ;;
esac

case "$SIDE" in
  head|fix) DEFAULT_SRC=pr2/overlays/overlay-pr2-outage.properties ;;
  *)        DEFAULT_SRC=pr2/overlays/overlay-pr2.properties ;;
esac
SRC="${OVERLAY_SRC:-$DEFAULT_SRC}"

ensure_build "$REPO"   # builds it first if it is not there yet
pkill -f KafkaCruiseControlMain >/dev/null 2>&1 || true
for i in $(seq 1 30); do pgrep -f KafkaCruiseControlMain >/dev/null || break; sleep 1; done

mkdir -p "$LAB/pr2/runs/logs"
OUT="$LAB/pr2/runs/logs/cc-$SIDE.out"
REPO="$REPO" OVERLAY="$LAB/$SRC" nohup "$LAB/start-cc.sh" > "$OUT" 2>&1 &

echo "starting $SIDE (repo $REPO, overlay $SRC)"
for i in $(seq 1 90); do
  sleep 2
  curl -sS -m 5 -o /dev/null "$CC/state?substates=analyzer" 2>/dev/null && { echo "  :9090 answering after $((i*2))s"; break; }
done
grep -E 'repo:|overlay:|disk.balance.threshold' "$OUT" | head -4
