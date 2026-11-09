#!/usr/bin/env bash
# Restart Cruise Control on one side of the PR #1 A/B. Backgrounded and waited
# for, so a driver can switch sides without a second terminal.
#
#   ./pr1/cc.sh pr                 # PR head 273eca63
#   ./pr1/cc.sh base               # merge base b2bea48e (= PR #1's exact base)
#   OVERLAY_SRC=pr1/overlays/overlay-pr1-tightcap.properties ./pr1/cc.sh base
#
# One overlay serves both sides: PR #1 adds no config key, only the two request
# parameters (destination_broker_ids in disk mode, rebalance_disk_broker_by_broker).
. "$(dirname "$0")/../lib.sh"

SIDE="${1:?usage: pr1/cc.sh <base|pr>}"
case "$SIDE" in
  base) REPO=$BUILDS_DIR/cc-pr10-base ;;   # b2bea48e, PR #1's merge base
  pr)   REPO=$BUILDS_DIR/cc-pr1 ;;         # 3fa43697, PR #1 head
  *)    echo "FATAL: side must be 'base' or 'pr'"; exit 1 ;;
esac

SRC="${OVERLAY_SRC:-pr1/overlays/overlay-pr1.properties}"

ensure_build "$REPO"   # builds it first if it is not there yet
pkill -f KafkaCruiseControlMain >/dev/null 2>&1 || true
# Jetty needs :9090 released before the next process binds it.
for i in $(seq 1 30); do pgrep -f KafkaCruiseControlMain >/dev/null || break; sleep 1; done

mkdir -p "$LAB/pr1/runs/logs"
OUT="$LAB/pr1/runs/logs/cc-$SIDE.out"
REPO="$REPO" OVERLAY="$LAB/$SRC" nohup "$LAB/start-cc.sh" > "$OUT" 2>&1 &

echo "starting $SIDE (repo $REPO, overlay $SRC)"
for i in $(seq 1 90); do
  sleep 2
  curl -sS -m 5 -o /dev/null "$CC/state?substates=analyzer" 2>/dev/null && { echo "  :9090 answering after $((i*2))s"; break; }
done
grep -E 'repo:|overlay:|disk.balance.threshold' "$OUT" | head -4
