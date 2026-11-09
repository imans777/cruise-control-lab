#!/usr/bin/env bash
# Put one side of the PR #4 A/B on :9090.
#
#   ./pr4/cc.sh pr     PR head    a9ae012e  $BUILDS_DIR/cc-pr4
#   ./pr4/cc.sh base   merge base b2bea48e  $BUILDS_DIR/cc-pr10-base   (shared, read-only, never rebuilt)
#   ./pr4/cc.sh tiers-pr | tiers-base   the same two builds on the TIERED capacities (scenarios 11-15)
#   ./pr4/cc.sh        which side is serving
#
# pr|base: pr4/overlays/overlay-pr4.properties + pr4/capacity-pr4.json (the tilted capacities from
# ./pr4/skew.py plan) + pr4/log4j2-swaps.properties (AbstractGoal TRACE: every swap tried).
# tiers-*: pr4/overlays/overlay-pr4-tiers.properties + pr4/capacity-tiers.json (./pr4/tiers.py plan:
# broker 1 "1G", brokers 2-3 "10G").
# Refuses to run without the capacity file: on the lab's default capacities neither scenario
# exists and every answer would be a meaningless "no change".
. "$(dirname "$0")/../lib.sh"
PRN=4; . "$LAB/prkit.sh"
C="${1:-}"
case "$C" in
  "")   echo "serving: $(cell)"; [ -f "$STAMP" ] && sed 's/^/  /' "$STAMP"; exit 0 ;;
  pr|tiers-pr)     REPO=$BUILDS_DIR/cc-pr4;       WANT=a9ae012e ;;
  base|tiers-base) REPO=$BUILDS_DIR/cc-pr10-base; WANT=b2bea48e ;;
  *) echo "FATAL: side must be pr | base | tiers-pr | tiers-base"; exit 1 ;;
esac
case "$C" in
  tiers-*) OV="$PD/overlays/overlay-pr4-tiers.properties"; CAPF=capacity-tiers.json; HOW="./pr4/run.sh tiers" ;;
  *)       OV="$PD/overlays/overlay-pr4.properties";       CAPF=capacity-pr4.json;   HOW="./pr4/run.sh prep" ;;
esac
ensure_build "$REPO" "$WANT"   # builds it first if it is not there yet
[ -f "$PD/$CAPF" ] || { echo "FATAL: no pr4/$CAPF -- run $HOW first"; exit 1; }
if [ "$(cell)" = "$C" ] && [ "${RESTART:-0}" != 1 ]; then echo "already on :9090: $C"; exit 0; fi
st=$(exec_state); case "$st" in NO_TASK_IN_PROGRESS|UNREACHABLE) ;; *) echo "FATAL: executor is $st"; exit 1 ;; esac
cc_start "$C" "$REPO" "$OV" "$PD/log4j2-swaps.properties"
