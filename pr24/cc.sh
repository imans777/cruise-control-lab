#!/usr/bin/env bash
# Put one side of the PR #24 A/B on :9090, with JMX on 9099 (the new sensors exist only over JMX).
#   ./pr24/cc.sh pr     PR head   75ceca6b  $BUILDS_DIR/cc-pr24
#   ./pr24/cc.sh base   its base  fc85868e  $BUILDS_DIR/cc-pr30-base   (the fork's main; shared, read-only)
#   ./pr24/cc.sh        which side is serving
# A restart resets every runtime self-healing toggle to false and every counter to 0.
. "$(dirname "$0")/../lib.sh"
PRN=24; . "$LAB/prkit.sh"
C="${1:-}"
case "$C" in
  "")   echo "serving: $(cell)"; [ -f "$STAMP" ] && sed 's/^/  /' "$STAMP"; exit 0 ;;
  pr)   REPO=$BUILDS_DIR/cc-pr24;      WANT=75ceca6b ;;
  base) REPO=$BUILDS_DIR/cc-pr30-base; WANT=fc85868e ;;
  *) echo "FATAL: side must be pr | base"; exit 1 ;;
esac
ensure_build "$REPO" "$WANT"   # builds it first if it is not there yet
if [ "$(cell)" = "$C" ] && [ "${RESTART:-0}" != 1 ]; then echo "already on :9090: $C"; exit 0; fi
st=$(exec_state); case "$st" in NO_TASK_IN_PROGRESS|UNREACHABLE) ;; *) echo "FATAL: executor is $st"; exit 1 ;; esac
OV="$D/overlays/overlay-$C.properties"
sed "s|@FAILED@|$D/failedBrokers-$C.txt|" "$PD/overlays/pr24.template.properties" > "$OV"
JMX_PORT=9099 cc_start "$C" "$REPO" "$OV"
