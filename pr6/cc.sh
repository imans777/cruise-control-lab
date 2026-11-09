#!/usr/bin/env bash
# Put one side of the PR #6 A/B on :9090.
#
#   ./pr6/cc.sh pr     PR head    bf58b2c7  $BUILDS_DIR/cc-pr6
#   ./pr6/cc.sh base   merge base b2bea48e  $BUILDS_DIR/cc-pr10-base   (shared, read-only, never rebuilt)
#   ./pr6/cc.sh        which side is serving
#
# Both: pr6/overlays/overlay-pr6.properties + pr6/log4j2-debug.properties (cache vs computed lines).
. "$(dirname "$0")/../lib.sh"
PRN=6; . "$LAB/prkit.sh"
C="${1:-}"
case "$C" in
  "")   echo "serving: $(cell)"; [ -f "$STAMP" ] && sed 's/^/  /' "$STAMP"; exit 0 ;;
  pr)   REPO=$BUILDS_DIR/cc-pr6;       WANT=bf58b2c7 ;;
  base) REPO=$BUILDS_DIR/cc-pr10-base; WANT=b2bea48e ;;
  *) echo "FATAL: side must be pr | base"; exit 1 ;;
esac
ensure_build "$REPO" "$WANT"   # builds it first if it is not there yet
if [ "$(cell)" = "$C" ] && [ "${RESTART:-0}" != 1 ]; then echo "already on :9090: $C"; exit 0; fi
st=$(exec_state); case "$st" in NO_TASK_IN_PROGRESS|UNREACHABLE) ;; *) echo "FATAL: executor is $st"; exit 1 ;; esac
cc_start "$C" "$REPO" "$PD/overlays/overlay-pr6.properties" "$PD/log4j2-debug.properties"
