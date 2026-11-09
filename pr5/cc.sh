#!/usr/bin/env bash
# Put one side of the PR #5 A/B on :9090.
#
#   ./pr5/cc.sh pr     PR head    be83a9ce  $BUILDS_DIR/cc-pr5
#   ./pr5/cc.sh base   merge base b2bea48e  $BUILDS_DIR/cc-pr10-base   (shared, read-only, never rebuilt)
#   ./pr5/cc.sh        which side is serving
#
# Both: pr5/overlays/pr5.properties + pr25/log4j2-rpc.properties (the AdminClient call ledger,
# for "the PR writes no throttle config at all" in scenario 3).
. "$(dirname "$0")/../lib.sh"
PRN=5; . "$LAB/prkit.sh"
C="${1:-}"
case "$C" in
  "")   echo "serving: $(cell)"; [ -f "$STAMP" ] && sed 's/^/  /' "$STAMP"; exit 0 ;;
  pr)   REPO=$BUILDS_DIR/cc-pr5;       WANT=be83a9ce ;;
  base) REPO=$BUILDS_DIR/cc-pr10-base; WANT=b2bea48e ;;
  *) echo "FATAL: side must be pr | base"; exit 1 ;;
esac
ensure_build "$REPO" "$WANT"   # builds it first if it is not there yet
if [ "$(cell)" = "$C" ] && [ "${RESTART:-0}" != 1 ]; then echo "already on :9090: $C"; exit 0; fi
st=$(exec_state); case "$st" in NO_TASK_IN_PROGRESS|UNREACHABLE) ;; *) echo "FATAL: executor is $st"; exit 1 ;; esac
cc_start "$C" "$REPO" "$PD/overlays/pr5.properties" "$LAB/pr25/log4j2-rpc.properties"
