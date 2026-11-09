#!/usr/bin/env bash
# Put one cell of the PR #37 A/B on :9090.
#   ./pr37/cc.sh base   main f63d19c3 ($BUILDS_DIR/cc-pr35-base), overlay pr37.properties
#   ./pr37/cc.sh pr     PR #37 head ($BUILDS_DIR/cc-f3), overlay pr37.properties
#   ./pr37/cc.sh pin    PR #37 head, + TopicPatternBrokerSetMappingPolicy pinning lab-pr37-z to brokers 2,3 (experiment-all only:
#                       run it through ./experiment-all/run.sh, which serves experiment-all in place of $BUILDS_DIR/cc-f3)
#   ./pr37/cc.sh        which cell is serving
. "$(dirname "$0")/../lib.sh"
PRN=37; . "$LAB/prkit.sh"
C="${1:-}"
case "$C" in
  "")   echo "serving: $(cell)"; [ -f "$STAMP" ] && sed 's/^/  /' "$STAMP"; exit 0 ;;
  base) REPO=$BUILDS_DIR/cc-pr35-base; OV=pr37.properties ;;
  pr)   REPO=$BUILDS_DIR/cc-f3;        OV=pr37.properties ;;
  pin)  REPO=$BUILDS_DIR/cc-f3;        OV=pr37-pin.properties ;;
  *) echo "FATAL: cell must be base | pr | pin"; exit 1 ;;
esac
[ -z "$(git -C "$REPO" status --porcelain --untracked-files=no)" ] || { echo "FATAL: $REPO has local changes"; exit 1; }
if [ "$(cell)" = "$C" ] && [ "${RESTART:-0}" != 1 ]; then echo "already on :9090: $C"; exit 0; fi
st=$(exec_state); case "$st" in NO_TASK_IN_PROGRESS|UNREACHABLE) ;; *) echo "FATAL: executor is $st"; exit 1 ;; esac
cc_start "$C" "$REPO" "$PD/overlays/$OV"
