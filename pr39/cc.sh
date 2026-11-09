#!/usr/bin/env bash
# Put one cell of the PR #39 build on :9090 (queue_rebalance_disk).
#   ./pr39/cc.sh pr    $BUILDS_DIR/cc-f2 (PR #39 head), the lab's pr1 overlay
#   ./pr39/cc.sh       which cell is serving
. "$(dirname "$0")/../lib.sh"
PRN=39; . "$LAB/prkit.sh"
C="${1:-}"
REPO=$BUILDS_DIR/cc-f2
case "$C" in
  "")  echo "serving: $(cell)"; [ -f "$STAMP" ] && sed 's/^/  /' "$STAMP"; exit 0 ;;
  pr) OV=pr39.properties ;;
  *) echo "FATAL: cell must be pr"; exit 1 ;;
esac
[ -z "$(git -C "$REPO" status --porcelain --untracked-files=no)" ] || { echo "FATAL: $REPO has local changes"; exit 1; }
if [ "$(cell)" = "$C" ] && [ "${RESTART:-0}" != 1 ]; then echo "already on :9090: $C"; exit 0; fi
st=$(exec_state); case "$st" in NO_TASK_IN_PROGRESS|UNREACHABLE) ;; *) echo "FATAL: executor is $st"; exit 1 ;; esac
cc_start "$C" "$REPO" "$PD/overlays/$OV"
