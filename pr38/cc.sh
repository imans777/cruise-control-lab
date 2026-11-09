#!/usr/bin/env bash
# Put one cell of the PR #38 A/B on :9090 -- the same build, the per-logdir limit off or on.
#   ./pr38/cc.sh off   $BUILDS_DIR/cc-f4 (PR #38 head), num.concurrent.partition.movements.per.logdir=0 (the default)
#   ./pr38/cc.sh on    $BUILDS_DIR/cc-f4 (PR #38 head), num.concurrent.partition.movements.per.logdir=1
#   ./pr38/cc.sh       which cell is serving
. "$(dirname "$0")/../lib.sh"
PRN=38; . "$LAB/prkit.sh"
C="${1:-}"
REPO=$BUILDS_DIR/cc-f4
case "$C" in
  "")  echo "serving: $(cell)"; [ -f "$STAMP" ] && sed 's/^/  /' "$STAMP"; exit 0 ;;
  off|on) OV=pr38-$C.properties ;;
  *) echo "FATAL: cell must be off | on"; exit 1 ;;
esac
[ -z "$(git -C "$REPO" status --porcelain --untracked-files=no)" ] || { echo "FATAL: $REPO has local changes"; exit 1; }
if [ "$(cell)" = "$C" ] && [ "${RESTART:-0}" != 1 ]; then echo "already on :9090: $C"; exit 0; fi
st=$(exec_state); case "$st" in NO_TASK_IN_PROGRESS|UNREACHABLE) ;; *) echo "FATAL: executor is $st"; exit 1 ;; esac
cc_start "$C" "$REPO" "$PD/overlays/$OV"
echo "  num.concurrent.partition.movements.per.logdir=$(grep -E '^num.concurrent.partition.movements.per.logdir=' "$PD/overlays/$OV" | cut -d= -f2)"
