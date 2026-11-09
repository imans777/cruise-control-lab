#!/usr/bin/env bash
# Put one cell of the PR #11 A/B on :9090.
#   ./pr11/cc.sh pr       PR head    cc150296  $BUILDS_DIR/cc-pr11        the strategy only when a request names it
#   ./pr11/cc.sh prdef    PR head    + default.replica.movement.strategies=OneReplicaPerPartition,Base
#   ./pr11/cc.sh base     merge base b2bea48e  $BUILDS_DIR/cc-pr10-base   (shared, read-only, never rebuilt)
#   ./pr11/cc.sh          which cell is serving
# There is no base counterpart of prdef: the base build cannot load a class it does not contain.
. "$(dirname "$0")/../lib.sh"
PRN=11; . "$LAB/prkit.sh"
C="${1:-}"
case "$C" in
  "")    echo "serving: $(cell)"; [ -f "$STAMP" ] && sed 's/^/  /' "$STAMP"; exit 0 ;;
  pr)    REPO=$BUILDS_DIR/cc-pr11;       WANT=cc150296; OV=pr11.properties ;;
  prdef) REPO=$BUILDS_DIR/cc-pr11;       WANT=cc150296; OV=pr11-default.properties ;;
  base)  REPO=$BUILDS_DIR/cc-pr10-base;  WANT=b2bea48e; OV=pr11.properties ;;
  *) echo "FATAL: cell must be pr | prdef | base"; exit 1 ;;
esac
ensure_build "$REPO" "$WANT"   # builds it first if it is not there yet
[ -z "$(git -C "$REPO" status --porcelain --untracked-files=no)" ] || { echo "FATAL: $REPO has local changes"; exit 1; }
if [ "$(cell)" = "$C" ] && [ "${RESTART:-0}" != 1 ]; then echo "already on :9090: $C"; exit 0; fi
st=$(exec_state); case "$st" in NO_TASK_IN_PROGRESS|UNREACHABLE) ;; *) echo "FATAL: executor is $st"; exit 1 ;; esac
cc_start "$C" "$REPO" "$PD/overlays/$OV"
v=$({ grep -E '^default.replica.movement.strategies=' "$PD/overlays/$OV" || true; } | tail -1 | cut -d= -f2-)
echo "  default.replica.movement.strategies: ${v:-<repo default: Base>}"
