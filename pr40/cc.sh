#!/usr/bin/env bash
# Put one cell of the PR #40 A/B on :9090 (remove_disks places the replicas with the intra-broker goals).
#   ./pr40/cc.sh base   $BUILDS_DIR/cc-ea-lab-0f3cd2de  experiment-all 0f3cd2de (frozen; cc-ea-lab moved on): remove_disks = IntraBrokerDiskCapacityGoal alone
#   ./pr40/cc.sh pr     $BUILDS_DIR/cc-ea-lab-pr40  experiment-all 0f8bfdd8 (pushed; same tree as the tested ad9f60fc): + (PR#40), (Integration PR#40 -> PR#16)
#   ./pr40/cc.sh        which cell is serving
# Both cells read pr40/overlays/pr40.properties.
. "$(dirname "$0")/../lib.sh"
PRN=40; . "$LAB/prkit.sh"
C="${1:-}"
case "$C" in
  "")  echo "serving: $(cell)"; [ -f "$STAMP" ] && sed 's/^/  /' "$STAMP"; exit 0 ;;
  base) REPO=$BUILDS_DIR/cc-ea-lab-0f3cd2de ;;
  pr)   REPO=$BUILDS_DIR/cc-ea-lab-pr40 ;;
  *) echo "FATAL: cell must be base or pr"; exit 1 ;;
esac
[ -z "$(git -C "$REPO" status --porcelain --untracked-files=no)" ] || { echo "FATAL: $REPO has local changes"; exit 1; }
if [ "$(cell)" = "$C" ] && [ "${RESTART:-0}" != 1 ]; then echo "already on :9090: $C"; exit 0; fi
st=$(exec_state); case "$st" in NO_TASK_IN_PROGRESS|UNREACHABLE) ;; *) echo "FATAL: executor is $st"; exit 1 ;; esac
cc_start "$C" "$REPO" "$PD/overlays/pr40.properties"
