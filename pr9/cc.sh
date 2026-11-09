#!/usr/bin/env bash
# Put one cell of the PR #9 idle-exception A/B on :9090 (review comment 6500892522).
#   ./pr9/cc.sh before   fork PR #9 BEFORE the fix  d69f4f3f  $BUILDS_DIR/cc-pr9-before (lab/pr9-before-idle-fix)
#   ./pr9/cc.sh after    fork PR #9 WITH the fix    c4224ef0  $BUILDS_DIR/cc-pr13-pr9   (fork-pr9-stacked)
#   ./pr9/cc.sh          which cell is serving
# Both: PR #13's throttle adjuster DISABLED, so the budget is PR #9's own path (constant replication_throttle,
# replica.movement.throttle.write.rate.margin 0.2). The strategy is chosen per request, never by default.
. "$(dirname "$0")/../lib.sh"
PRN=9; . "$LAB/prkit.sh"
C="${1:-}"
case "$C" in
  "")     echo "serving: $(cell)"; [ -f "$STAMP" ] && sed 's/^/  /' "$STAMP"; exit 0 ;;
  before) REPO=$BUILDS_DIR/cc-pr9-before; WANT=d69f4f3f ;;
  after)  REPO=$BUILDS_DIR/cc-pr13-pr9;   WANT=c4224ef0 ;;
  *) echo "FATAL: cell must be before | after"; exit 1 ;;
esac
ensure_build "$REPO" "$WANT"   # builds it first if it is not there yet
[ -z "$(git -C "$REPO" status --porcelain --untracked-files=no)" ] || { echo "FATAL: $REPO has local changes"; exit 1; }
if [ "$(cell)" = "$C" ] && [ "${RESTART:-0}" != 1 ]; then echo "already on :9090: $C"; exit 0; fi
st=$(exec_state); case "$st" in NO_TASK_IN_PROGRESS|UNREACHABLE) ;; *) echo "FATAL: executor is $st"; exit 1 ;; esac
OV="$PD/overlays/pr9.properties"
cat "$LAB/pr13/overlays/base.properties" "$PD/overlays/adjuster-off.properties" > "$OV"
# pr13x9's log4j: the planner's "Found ready task" DEBUG line timestamps every admission.
cc_start "$C" "$REPO" "$OV" "$LAB/pr13x9/log4j2-x9.properties"
