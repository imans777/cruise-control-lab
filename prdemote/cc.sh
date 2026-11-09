#!/usr/bin/env bash
# Put the demotion cell on :9090.
#   ./prdemote/cc.sh ea   $BUILDS_DIR/cc-ea-lab-pr40 = experiment-all 0f8bfdd8, before #18 (frozen; $BUILDS_DIR/cc-ea-lab moved to 9aa7e46d)
#   ./prdemote/cc.sh pr18isr  $BUILDS_DIR/cc-pr18-isr = fork PR #18 + "only to in-sync replicas" (d224ce5f, on main f63d19c3)
#   ./prdemote/cc.sh ea18  $BUILDS_DIR/cc-ea-lab-9aa7e46d = experiment-all 9aa7e46d (+ (PR#18), (Integration PR#18 -> PR#6))
#   ./prdemote/cc.sh      which cell is serving
. "$(dirname "$0")/../lib.sh"
PRN=demote; . "$LAB/prkit.sh"
C="${1:-}"
case "$C" in
  "") echo "serving: $(cell)"; [ -f "$STAMP" ] && sed 's/^/  /' "$STAMP"; exit 0 ;;
  ea) REPO=$BUILDS_DIR/cc-ea-lab-pr40; WANT=0f8bfdd8 ;;
  pr18isr) REPO=$BUILDS_DIR/cc-pr18-isr; WANT=d224ce5f ;;
  ea18) REPO=$BUILDS_DIR/cc-ea-lab-9aa7e46d; WANT=9aa7e46d ;;
  *)  echo "FATAL: cell must be ea, pr18isr or ea18"; exit 1 ;;
esac
ensure_build "$REPO" "$WANT"   # builds it first if it is not there yet
[ -z "$(git -C "$REPO" status --porcelain --untracked-files=no)" ] || { echo "FATAL: $REPO has local changes"; exit 1; }
if [ "$(cell)" = "$C" ] && [ "${RESTART:-0}" != 1 ]; then echo "already on :9090: $C"; exit 0; fi
st=$(exec_state); case "$st" in NO_TASK_IN_PROGRESS|UNREACHABLE) ;; *) echo "FATAL: executor is $st"; exit 1 ;; esac
cc_start "$C" "$REPO" "$PD/overlays/ea.properties"
