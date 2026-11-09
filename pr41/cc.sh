#!/usr/bin/env bash
# Put one cell of the PR #41 A/B on :9090 (topic_configuration reports the load before the RF change).
#   ./pr41/cc.sh base   $BUILDS_DIR/cc-ea-lab-9aa7e46d  experiment-all 9aa7e46d, before (PR#41): the bug as first reported
#   ./pr41/cc.sh pr     $BUILDS_DIR/cc-ea-rf            experiment-all 9c54f088 = 9aa7e46d + (PR#41) after (PR#5)
#   ./pr41/cc.sh main   $BUILDS_DIR/cc-rf-load          fork PR #41 / upstream #2492 alone: main f63d19c3 + 41b0149d
#   ./pr41/cc.sh        which cell is serving
# All cells read pr41/overlays/pr41.properties. Cruise Control runs with a 512 MB heap (was 1 GB) to keep the host responsive.
. "$(dirname "$0")/../lib.sh"
PRN=41; . "$LAB/prkit.sh"
C="${1:-}"
case "$C" in
  "")   echo "serving: $(cell)"; [ -f "$STAMP" ] && sed 's/^/  /' "$STAMP"; exit 0 ;;
  base) REPO=$BUILDS_DIR/cc-ea-lab-9aa7e46d; WANT=9aa7e46d ;;
  pr)   REPO=$BUILDS_DIR/cc-ea-rf;           WANT=9c54f088 ;;
  main) REPO=$BUILDS_DIR/cc-rf-load;         WANT=41b0149d ;;
  *) echo "FATAL: cell must be base, pr or main"; exit 1 ;;
esac
ensure_build "$REPO" "$WANT"   # builds it first if it is not there yet
[ -z "$(git -C "$REPO" status --porcelain --untracked-files=no)" ] || { echo "FATAL: $REPO has local changes"; exit 1; }
if [ "$(cell)" = "$C" ] && [ "${RESTART:-0}" != 1 ]; then echo "already on :9090: $C"; exit 0; fi
st=$(exec_state); case "$st" in NO_TASK_IN_PROGRESS|UNREACHABLE) ;; *) echo "FATAL: executor is $st"; exit 1 ;; esac
export KAFKA_HEAP_OPTS="${KAFKA_HEAP_OPTS:--Xmx512m}"
cc_start "$C" "$REPO" "$PD/overlays/pr41.properties"
