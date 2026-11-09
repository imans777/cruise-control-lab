#!/usr/bin/env bash
# Put one cell of the PR #35 A/B on :9090.
#   ./pr35/cc.sh                      what is serving
#   ./pr35/cc.sh <pr|base> [cell]     cell = an overlay in pr35/overlays/ (default: lab)
#   lab     the JBOD lab as it is (cc/overlay-main.properties): log dirs are bind mounts of the host's disk
#   mini-*  the tmpfs mini cluster (pr35/mini/), one real filesystem per log dir -- see pr35/README.md
# pr = $BUILDS_DIR/cc-pr35 (branch lab/pr35-head = fork PR #35 head 6d8f856c); base = $BUILDS_DIR/cc-pr35-base (f63d19c3, its merge base).
. "$(dirname "$0")/../lib.sh"
PRN=35; . "$LAB/prkit.sh"
S="${1:-}"; V="${2:-lab}"
case "$S" in
  "")   echo "serving: $(cell)"; [ -f "$STAMP" ] && sed 's/^/  /' "$STAMP"; exit 0 ;;
  pr)   REPO=$BUILDS_DIR/cc-pr35;      WANT=6d8f856c ;;
  base) REPO=$BUILDS_DIR/cc-pr35-base; WANT=f63d19c3 ;;
  *) echo "FATAL: side must be pr | base"; exit 1 ;;
esac
[ -f "$PD/overlays/$V.properties" ] || { echo "FATAL: no cell '$V' (pr35/overlays/$V.properties)"; exit 1; }
ensure_build "$REPO" "$WANT"   # builds it first if it is not there yet
C="$S-$V"
if [ "$(cell)" = "$C" ] && [ "${RESTART:-0}" != 1 ]; then echo "already on :9090: $C"; exit 0; fi
st=$(exec_state); case "$st" in NO_TASK_IN_PROGRESS|UNREACHABLE) ;; *) echo "FATAL: executor is $st"; exit 1 ;; esac
cc_start "$C" "$REPO" "$PD/overlays/$V.properties" "${LOG4J35:-$LAB/cc/log4j2-lab.properties}"
