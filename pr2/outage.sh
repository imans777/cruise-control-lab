#!/usr/bin/env bash
# PR #2 + the no-response fix (BUGS-TO-FIX "NEW / Backend 1"): intra-broker movements whose broker does not respond.
#
#   ./pr2/outage.sh        list the scenarios
#   ./pr2/outage.sh N      run scenario N (a real dryrun=false rebalance_disk, reset afterwards)
#   ./pr2/outage.sh reset  restore the designed START layout
#
# The outage is `docker pause cclab-kafka2` for a few seconds (under the session timeout, so the
# broker stays in the metadata): every request to it times out, as on a lost connection.
. "$(dirname "$0")/../lib.sh"
need_docker
require_profile_built

usage() {
  cat <<'EOF'
------------------------------------------------------------------
PR #2 outage A/B   fix  $BUILDS_DIR/cc-pr2-dead (PR #2 + fix)   head  $BUILDS_DIR/cc-pr2-head (bb47dc91)

  1  fix:  rebalance_disk (2 big moves per broker, one at a time); broker 2
           stops responding 10 x 6 s mid-move.
           Expect: no DEAD task, 1 move at a time per broker, all moves done.
  2  head: the same. Expect (the bug): DEAD "destination disk is down",
           the move finishes anyway, and 2 moves at once on broker 2.
  3  fix:  stop the execution while broker 2 does not respond.
           Expect: once it responds, its in-flight moves are rolled back.
  4  head: the same. Expect (the bug): "Skip cancelling", the moves finish.

  reset   restore START (./topics.sh --no-prefill + elect)
  fix | head   just switch the build serving :9090
------------------------------------------------------------------
EOF
}

reset_layout() {
  hr; echo "reset: back to the designed START layout"
  ./throttle.sh 4 >/dev/null
  ./topics.sh --no-prefill 2>&1 | tail -3
  ./elect.sh >/dev/null 2>&1 || true
  ./status.sh 2>&1 | grep -E 'placement OK|MISMATCH|leadership OK|WRONG LEADER' | head -4
}

side() { "$LAB/pr2/cc.sh" "$1"; wait_model_ready 23 400; }

run() {   # <side> <label> <mode>
  hr; echo "$2"
  ./throttle.sh 2 >/dev/null          # 5 MB/s per broker: a ~190 MB hot move takes about a minute
  side "$1"
  python3 "$LAB/pr2/outage.py" "$2" "$3"
  reset_layout
}

case "${1:-}" in
  ""|-h|--help|help) usage ;;
  1) run fix  o1-track-fix  track ;;
  2) run head o2-track-head track ;;
  3) run fix  o3-stop-fix   stop ;;
  4) run head o4-stop-head  stop ;;
  reset) reset_layout ;;
  fix|head) side "$1" ;;
  *) usage; echo "FATAL: unknown scenario '$1'"; exit 1 ;;
esac
