#!/usr/bin/env bash
# Put one side of the PR #30 A/B on :9090.
#
#   ./pr30/cc.sh pr      PR head   ba74af5b  $BUILDS_DIR/cc-pr30
#   ./pr30/cc.sh base    its base  fc85868e  $BUILDS_DIR/cc-pr30-base   (the FORK's main; git merge-base)
#   ./pr30/cc.sh term    SIGTERM this PR's Cruise Control, timed
#   ./pr30/cc.sh kill9   kill -9 it
#   ./pr30/cc.sh         which side is serving
#
# One overlay for both (pr30/overlays/overlay-pr30.properties) -- the PR adds no config key.
# Both run pr25/log4j2-rpc.properties: ReplicationThrottleHelper at DEBUG and the AdminClient
# call ledger in logs/adminclient.log. Without it base's uncapped backoff is invisible, because
# base logs nothing at all while it waits.
#
# Switching while an execution runs is refused unless FORCE=1, and then it is kill -9, never
# SIGTERM: a graceful shutdown mid-execution is scenario 9's deadlock on base and would leave
# its throttles behind as a side effect of the switch.
. "$(dirname "$0")/../lib.sh"
PRN=30; . "$LAB/prkit.sh"

C="${1:-}"
case "$C" in
  "")    echo "serving: $(cell)"; [ -f "$STAMP" ] && sed 's/^/  /' "$STAMP"; exit 0 ;;
  term)  cc_term; exit 0 ;;
  kill9) cc_kill9; exit 0 ;;
  pr)    REPO=$BUILDS_DIR/cc-pr30;      WANT=ba74af5b ;;
  base)  REPO=$BUILDS_DIR/cc-pr30-base; WANT=fc85868e ;;
  *) echo "FATAL: side must be pr | base | term | kill9"; exit 1 ;;
esac
ensure_build "$REPO" "$WANT"   # builds it first if it is not there yet

if [ "$(cell)" = "$C" ] && [ "${RESTART:-0}" != 1 ]; then
  echo "already on :9090: $C (pid $(cc_pid)). RESTART=1 to restart it."; exit 0
fi
st=$(exec_state)
if [ "$st" != NO_TASK_IN_PROGRESS ] && [ "$st" != UNREACHABLE ]; then
  [ "${FORCE:-0}" = 1 ] || { echo "FATAL: the executor is $st. FORCE=1 kill -9's it instead of a SIGTERM."; exit 1; }
  cc_kill9
fi
cc_start "$C" "$REPO" "$PD/overlays/overlay-pr30.properties" "$LAB/pr25/log4j2-rpc.properties"
