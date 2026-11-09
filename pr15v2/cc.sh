#!/usr/bin/env bash
# Put one cell of the PR #15 v2 lab (the fixes of 2026-10-28, rebased on main) on :9090.
#
#   ./pr15v2/cc.sh v       $BUILDS_DIR/cc-pr15-v2 (branch pr15-fixes)  resume off (default)
#   ./pr15v2/cc.sh vr      the same, resume.interrupted.execution.on.startup=true
#   ./pr15v2/cc.sh vt      resume off, interrupted.execution.cleanup.timeout.ms=60000
#   ./pr15v2/cc.sh term    SIGTERM this lab's Cruise Control, timed
#   ./pr15v2/cc.sh kill9   kill -9 it
#   ./pr15v2/cc.sh         which cell is serving, and the state file
#
# The cell reads $BUILDS_DIR/cc-pr15-v2/fileStore/executionState.json at startup and ACTS on it,
# so starting one while it exists is refused unless KEEP_STATE=1.
# Overlay: pr30's (the scratch pair, 5 s ticks, no default throttle) + pr29's LabAlertLogNotifier.
. "$(dirname "$0")/../lib.sh"
PRN=15v2; . "$LAB/prkit.sh"

R=$BUILDS_DIR/cc-pr15-v2
# experiment-all/run.sh serves its build in place of this worktree (start-cc.sh's EA_REPO/EA_REPLACES): the state file is there then.
SR="$R"; if [ -n "${EA_REPO:-}" ] && [ "${EA_REPLACES:-}" = "$R" ]; then SR="$EA_REPO"; fi
STATEF="$SR/fileStore/executionState.json"

C="${1:-}"
case "$C" in
  "")    echo "serving: $(cell)"; [ -f "$STAMP" ] && sed 's/^/  /' "$STAMP"
         if [ -f "$STATEF" ]; then echo "  state file $STATEF:"; STATE_PATH="$STATEF" python3 "$LAB/pr15/state.py" show | sed 's/^/    /'
         else echo "  state file $STATEF: none"; fi; exit 0 ;;
  term)  cc_term; exit 0 ;;
  kill9) cc_kill9; exit 0 ;;
  v|vr|vt|va) ;;
  *) echo "FATAL: cell must be v | vr | vt | va | term | kill9"; exit 1 ;;
esac

if [ "$(cell)" = "$C" ] && [ "${RESTART:-0}" != 1 ]; then
  echo "already on :9090: $C (pid $(cc_pid)). RESTART=1 to restart it."; exit 0
fi
st=$(exec_state)
if [ "$st" != NO_TASK_IN_PROGRESS ] && [ "$st" != UNREACHABLE ] && [ "${FORCE:-0}" != 1 ]; then
  echo "FATAL: the executor is $st. Switching now SIGTERMs it. FORCE=1 if that is what you want."; exit 1
fi
if [ -f "$STATEF" ] && [ "${KEEP_STATE:-0}" != 1 ]; then
  echo "FATAL: $STATEF exists, and cell $C would recover it at startup."
  echo "       KEEP_STATE=1 to start on it deliberately, or ./pr15v2/run.sh clearstate."
  exit 1
fi

OV="$D/overlays/overlay-$C.properties"
mkdir -p "$D/overlays"
{
  cat "$LAB/pr30/overlays/overlay-pr30.properties"
  echo; echo "# --- PR #15 v2: every alert and notification to the log (LAB-EXECUTOR-ALERT / -NOTIFICATION)"
  echo "executor.notifier.class=lab.LabAlertLogNotifier"
  case "$C" in
    vr) echo "resume.interrupted.execution.on.startup=true" ;;
    vt) echo "interrupted.execution.cleanup.timeout.ms=60000" ;;
    # experiment-all's sF.sh: PR #13's adjuster throttles an execution that has no replication throttle (Integration PR#15 -> PR#13)
    va) echo "concurrency.adjuster.replication.throttle.enabled=true"
        # at most 2 MB/s: the move then runs long enough to be killed mid-flight (at its headroom it is done in ~1 s)
        echo "concurrency.adjuster.max.replication.throttle=2097152" ;;
  esac
} > "$OV"

# JAVA_HOME and JAVA come from lib.sh (local.env, java_home, or java on PATH)
CLASSPATH="$LAB/pr29/notifier/classes" cc_start "$C" "$R" "$OV" "$LAB/pr25/log4j2-rpc.properties"
printf 'state\t%s\n' "$STATEF" >> "$STAMP"
grep -E '^(resume|interrupted)\.' "$OV" | sed 's/^/  /' || echo "  defaults (resume off, cleanup timeout 1 h)"
