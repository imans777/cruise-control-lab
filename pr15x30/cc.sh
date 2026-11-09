#!/usr/bin/env bash
# Put one cell of the PR #15 x PR #30 lab on :9090.
#
#   ./pr15x30/cc.sh x       the STACK: #15 cherry-picked onto #30   $BUILDS_DIR/cc-pr15x30  resume off (default)
#   ./pr15x30/cc.sh xr      the stack, resume.interrupted.execution.on.startup=true
#   ./pr15x30/cc.sh w       the stack + WIRING (lab/pr15x30-wired, $BUILDS_DIR/cc-pr15x30w): #30's record of throttles it could
#                           not remove yet is persisted (executionState.json.throttles) and #15's recovery cleanup goes through it
#   ./pr15x30/cc.sh wr      the wired stack, resume on
#   ./pr15x30/cc.sh p30     PR #30 alone  ba74af5b  $BUILDS_DIR/cc-pr30      (reference: no persisted state)
#   ./pr15x30/cc.sh p15     PR #15 alone  cbd09850  $BUILDS_DIR/cc-pr15      (reference: base's throttle code)
#   ./pr15x30/cc.sh p15r    PR #15 alone, resume on
#   ./pr15x30/cc.sh term    SIGTERM this lab's Cruise Control, timed
#   ./pr15x30/cc.sh kill9   kill -9 it
#   ./pr15x30/cc.sh         which cell is serving, and the state file of every build
#
# The stack is lab/pr15x30: ba74af5b (#30) + #15's 5 commits + one local commit that turns
# #15's AdminClient into Admin (upstream #2446 landed between #15's base and #30's). Never pushed.
#
# A cell that has PR #15 in it reads <worktree>/fileStore/executionState.json at startup and
# ACTS on it (cleans throttles, or resumes), so starting one while that file exists is refused
# unless KEEP_STATE=1 -- a leftover of one scenario must not silently become the next one's input.
# A switch stops the running Cruise Control with SIGTERM, which is itself an event here (#15
# keeps the file, #30 rolls back); switching while an execution runs is refused unless FORCE=1.
#
# One overlay for every cell: pr30's (topic_configuration on the scratch pair, 5 s ticks, no
# default throttle) + pr29's LabAlertLogNotifier, so #15's recovery alerts reach the log.
. "$(dirname "$0")/../lib.sh"
PRN=15x30; . "$LAB/prkit.sh"

STACK=$BUILDS_DIR/cc-pr15x30
WIRED=$BUILDS_DIR/cc-pr15x30w

C="${1:-}"
case "$C" in
  "")    echo "serving: $(cell)"; [ -f "$STAMP" ] && sed 's/^/  /' "$STAMP"
         for r in $STACK $WIRED $BUILDS_DIR/cc-pr15; do
           f="$r/fileStore/executionState.json"
           if [ -f "$f" ]; then echo "  state file $f:"; STATE_PATH="$f" python3 "$LAB/pr15/state.py" show | sed 's/^/    /'
           else echo "  state file $f: none"; fi
           [ -f "$f.throttles" ] && echo "  retained throttles $f.throttles: $(cat "$f.throttles" | head -c 300)"
         done; exit 0 ;;
  term)  cc_term; exit 0 ;;
  kill9) cc_kill9; exit 0 ;;
  x|xr)     R=$STACK;                      WANT= ;;
  w|wr)     R=$WIRED;                      WANT= ;;
  p30)      R=$BUILDS_DIR/cc-pr30;  WANT=ba74af5b ;;
  p15|p15r) R=$BUILDS_DIR/cc-pr15;  WANT=cbd09850 ;;
  *) echo "FATAL: cell must be x | xr | w | wr | p30 | p15 | p15r | term | kill9"; exit 1 ;;
esac
if [ -n "$WANT" ]; then
  ensure_build "$R" "$WANT"   # builds it first if it is not there yet
fi

if [ "$(cell)" = "$C" ] && [ "${RESTART:-0}" != 1 ]; then
  echo "already on :9090: $C (pid $(cc_pid)). RESTART=1 to restart it."; exit 0
fi
st=$(exec_state)
if [ "$st" != NO_TASK_IN_PROGRESS ] && [ "$st" != UNREACHABLE ] && [ "${FORCE:-0}" != 1 ]; then
  echo "FATAL: the executor is $st. Switching now SIGTERMs it mid-execution. FORCE=1 if that is what you want."; exit 1
fi
# experiment-all/run.sh serves its build in place of this worktree (start-cc.sh's EA_REPO/EA_REPLACES): the state file is there then.
SR="$R"; if [ -n "${EA_REPO:-}" ] && [ "${EA_REPLACES:-}" = "$R" ]; then SR="$EA_REPO"; fi
STATEF="$SR/fileStore/executionState.json"
if [ "$C" != p30 ] && { [ -f "$STATEF" ] || [ -f "$STATEF.throttles" ]; } && [ "${KEEP_STATE:-0}" != 1 ]; then
  echo "FATAL: $STATEF (or its .throttles) exists, and cell $C would recover it at startup."
  echo "       KEEP_STATE=1 to start on it deliberately, or ./pr15x30/run.sh clearstate."
  exit 1
fi

OV="$D/overlays/overlay-$C.properties"
{
  cat "$LAB/pr30/overlays/overlay-pr30.properties"
  echo; echo "# --- PR #15 x #30: every alert and notification to the log (LAB-EXECUTOR-ALERT / -NOTIFICATION)"
  echo "executor.notifier.class=lab.LabAlertLogNotifier"
  case "$C" in xr|wr|p15r) echo "resume.interrupted.execution.on.startup=true" ;; esac
} > "$OV"

# JAVA_HOME and JAVA come from lib.sh (local.env, java_home, or java on PATH)
CLASSPATH="$LAB/pr29/notifier/classes" cc_start "$C" "$R" "$OV" "$LAB/pr25/log4j2-rpc.properties"
printf 'state\t%s\n' "$STATEF" >> "$STAMP"
case "$C" in xr|wr|p15r) echo "  resume on startup: true" ;; p30) echo "  (no PR #15 in this build)" ;; *) echo "  resume on startup: false (default)" ;; esac
