#!/usr/bin/env bash
# Put one cell of the #15-gaps lab (gaps 1-7, 9, 12; 2026-11-04) on :9090.
#
#   ./pr15gaps/cc.sh <cell>     n* = NEW build $BUILDS_DIR/cc-ea-p15g (branch ea-p15g)
#                               o* = OLD build $BUILDS_DIR/cc-ea-lab-pr40 (experiment-all 0f8bfdd8's tree) -- the A/B side
#     n  / o      resume off
#     nr / or     resume on
#     nt / ot     resume off, interrupted.execution.cleanup.timeout.ms=60000
#     na / oa     resume on, resume.interrupted.execution.max.age.ms=60000
#     nc / oc     resume on, resume.interrupted.execution.max.count=1
#     nj / oj     resume on, PR #13's adjuster on (max 2 MB/s)
#     nq / oq     resume on, PR #39's overlay (queue_rebalance_disk on the stacked layout)
#   ./pr15gaps/cc.sh term|kill9   SIGTERM / kill -9 this lab's Cruise Control
#   ./pr15gaps/cc.sh              which cell is serving, and its state file
#
# Every n* cell checkpoints at least every 15 s (executor.state.checkpoint.interval.ms; the old build ignores the key).
# A cell reads <repo>/fileStore/executionState.json at startup and ACTS on it: refused while it exists unless KEEP_STATE=1.
. "$(dirname "$0")/../lib.sh"
PRN=15gaps; . "$LAB/prkit.sh"

NEW=$BUILDS_DIR/cc-ea-p15g
OLD=$BUILDS_DIR/cc-ea-lab-pr40
C="${1:-}"
repo_of() { case "$1" in n*) echo "$NEW" ;; o*) echo "$OLD" ;; esac; }

case "$C" in
  "")    echo "serving: $(cell)"; [ -f "$STAMP" ] && sed 's/^/  /' "$STAMP"
         for r in "$NEW" "$OLD"; do f="$r/fileStore/executionState.json"
           if [ -f "$f" ]; then echo "  state file $f:"; STATE_PATH="$f" python3 "$LAB/pr15/state.py" show | sed 's/^/    /'
           else echo "  state file $f: none"; fi; done; exit 0 ;;
  term)  cc_term; exit 0 ;;
  kill9) cc_kill9; exit 0 ;;
  n|o|nr|or|nt|ot|na|oa|nc|oc|nj|oj|nq|oq) ;;
  *) echo "FATAL: cell must be n|nr|nt|na|nc|nj|nq (new) or o|or|ot|oa|oc|oj|oq (old) | term | kill9"; exit 1 ;;
esac
R=$(repo_of "$C")
STATEF="$R/fileStore/executionState.json"

if [ "$(cell)" = "$C" ] && [ "${RESTART:-0}" != 1 ]; then
  echo "already on :9090: $C (pid $(cc_pid)). RESTART=1 to restart it."; exit 0
fi
st=$(exec_state)
if [ "$st" != NO_TASK_IN_PROGRESS ] && [ "$st" != UNREACHABLE ] && [ "${FORCE:-0}" != 1 ]; then
  echo "FATAL: the executor is $st. Switching now SIGTERMs it. FORCE=1 if that is what you want."; exit 1
fi
if [ -f "$STATEF" ] && [ "${KEEP_STATE:-0}" != 1 ]; then
  echo "FATAL: $STATEF exists, and cell $C would recover it at startup."
  echo "       KEEP_STATE=1 to start on it deliberately, or ./pr15gaps/run.sh clearstate."
  exit 1
fi

OV="$D/overlays/overlay-$C.properties"
mkdir -p "$D/overlays"
{
  case "$C" in
    nq|oq) cat "$LAB/pr39/overlays/pr39.properties" ;;
    *)     cat "$LAB/pr30/overlays/overlay-pr30.properties" ;;
  esac
  echo; echo "# --- #15 gaps: every alert and notification to the log (LAB-EXECUTOR-ALERT / -NOTIFICATION)"
  echo "executor.notifier.class=lab.LabAlertLogNotifier"
  echo "executor.state.checkpoint.interval.ms=15000"
  case "$C" in
    n|o) ;;
    nt|ot) echo "interrupted.execution.cleanup.timeout.ms=60000" ;;
    *)  echo "resume.interrupted.execution.on.startup=true" ;;
  esac
  case "$C" in
    na|oa) echo "resume.interrupted.execution.max.age.ms=60000" ;;
    nc|oc) echo "resume.interrupted.execution.max.count=1" ;;
    nj|oj) echo "concurrency.adjuster.replication.throttle.enabled=true"
           # at most 2 MB/s: the move then runs long enough to be killed mid-flight
           echo "concurrency.adjuster.max.replication.throttle=2097152"
           # an adjuster run every 30 s (10 s x 3 MinISR checks), so a scenario sees it act
           echo "concurrency.adjuster.interval.ms=30000" ;;
  esac
} > "$OV"

# JAVA_HOME and JAVA come from lib.sh (local.env, java_home, or java on PATH)
CLASSPATH="$LAB/pr29/notifier/classes" cc_start "$C" "$R" "$OV" "$LAB/pr25/log4j2-rpc.properties"
printf 'state\t%s\n' "$STATEF" >> "$STAMP"
grep -E '^(resume|interrupted|concurrency\.adjuster|executor\.state)\.' "$OV" | sed 's/^/  /' || true
