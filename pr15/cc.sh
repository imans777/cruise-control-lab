#!/usr/bin/env bash
# Put one cell of the PR #15 A/B on :9090.
#
#   ./pr15/cc.sh pr         PR head  cbd09850  $BUILDS_DIR/cc-pr15   the three new keys at their defaults
#   ./pr15/cc.sh resume     PR head  resume.interrupted.execution.on.startup=true
#   ./pr15/cc.sh noop       PR head  executor.state.store.class=...NoopExecutionStateStore
#   ./pr15/cc.sh altpath    PR head  executor.state.file.path=<lab>/pr15/runs/altstate/sub/executionState.json
#   ./pr15/cc.sh badclass   PR head  executor.state.store.class=lab.NoSuchStore   (must FAIL to start)
#   ./pr15/cc.sh emptypath  PR head  executor.state.file.path=<empty>             (must FAIL to start)
#   ./pr15/cc.sh base       merge base b2bea48e  $BUILDS_DIR/cc-pr10-base   (git merge-base cbd09850 origin/main)
#   ./pr15/cc.sh basebad    merge base + all three keys, the class invalid -> base ignores them
#   ./pr15/cc.sh term       SIGTERM this PR's Cruise Control, timed
#   ./pr15/cc.sh kill9      kill -9 it
#   ./pr15/cc.sh            which cell is serving, and the state file
#
# The base is b2bea48e, NOT fc85868e as the earlier pr15/README.md said (that is PR #30's
# base, the fork's later main). $BUILDS_DIR/cc-pr10-base is shared with the PR #10/#2 labs:
# read-only here, never rebuilt.
#
# The state file. FileExecutionStateStore writes executor.state.file.path, default
# "fileStore/executionState.json", RELATIVE to the JVM's cwd -- start-cc.sh cd's into the
# worktree, so it is $BUILDS_DIR/cc-pr15/fileStore/executionState.json for every PR cell but
# altpath. A PR cell reads it at startup and ACTS on it (cleans throttles, or resumes), so
# starting a PR cell while it exists is refused unless KEEP_STATE=1 says that is the point
# -- otherwise a leftover of one scenario silently becomes the input of the next.
#
# A switch stops the running Cruise Control with SIGTERM, which is itself a PR #15 event
# (a graceful shutdown KEEPS the state). Switching while an execution runs is refused
# unless FORCE=1.
#
# Every cell: pr25/log4j2-rpc.properties (the AdminClient call ledger, logs/adminclient.log)
# and pr29's LabAlertLogNotifier on the classpath (the default notifier drops every alert,
# and PR #15 reports every recovery through it). OPERATION_LOG lines (the recovery summary,
# "interrupted execution is cleaned up") go to the console -- i.e. this start's .out -- and
# to logs/kafkacruisecontrol-operation.log, never to kafkacruisecontrol.log.
. "$(dirname "$0")/../lib.sh"
PRN=15; . "$LAB/prkit.sh"

# PR15_REPO=$BUILDS_DIR/cc-pr15-v2 runs the PR cells on the v2 build (the fixes of 2026-10-28) instead of cbd09850.
PR_REPO=${PR15_REPO:-$BUILDS_DIR/cc-pr15}
BASE_REPO=$BUILDS_DIR/cc-pr10-base
DEFAULT_STATE="$PR_REPO/fileStore/executionState.json"
ALT_STATE="$D/altstate/sub/executionState.json"
P=com.linkedin.kafka.cruisecontrol.executor.persistence

C="${1:-}"
case "$C" in
  "")    echo "serving: $(cell)"; [ -f "$STAMP" ] && sed 's/^/  /' "$STAMP"
         python3 "$PD/state.py" show; exit 0 ;;
  term)  cc_term; exit 0 ;;
  kill9) cc_kill9; exit 0 ;;
  pr|resume|noop|badclass|emptypath) REPO=$PR_REPO;  STATEF=$DEFAULT_STATE ;;
  altpath)                           REPO=$PR_REPO;  STATEF=$ALT_STATE ;;
  base|basebad)                      REPO=$BASE_REPO; STATEF=none ;;
  *) echo "FATAL: cell must be pr | resume | noop | altpath | badclass | emptypath | base | basebad | term | kill9"; exit 1 ;;
esac

if [ "$(cell)" = "$C" ] && [ "${RESTART:-0}" != 1 ]; then
  echo "already on :9090: $C (pid $(cc_pid)). RESTART=1 to restart it."; exit 0
fi
st=$(exec_state)
if [ "$st" != NO_TASK_IN_PROGRESS ] && [ "$st" != UNREACHABLE ] && [ "${FORCE:-0}" != 1 ]; then
  echo "FATAL: the executor is $st. Switching now SIGTERMs it mid-execution, which changes"
  echo "       what PR #15 persists. FORCE=1 if that is what you want."; exit 1
fi
if [ "$STATEF" != none ] && [ -f "$STATEF" ] && [ "${KEEP_STATE:-0}" != 1 ]; then
  echo "FATAL: $STATEF exists, and this cell would recover it at startup."
  echo "       KEEP_STATE=1 to start on it deliberately, or ./pr15/run.sh clearstate."
  exit 1
fi

OV="$D/overlays/overlay-$C.properties"
{
  cat "$PD/overlays/overlay-pr15-common.properties"
  echo; echo "# --- cell: $C"
  case "$C" in
    resume)    echo "resume.interrupted.execution.on.startup=true" ;;
    noop)      echo "executor.state.store.class=$P.NoopExecutionStateStore" ;;
    altpath)   echo "executor.state.file.path=$ALT_STATE" ;;
    badclass)  echo "executor.state.store.class=lab.NoSuchStore" ;;
    emptypath) echo "executor.state.file.path=" ;;
    basebad)   echo "executor.state.store.class=lab.NoSuchStore"
               echo "executor.state.file.path=fileStore/executionState.json"
               echo "resume.interrupted.execution.on.startup=true" ;;
  esac
} > "$OV"

# JAVA_HOME and JAVA come from lib.sh (local.env, java_home, or java on PATH)
case "$C" in badclass|emptypath) export EXPECT_FAIL=1 UP_LIMIT=45 ;; esac
CLASSPATH="$LAB/pr29/notifier/classes" cc_start "$C" "$REPO" "$OV" "$LAB/pr25/log4j2-rpc.properties"
if [ "${EXPECT_FAIL:-0}" = 1 ]; then
  out=$(ls -t "$D/logs/cc-$C-"*.out | head -1)
  echo "  expected to fail -- the cause, from $(basename "$out"):"
  grep -E 'Exception|cannot be empty|Invalid value' "$out" | grep -v '^\s*at ' | head -4 | cut -c1-300 | sed 's/^/    /'
  exit 0
fi
printf 'state\t%s\n' "$STATEF" >> "$STAMP"
echo "  in force (last definition wins):"
for k in executor.state.store.class executor.state.file.path resume.interrupted.execution.on.startup; do
  v=$({ grep -E "^$k=" "$OV" || true; } | tail -1 | cut -d= -f2-)
  printf '    %-42s %s\n' "$k" "${v:-<default>}"
done
