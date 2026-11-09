#!/usr/bin/env bash
# Restart Cruise Control on one side of the PR #25 A/B, backgrounded and waited
# for, so a driver can switch sides without a second terminal.
#
#   ./pr25/cc.sh pr        PR #25 head  $BUILDS_DIR/cc-pr25       7d5c6f48
#   ./pr25/cc.sh base      its base     $BUILDS_DIR/cc-base       24a555b6
#   ./pr25/cc.sh pr30      PR #30 head  $BUILDS_DIR/cc-pr30       ba74af5b
#   ./pr25/cc.sh pr30base  its base     $BUILDS_DIR/cc-pr30-base  fc85868e (the FORK's main)
#   ./pr25/cc.sh pr15      PR #15 head  $BUILDS_DIR/cc-pr15       cbd09850
#
# PR #15 "Persist execution state and recover interrupted executions after restart"
# is the third build in this area and the only one that addresses the CRASH case:
# it persists the execution (FileExecutionStateStore -> fileStore/executionState.json,
# on by default) and on startup runs InterruptedExecutionCleanupRunnable, which waits
# for the interrupted execution's in-flight reassignments to finish and THEN removes
# their throttles. resume.interrupted.execution.on.startup defaults to FALSE, so the
# default path is clean-up-and-forget rather than resume.
#
# PR #30 is a different attack on the same class: it does NOT batch, it fixes the
# hang (inherited sources + a 30 s backoff cap + a WARN per failed read-back) and
# adds an in-memory AppliedThrottles record so throttles are swept on every exit
# path of an execution. Its base is the fork's main `fc85868e`, which is AHEAD of
# PR #25's base `24a555b6` -- hence its own base worktree rather than reusing
# cc-base.
#
# PR #25's merge base is 4ae60250 ("Future-proof for Kafka 4.4.0"). $BUILDS_DIR/cc-base
# sits on 24a555b6, its CHILD, and the only diff between them is build.gradle /
# buildSrc / settings.gradle (Maven Central publishing, JFrog removal) -- no
# runtime code, so it serves as the base side and no fourth worktree is needed.
# Verify that claim rather than trusting this comment:
#   git -C $BUILDS_DIR/cruise-control-main diff --stat 4ae60250 24a555b6
#
# Both sides run pr25/log4j2-rpc.properties, which is what makes the AdminClient
# call ledger (logs/adminclient.log) exist at all. Nothing else differs.
. "$(dirname "$0")/../lib.sh"

SIDE="${1:?usage: pr25/cc.sh <pr|base|pr30|pr30base>}"
case "$SIDE" in
  pr)       REPO=$BUILDS_DIR/cc-pr25 ;;
  base)     REPO=$BUILDS_DIR/cc-base ;;
  pr30)     REPO=$BUILDS_DIR/cc-pr30 ;;
  pr30base) REPO=$BUILDS_DIR/cc-pr30-base ;;
  pr15)     REPO=$BUILDS_DIR/cc-pr15 ;;
  *) echo "FATAL: side must be pr | base | pr30 | pr30base | pr15"; exit 1 ;;
esac
SRC="${OVERLAY_SRC:-pr25/overlays/overlay-pr25.properties}"

ensure_build "$REPO"   # builds it first if it is not there yet
pkill -f KafkaCruiseControlMain >/dev/null 2>&1 || true
# Jetty needs :9090 released before the next process binds it.
for i in $(seq 1 30); do pgrep -f KafkaCruiseControlMain >/dev/null || break; sleep 1; done

mkdir -p "$LAB/pr25/runs/logs"
OUT="$LAB/pr25/runs/logs/cc-$SIDE.out"
REPO="$REPO" OVERLAY="$LAB/$SRC" LOG4J="$LAB/pr25/log4j2-rpc.properties" \
  nohup "$LAB/start-cc.sh" > "$OUT" 2>&1 &

echo "starting '$SIDE'  repo=$REPO  overlay=$SRC"
for i in $(seq 1 90); do
  sleep 2
  curl -sS -m 5 -o /dev/null "$CC/state?substates=analyzer" 2>/dev/null && { echo "  :9090 answering after $((i * 2))s"; break; }
done
grep -E 'repo:|overlay:|log4j:' "$OUT" | head -3
# The ledger is the point of this side; if it is missing, every count below is 0
# for the wrong reason.
if [ -s "$LAB/logs/adminclient.log" ]; then
  echo "  ledger: logs/adminclient.log ($(wc -l < "$LAB/logs/adminclient.log" | tr -d ' ') lines)"
else
  echo "  WARNING: logs/adminclient.log is empty -- the RPC ledger is NOT recording."
fi
