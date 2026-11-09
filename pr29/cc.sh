#!/usr/bin/env bash
# Restart Cruise Control on one side of the PR #29 A/B, backgrounded and waited
# for, so a driver can switch sides without a second terminal.
#
#   ./pr29/cc.sh pr          PR head   $BUILDS_DIR/cc-pr29  d051f00d
#   ./pr29/cc.sh base        merge base $BUILDS_DIR/cc-base  24a555b6  (PR #29's EXACT base)
#   ./pr29/cc.sh notrack     PR head, partition.movement.progress.tracking.enabled=false
#   ./pr29/cc.sh stuck       PR head, task.execution.alerting.threshold.ms=10000
#   ./pr29/cc.sh slowcheck   PR head, the SHIPPED 60 s progress check interval
#
# Two things this adds on top of pr1/cc.sh, both because of what PR #29 touches:
#   * CLASSPATH is prepended with the lab's ExecutorNotifier (compiled here if
#     needed), because the default notifier silently discards every alert.
#   * JMX_PORT=9099, because the two executor metrics the PR changes are only
#     exported over JMX.
. "$(dirname "$0")/../lib.sh"

SIDE="${1:?usage: pr29/cc.sh <pr|base|notrack|stuck|slowcheck>}"
PR_REPO=$BUILDS_DIR/cc-pr29
BASE_REPO=$BUILDS_DIR/cc-base
case "$SIDE" in
  pr)        REPO=$PR_REPO;   SRC=pr29/overlays/overlay-pr29.properties ;;
  base)      REPO=$BASE_REPO; SRC=pr29/overlays/overlay-pr29.properties ;;
  notrack)   REPO=$PR_REPO;   SRC=pr29/overlays/overlay-pr29-notrack.properties ;;
  stuck)     REPO=$PR_REPO;   SRC=pr29/overlays/overlay-pr29-stuck.properties ;;
  slowcheck) REPO=$PR_REPO;   SRC=pr29/overlays/overlay-pr29-slowcheck.properties ;;
  *) echo "FATAL: side must be pr | base | notrack | stuck | slowcheck"; exit 1 ;;
esac
SRC="${OVERLAY_SRC:-$SRC}"
ensure_build "$REPO"   # builds it first if it is not there yet; the notifier below compiles against it

# JAVA_HOME and JAVA come from lib.sh (local.env, java_home, or java on PATH)
NOTIFIER_CLASSES="$LAB/pr29/notifier/classes"
if [ ! -f "$NOTIFIER_CLASSES/lab/LabAlertLogNotifier.class" ]; then
  echo "compiling the lab notifier against $REPO ..."
  mkdir -p "$NOTIFIER_CLASSES"
  "${JAVA_HOME:+$JAVA_HOME/bin/}javac" -nowarn \
    -cp "$REPO/cruise-control/build/libs/*:$REPO/cruise-control/build/dependant-libs/*" \
    -d "$NOTIFIER_CLASSES" "$LAB/pr29/notifier/lab/LabAlertLogNotifier.java" || exit 1
fi

pkill -f KafkaCruiseControlMain >/dev/null 2>&1 || true
# Jetty needs :9090 released before the next process binds it.
for i in $(seq 1 30); do pgrep -f KafkaCruiseControlMain >/dev/null || break; sleep 1; done

mkdir -p "$LAB/pr29/runs/logs"
OUT="$LAB/pr29/runs/logs/cc-$SIDE.out"
REPO="$REPO" OVERLAY="$LAB/$SRC" CLASSPATH="$NOTIFIER_CLASSES" JMX_PORT=9099 \
  nohup "$LAB/start-cc.sh" > "$OUT" 2>&1 &

echo "starting '$SIDE'  repo=$REPO  overlay=$SRC"
for i in $(seq 1 90); do
  sleep 2
  curl -sS -m 5 -o /dev/null "$CC/state?substates=analyzer" 2>/dev/null && { echo "  :9090 answering after $((i * 2))s"; break; }
done
grep -E 'repo:|overlay:' "$OUT" | head -2
grep -E "isn't a known config|LabAlertLogNotifier" "$OUT" | head -4
