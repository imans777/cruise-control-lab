#!/usr/bin/env bash
# Put one cell of the PR #18 A/B on :9090.
#   ./pr18/cc.sh pr | base               plain
#   ./pr18/cc.sh prtwo | basetwo         two.step.verification.enabled=true (scenario 10 only; never execute there)
#   ./pr18/cc.sh                         which cell is serving
# pr = $BUILDS_DIR/cc-pr18 at 15977e0f; base = $BUILDS_DIR/cc-pr10-base at b2bea48e (shared, read-only).
# Identity is checked from the JAR, not trusted from a label: the PR's PreferredLeaderElectionGoal has a
# 4-arg constructor (boolean, boolean, Cluster, boolean); the base's does not.
. "$(dirname "$0")/../lib.sh"
PRN=18; . "$LAB/prkit.sh"
C="${1:-}"
case "$C" in
  "")      echo "serving: $(cell)"; [ -f "$STAMP" ] && sed 's/^/  /' "$STAMP"; exit 0 ;;
  pr|prtwo)     REPO=$BUILDS_DIR/cc-pr18;      WANT=15977e0f ;;
  base|basetwo) REPO=$BUILDS_DIR/cc-pr10-base; WANT=b2bea48e ;;
  *) echo "FATAL: cell must be pr | base | prtwo | basetwo"; exit 1 ;;
esac
case "$C" in *two) OV=overlay-pr18-twostep.properties ;; *) OV=overlay-pr18.properties ;; esac
ensure_build "$REPO" "$WANT"   # builds it first if it is not there yet
JAR=$(ls "$REPO"/cruise-control/build/libs/cruise-control*.jar | grep -v -e sources -e javadoc | head -1)
SIG=$("${JAVA_HOME:+$JAVA_HOME/bin/}javap" -cp "$JAR" com.linkedin.kafka.cruisecontrol.analyzer.goals.PreferredLeaderElectionGoal | grep -c 'boolean, boolean, org.apache.kafka.common.Cluster, boolean' || true)
case "$C" in pr*) [ "$SIG" = 1 ] || { echo "FATAL: $JAR has no 4-arg PreferredLeaderElectionGoal -- not the PR build"; exit 1; } ;;
             *)   [ "$SIG" = 0 ] || { echo "FATAL: $JAR HAS the PR's constructor -- not the base"; exit 1; } ;; esac
if [ "$(cell)" = "$C" ] && [ "${RESTART:-0}" != 1 ]; then echo "already on :9090: $C"; exit 0; fi
st=$(exec_state); case "$st" in NO_TASK_IN_PROGRESS|UNREACHABLE) ;; *) echo "FATAL: executor is $st"; exit 1 ;; esac
cc_start "$C" "$REPO" "$PD/overlays/$OV"
