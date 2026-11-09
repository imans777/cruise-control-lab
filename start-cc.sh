#!/usr/bin/env bash
# Start Cruise Control on the host against the lab cluster.
#
#   ./start-cc.sh                     PR #16 build  (default)
#   BASELINE=1 ./start-cc.sh          origin/main build, for the before/after
#   REPO=<worktree> OVERLAY=<file> ./start-cc.sh      any build + any overlay
#
# PR-specific overlays live with their PR: pr16/overlays/, pr3/overlays/. Only
# cc/overlay-main.properties (the plain origin/main baseline) stays in cc/.
#
# The overlay is appended to the repo's own config/cruisecontrol.properties:
# java.util.Properties lets the last definition win, so nothing tracked is edited.
. "$(dirname "$0")/lib.sh"

if [ "${BASELINE:-0}" = "1" ]; then
  REPO="${REPO:-$REPO_MAIN}"; OVERLAY="${OVERLAY:-$LAB/cc/overlay-main.properties}"
else
  REPO="${REPO:-$REPO_PR}";   OVERLAY="${OVERLAY:-$LAB/pr16/overlays/overlay-pr.properties}"
fi

# experiment-all override (experiment-all/run.sh sets both): a PR driver asks for its own
# worktree, the experiment-all lab copy serves instead. Every other cell (base, c1, ...)
# is untouched, so a PR's A/B becomes base vs experiment-all. Unset = no effect.
if [ -n "${EA_REPO:-}" ] && [ -n "${EA_REPLACES:-}" ] && [ "$REPO" = "$EA_REPLACES" ]; then
  echo "experiment-all: $REPO -> $EA_REPO"
  REPO="$EA_REPO"
fi

# A build under $BUILDS_DIR that is not there yet is made now (./builds.sh).
ensure_build "$REPO"

# Overlays name lab files as @LAB@/... (and builds as @BUILDS_DIR@/...), because a properties
# file expands nothing: fill them in here, where every start passes through.
cat "$REPO/config/cruisecontrol.properties" "$OVERLAY" \
  | sed -e "s#@LAB@#$LAB#g" -e "s#@BUILDS_DIR@#$BUILDS_DIR#g" -e "s#@HOME@#$HOME#g" \
  > "$LAB/cc/cruisecontrol-lab.properties"
echo "repo:    $REPO"
echo "overlay: $OVERLAY"
echo "merged:  $LAB/cc/cruisecontrol-lab.properties"
grep -E '^(intra\.broker\.(goals|disk\.io\.read\.weight)|disk\.balance\.threshold)=' \
  "$LAB/cc/cruisecontrol-lab.properties" | sed 's/^/  /'
hr

# JAVA_HOME: lib.sh (local.env, java_home, or java on PATH)
export LOG_DIR="$LAB/logs"
mkdir -p "$LOG_DIR"

# Logging. This matters more than it looks: the repo's own config/log4j2.properties
# hardcodes the RELATIVE path ./logs and this script cd's to $REPO, so CC's real log
# files land in the worktree -- outside the gitignored lab dir and invisible here.
# It also has no size cap and no rollover limit. On 2026-10-11 that combination wrote
# 30 GB in ten hours (one 26 GB file) while CC retried a dead cluster.
# cc/log4j2-lab.properties caps every appender and silences the flood; see its header.
# kafka-cruise-control-start.sh only sets its own log4j path when KAFKA_LOG4J_OPTS is
# empty (it is read through the CRUISE_CONTROL_LOG4J_OPTS alias since upstream
# aaf355da). It does NOT pass -Dkafka.logs.dir, at any version on current main:
# LOG_DIR there only names the console-output file and the GC log. That used to be
# different, and the stale assumption cost a debugging detour on 2026-10-23 -- every
# CC started by this script wrote its kafkacruisecontrol.log into the WORKTREE's
# ./logs (relative to the cd below), where nothing in this lab looks for it. So pass
# the property ourselves; our log4j config reads ${sys:kafka.logs.dir:-./logs}.
# LOG4J=<file> swaps the logging config without editing anything: a PR that needs
# a chatty logger (PR #10 reads the goal's own DEBUG lines) ships its own variant
# next to its overlay rather than turning up the shared one.
LOG4J="${LOG4J:-$LAB/cc/log4j2-lab.properties}"
echo "log4j:   $LOG4J"
export KAFKA_LOG4J_OPTS="-Dlog4j.configurationFile=file:$LOG4J -Dkafka.logs.dir=$LOG_DIR"

# Pre-flight on free space. A real (non-dry-run) execution copies segments before
# deleting them, so it transiently needs a few GB on top of the dataset.
free_gb=$(free_gb "$LAB")
echo "free disk: ${free_gb} GB   lab data: $(du -sh "$LAB"/b1 "$LAB"/b2 "$LAB"/b3 2>/dev/null | awk '{s+=$1} END{printf "%.0f GB", s}' 2>/dev/null || echo "-")"
if [ "$free_gb" -lt "${MIN_FREE_GB:-8}" ]; then
  echo "FATAL: only ${free_gb} GB free, want >= ${MIN_FREE_GB:-8}. Run ./disk.sh to see what is using it."
  echo "       Override with MIN_FREE_GB=4 ./start-cc.sh if you know what you are doing."
  exit 1
fi
hr
# Run from the repo root: the start script globs its classpath relative to its
# own directory, and config/clusterConfigs.json is a relative path.
# Never pass -loggc -- it injects JDK 8-only GC flags that JDK 17 rejects.
# Record which build is serving :9090. A capture labelled "pr" that was actually
# answered by the base build is a silently wrong A/B, and the labels are supplied by
# hand -- so write the fact down and let the test scripts check it (pr3/run.sh does).
printf '%s\t%s\n' "$REPO" "$(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo unknown)" \
  > "$LAB/cc/.running-build"

cd "$REPO"
exec ./kafka-cruise-control-start.sh "$LAB/cc/cruisecontrol-lab.properties" 9090
