#!/usr/bin/env bash
# Restart Cruise Control for the PR #13 x PR #9 scenarios.
#
#   ./pr13x9/cc.sh off    combined build = fork PR #9's head ($BUILDS_DIR/cc-mixed), adjuster DISABLED -- arms none, p9
#   ./pr13x9/cc.sh on     the same build, adjuster ENABLED                                 -- arms p13, both
#   ./pr13x9/cc.sh asis   both PRs cherry-picked WITHOUT the admission wiring
#                         ($BUILDS_DIR/cc-pr13-pr9-asis), adjuster ENABLED                        -- arm asis
#   ./pr13x9/cc.sh mixed  PR #13 + PR #9 + the wiring as pushed to fork PR #9 ($BUILDS_DIR/cc-mixed), adjuster
#                         ENABLED, the throttle-aware strategy by DEFAULT, NORMAL broker capacity -- for hand tests
#
# off/on/asis declare broker 3 at NW_IN 3500 KB/s (pr13x9/capacity-x9.json); mixed keeps the normal capacity. The overlay handed
# to start-cc.sh is pr13/overlays/base.properties + the mode file, one merged file per mode.
. "$(dirname "$0")/../lib.sh"

MODE="${1:?usage: pr13x9/cc.sh <off|on|asis|mixed>}"
case "$MODE" in
  # off/on ran from $BUILDS_DIR/cc-pr13-pr9 (lab/pr13-pr9, the unpolished wiring) for the README's runs; they now run
  # the code pushed to fork PR #9, whose wiring only differs by a helper extracted for a unit test, and docs.
  off|on|mixed) REPO=$BUILDS_DIR/cc-mixed ;;
  asis)   REPO=$BUILDS_DIR/cc-pr13-pr9-asis ;;
  *) echo "FATAL: mode must be off, on, asis or mixed"; exit 1 ;;
esac

MERGED="$LAB/pr13x9/overlays/.merged-$MODE.properties"
cat "$LAB/pr13/overlays/base.properties" "$LAB/pr13x9/overlays/$MODE.properties" > "$MERGED"

ensure_build "$REPO"   # builds it first if it is not there yet
pkill -f KafkaCruiseControlMain >/dev/null 2>&1 || true
for i in $(seq 1 30); do pgrep -f KafkaCruiseControlMain >/dev/null || break; sleep 1; done

mkdir -p "$LAB/pr13x9/runs/logs"
OUT="$LAB/pr13x9/runs/logs/cc-$MODE.out"
REPO="$REPO" OVERLAY="$MERGED" LOG4J="$LAB/pr13x9/log4j2-x9.properties" \
  python3 "$LAB/detach.py" "$OUT" "$LAB/start-cc.sh"

echo "starting $MODE (repo $REPO)"
for i in $(seq 1 90); do
  sleep 2
  curl -sS -m 5 -o /dev/null "$CC/state?substates=analyzer" 2>/dev/null && { echo "  :9090 answering after $((i*2))s"; break; }
done
curl -sS -m 5 -o /dev/null "$CC/state?substates=analyzer" 2>/dev/null || { echo "FATAL: CC did not come up; see $OUT"; exit 1; }
printf 'mode\t%s\n' "$MODE" > "$LAB/pr13x9/.running-mode"
grep -E '^(capacity.config.file|concurrency.adjuster.replication.throttle.enabled|default.replica.movement.strategies)=' "$MERGED" | sed 's/^/  /'
