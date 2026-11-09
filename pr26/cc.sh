#!/usr/bin/env bash
# Restart Cruise Control for a PR #26 scenario. Backgrounded and waited for, so
# run.sh can switch variant without a second terminal.
#
#   ./pr26/cc.sh detect            PR head, PR #26 defaults (detection on, nothing configured)
#   ./pr26/cc.sh nodetect          anomaly.detection.intra.broker.goals=  (off switch)
#   ./pr26/cc.sh nojbod            single declared log dir (the JBOD gate)
#   ./pr26/cc.sh mult              disk.balance.threshold=2.0 + multiplier 2.5
#   ./pr26/cc.sh defthrottle       default.log.dir.throttle=2 MB/s, no self-healing
#   ./pr26/cc.sh selfheal          + self.healing.intra.broker.goal.violation.enabled=true
#   ./pr26/cc.sh badthrottle       default.log.dir.throttle=0 -- must REFUSE to start
#   SIDE=base ./pr26/cc.sh detect  the same overlay on origin/main (3cb54bb0), for the A/B
#   DEBUG=1 ./pr26/cc.sh nojbod    ... with the detector package at DEBUG, which is the
#                                  only level at which it says WHY it skipped
#
# The overlay handed to start-cc.sh is overlays/base.properties + overlays/<variant>.properties,
# concatenated into overlays/.merged.properties: one source of truth for the lab
# block, one small file per scenario.
. "$(dirname "$0")/../lib.sh"

VARIANT="${1:?usage: pr26/cc.sh <detect|nodetect|nojbod|mult|defthrottle|selfheal|badthrottle>}"
SRC="$LAB/pr26/overlays/$VARIANT.properties"
[ -f "$SRC" ] || { echo "FATAL: no such variant: $VARIANT"; exit 1; }

case "${SIDE:-pr}" in
  pr)   REPO=$BUILDS_DIR/cc-pr26 ;;       # PR #26, rebased onto 3cb54bb0
  base) REPO=$BUILDS_DIR/cc-pr7-base ;;   # 3cb54bb0 = the rebase target itself
  *)    echo "FATAL: SIDE must be 'pr' or 'base'"; exit 1 ;;
esac

MERGED="$LAB/pr26/overlays/.merged.properties"
cat "$LAB/pr26/overlays/base.properties" "$SRC" > "$MERGED"

# start-cc.sh records the repo and sha in cc/.running-build, but not the overlay,
# and for PR #26 the overlay IS the scenario -- detection on or off, throttle set
# or not. Record it so run.sh can refuse to run a scenario against the wrong one.
printf '%s\t%s\n' "${SIDE:-pr}" "$VARIANT" > "$LAB/pr26/.running-variant"

ensure_build "$REPO"   # builds it first if it is not there yet
pkill -f KafkaCruiseControlMain >/dev/null 2>&1 || true
# Jetty needs :9090 released before the next process binds it.
for i in $(seq 1 30); do pgrep -f KafkaCruiseControlMain >/dev/null || break; sleep 1; done

mkdir -p "$LAB/pr26/runs/logs"
OUT="$LAB/pr26/runs/logs/cc-${SIDE:-pr}-$VARIANT.out"
# start-cc.sh reads LOG4J from the environment, so export it rather than trying to
# prefix the nohup with an assignment -- a ${VAR:+LOG4J=...} prefix expands to a
# WORD, not to an assignment, and nohup then tries to run it as the command.
if [ "${DEBUG:-1}" = "1" ]; then
  export LOG4J="$LAB/pr26/log4j2-detector-debug.properties"
fi
# detach.py, not `nohup ... &`: nohup only ignores SIGHUP and leaves the JVM in the
# launching shell's process group, so anything signalling that group takes Cruise
# Control down mid-run -- which happened in this lab on 2026-10-23 and reads exactly
# like a crash (clean "Cruise Control shutdown completed", no hs_err file).
# detach.py double-forks with setsid() so only a signal aimed at its own pid stops it.
REPO="$REPO" OVERLAY="$MERGED" python3 "$LAB/detach.py" "$OUT" "$LAB/start-cc.sh"

echo "starting ${SIDE:-pr}/$VARIANT (repo $REPO)"
for i in $(seq 1 90); do
  sleep 2
  curl -sS -m 5 -o /dev/null "$CC/state?substates=analyzer" 2>/dev/null && { echo "  :9090 answering after $((i*2))s"; break; }
done
if ! curl -sS -m 5 -o /dev/null "$CC/state?substates=analyzer" 2>/dev/null; then
  echo "  :9090 never answered -- last lines of $OUT:"
  grep -iE 'exception|error|refused|FATAL' "$OUT" | tail -5 | sed 's/^/    /'
  exit 1
fi
grep -E '^(repo|overlay):' "$OUT" | sed 's/^/  /'
# The rig assumes one driver, and it is shared: `pkill -f KafkaCruiseControlMain`
# above kills ANY session's Cruise Control, and another session's cc.sh will kill
# this one. So report the build that is actually serving :9090, read from the live
# process rather than from the stamp this script just wrote.
live=$(pgrep -f 'java.*KafkaCruiseControlMain' | head -1)
if [ -n "$live" ]; then
  echo "  serving :9090 -> $(ps -o command= -p "$live" | sed 's/.*-cp \([^ ]*\)\/cruise-control\/build.*/\1/')  (pid $live)"
fi
grep -E '^(disk\.balance\.threshold|goal\.violation\.distribution\.threshold\.multiplier|default\.log\.dir\.throttle|anomaly\.detection\.intra\.broker\.goals|self\.healing\.intra\.broker|capacity\.config\.file)' \
  "$MERGED" | sed 's/^/  /'
