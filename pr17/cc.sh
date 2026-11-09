#!/usr/bin/env bash
# Restart Cruise Control for a PR #17 scenario. Backgrounded and waited for, so
# run.sh can switch variant without a second terminal.
#
#   ./pr17/cc.sh pr        PR #17 head ($BUILDS_DIR/cc-pr17), no default throttles
#   ./pr17/cc.sh prdef     the same build with default.replication.throttle and
#                          default.log.dir.throttle set
#   ./pr17/cc.sh slowtick  the PR build with a 30 s progress check interval, so an
#                          UNTHROTTLED execution still has an in-progress window
#   ./pr17/cc.sh base      PR #17's BASE = PR #26's head ($BUILDS_DIR/cc-pr26), where
#                          neither admin parameter exists yet -- the A/B side
#
# The overlay handed to start-cc.sh is overlays/base.properties + the variant file,
# concatenated into overlays/.merged.properties.
. "$(dirname "$0")/../lib.sh"

VARIANT="${1:?usage: pr17/cc.sh <pr|prdef|slowtick|base>}"
case "$VARIANT" in
  pr|prdef|slowtick) REPO=$BUILDS_DIR/cc-pr17; SRC="$LAB/pr17/overlays/$VARIANT.properties" ;;
  base)     REPO=$BUILDS_DIR/cc-pr26; SRC="$LAB/pr17/overlays/base-side.properties" ;;
  *) echo "FATAL: variant must be pr, prdef, slowtick or base"; exit 1 ;;
esac
[ -f "$SRC" ] || { echo "FATAL: no such variant file: $SRC"; exit 1; }

MERGED="$LAB/pr17/overlays/.merged.properties"
cat "$LAB/pr17/overlays/base.properties" "$SRC" > "$MERGED"
printf '%s\n' "$VARIANT" > "$LAB/pr17/.running-variant"

ensure_build "$REPO"   # builds it first if it is not there yet
pkill -f KafkaCruiseControlMain >/dev/null 2>&1 || true
# Jetty needs :9090 released before the next process binds it.
for i in $(seq 1 30); do pgrep -f KafkaCruiseControlMain >/dev/null || break; sleep 1; done

mkdir -p "$LAB/pr17/runs/logs"
OUT="$LAB/pr17/runs/logs/cc-$VARIANT.out"
# detach.py, not `nohup ... &`: nohup leaves the JVM in the launching shell's
# process group, so anything signalling that group takes Cruise Control down
# mid-run and it reads exactly like a crash (HARNESS.md).
REPO="$REPO" OVERLAY="$MERGED" python3 "$LAB/detach.py" "$OUT" "$LAB/start-cc.sh"

echo "starting $VARIANT (repo $REPO)"
for i in $(seq 1 90); do
  sleep 2
  curl -sS -m 5 -o /dev/null "$CC/state?substates=analyzer" 2>/dev/null && { echo "  :9090 answering after $((i*2))s"; break; }
done
if ! curl -sS -m 5 -o /dev/null "$CC/state?substates=analyzer" 2>/dev/null; then
  echo "  :9090 never answered -- last lines of $OUT:"
  grep -iE 'exception|error|refused|FATAL' "$OUT" | tail -5 | sed 's/^/    /'
  exit 1
fi
# The lab is shared and `pkill` above kills ANY session's CC, so report the build
# actually serving :9090 from the live process, not from the stamp just written.
live=$(pgrep -f 'java.*KafkaCruiseControlMain' | head -1)
if [ -n "$live" ]; then
  echo "  serving :9090 -> $(ps -o command= -p "$live" | sed 's/.*-cp \([^ ]*\)\/cruise-control\/build.*/\1/')  (pid $live)"
fi
grep -E '^(default\.replication\.throttle|default\.log\.dir\.throttle|execution\.progress\.check\.interval\.ms|replica\.count\.balance\.threshold)' "$MERGED" | sed 's/^/  /'
