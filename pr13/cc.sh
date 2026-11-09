#!/usr/bin/env bash
# Restart Cruise Control for a PR #13 scenario.
#
#   ./pr13/cc.sh on       PR #13 head ($BUILDS_DIR/cc-pr13), throttle adjuster ENABLED
#   ./pr13/cc.sh off      the same build, adjuster disabled -- the control
#   ./pr13/cc.sh lowcap   ENABLED, with broker 3 declared at a small NW_IN/NW_OUT
#                         capacity (pr13/capacity-lowcap.json) -- "the network wins"
#   ./pr13/cc.sh diag     the 'on' config on a LAB-ONLY build ($BUILDS_DIR/cc-pr13-diag,
#                         branch lab/pr13-diag) that adds two INFO lines per broker
#                         per adjuster run: "LABDIAG b<N> ..." with every input of
#                         the throttle decision. Never pushed; logging only.
#   ./pr13/cc.sh v2       the FIXES pushed to PR #13 on 2026-10-25 ($BUILDS_DIR/cc-pr13-v2, branch
#                         pr13-fixes = PR head 09ae9842) with the 'on' config: in-sync
#                         replication derived from partition write rates, additive increase
#                         gated on in-progress movements, max(need, step), MinISR brake only
#                         for out-of-sync replicas, margin default 1.0. DEBUG shows the inputs.
#   ./pr13/cc.sh v2lowcap the v2 build, every broker declared at NW 12000 KB/s (scenario 7)
#   ./pr13/cc.sh v2limit  the v2 build, produce-local-time limit at its 10 ms minimum (scenario 8)
#   ./pr13/cc.sh v2slowwin the v2 build, 30 s samples into 60 s windows (scenario 10)
#   ./pr13/cc.sh v2hetero the v2 build, brokers 1-2 declared at 10 Gbps and broker 3 at 1 Gbps (scenario 14)
#   ./pr13/cc.sh v2clear  the v2 config plus clear.replication.throttles.before.execution=true (scenario 17; needs a build
#                         with PR #30's bug 3, e.g. EA_REPO=$BUILDS_DIR/cc-ea-next EA_REPLACES=$BUILDS_DIR/cc-pr13-v2)
#   ./pr13/cc.sh fix      'diag' plus ONE lab-only fix outside the PR ($BUILDS_DIR/cc-pr13-fix,
#                         branch lab/pr13-fix): HolderUtils no longer overwrites the
#                         broker's ReplicationBytesIn/OutPerSec with the sum of per-topic
#                         values Kafka never reports. "What PR #13 would do if its
#                         replication-traffic input were not always 0."
#
# The overlay handed to start-cc.sh is overlays/base.properties + the variant file,
# written to overlays/.merged-<variant>.properties -- one file per variant, so the
# file a running CC was started with is never overwritten (HARNESS.md).
. "$(dirname "$0")/../lib.sh"

VARIANT="${1:?usage: pr13/cc.sh <on|off|lowcap|diag|fix|v2|v2lowcap|v2limit|v2slowwin|v2hetero|v2clear>}"
REPO=$BUILDS_DIR/cc-pr13
case "$VARIANT" in
  on|off|lowcap) SRC="$LAB/pr13/overlays/$VARIANT.properties" ;;
  diag) REPO=$BUILDS_DIR/cc-pr13-diag; SRC="$LAB/pr13/overlays/on.properties" ;;
  fix)  REPO=$BUILDS_DIR/cc-pr13-fix;  SRC="$LAB/pr13/overlays/on.properties" ;;
  v2)   REPO=$BUILDS_DIR/cc-pr13-v2;   SRC="$LAB/pr13/overlays/on.properties" ;;
  v2lowcap|v2limit|v2slowwin|v2hetero|v2clear) REPO=$BUILDS_DIR/cc-pr13-v2; SRC="$LAB/pr13/overlays/$VARIANT.properties" ;;
  *) echo "FATAL: variant must be on, off, lowcap, diag, fix, v2, v2lowcap, v2limit, v2slowwin, v2hetero or v2clear"; exit 1 ;;
esac
[ -f "$SRC" ] || { echo "FATAL: no such variant file: $SRC"; exit 1; }

MERGED="$LAB/pr13/overlays/.merged-$VARIANT.properties"
cat "$LAB/pr13/overlays/base.properties" "$SRC" > "$MERGED"

ensure_build "$REPO"   # builds it first if it is not there yet
pkill -f KafkaCruiseControlMain >/dev/null 2>&1 || true
for i in $(seq 1 30); do pgrep -f KafkaCruiseControlMain >/dev/null || break; sleep 1; done

mkdir -p "$LAB/pr13/runs/logs"
OUT="$LAB/pr13/runs/logs/cc-$VARIANT.out"
REPO="$REPO" OVERLAY="$MERGED" LOG4J="$LAB/pr13/log4j2-pr13.properties" \
  python3 "$LAB/detach.py" "$OUT" "$LAB/start-cc.sh"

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
live=$(pgrep -f 'java.*KafkaCruiseControlMain' | head -1)
{
  printf 'variant\t%s\n' "$VARIANT"
  printf 'overlay\t%s\n' "$MERGED"
  printf 'log\t%s\n' "$OUT"
  printf 'pid\t%s\n' "${live:-unknown}"
} > "$LAB/pr13/.running-variant"
printf '%s\t%s\n' "$REPO" "$(git -C "$REPO" rev-parse --short HEAD)" > "$LAB/cc/.running-build"
echo "  serving :9090 -> pid ${live:-?}, stdout $(lsof -p "${live:-0}" -a -d 1 2>/dev/null | awk 'NR>1{print $NF}')"
grep -E '^(concurrency\.adjuster\.|capacity\.config\.file)' "$MERGED" | sed 's/^/  /'
