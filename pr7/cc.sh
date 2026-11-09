#!/usr/bin/env bash
# Put one of PR #7's two builds on :9090 with a chosen pair of thresholds.
#
#   ./pr7/cc.sh base 1.4              main, disk.balance.threshold=1.4
#   ./pr7/cc.sh pr   1.1 1.4          PR,  disk=1.1 + intra.broker.disk.balance.threshold=1.4
#   ./pr7/cc.sh pr   1.4              PR,  disk=1.4, the new key UNSET (the fallback path)
#   CAP=b1-8000 ./pr7/cc.sh pr 1.1    ... with broker 1 declared at 8000 MB/disk
#
# Builds:
#   base  3cb54bb0  $BUILDS_DIR/cc-pr7-base   current upstream main == the rebase target
#   pr    <head>    $BUILDS_DIR/cc-pr7        PR #7's two commits rebased onto that main
#
# Asking the BASE build for an intra threshold is refused rather than silently
# ignored: an unknown key in a CC properties file is accepted and dropped, so the
# run would look like it proved independence when it proved nothing.
#
# A restart costs the 100 s metric warm-up, so this is a no-op when the build and
# both thresholds already on :9090 are the ones asked for. FORCE=1 restarts anyway.
. "$(dirname "$0")/../lib.sh"

SIDE="${1:?usage: pr7/cc.sh <base|pr> <disk.balance.threshold> [intra.broker.disk.balance.threshold]}"
DISK_THR="${2:?missing disk.balance.threshold}"
INTRA_THR="${3:-}"
CAP="${CAP:-default}"

case "$SIDE" in
  base) REPO=$BUILDS_DIR/cc-pr7-base ;;
  pr)   REPO=$BUILDS_DIR/cc-pr7 ;;
  *)    echo "FATAL: build must be 'base' or 'pr'"; exit 1 ;;
esac
if [ "$SIDE" = base ] && [ -n "$INTRA_THR" ]; then
  echo "FATAL: the base build has no intra.broker.disk.balance.threshold."
  echo "       CC would accept the line and ignore it, and the run would prove nothing."
  exit 1
fi
case "$CAP" in
  default) CAPFILE="$LAB/cc/capacity-jbod.json" ;;
  b1-8000) CAPFILE="$LAB/pr7/capacity-b1-8000.json" ;;
  *) echo "FATAL: CAP must be 'default' or 'b1-8000'"; exit 1 ;;
esac

STAMP="$LAB/cc/.running-pr7"
WANT="$SIDE	$DISK_THR	${INTRA_THR:-unset}	$CAP"
if [ "${FORCE:-0}" != "1" ] && [ -f "$STAMP" ] && [ "$(cat "$STAMP")" = "$WANT" ] \
   && pgrep -f KafkaCruiseControlMain >/dev/null; then
  echo "already on :9090: $SIDE  disk=$DISK_THR  intra=${INTRA_THR:-unset}  cap=$CAP  (FORCE=1 to restart anyway)"
  exit 0
fi

mkdir -p "$LAB/pr7/runs/logs"
ACTIVE="$LAB/pr7/runs/overlay-$SIDE-$DISK_THR-${INTRA_THR:-unset}-$CAP.properties"
if [ -n "$INTRA_THR" ]; then
  INTRA_LINE="intra.broker.disk.balance.threshold=$INTRA_THR"
else
  INTRA_LINE="# intra.broker.disk.balance.threshold is UNSET -- the fallback path"
fi
sed -e "s|@DISK_THRESHOLD@|$DISK_THR|" \
    -e "s|@INTRA_LINE@|$INTRA_LINE|" \
    -e "s|@CAPACITY@|$CAPFILE|" \
    "$LAB/pr7/overlays/overlay-pr7.template.properties" > "$ACTIVE"

ensure_build "$REPO"   # builds it first if it is not there yet
pkill -f KafkaCruiseControlMain >/dev/null 2>&1 || true
# Jetty needs :9090 released before the next process binds it.
for i in $(seq 1 30); do pgrep -f KafkaCruiseControlMain >/dev/null || break; sleep 1; done
rm -f "$STAMP"

OUT="$LAB/pr7/runs/logs/cc-$SIDE-$DISK_THR-${INTRA_THR:-unset}-$CAP.out"
# Fully detached (own session), not `nohup ... &`: a backgrounded job stays in
# this shell's process group and dies with anything that signals the group.
REPO="$REPO" OVERLAY="$ACTIVE" python3 "$LAB/detach.py" "$OUT" "$LAB/start-cc.sh"

echo "starting $SIDE  disk.balance.threshold=$DISK_THR  intra=${INTRA_THR:-unset}  capacity=$CAP"
up=0
for i in $(seq 1 120); do
  sleep 2
  if curl -sS -m 5 -o /dev/null "$CC/state?substates=analyzer" 2>/dev/null; then
    echo "  :9090 answering after $((i * 2))s"; up=1; break
  fi
done
if [ "$up" != "1" ]; then
  echo "  :9090 NEVER CAME UP -- last lines of $OUT:"
  tail -20 "$OUT" | sed 's/^/  | /'
  exit 1
fi
printf '%s\n' "$WANT" > "$STAMP"
printf 'overlay\t%s\nlog\t%s\npid\t%s\n' "$ACTIVE" "$OUT" \
  "$(pgrep -f 'java.*KafkaCruiseControlMain' | head -1)" >> "$STAMP"
# Read the thresholds back out of the MERGED file, not out of this script's
# arguments: that is the only thing Cruise Control actually parsed.
echo "  in force (the LAST definition of each key in the merged file -- the repo's own"
echo "  config sets disk.balance.threshold too, and the last one is the one that counts):"
for k in disk.balance.threshold intra.broker.disk.balance.threshold capacity.config.file; do
  v=$(grep -E "^$k=" "$LAB/cc/cruisecontrol-lab.properties" | tail -1 | cut -d= -f2-)
  printf '    %-38s %s\n' "$k" "${v:-<unset>}"
done
# And the ground truth: which file the live process is actually writing to.
livepid=$(pgrep -f 'java.*KafkaCruiseControlMain' | head -1)
echo "    serving pid $livepid, started $(ps -o lstart= -p "$livepid" 2>/dev/null | sed 's/^ *//')"
