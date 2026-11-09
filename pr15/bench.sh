#!/usr/bin/env bash
# How much does PR #15's checkpoint cost? Times one checkpoint (collect tasks -> build state -> JSON -> write+rename),
# an fsync, and a startup load, for synthetic rebalances of 1k / 10k / 50k / 100k partitions.
#   ./bench.sh       the current PR #15 build ($BUILDS_DIR/cc-pr15-v2: fixes of 2026-10-28, streamed JSON)
#   ./bench.sh old   the PR #15 head the lab was first run on ($BUILDS_DIR/cc-pr15, cbd09850)
# Build the worktree first if its cruise-control/build/libs is empty.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
. "$HERE/../lib.sh"   # BUILDS_DIR, JAVA_HOME
case "${1:-new}" in
  old) WORKTREE="$BUILDS_DIR/cc-pr15" ;;
  *)   WORKTREE="$BUILDS_DIR/cc-pr15-v2" ;;
esac
BUILD="$WORKTREE/cruise-control/build"
echo "build: $WORKTREE ($(git -C "$WORKTREE" rev-parse --short HEAD))"
CP="$(ls "$BUILD"/libs/cruise-control*.jar | head -1):$BUILD/dependant-libs/*"
OUT="$(mktemp -d)"; trap 'rm -rf "$OUT"' EXIT
"${JAVA_HOME:+$JAVA_HOME/bin/}javac" -cp "$CP" -d "$OUT/classes" "$HERE/bench/Bench.java"
mkdir -p "$OUT/data" "$HERE/runs"
LOG="$HERE/runs/bench-${1:-new}-$(date +%Y%m%d-%H%M%S).txt"
"$JAVA" -Xmx4g -cp "$OUT/classes:$CP" Bench "$OUT/data" 2>&1 | grep -v SLF4J | tee "$LOG"
echo "saved: $LOG"
