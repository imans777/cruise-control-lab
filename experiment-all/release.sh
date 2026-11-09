#!/bin/bash
# The light tar.gz of experiment-all for production (PLAN.md): the cruise-control directory at the tip of experiment-all, with
# its jars built by `jar copyDependantLibs`, under cruise-control-3.1.0-experiment-all-<yyyymmdd>/.
#
#   ./experiment-all/release.sh            build dist/cruise-control-3.1.0-experiment-all-<today>.tar.gz from the fork's tip
#   TIP=<sha> ./experiment-all/release.sh  from another commit
#
# Content: every file git tracks at the tip (no .git, no logs/, no fileStore/ state, no lab files -- the lab is not part of the
# Cruise Control repo), plus each module's build/libs/*.jar and cruise-control/build/dependant-libs/*.jar.
set -euo pipefail
. "$(dirname "$0")/../lib.sh"   # BUILDS_DIR, JAVA_HOME and GRADLE (local.env)
DAY=${DAY:-$(date +%Y%m%d)}
NAME="cruise-control-3.1.0-experiment-all-$DAY"
OUT="${OUT:-$LAB/dist/$NAME.tar.gz}"; mkdir -p "$(dirname "$OUT")"
WT=$BUILDS_DIR/cc-ea-release
SRC=$BUILDS_DIR/cc-experiment-all
GRADLE="${GRADLE:-$WT/gradlew}"

# The fork's tip, fetched: the local experiment-all branch in $SRC is not kept up to date (it was still b2db4814 on 2026-11-06).
git -C "$SRC" fetch -q "${CC_GIT_URL:-https://github.com/imans777/cruise-control.git}" experiment-all
tip=$(git -C "$SRC" rev-parse "${TIP:-FETCH_HEAD}")
if [ -d "$WT" ]; then
  git -C "$WT" checkout -q -B release/experiment-all "$tip"
else
  git -C "$SRC" worktree add -q -B release/experiment-all "$WT" "$tip"   # a branch, not detached (the build reads HEAD)
fi
git -C "$WT" clean -qfdx -e build -e .gradle     # nothing but the tip's files (and Gradle's caches)
echo "building $(git -C "$WT" log --oneline -1 | cut -c1-80)"
"$GRADLE" -p "$WT" --max-workers=2 -q jar copyDependantLibs

LIST=$(mktemp)
( cd "$WT"
  git ls-files
  ls -1 */build/libs/*.jar cruise-control/build/dependant-libs/*.jar ) | sort -u > "$LIST"
# bsdtar (macOS): -s rewrites every path under the release directory
tar -czf "$OUT" -C "$WT" -s ",^,$NAME/," -T "$LIST"
echo "$OUT: $(du -h "$OUT" | cut -f1), $(wc -l < "$LIST" | tr -d ' ') files, tip $(git -C "$WT" rev-parse --short=8 HEAD)"
tar -tzf "$OUT" | grep -E '^[^/]+/cruise-control/build/libs/|kafka-cruise-control-start.sh|/config/cruisecontrol.properties$' | head -5
rm -f "$LIST"
