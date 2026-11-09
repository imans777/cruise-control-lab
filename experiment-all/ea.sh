#!/bin/bash
# experiment-all helper. Usage:
#   ./ea.sh apply <pr> <head> <own-base>   squash the PR's own diff and 3-way apply it (no commit)
#   ./ea.sh build [gradle args...]          cached Gradle 8.5 + JDK 17 on the worktree, --max-workers=2
#   ./ea.sh test <TestClass>...             compileTestJava + checkstyle + the given test classes
#   ./ea.sh results                         summary of the last test run's XML reports
#   ./ea.sh lab                             build the jar and freeze it into the lab copy $BUILDS_DIR/cc-ea-lab
#                                           (reset to the worktree's HEAD; Gradle never runs there)
set -euo pipefail
. "$(dirname "$0")/../lib.sh"   # BUILDS_DIR, JAVA_HOME and GRADLE (local.env)
WT=${WT:-$BUILDS_DIR/cc-experiment-all}
LABCOPY=${LABCOPY:-$BUILDS_DIR/cc-ea-lab}
GRADLE="${GRADLE:-$WT/gradlew}"

case "${1:-}" in
  apply)
    pr=$2 head=$3 base=$4
    cd "$WT"
    sq=$(git commit-tree "$head^{tree}" -p "$base" -m "squash of fork PR #$pr ($head on $base)")
    echo "squash $sq = fork #$pr $head over $base: $(git diff --shortstat "$base" "$head")"
    git cherry-pick --no-commit "$sq" || true
    git status --short | grep -E '^(UU|AA|DU|UD|AU|UA|DD) ' || echo "(no conflicts)"
    ;;
  build)
    shift
    "$GRADLE" -p "$WT" --max-workers=2 "$@"
    ;;
  test)
    shift
    args=()
    for t in "$@"; do args+=(--tests "$t"); done
    "$GRADLE" -p "$WT" --max-workers=2 :cruise-control:compileTestJava :cruise-control:checkstyleMain \
      :cruise-control:checkstyleTest :cruise-control:test "${args[@]}"
    ;;
  results)
    python3 - "$WT/cruise-control/build/test-results/test" <<'PY'
import glob, sys, xml.etree.ElementTree as ET
t = f = e = s = 0
bad = []
for x in sorted(glob.glob(sys.argv[1] + '/*.xml')):
    r = ET.parse(x).getroot()
    t += int(r.get('tests')); f += int(r.get('failures')); e += int(r.get('errors')); s += int(r.get('skipped'))
    for c in r.findall('testcase'):
        if c.find('failure') is not None or c.find('error') is not None:
            bad.append(r.get('name').split('.')[-1] + '.' + c.get('name'))
print(f"{len(glob.glob(sys.argv[1] + '/*.xml'))} classes, {t} tests, {f} failures, {e} errors, {s} skipped")
for b in bad:
    print("  FAILED", b)
PY
    ;;
  lab)
    "$GRADLE" -p "$WT" --max-workers=2 -q :cruise-control:jar :cruise-control:copyDependantLibs
    sha=$(git -C "$WT" rev-parse HEAD)
    git -C "$LABCOPY" reset -q --hard "$sha"
    mkdir -p "$LABCOPY/cruise-control/build"
    rsync -a --delete "$WT/cruise-control/build/libs/" "$LABCOPY/cruise-control/build/libs/"
    rsync -a --delete "$WT/cruise-control/build/dependant-libs/" "$LABCOPY/cruise-control/build/dependant-libs/"
    echo "lab copy $LABCOPY = $(git -C "$LABCOPY" log --oneline -1)"
    ;;
  *) sed -n '2,8p' "$0"; exit 1 ;;
esac
