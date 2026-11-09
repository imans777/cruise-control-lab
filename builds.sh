#!/usr/bin/env bash
# The Cruise Control builds the scenarios run: one git worktree per line of builds.tsv.
#
#   ./builds.sh                  every build, numbered: ready / not built / missing / at another commit
#   ./builds.sh N | <name> ...   create and build these
#   ./builds.sh all              every build in builds.tsv (~130 MB of disk and one Gradle run each)
#
# A cell builds what it needs by itself the first time it starts (ensure_build in lib.sh), so this
# script is only needed to build ahead of time or to see what is there.
#
# A build is the worktree $BUILDS_DIR/<name> on branch lab-build/<name>, checked out from $CC_SRC (a
# bare clone it creates) at the commit builds.tsv pins. Commits are fetched from $CC_GIT_URL by SHA,
# which also finds a PR head that was force-pushed away later. A build with a patch is its base commit
# plus patches/<name>.diff, committed with a fixed author and date so it gets the same SHA everywhere.
# Only the jars start-cc.sh needs are built: no tests, no checks.
. "$(dirname "$0")/lib.sh"

MANIFEST="$LAB/builds.tsv"
CC_GIT_URL="${CC_GIT_URL:-https://github.com/imans777/cruise-control.git}"
CC_SRC="${CC_SRC:-$BUILDS_DIR/.cruise-control.git}"
GRADLE="${GRADLE:-./gradlew}"
MIN_FREE_GB_BUILD="${MIN_FREE_GB_BUILD:-5}"

rows() { grep -vE '^(#|$)' "$MANIFEST"; }
row() { rows | awk -F'\t' -v n="$1" '$1 == n'; }

is_built() { [ -d "$1/cruise-control/build/dependant-libs" ] && ls "$1"/cruise-control/build/libs/cruise-control*.jar >/dev/null 2>&1; }

# state <name> <sha> <patch>: ready | not built | missing | at <sha> | patch differs
state() {
  local d="$BUILDS_DIR/$1" sha="$2" patch="$3"
  [ -d "$d" ] || { echo missing; return; }
  if [ "$patch" = - ]; then
    local head; head=$(git -C "$d" rev-parse HEAD 2>/dev/null || echo none)
    [ "$head" = "$sha" ] || { echo "at ${head:0:8}"; return; }
  else
    git -C "$d" diff --binary --full-index "$sha" HEAD 2>/dev/null | cmp -s - "$LAB/$patch" || { echo "patch differs"; return; }
  fi
  is_built "$d" && echo ready || echo "not built"
}

list() {
  local i=0 name sha patch what
  printf ' %3s  %-20s %-14s %-9s %s\n' '#' build state commit what
  while IFS=$'\t' read -r name sha patch what; do
    i=$((i + 1))
    printf ' %3s  %-20s %-14s %-9s %s\n' "$i" "$name" "$(state "$name" "$sha" "$patch")" "${sha:0:8}${patch/#-/}" "$what" \
      | sed 's#patches/.*\.diff#+patch#'
  done < <(rows)
  echo
  echo "builds live in $BUILDS_DIR  (BUILDS_DIR in local.env moves them)"
}

make_build() {
  local name sha patch what d
  IFS=$'\t' read -r name sha patch what <<< "$(row "$1")"
  [ -n "${sha:-}" ] || { echo "FATAL: no build named '$1' in builds.tsv (./builds.sh lists them)"; exit 1; }
  d="$BUILDS_DIR/$name"
  case "$(state "$name" "$sha" "$patch")" in
    ready) echo "$name: ready"; return 0 ;;
    "not built") ;;
    missing)
      mkdir -p "$BUILDS_DIR"
      local free; free=$(free_gb "$BUILDS_DIR")
      [ "$free" -ge "$MIN_FREE_GB_BUILD" ] || {
        echo "FATAL: $free GB free, a build wants >= $MIN_FREE_GB_BUILD (MIN_FREE_GB_BUILD)"; exit 1; }
      echo "$name: checking out ${sha:0:8}$( [ "$patch" = - ] || printf " + %s" "$patch") -- $what"
      [ -d "$CC_SRC" ] || git init -q --bare "$CC_SRC"
      git -C "$CC_SRC" cat-file -e "$sha^{commit}" 2>/dev/null \
        || git -C "$CC_SRC" fetch -q "$CC_GIT_URL" "$sha"
      git -C "$CC_SRC" worktree prune
      git -C "$CC_SRC" worktree add -q -B "lab-build/$name" "$d" "$sha"
      if [ "$patch" != - ]; then
        git -C "$d" apply --index "$LAB/$patch"
        GIT_AUTHOR_NAME=lab GIT_AUTHOR_EMAIL=lab@localhost GIT_AUTHOR_DATE=2026-01-01T00:00:00Z \
        GIT_COMMITTER_NAME=lab GIT_COMMITTER_EMAIL=lab@localhost GIT_COMMITTER_DATE=2026-01-01T00:00:00Z \
          git -C "$d" commit -q --no-verify -m "lab build $name: $patch"
      fi ;;
    *) echo "FATAL: $d exists but is $(state "$name" "$sha" "$patch"), not what builds.tsv pins. Not touching it."
       echo "       Remove it (git -C $CC_SRC worktree remove $d) or point BUILDS_DIR elsewhere."; exit 1 ;;
  esac
  echo "$name: building (Gradle: $GRADLE)"
  # Generated, and only rebuilt when yaml/base.yaml changes: a stale copy would go into the jar as is.
  rm -f "$d/cruise-control/src/main/resources/webroot/openapi.json"
  # Two workers: the lab shares a laptop with whatever else runs on it.
  (cd "$d" && "$GRADLE" -p "$d" --console=plain -q --max-workers=2 \
     :cruise-control:jar :cruise-control:copyDependantLibs :cruise-control-metrics-reporter:jar)
  is_built "$d" || { echo "FATAL: $name: Gradle finished but $d/cruise-control/build has no jars"; exit 1; }
  echo "$name: ready"
}

case "${1:-}" in
  "") list ;;
  all) while IFS=$'\t' read -r name _; do make_build "$name"; done < <(rows) ;;
  *) for a in "$@"; do
       if [[ "$a" =~ ^[0-9]+$ ]]; then
         n="$a"; a=$(rows | sed -n "${n}p" | cut -f1)
         [ -n "$a" ] || { echo "FATAL: no build #$n (./builds.sh lists them)"; exit 1; }
       fi
       make_build "$a"
     done ;;
esac
