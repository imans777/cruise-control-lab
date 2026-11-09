#!/usr/bin/env bash
# What this PR changed about the REST API, and one command to try each.
#
#   ./apis.sh           list the endpoints this PR changes, and why
#   ./apis.sh 3         run #3 against the lab and print the response
#   ./apis.sh 3 -j      the same, as JSON
#   ./apis.sh all       run them all into <PR>/runs/apis/
#
# The list is derived from the repo that is serving :9090 (cc/.running-build) and
# its merge base with main -- not from anything written down here, so it is right
# for the next PR too. plan/api_diff.py explains how the mapping works.
#
# Every generated request is a dry run, and the list is in test order: endpoints
# the PR changes directly first, then the ones it only reaches through a shared
# response schema. A real execution is never generated -- that is ./pr3/exec-check.sh.
LAB="$(cd "$(dirname "$0")" && pwd)"

# Default to the build actually answering on :9090, and take the PR number from its
# directory so the output lands in pr<N>/runs/ like every other per-PR artefact.
if [ -z "${REPO:-}" ] && [ -f "$LAB/cc/.running-build" ]; then
  REPO="$(cut -f1 "$LAB/cc/.running-build")"
fi
case "$(basename "${REPO:-none}")" in
  cc-pr[0-9]*) : "${PR:=$(basename "$REPO" | tr -dc '0-9')}"; export PR ;;
esac
. "$LAB/lib.sh"
REPO="${REPO:-$REPO_PR}"
[ -d "$REPO" ] || { echo "FATAL: no such repo: $REPO (set REPO=<worktree>)"; exit 1; }

# brokerid_and_logdirs has to name a disk that exists, so refresh the placement if
# the cluster is up. Non-fatal: the list is worth having with Docker stopped too,
# and api_diff.py leaves the value out rather than inventing one.
if (need_docker) >/dev/null 2>&1; then
  K kafka-log-dirs.sh --bootstrap-server kafka1:9092 --describe 2>/dev/null \
    | tail -1 > "$LAB/reassign/logdirs.json" || true
fi

TSV="$(python3 "$LAB/plan/api_diff.py" --tsv "$REPO")"
rows=$(printf '%s\n' "$TSV" | grep -c . || true)

run_row() {  # run_row <index> [-j]
  local n="$1" jflag="${2:-}" row method ep query why flag name out code
  row=$(printf '%s\n' "$TSV" | sed -n "${n}p")
  [ -n "$row" ] || { echo "no API #$n (there are $rows)"; exit 1; }
  method=$(printf '%s' "$row" | cut -f2)
  ep=$(printf '%s' "$row" | cut -f3)
  query=$(printf '%s' "$row" | cut -f4)
  why=$(printf '%s' "$row" | cut -f5)
  [ "$method" = GET ] && flag=-G || flag=
  hr
  echo "#$n  $method $ep?$query"
  echo "    changed: $why"
  hr
  name="${ep#/}"
  out="$OUT_DIR/apis/$name.txt"
  mkdir -p "$OUT_DIR/apis"
  if [ "${ALL:-0}" = "1" ]; then
    code=$("$LAB/ask.sh" $flag $jflag -o "$out" "$name?$query" 2>&1 | head -1 || true)
    echo "    $code  -> $out"
  else
    "$LAB/ask.sh" $flag $jflag -o "$out" "$name?$query"
  fi
  hint "$out"
}

# Three answers on this lab are facts about a 3-broker cluster, not findings about
# the PR, and every one of them cost a round of head-scratching the first time.
hint() {
  local f="$1"
  grep -q 'no offline replica' "$f" 2>/dev/null \
    && echo "    note: nothing is offline, so this endpoint has nothing to do -- not a regression."
  grep -q 'Insufficient number of racks' "$f" 2>/dev/null \
    && echo "    note: RF=3 across 3 racks, so draining a broker is infeasible here. Retry with"
  grep -q 'Insufficient number of racks' "$f" 2>/dev/null \
    && echo "          &skip_hard_goal_check=true if you want to see the rest of the response."
  grep -q 'already have target replication factor' "$f" 2>/dev/null \
    && echo "    note: nothing to change at that replication factor -- pick another topic/factor."
  grep -q 'Nothing executable found' "$f" 2>/dev/null \
    && echo "    note: the request needs more parameters than the spec marks required."
  grep -qi 'active user task' "$f" 2>/dev/null \
    && echo "    note: max.active.user.tasks is exhausted -- restart CC or wait for the tasks to age out."
  return 0
}

case "${1:-list}" in
  list)
    python3 "$LAB/plan/api_diff.py" "$REPO"
    echo
    echo "  ./apis.sh <n>        run one (dry run; the response is printed and saved)"
    echo "  ./apis.sh all        run all $rows into $OUT_DIR/apis/"
    ;;
  all)
    ALL=1
    for n in $(seq 1 "$rows"); do run_row "$n" "${2:-}"; done
    hr
    echo "responses in $OUT_DIR/apis/"
    ;;
  [0-9]*) run_row "$1" "${2:-}" ;;
  *) sed -n '3,7p' "$0" | sed 's/^# \{0,1\}//'; exit 1 ;;
esac
