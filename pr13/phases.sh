#!/usr/bin/env bash
# The full PR #13 v2 lab pass, one CC variant per phase. Output: pr13/runs/phases/<variant>-s<N>.out
cd "$(dirname "$0")/.." || exit 1
O=pr13/runs/phases; mkdir -p "$O"
run() {  # run <variant> <scenario> [STOP_AFTER]
  local v="$1" n="$2" stop="${3:-}"
  echo "== $(date +%T) $v s$n"
  STOP_AFTER="$stop" ./pr13/run.sh "$n" > "$O/$v-s$n.out" 2>&1
  echo "== $(date +%T) $v s$n done (exit $?)"
}
switch() { echo "== $(date +%T) cc.sh $1"; ./pr13/cc.sh "$1" > "$O/cc-$1.out" 2>&1 || { echo "cc.sh $1 FAILED"; exit 1; }; }
switch v2;        run v2 9 540; run v2 6 300; run v2 4 420
switch v2lowcap;  run v2lowcap 7 720
switch v2limit;   run v2limit 8 360
switch v2slowwin; run v2slowwin 10 420
echo "== $(date +%T) ALL PHASES DONE"
