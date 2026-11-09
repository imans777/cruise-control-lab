#!/usr/bin/env bash
# D2 on experiment-all (Integration PR#17 -> PR#13): the throttle adjuster may override a manual throttle; turning it off
# makes the operator's throttle hold. EXECUTES a throttled inter-broker rebalance (pr13's displaced `hot` moves), on the
# tip copy $BUILDS_DIR/cc-ea-lab (EA_PRE35=<copy> for another one; while PR #35 was in the branch this ran on the copy before
# it, as #35 refuses every move on this JBOD lab), with pr13's `on` overlay (adjuster enabled).
#
#   ./experiment-all/sD2.sh        run it (~8 min); output also in experiment-all/runs/sD2-<sha>.log
#
# Checks, in order, during ONE execution:
#   1  admin?replication_throttle=X with the adjuster on puts X on every throttled broker (the adjuster's per-broker
#      rates are replaced)
#   2  admin?replication_throttle=null with the adjuster on is refused with 400
#   3  admin?replication_throttle_adjustment=false puts X back on every throttled broker, and no adjuster change follows
#   4  the switch stays off after the execution until it is turned on (turned back on at the end: it is global)
EA=${EA_PRE35:-$BUILDS_DIR/cc-ea-lab}
export EA_REPO="$EA" EA_REPLACES="$BUILDS_DIR/cc-pr13"
set --
# pr13's helpers (D, GOALS, fetch, execute_once, ensure_displaced, log_offset, log_since, after_stop_cleanup, ...).
. "$(dirname "$0")/../pr13/run.sh" > /dev/null
SHA=$(git -C "$EA" rev-parse --short=8 HEAD)
OUT="$LAB/experiment-all/runs/sD2-$SHA.log"
X=1048576

rates() {  # the leader/follower rates of every broker that has one, one line per broker
  ./pr25/throttles.py --json 2>/dev/null | python3 -c '
import json, sys
d = json.load(sys.stdin)
for b, cfg in sorted((d.get("brokers") or {}).items()):
    print(b, cfg.get("leader.replication.throttled.rate"), cfg.get("follower.replication.throttled.rate"))'
}
all_at() {  # all_at <rate>: every throttled broker has <rate> in both directions
  local n=0 bad=0 b l f
  while read -r b l f; do n=$((n + 1)); [ "$l" = "$1" ] && [ "$f" = "$1" ] || bad=$((bad + 1)); done < <(rates)
  [ "$n" -gt 0 ] && [ "$bad" -eq 0 ]
}
verdict() { if eval "$2"; then echo "  PASS  $1"; else echo "  FAIL  $1"; fi; }

{
  hr; echo "D2 on experiment-all $SHA ($(basename "$EA"))"; hr
  "$LAB/pr13/cc.sh" on
  wait_model_ready
  ensure_displaced
  loff=$(log_offset)
  res=$(execute_once "$D/exec/sD2.body" "rebalance?dryrun=false&$GOALS&concurrent_partition_movements_per_broker=1&replication_throttle=512000")
  echo "  POSTed once: HTTP ${res%% *}  user-task-id ${res##* }"
  for i in $(seq 1 240); do
    log_since "$loff" | grep -q 'Concurrency adjuster changed the replication throttle' && break
    sleep 1
  done
  echo "  first adjuster change after ${i}s; rates now:"; rates | sed 's/^/    /'

  echo "  1) admin?replication_throttle=$X (adjuster on):"
  curl -sS -X POST "$CC/admin?replication_throttle=$X" | sed 's/^/    /'; printf '\n'
  rates | sed 's/^/    /'
  verdict "1  X on every throttled broker, replacing the adjuster's rates" "all_at $X"

  echo "  2) admin?replication_throttle=null (adjuster on):"
  code=$(curl -sS -o "$D/exec/sD2-null.body" -w '%{http_code}' -X POST "$CC/admin?replication_throttle=null")
  sed 's/^/    /' "$D/exec/sD2-null.body"; printf '\n'
  verdict "2  refused with 400 (got $code)" "[ '$code' = 400 ] && grep -q 'replication_throttle_adjustment off first' '$D/exec/sD2-null.body'"

  echo "  (waiting up to 150 s for the adjuster to move X, which it may do)"
  xoff=$(log_offset)
  for i in $(seq 1 150); do
    log_since "$xoff" | grep -q 'Concurrency adjuster changed the replication throttle' && { echo "    the adjuster moved it after ${i}s"; break; }
    sleep 1
  done
  rates | sed 's/^/    /'

  echo "  3) admin?replication_throttle_adjustment=false:"
  curl -sS -X POST "$CC/admin?replication_throttle_adjustment=false" | sed 's/^/    /'; printf '\n'
  doff=$(log_offset)
  rates | sed 's/^/    /'
  verdict "3a X is back on every throttled broker" "all_at $X"
  log_since "$doff" | grep 'is applied again, and holds' | sed -E 's/^\[([^]]*)\] [A-Z]+ /    \1  /; s/ \(com\.linkedin[^)]*\)$//' || true
  echo "  (watching 150 s: no adjuster change may follow)"
  sleep 150
  rates | sed 's/^/    /'
  verdict "3b no adjuster change after the switch-off" "! log_since $doff | grep -q 'Concurrency adjuster changed the replication throttle'"
  verdict "3c X still on every throttled broker" "all_at $X || [ -z \"\$(rates)\" ]"

  echo "  stopping the execution and cleaning up:"
  curl -sS -X POST "$CC/stop_proposal_execution" | sed 's/^/    /'; printf '\n'
  wait_idle 600 || true
  echo "  4) the switch after the execution:"
  curl -sS "$CC/state?substates=executor&json=true" | python3 -c 'import json,sys; s=json.load(sys.stdin)["ExecutorState"]; print("    executor:", s.get("state"))'
  verdict "4  the adjuster stays off (no change logged since the switch-off)" "! log_since $doff | grep -q 'Concurrency adjuster changed the replication throttle'"
  after_stop_cleanup
  echo "  turning the adjuster back ON (the switch is global):"
  curl -sS -X POST "$CC/admin?replication_throttle_adjustment=true" | sed 's/^/    /'; printf '\n'
} 2>&1 | tee "$OUT"
