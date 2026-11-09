#!/usr/bin/env bash
# PR #9 "ThrottleAwareReplicaMovementStrategy" -- review comment 6500892522: an idle broker side admitted a
# movement that does not fit even alone ahead of movements that fit.
#   https://github.com/imans777/cruise-control/pull/9   before d69f4f3f, after c4224ef0 (the fix)
#
#   ./pr9/run.sh            the scenarios, numbered
#   ./pr9/run.sh 1          scenario 1 on the fix (after), then before it      EXECUTES, ~15 min
#   ./pr9/run.sh 1 after    one side only (SIDE before | after)
#   ./pr9/run.sh prep       create lab-pr9-hot / lab-pr9-cool and start their producers
#   ./pr9/run.sh cleanup    delete them, clean throttles, check the START baseline
#
# The vehicle is an RF1 -> RF3 topic_configuration (goals=RackAwareGoal), which on 3 brokers adds a replica
# on both other brokers: hot [1] -> +2,+3 and cool [2] -> +1,+3, from different leaders, both into
# broker 3's follower throttle. The lab's own topics are excluded. PrioritizeLargeReplicaMovementStrategy
# puts the (larger) hot partition first, chained with ThrottleAwareReplicaMovementStrategy; the throttle
# is a constant 400 KB/s with PR #13's adjuster off, so the budget is PR #9's own path (margin 0.2):
#   hot  ~400 KB/s: 1.2 x 400 > 400 on broker 3 alone, 1.2 x 2 x 400 > 400 on its leader -> never fits
#   cool ~40 KB/s : fits; next to hot on broker 3, (400 + 40) x 1.2 > 400 -> refused
# Before the fix the hot one starts first on the idle sides and cool waits behind a movement that cannot
# catch up. With it, cool starts at once and hot starts alone after cool is done.
. "$(dirname "$0")/../lib.sh"
PRN=9; . "$LAB/prkit.sh"
SCR="python3 $PD/scratch.py"
THROTTLE=409600
Q="topic_configuration?topic=lab-pr9-.%2A&replication_factor=3&goals=RackAwareGoal&skip_hard_goal_check=true"
Q="$Q&excluded_topics=%5E%28%3F%21lab-pr9-%29.%2A&replication_throttle=$THROTTLE&concurrent_partition_movements_per_broker=5"
Q="$Q&replica_movement_strategies=PrioritizeLargeReplicaMovementStrategy,ThrottleAwareReplicaMovementStrategy&json=true"

need() {
  [ "$(cell)" = "$1" ] && return 0
  ./pr9/cc.sh "$1" 2>&1 | { grep -E 'starting|answering|FATAL|NEVER' || true; } | sed 's/^/  /'
  [ "$(cell)" = "$1" ] || { echo "  FATAL: :9090 is not '$1'"; exit 1; }
}
nscratch() { K kafka-topics.sh --bootstrap-server kafka1:9092 --describe 2>/dev/null | grep -c 'Topic: lab-pr9-.*Partition:' || true; }
# preflight: the same request as a dry run must propose exactly hot [1] -> {1,2,3} and cool [2] -> {1,2,3}.
# Retried: right after a start or an execution the model has 0 valid windows for ~30 s (HARNESS).
preflight() {
  local code i f="$D/dry/pre-$(cell).json"
  for i in $(seq 1 20); do code=$(fetch "$f" "$Q&dryrun=true&verbose=true"); [ "$code" = 200 ] && break; sleep 15; done
  [ "$code" = 200 ] || { echo "  PREFLIGHT FAILED: HTTP $code"; exit 1; }
  python3 - "$f" <<'PY'
import json, sys
ps = json.load(open(sys.argv[1])).get("proposals", [])
got = {f"{p['topicPartition']['topic']}-{p['topicPartition']['partition']}": p for p in ps}
for tp, p in sorted(got.items()):
    print(f"    preflight {tp}: {p['oldReplicas']} -> {p['newReplicas']}")
ok = (set(got) == {"lab-pr9-hot-0", "lab-pr9-cool-0"}
      and got["lab-pr9-hot-0"]["oldReplicas"] == [1] and got["lab-pr9-cool-0"]["oldReplicas"] == [2]
      and all(sorted(p["newReplicas"]) == [1, 2, 3] for p in ps))
ok or sys.exit("    PREFLIGHT FAILED: not exactly the two RF1 -> RF3 proposals")
PY
}
# Wait until 12 s into a 20 s metric window (windows are aligned to epoch multiples of partition.metrics.window.ms).
# PR #9 resets its write-rate cache when the inter-broker phase starts; before the window's first sample every
# rate reads as unknown (0) and EVERYTHING fits in the first planning call -- that would void the A/B.
mid_window() { while [ $(( $(date +%s) % 20 )) -ne 12 ]; do sleep 0.2; done; }

s1() {
  local c="$1" tag="s1-$1" off res
  hr; echo "[$c] scenario 1: hot partition first in order, a cool one sharing broker 3's follower throttle"; hr
  need "$c"; assert_cell "$c"
  [ "$(nscratch)" = 2 ] || { echo "  FATAL: run ./pr9/run.sh prep first"; exit 1; }
  $SCR rf1 >/dev/null   # idempotent: a no-op reassignment when already RF1
  wait_model_ready $((NPARTS + 2)) 600 >/dev/null || { echo "  FATAL: model not ready"; exit 1; }
  preflight
  $SCR status
  off=$(log_offset); rm -f "$D/.ready"
  mid_window
  python3 "$PD/watch.py" --tag "$tag" --ready "$D/.ready" $(watch_args "$c") &
  local w=$!
  while [ ! -e "$D/.ready" ]; do sleep 0.2; done
  res=$(execute_once "$D/exec/$tag.json" "$Q&dryrun=false")
  echo "  POST once at :$(( $(date +%s) % 20 )) s into the window: HTTP ${res%% *} uuid ${res##* }"
  wait $w || true
  echo "  Cruise Control's planner and executor, this execution:"
  log_since "$off" | grep -aE 'Found ready task .*lab-pr9|Starting the movement of partition lab-pr9|Starting [0-9]+ inter-broker|Inter-broker partition movements (finished|stopped)|Setting a rebalance throttle' \
    | short | sed -E 's/ \(com\.linkedin[^)]*\)$//' | cut -c1-230 | sed 's/^/    /' || true
  echo "  back to RF1 for the next side:"; wait_idle 300 >/dev/null || true; $SCR rf1
}
watch_args() { case "$1" in after) echo "--max 420 --stop-after-start lab-pr9-hot-0:60" ;; before) echo "--max 240" ;; esac; }

case "${1:-}" in
  "") cat <<'EOF'
PR #9 -- review comment 6500892522 (idle-side exception), before d69f4f3f vs after c4224ef0
  1   hot partition first in order + a cool one sharing broker 3          EXECUTES, ~15 min (both sides)
      after : cool starts at once and finishes; hot starts alone after it (stopped 60 s later: 2 x 400 KB/s > 400, it stalls)
      before: hot starts first; cool never starts while hot is in flight (stopped after 240 s)
  prep      create lab-pr9-hot / lab-pr9-cool (RF1) + producers (400 and 40 KB/s)
  cleanup   delete them, clean throttles, check the START baseline
EOF
  ;;
  prep) $SCR create; echo "  letting the producers fill a few windows"; sleep 60; $SCR status ;;
  cleanup)
    st=$(exec_state); [ "$st" = NO_TASK_IN_PROGRESS ] || [ "$st" = UNREACHABLE ] || { curl -sS -X POST -o /dev/null "$CC/stop_proposal_execution"; wait_idle 300 >/dev/null || true; }
    $SCR delete; throttles clean | sed 's/^/  /'; baseline_report || true ;;
  1) for side in ${2:-after before}; do s1 "$side"; done ;;
  *) echo "unknown: $1 (see ./pr9/run.sh)"; exit 1 ;;
esac
