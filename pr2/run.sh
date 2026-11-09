#!/usr/bin/env bash
# PR #2 -- "Rollback in-progress intra-broker replica movements upon stopping execution"
#   https://github.com/imans777/cruise-control/pull/2
#
#   ./pr2/run.sh        list the scenarios
#   ./pr2/run.sh N      run scenario N
#   ./pr2/run.sh reset   restore the designed START layout and clear the throttle
#
# EVERY scenario here is a real dryrun=false execution. This PR lives entirely on
# the executor's _stopSignal path, so no dry run reaches a single line of it.
. "$(dirname "$0")/../lib.sh"
need_docker
require_profile_built

PRDIR="$LAB/pr2"
RUNS="$PRDIR/runs"
mkdir -p "$RUNS"

# The throttle is not a nicety here, it is the precondition. Unthrottled, the six
# 557 MB log-dir moves of this plan all finish inside one 10 s progress tick, so
# there is no moment at which a stop can arrive "mid-move" and the PR and the base
# build are indistinguishable. 5 MB/s per broker, shared by the two concurrent
# moves, gives each ~2.5 MB/s and a ~4 minute move.
THROTTLE_CHOICE="${THROTTLE_CHOICE:-2}"      # ./throttle.sh 2 == 5 MB/s

usage() {
  cat <<'EOF'
------------------------------------------------------------------
PR #2  rollback in-progress intra-broker moves on stop_proposal_execution
   PR   02ba9cfb   $BUILDS_DIR/cc-pr2
   base b2bea48e   $BUILDS_DIR/cc-pr10-base   (PR #2's exact merge base)

  1  the headline, on the PR build: stop once 100 MB of a 557 MB log-dir
     move has been copied. Expect: tasks DEAD, future replicas removed,
     every replica still on its original log dir, idle within ~1 tick.
  2  the same request on the BASE build. Expect: the stop aborts only the
     FUTURE batches; the six in-flight moves run to completion and land on
     the destination log dir, so the executor stays busy for minutes.
  3  stop the instant the execution starts, before any byte is copied
     (--stop-when now). The control: no rollback should be needed, and the
     two builds should agree.
  4  stop mid-move with the moving replica's OWN (source) disk taken away
     (chmod 000), through remove_disks on b1/d2 so the loss is 6 hot
     replicas at RF=2 rather than 1.7 GB of big. This is the state
     cancelIntraBrokerReplicaMovements()'s "current logdir unknown" skip is
     written for -- and it is NOT reached: isIntraBrokerReplicaActionDone
     NPEs on the null first, identically on both builds. See README item 2.
  5  the same as 1 but through remove_disks, the other endpoint that
     produces intra-broker tasks.
  6  does Kafka finish an interrupted move by itself? After a stop, restart
     the brokers and read the placement again. The move intent lives in the
     future-replica directory, so on the base build an interrupted move
     RESUMES unsupervised; a real rollback must leave nothing to resume.
  7  stop twice, while an execution runs and once more after it has ended.
     Both answer 200 "Proposal execution stopped." either way.
  8  the same stop on a real INTER-broker execution, to answer "is the new
     intra-broker behaviour the same as the inter-broker one?". Displaces
     replicas to break stacked's count symmetry, narrows
     replica.count.balance.threshold, throttles the reassignment, and stops it
     a few seconds into a move. Changes the layout; resets itself.

  reset   restore START (./topics.sh --no-prefill + elect) and throttle off
  pr | base   just switch the build serving :9090

Output: pr2/runs/<label>.json, and the printed report.
Scenarios 1, 3, 6 and 7 leave the cluster at START by themselves (that IS
the result on the PR build). 2, 4 and 5 move data or fail a disk by design
and reset themselves afterwards. 6 restarts all three brokers, so run
./elect.sh after it.
------------------------------------------------------------------
EOF
}

ensure_throttle() {
  local set_brokers
  set_brokers=$(./throttle.sh 2>/dev/null | grep -c 'MB/s   one' || true)
  if [ "${set_brokers:-0}" -lt 3 ]; then
    echo "setting the log-dir move throttle (./throttle.sh $THROTTLE_CHOICE)"
    ./throttle.sh "$THROTTLE_CHOICE" >/dev/null
  fi
  ./throttle.sh 2>/dev/null | sed -n '2,5p'
}

reset_layout() {
  hr; echo "reset: back to the designed START layout"
  # Re-pinning is itself a pile of log-dir moves, so lift the throttle first or
  # a reset after scenario 2 takes ~11 minutes instead of under one.
  ./throttle.sh 4 >/dev/null
  ./topics.sh --no-prefill 2>&1 | tail -6
  ./elect.sh >/dev/null 2>&1 || true
  ./status.sh 2>&1 | grep -E 'placement OK|MISMATCH|leadership OK|WRONG LEADER' | head -8
}

side() { "$PRDIR/cc.sh" "$1"; wait_model_ready 23 400; }

case "${1:-}" in
  ""|-h|--help|help) usage; exit 0 ;;
  reset) reset_layout; exit 0 ;;
  pr|base) side "$1"; exit 0 ;;
esac

N="$1"
ensure_throttle

case "$N" in
1)
  hr; echo "S1  PR build: stop once 100 MB of a 557 MB move is copied"
  side pr
  python3 "$PRDIR/stopexec.py" s1-stop-midmove-pr --stop-when mb:100
  ;;
2)
  hr; echo "S2  BASE build: the same request, the same trigger"
  echo "    NOTE: on base the in-flight moves COMPLETE, so this one changes the"
  echo "    layout and resets itself afterwards."
  side base
  python3 "$PRDIR/stopexec.py" s2-stop-midmove-base --stop-when mb:100
  reset_layout
  ;;
3)
  hr; echo "S3  control: stop before any byte is copied, both builds"
  for s in pr base; do
    side "$s"
    python3 "$PRDIR/stopexec.py" "s3-stop-immediate-$s" --stop-when now
  done
  ;;
4)
  hr; echo "S4  stop mid-move with the SOURCE disk of the move taken away"
  echo "    remove_disks on b1/d2 so the failed disk costs 6 hot replicas (RF=2),"
  echo "    not the 1.7 GB of big replicas on d1. Both builds crash identically here."
  THROTTLE_CHOICE=1 ensure_throttle
  for s in pr base; do
    side "$s"
    python3 "$PRDIR/stopexec.py" "s4-dead-source-disk-$s" --endpoint remove_disks \
            --logdirs '1-/var/lib/kafka/d2' --fail disk:1:d2 --fail-at-mb 20 --stop-when mb:25
    grep -A3 NullPointerException logs/kafkacruisecontrol.log | tail -4
    ./faildisk.sh restore 2>&1 | tail -2
    reset_layout
  done
  ;;
5)
  hr; echo "S5  remove_disks, stopped mid-move (PR build)"
  echo "    b1/d1 holds the three big replicas, so emptying it is a real data move."
  side pr
  python3 "$PRDIR/stopexec.py" s5-remove-disks-pr --endpoint remove_disks \
          --logdirs '1-/var/lib/kafka/d1' --stop-when mb:100
  reset_layout
  ;;
6)
  hr; echo "S6  after a stop, do the brokers finish the move by themselves?"
  for s in pr base; do
    side "$s"
    python3 "$PRDIR/stopexec.py" "s6-stop-then-restart-$s" --stop-when mb:100
    echo "  restarting the brokers (an interrupted move's intent lives on disk) ..."
    docker compose restart >/dev/null 2>&1
    wait_for_brokers >/dev/null
    sleep 45
    echo "  placement after the restart:"
    ./status.sh 2>&1 | grep -E 'placement OK|MISMATCH' | head -8
    find b1 b2 b3 -maxdepth 2 -name '*-future' 2>/dev/null | sed 's/^/    future: /'
    [ "$s" = base ] && reset_layout
  done
  ;;
7)
  hr; echo "S7  stop twice, while an execution runs and after it has ended"
  side pr
  python3 "$PRDIR/stopexec.py" s7-double-stop --stop-when mb:100 &
  SP=$!
  sleep 55
  for i in 1 2; do
    printf '  extra stop %s -> ' "$i"
    curl -sS -m 20 -X POST "$CC/stop_proposal_execution?json=true" -w ' [HTTP %{http_code}]\n' | tail -c 200
    sleep 3
  done
  wait $SP || true
  ;;
8)
  hr; echo "S8  stop a real INTER-broker execution mid-flight, for comparison"
  echo "    stacked is replica-count symmetric by design, so this needs a displacement"
  echo "    AND replica.count.balance.threshold=1.02 (overlay-pr2-inter) to get a plan."
  ./throttle.sh 4 >/dev/null            # the log-dir throttle is irrelevant here
  python3 pr29/displace.py hot:3 idle:2 2>&1 | sed -n 's/^  \(replica counts after\|target broker\).*/    &/p'
  OVERLAY_SRC=pr2/overlays/overlay-pr2-inter.properties "$PRDIR/cc.sh" pr
  wait_model_ready 23 400
  # The plan has to carry DATA, not just replica count: a zero-byte `idle` replica
  # balances the count as well as a 60 MB `hot` one, so `idle` is excluded too.
  # And the displaced replicas are priced at 0 MB for a few windows after the
  # displacement (the stale PARTITION_SIZE quirk), so wait for a non-trivial plan.
  for i in $(seq 1 20); do
    sleep 15
    mb=$(curl -sS -m 60 -X POST "$CC/rebalance?dryrun=true&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big%7Cidle&json=true" \
         | python3 -c 'import json,sys; print(json.load(sys.stdin).get("summary",{}).get("dataToMoveMB",0))' 2>/dev/null)
    echo "    attempt $i: plan = ${mb:-0} MB"
    [ "${mb:-0}" -ge 40 ] 2>/dev/null && break
  done
  python3 "$PRDIR/interstop.py" s8-inter-stop-midflight
  reset_layout
  "$PRDIR/cc.sh" pr                     # back to the plain overlay
  ;;
*)
  usage; echo "FATAL: unknown scenario '$N'"; exit 1 ;;
esac
