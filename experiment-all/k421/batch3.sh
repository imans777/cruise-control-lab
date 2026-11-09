#!/usr/bin/env bash
# k421/batch3.sh NAME step... ; a step is a run.sh item number or a script like "sA.sh a" (experiment-all/).
# Between steps: consumers removed (light lab), leadership restored, and a FATAL stop if a disk is left failed.
LAB=$LAB
cd "$LAB" || exit 1
name=$1; shift
B=experiment-all/runs/batch-K421-$name.log
echo "### batch K421-$name start $(date '+%F %T') on $(docker ps --filter name=cclab-kafka1 --format '{{.Image}}'), cc-ea-lab @ $(git -C $BUILDS_DIR/cc-ea-lab rev-parse --short=8 HEAD)" >> "$B"
for s in "$@"; do
  case "$s" in
    [0-9]*) ./experiment-all/run.sh "$s" >> "$B" 2>&1; rc=$? ;;
    !*) echo "### command ${s#!} -> $(date +%T)" >> "$B"; (eval "${s#!}") >> "$B" 2>&1; rc=$? ;;
    *) echo "### script $s -> $(date +%T)" >> "$B"; (eval "./experiment-all/$s") >> "$B" 2>&1; rc=$? ;;
  esac
  echo "### item ${s// /_} exit $rc $(date +%T)" >> "$B"
  docker ps -a --filter name=cclab-cons- -q | xargs docker rm -f >/dev/null 2>&1
  if [ -s .failed-disks ]; then echo "### FATAL: a disk is still failed: $(cat .failed-disks)" >> "$B"; break; fi
  # An item may leave an execution running (driver failed) or the disks rebalanced (it executed): the next item
  # must start from START, as each did on 3.7.2.
  if ! curl -sS -m 5 "http://localhost:9090/kafkacruisecontrol/state?substates=executor&json=true" 2>/dev/null | /usr/bin/grep -q NO_TASK_IN_PROGRESS; then
    curl -sS -m 10 -X POST "http://localhost:9090/kafkacruisecontrol/stop_proposal_execution" >/dev/null 2>&1
    for _ in $(seq 1 60); do curl -sS -m 5 "http://localhost:9090/kafkacruisecontrol/state?substates=executor&json=true" 2>/dev/null | /usr/bin/grep -q NO_TASK_IN_PROGRESS && break; sleep 5; done
    echo "### reset: stopped a leftover execution" >> "$B"
  fi
  ./throttle.sh 4 >/dev/null 2>&1   # the lab rests with the log-dir throttle off (pr2 leaves 5 MB/s, which holds retention during moves)
  st=$(./status.sh 2>&1)
  if ! echo "$st" | /usr/bin/grep -q '^placement OK' || ! echo "$st" | /usr/bin/grep -q '^leadership OK'; then
    # No CC may watch the restore: a self-healing cell (pr26 selfheal) heals the START imbalance straight back.
    pkill -f KafkaCruiseControlMain; sleep 5
    ./topics.sh --no-prefill >> "$B" 2>&1; ./elect.sh >> "$B" 2>&1
    echo "### reset: START layout restored after ${s// /_}" >> "$B"
  fi
done
echo "### batch end $(date +%T)" >> "$B"
