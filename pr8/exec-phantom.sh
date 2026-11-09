#!/usr/bin/env bash
# PR #8 scenario 3 -- run a plan that targets a log dir which does not exist.
#
#   ./pr8/exec-phantom.sh
#
# The only dryrun=false scenario of this PR. It is deliberately chosen to move NO
# real data: on the base build with capacity-phantom.json, remove_disks on broker 1's
# d2 sends ALL SIX of its replicas to /var/lib/kafka/d5, the disk that exists only in
# the capacity config. So every task of the execution should fail, the layout should
# come back unchanged, and there is nothing to reset.
#
# What is being measured is not "does it fail" but HOW it fails: what the operator who
# ran the rebalance is told.
. "$(dirname "$0")/../lib.sh"
need_docker
require_profile_built

RUNS="$LAB/pr8/runs"
mkdir -p "$RUNS"
Q="remove_disks?brokerid_and_logdirs=1-/var/lib/kafka/d2&dryrun=false"

"$LAB/pr8/cc.sh" base phantom
wait_model_ready "${MIN_PARTITIONS:-23}" || exit 1
OUT="$RUNS/logs/cc-base-phantom.out"
MARK=$(grep -c "" "$OUT")           # only read log lines produced from here on

layout() {  # layout -- "<logdir> <partition>" for every replica of broker 1
  docker compose exec -T kafka1 /opt/kafka/bin/kafka-log-dirs.sh \
    --bootstrap-server kafka1:9092 --describe </dev/null 2>/dev/null | tail -1 | python3 -c "
import json, sys
d = json.load(sys.stdin)
for b in d['brokers']:
    if b['broker'] != 1:
        continue
    for ld in b['logDirs']:
        for p in ld['partitions']:
            print(ld['logDir'], p['partition'])
" | sort
}

hr; echo "before:"; layout > "$RUNS/exec-phantom-before.txt"
awk '{print "    " $0}' "$RUNS/exec-phantom-before.txt" | head -20

# POST exactly once. Re-POSTing an execute URL starts a SECOND execution -- see the
# header of pr3/exec-check.sh, where that happened.
before_tasks=$(curl -sS -m 20 "$CC/user_tasks?json=true" \
  | python3 -c 'import sys,json;print(len(json.load(sys.stdin)["userTasks"]))' 2>/dev/null || echo 0)
hr; echo "+ $Q   (ONE post, never repeated)"
curl -sS -m 120 -o "$RUNS/exec-phantom-response.txt" -X POST "$CC/$Q" -w '    HTTP %{http_code}\n'

hr; echo "executor, every 3 s:"
for i in $(seq 1 60); do
  line=$(curl -sS -m 10 "$CC/state?substates=executor&verbose=true&json=true" | python3 -c "
import json, sys
s = json.load(sys.stdin)['ExecutorState']
keys = ('state', 'numTotalIntraBrokerPartitionMovements', 'numFinishedIntraBrokerPartitionMovements',
        'intraBrokerPartitionMovementsInProgress', 'deadIntraBrokerPartitionMovement',
        'abortedIntraBrokerPartitionMovements', 'finishedIntraBrokerDataMovementInMB',
        'totalIntraBrokerDataToMoveInMB')
print('  '.join(f'{k.replace(\"IntraBrokerPartitionMovements\", \"\").replace(\"IntraBrokerPartitionMovement\", \"\").replace(\"IntraBrokerDataMovementInMB\", \"MB\").replace(\"IntraBrokerDataToMoveInMB\", \"MBtotal\")}={s[k]}' for k in keys if k in s))
" 2>/dev/null || echo "    (no executor state)")
  echo "    ${i}: $line"
  case "$line" in *"state=NO_TASK_IN_PROGRESS"*) [ "$i" -gt 1 ] && break ;; esac
  sleep 3
done

hr; echo "what Cruise Control logged about the tasks:"
tail -n "+$MARK" "$OUT" | grep -v '^{' | grep -E "Encounter exception|LogDirNotFound" \
  | tail -12 | cut -c1-300 | sed 's/^/    /' || echo "    (nothing)"

hr; echo "what the operator is told (the execution summary lines):"
tail -n "+$MARK" "$OUT" | grep -v '^{' | grep -E "have been moved|tasks dead|tasks completed" \
  | tail -8 | cut -c1-240 | sed 's/^/    /' || echo "    (nothing)"

hr; echo "after:"; layout > "$RUNS/exec-phantom-after.txt"
if diff -q "$RUNS/exec-phantom-before.txt" "$RUNS/exec-phantom-after.txt" >/dev/null; then
  echo "    the layout of broker 1 is UNCHANGED -- every move died, nothing to reset"
else
  echo "    THE LAYOUT CHANGED:"
  diff "$RUNS/exec-phantom-before.txt" "$RUNS/exec-phantom-after.txt" | sed 's/^/      /'
  echo "    reset with: ./topics.sh --no-prefill && ./elect.sh"
fi
# One POST must mean one execution. Counting /user_tasks does not show that (every
# endpoint call is a user task, dry runs and /load included), so count the distinct
# user task ids that actually drove the executor.
ids=$(tail -n "+$MARK" "$OUT" | grep -oE 'User task [0-9a-f-]+: [0-9]+/[0-9]+ \([0-9.]+%\) intra-broker' \
      | awk '{print $3}' | sort -u | tr -d ':')
echo "    executions driven: $(printf '%s\n' "$ids" | grep -c . ) (must be 1)   task id(s): $(echo $ids)"
hr
