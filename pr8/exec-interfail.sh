#!/usr/bin/env bash
# PR #8 scenarios 11 and 12 -- an INTER-broker move whose destination loses a disk.
#
#   ./pr8/exec-interfail.sh pre    the destination's disk is ALREADY failed when the move starts
#   ./pr8/exec-interfail.sh mid    the destination's disk is failed IN THE MIDDLE of the copy
#
# Both execute (dryrun=false). PR #8 cannot reach this path -- an inter-broker model has
# no disks at all -- so neither is a test OF the PR; they answer "is Cruise Control
# accurate when the destination of an inter-broker move loses a disk", which is the
# open question the PR's capacity accounting raises.
#
# The vehicle is pr29/displace.py: `stacked` is replica-count symmetric by design, so
# ReplicaDistributionGoal has nothing to do until replicas are piled onto one broker.
# `hot` (RF=2, ~65 MB) is then the only topic whose replicas can legally move, which is
# what gives a move long enough to interrupt under a throttle.
. "$(dirname "$0")/../lib.sh"
need_docker
require_profile_built

MODE="${1:?usage: pr8/exec-interfail.sh <pre|mid>}"
RUNS="$LAB/pr8/runs"; mkdir -p "$RUNS/logs"
THROTTLE="${THROTTLE:-3145728}"        # 3 MB/s: above the 6 x C x W floor for hot (~2.8)
DRY="rebalance?dryrun=true&verbose=true&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big%7Cidle"
EXE="rebalance?dryrun=false&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big%7Cidle&replication_throttle=$THROTTLE&concurrent_partition_movements_per_broker=1"

logdirs_json() {
  docker compose exec -T kafka1 /opt/kafka/bin/kafka-log-dirs.sh \
    --bootstrap-server kafka1:9092 --describe </dev/null 2>/dev/null | tail -1
}

# Every replica of broker 3, as "<logdir> <partition> <MB>". Read from the HOST, so it
# also sees a replica that is still being built.
b3_replicas() {
  for d in $(disk_list); do
    for p in "$LAB/b3/$d"/*-*/; do
      [ -d "$p" ] || continue
      n=$(basename "$p")
      case "$n" in *-delete|*-future) continue ;; esac
      printf '%s %s %s\n' "$d" "$n" "$(du -sm "$p" 2>/dev/null | cut -f1)"
    done
  done | sort
}

exec_state() {
  curl -sS -m 10 "$CC/state?substates=executor&verbose=true&json=true" 2>/dev/null | python3 -c "
import json, sys
try:
    s = json.load(sys.stdin)['ExecutorState']
except Exception:
    print('(no state)'); raise SystemExit
k = ('state', 'numTotalInterBrokerPartitionMovements', 'numFinishedInterBrokerPartitionMovements',
     'interBrokerPartitionMovementsInProgress', 'deadInterBrokerPartitionMovements',
     'abortedInterBrokerPartitionMovements', 'finishedInterBrokerDataMovementInMB',
     'totalInterBrokerDataToMoveInMB')
def short(n):
    return (n.replace('InterBrokerPartitionMovements', '').replace('InterBrokerDataMovementInMB', 'MB')
             .replace('InterBrokerDataToMoveInMB', 'MBtotal'))
out = []
for n in k:
    if n in s:
        v = s[n]
        if isinstance(v, list):
            v = len(v)
        out.append(f'{short(n)}={v}')
print('  '.join(out))
"
}

hr; echo "mode '$MODE'   throttle $((THROTTLE / 1048576)) MB/s"; hr
"$LAB/faildisk.sh" restore >/dev/null 2>&1 || true
"$LAB/pr8/cc.sh" rebased default
wait_model_ready "${MIN_PARTITIONS:-23}" || exit 1
OUT="$RUNS/logs/cc-rebased-default.out"; MARK=$(grep -c "" "$OUT")

echo "displacing replicas onto broker 1 so broker 3 becomes a destination"
python3 "$LAB/pr29/displace.py" --target 1 hot:4 idle:2 2>&1 | sed 's/^/  /'
wait_model_ready "${MIN_PARTITIONS:-23}" || exit 1

if [ "$MODE" = "pre" ]; then
  echo
  echo "failing b3/d1 BEFORE anything is planned, so the plan below is the one that runs"
  "$LAB/faildisk.sh" 3 d1 2>&1 | tail -4 | sed 's/^/  /'
  wait_model_ready "${MIN_PARTITIONS:-23}" || true
fi

echo
echo "the plan Cruise Control intends:"
"$LAB/ask.sh" -o "$RUNS/interfail-$MODE-dry.txt" "$DRY" > "$RUNS/interfail-$MODE-dry.full" 2>&1 || true
head -1 "$RUNS/interfail-$MODE-dry.full" | sed 's/^/  /'
grep -m1 "Optimization has" "$RUNS/interfail-$MODE-dry.txt" | sed 's/^/  /' || true
{ grep -oE '\{(hot|idle)-[0-9]+, oldLeader: [0-9]+, \[[0-9, ]+\] -> \[[0-9, ]+\]\}' \
    "$RUNS/interfail-$MODE-dry.txt" || true; } | sort -u | sed 's/^/  /'
if ! grep -qE '\-> \[[0-9, ]*3[0-9, ]*\]' "$RUNS/interfail-$MODE-dry.txt"; then
  echo "  NOTE: no proposal names broker 3 as a destination; the run below may not exercise it"
fi

b3_replicas > "$RUNS/interfail-$MODE-b3-before.txt"
echo
echo "broker 3 before (host view): $(wc -l < "$RUNS/interfail-$MODE-b3-before.txt" | tr -d ' ') replicas"

hr; echo "+ $EXE"; echo "  (ONE post, never repeated)"; hr
curl -sS -m 120 -o "$RUNS/interfail-$MODE-exec.txt" -X POST "$CC/$EXE" -w '  HTTP %{http_code}\n'

FAILED_DIR=""
for i in $(seq 1 150); do
  st=$(exec_state)
  new=$(comm -13 <(cut -d' ' -f1,2 "$RUNS/interfail-$MODE-b3-before.txt") <(b3_replicas | cut -d' ' -f1,2) || true)
  size=""; d=""; n=""
  if [ -n "$new" ]; then
    # Report every arrival, and pick the one still growing as the candidate to interrupt.
    while read -r cd cn; do
      [ -n "$cd" ] || continue
      cmb=$(du -sm "$LAB/b3/$cd/$cn" 2>/dev/null | cut -f1)
      size="$size   b3/$cd/$cn ${cmb}MB"
      if [ -z "$n" ] || [ "${cmb:-0}" -lt 60 ]; then d="$cd"; n="$cn"; fi
    done <<< "$new"
    size="   incoming:$size"
  fi
  printf '  %3ds  %s%s\n' "$((i * 2))" "$st" "$size"
  # Fail the RECEIVING log dir once the copy is clearly under way.
  if [ "$MODE" = "mid" ] && [ -z "$FAILED_DIR" ] && [ -n "$new" ] && [ "${size##*b3/}" != "" ]; then
    mb=$(du -sm "$LAB/b3/$d/$n" 2>/dev/null | cut -f1)
    if [ "${mb:-0}" -ge 8 ]; then
      FAILED_DIR="$d"
      hr; echo "  >>> ${mb}MB copied -- failing the RECEIVING log dir b3/$d now"; hr
      "$LAB/faildisk.sh" 3 "$d" 2>&1 | tail -5 | sed 's/^/  /'
    fi
  fi
  case "$st" in *"state=NO_TASK_IN_PROGRESS"*) [ "$i" -gt 2 ] && break ;; esac
  sleep 2
done

hr; echo "what Cruise Control logged:"; hr
tail -n "+$MARK" "$OUT" | grep -v '^{' \
  | grep -iE "dead|abort|offline|storage|not available|have been moved|exception" \
  | tail -14 | cut -c1-240 | sed 's/^/  /' || echo "  (nothing)"

hr; echo "Kafka's view:"; hr
logdirs_json | python3 -c "
import json, sys
d = json.load(sys.stdin)
for b in d['brokers']:
    for ld in b['logDirs']:
        if ld.get('error'):
            print(f\"  broker {b['broker']} {ld['logDir']}  {ld['error']}\")
"
docker compose exec -T kafka1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:9092 \
  --describe --topic hot </dev/null 2>/dev/null | grep -E "Partition: " \
  | awk '{print "  " $0}' | sed 's/Topic: hot\t//' | head -10

hr; echo "broker 3 after (host view), vs before:"; hr
b3_replicas > "$RUNS/interfail-$MODE-b3-after.txt"
diff "$RUNS/interfail-$MODE-b3-before.txt" "$RUNS/interfail-$MODE-b3-after.txt" | sed 's/^/  /' \
  || true
hr
echo "RECOVERY: ./faildisk.sh restore ; ./topics.sh --no-prefill ; ./elect.sh"
echo "(not done automatically here -- read the state above first)"
hr
