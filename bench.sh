#!/usr/bin/env bash
# One full cycle: restore the designed START layout, dry-run, EXECUTE FOR REAL,
# then measure what actually landed on each disk.
#
#   ./bench.sh <label>            -> runs/
#   PR=16 ./bench.sh <label>      -> pr16/runs/   (see OUT_DIR in lib.sh)
#
# This is the only way to answer "how is I/O distributed after the rebalance?".
# Cruise Control cannot tell you: its load tables carry NW_IN/NW_OUT per BROKER
# but only DISK(MB) per log dir, and ExecutionProposal renders replicas through
# brokerId() alone, so an intra-broker move prints "[1, 3] -> [1, 3]" -- source
# and target identical, no log dir anywhere. So: execute, then read the live
# placement back with kafka-log-dirs + /partition_load (./diskio.sh).
#
# NOTE this runs a real rebalance (dryrun=false).
. "$(dirname "$0")/lib.sh"
LABEL="${1:-run}"
require_profile_built

# diskio.sh/roles.py must judge against the SAME band Cruise Control enforces.
# Read it out of the merged properties rather than trusting a default: getting
# this wrong makes every "OVER"/"under" flag in the report meaningless.
export DISK_BALANCE_THRESHOLD="${DISK_BALANCE_THRESHOLD:-$(
  grep -E '^disk\.balance\.threshold=' cc/cruisecontrol-lab.properties | tail -1 | cut -d= -f2)}"
echo "measuring against disk.balance.threshold=$DISK_BALANCE_THRESHOLD (as configured in CC)"

hr; echo "[$LABEL] 1/5  restoring the designed START layout"
# A broker restart first: every log-dir move leaves that broker's retention
# stalled on Kafka 3.7.2, so without this the replicas keep growing past their
# retention.bytes across cycles and the space numbers drift between runs.
docker compose restart >/dev/null 2>&1
wait_for_brokers >/dev/null || exit 1
./topics.sh --no-prefill 2>&1 | grep -E 'placement OK|leadership OK|FATAL' | sed 's/^/  /'
# The re-pin above IS a batch of log-dir moves, so it re-arms the retention stall
# it was meant to clear. Restart again and verify the trim before measuring.
clear_retention_stall 1.6

hr; echo "[$LABEL] 2/5  waiting for the metric windows to reflect the restored layout"
# NW_IN/NW_OUT are avg() over all retained windows (only DISK uses latest()), so
# windows recorded during the log-dir moves have to age out or the goal optimises
# against replication traffic that is already finished.
# NOT an inline "windows>=5 && valid==total" test: that is vacuously true at 0==0
# on a just-restarted CC, which reports 5 windows with 0 partitions.
wait_model_ready "$(python3 plan/placement.py topics | awk '{s+=$2} END{print s+0}')" || exit 1
sleep "${SETTLE:-240}"

./diskio.sh > "$OUT_DIR/bench-$LABEL-before.txt" 2>&1 || true
echo "  before -> $OUT_DIR/bench-$LABEL-before.txt"

hr; echo "[$LABEL] 3/5  dry run"
curl -s -D /tmp/b.h -X POST "$CC/rebalance?rebalance_disk=true&dryrun=true&verbose=true" -o /tmp/b.txt
id=$(awk 'tolower($1)=="user-task-id:"{print $2}' /tmp/b.h | tr -d '\r')
for _ in $(seq 1 40); do
  curl -s -X POST -H "User-Task-ID: $id" \
    "$CC/rebalance?rebalance_disk=true&dryrun=true&verbose=true" -o /tmp/b.txt
  grep -q 'Optimization has' /tmp/b.txt && break; sleep 5
done
cp /tmp/b.txt "$OUT_DIR/bench-$LABEL-dryrun.txt"
grep -oE 'Optimization has.*moves' /tmp/b.txt | sed 's/^/  /'
grep -oE 'IntraBrokerDisk[A-Za-z]+\([A-Z-]+\)' /tmp/b.txt | sed 's/^/  /'

hr; echo "[$LABEL] 4/5  EXECUTING (dryrun=false)"
curl -s -X POST "$CC/rebalance?rebalance_disk=true&dryrun=false&verbose=true&json=true" -o /tmp/bx.json
python3 -c 'import json;d=json.load(open("/tmp/bx.json"));s=d.get("summary",{});print("  accepted:",s.get("numIntraBrokerReplicaMovements"),"moves,",s.get("intraBrokerDataToMoveMB"),"MB")' 2>/dev/null \
  || echo "  (no summary -- check /tmp/bx.json)"
printf '  executing '
for _ in $(seq 1 200); do
  st=$(curl -s "$CC/state?substates=executor&json=true" | python3 -c 'import sys,json;print(json.load(sys.stdin)["ExecutorState"]["state"])' 2>/dev/null)
  [ "$st" = "NO_TASK_IN_PROGRESS" ] && break
  printf .; sleep 5
done
echo " done"

hr; echo "[$LABEL] 5/5  measuring what actually landed"
sleep 30

# Kafka 3.7.2 can leave a log-dir move parked as a "future" replica forever: the
# executor reports the task complete while the replica never arrives. On the
# iofirst-1 run this silently stranded broker 1 at its START layout (2 pending
# futures, 2-at-a-time executor concurrency, so nothing after them moved either)
# and the measurement looked like the goal had done nothing. A restart completes
# them. Check, fix, and SAY so -- an unnoticed stall invalidates the whole run.
# The execution was a batch of log-dir moves, so it both (a) re-armed the
# retention stall and (b) may have parked replicas as "future" forever -- the
# 3.7.2 JBOD bug that silently left broker 1 at its START layout on an earlier
# run while the executor reported success. A restart fixes both.
clear_retention_stall 1.6
docker compose exec -T kafka1 /opt/kafka/bin/kafka-log-dirs.sh \
  --bootstrap-server kafka1:9092 --describe </dev/null 2>/dev/null | tail -1 > reassign/logdirs.json
nfut=$(python3 -c '
import json
d = json.load(open("reassign/logdirs.json"))
print(sum(1 for b in d["brokers"] for ld in b["logDirs"] for p in ld["partitions"] if p.get("isFuture")))')
echo "  pending log-dir futures after restart: ${nfut:-?} (must be 0 for the result to mean anything)"
# Consumers re-fetch after a broker restart, which inflates NW_OUT well above
# steady state; NW_IN/NW_OUT are avg() over the retained windows, so the spike
# has to age out before the per-disk I/O numbers are real.
echo "  letting consumer catch-up age out of the metric windows"
sleep "${SETTLE:-240}"
./diskio.sh > "$OUT_DIR/bench-$LABEL-after.txt" 2>&1 || true
python3 plan/roles.py "$OUT_DIR/bench-$LABEL-after.txt" "$LABEL"
echo "  after -> $OUT_DIR/bench-$LABEL-after.txt"
