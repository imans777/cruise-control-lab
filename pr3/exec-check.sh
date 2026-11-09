#!/usr/bin/env bash
# Settle the one PR #3 claim a dry run cannot: do the replicas land on the log dirs
# the proposal named? Runs a REAL rebalance (dryrun=false).
#
#   ./pr3/exec-check.sh
#
# Sequence, and why each step is there:
#   1. capture the verbose no-parameter remove_disks response first, before the layout
#      changes (it is evidence for a separate review item);
#   2. execute rebalance_disk and KEEP the response -- the plan is recomputed at
#      execution time, so a dry run's log dirs are not the ones acted on;
#   3. wait for the executor, then clear the Kafka 3.7.2 future-replica and retention
#      stalls, which otherwise leave replicas parked and the measurement meaningless;
#   4. compare the executed plan against the placement Kafka actually reports.
. "$(dirname "$0")/../lib.sh"
require_profile_built
wait_model_ready "${MIN_PARTITIONS:-23}" || exit 1
mkdir -p pr3/runs/exec pr3/runs/pr-noparam

poll() {  # poll <outfile> <query> <done-pattern>  -- DRY RUNS ONLY
  local out="$1" url="$CC/$2" pat="$3" hdr=/tmp/ec.h id i
  curl -sS -m 90 -D "$hdr" -o "$out" -X POST "$url" >/dev/null
  id=$(awk 'tolower($1)=="user-task-id:"{print $2}' "$hdr" | tr -d '\r')
  for i in $(seq 1 30); do
    grep -qE "$pat" "$out" && return 0
    sleep 5
    curl -sS -m 90 -o "$out" -X POST -H "User-Task-ID: $id" "$url" >/dev/null
  done
}

# Execute ONCE, and keep the plan. Never use poll() for this.
#
# Cruise Control's async protocol says "re-send the same request with the
# User-Task-ID header to collect the result", and for a dry run that is harmless. For
# dryrun=false it is NOT: once the first task completes, its id stops being recognised
# and the next identical POST is treated as a NEW request -- which starts a SECOND
# EXECUTION. That happened here: task ba6cbe6b executed 15 intra-broker movements at
# 02:47, the poll loop kept POSTing, and at 02:54 CC created task 6d77a52c and ran a
# second rebalance. The second one found nothing left to move so nothing was harmed,
# but on a cluster still out of balance it would have moved more data -- and the
# response finally saved was the no-op one, so the plan that actually ran was lost.
#
# So: POST exactly once, keep that response, and then watch the EXECUTOR rather than
# re-asking the endpoint. Verify afterwards that exactly one task was created.
execute_once() {  # execute_once <outfile> <query>
  local out="$1" url="$CC/$2" hdr=/tmp/ex.h id i before after
  before=$(curl -sS -m 20 "$CC/user_tasks?json=true" \
    | python3 -c 'import sys,json;print(sum(1 for t in json.load(sys.stdin).get("userTasks",[]) if "dryrun=false" in t.get("RequestURL","")))' 2>/dev/null || echo 0)
  curl -sS -m 120 -D "$hdr" -o "$out" -X POST "$url" >/dev/null
  id=$(awk 'tolower($1)=="user-task-id:"{print $2}' "$hdr" | tr -d '\r')
  [ -n "$id" ] || { echo "  FATAL: no User-Task-ID returned; refusing to re-POST an execution"; return 1; }
  echo "  task $id submitted (single POST; polling the executor from here on)"
  # Collect the result with the task id only while the task is still in progress.
  for i in $(seq 1 60); do
    grep -q 'in progress' "$out" || break
    sleep 5
    curl -sS -m 120 -o "$out.tmp" -X POST -H "User-Task-ID: $id" "$url" >/dev/null || break
    # A response that lost the plan must not overwrite one that has it.
    if grep -q '"summary"' "$out.tmp" || grep -q 'in progress' "$out.tmp"; then mv "$out.tmp" "$out"; fi
  done
  rm -f "$out.tmp"
  printf '  executing '
  for i in $(seq 1 240); do
    local st
    st=$(curl -s "$CC/state?substates=executor&json=true" \
         | python3 -c 'import sys,json;print(json.load(sys.stdin)["ExecutorState"]["state"])' 2>/dev/null)
    [ "$st" = "NO_TASK_IN_PROGRESS" ] && break
    printf .; sleep 5
  done
  echo " done"
  after=$(curl -sS -m 20 "$CC/user_tasks?json=true" \
    | python3 -c 'import sys,json;print(sum(1 for t in json.load(sys.stdin).get("userTasks",[]) if "dryrun=false" in t.get("RequestURL","")))' 2>/dev/null || echo 0)
  echo "  dryrun=false tasks before/after: $before -> $after (must differ by exactly 1)"
}

hr; echo "1/4  remove_disks with NO brokerid_and_logdirs, verbose (evidence, changes nothing)"
poll pr3/runs/pr-noparam/noparam-verbose.txt \
  "remove_disks?dryrun=true&verbose=true" 'Optimization has|Error processing'
grep -cE "Cluster load after removing disks" pr3/runs/pr-noparam/noparam-verbose.txt \
  | sed 's/^/  "Cluster load after removing disks" sections: /'
wc -c < pr3/runs/pr-noparam/noparam-verbose.txt | sed 's/^/  response bytes: /'

hr; echo "2/4  EXECUTING rebalance_disk (dryrun=false)"
execute_once pr3/runs/exec/rebalance-exec.json \
  "rebalance?rebalance_disk=true&dryrun=false&verbose=true&json=true" || exit 1
python3 - <<'PY'
import json
d = json.load(open("pr3/runs/exec/rebalance-exec.json"))
if "errorMessage" in d:
    print("  FAILED:", d["errorMessage"][:250]); raise SystemExit(1)
s = d["summary"]
print(f"  accepted: {s['numIntraBrokerReplicaMovements']} intra-broker moves "
      f"({s['intraBrokerDataToMoveMB']} MB), {len(d['proposals'])} proposals")
print(f"  disk balance: unbalanced {s.get('numUnbalancedDisksBefore')} -> {s.get('numUnbalancedDisksAfter')}")
PY


hr; echo "3/4  clearing the Kafka 3.7.2 future-replica / retention stalls"
sleep 20
clear_retention_stall 1.6
K kafka-log-dirs.sh --bootstrap-server kafka1:9092 --describe 2>/dev/null | tail -1 > reassign/logdirs.json
python3 -c '
import json
d = json.load(open("reassign/logdirs.json"))
n = sum(1 for b in d["brokers"] for ld in b["logDirs"] for p in ld["partitions"] if p.get("isFuture"))
print(f"  pending log-dir futures: {n} (must be 0 for the comparison to mean anything)")'

hr; echo "4/4  did the replicas land where the proposals said?"
python3 pr3/after_exec.py pr3/runs/exec/rebalance-exec.json
