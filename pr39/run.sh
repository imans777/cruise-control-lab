#!/usr/bin/env bash
# PR #39 "Queue a disk rebalance after a rebalance" -- the scenarios, numbered.
#   ./pr39/run.sh          list them
#   ./pr39/run.sh N        run one (each resets the layout first, except 5)
. "$(dirname "$0")/../lib.sh"
PRN=39; . "$LAB/prkit.sh"
need() {
  [ "$(cell)" = pr ] && return 0
  ./pr39/cc.sh pr 2>&1 | { grep -E 'answering|FATAL|NEVER' || true; } | sed 's/^/  /'
  [ "$(cell)" = pr ] || { echo "  FATAL: :9090 is not 'pr'"; exit 1; }
}
o() { mkdir -p "$D"; echo "$D/$1.json"; }
oplog() { log_since "$1" | grep -aE 'queued REBALANCE_DISK|Queued a REBALANCE_DISK|Starting the queued|queued disk rebalance|Starting [0-9]+ (inter|intra)-broker|execution is (finished|stopped)|stopped by user' \
            | short | cut -c1-240 | sed 's/^/    /' | head -16 || true; }
disk_plan() {
  fetch "$(o "$1")" "rebalance?rebalance_disk=true&dryrun=true&verbose=true&json=true" >/dev/null
  python3 -c "import json,sys; d=json.load(open(sys.argv[1])); s=d.get('summary',{}); g={x['goal'].split('.')[-1]: x['status'] for x in d.get('goalSummary',[])}; print(f'    disk plan now: {s.get(\"numIntraBrokerReplicaMovements\")} intra-broker moves, {s.get(\"intraBrokerDataToMoveMB\")} MB; {g}')" "$(o "$1")"
}
run() {  # run <tag> <query> [watch args]
  local tag="$1" q="$2"; shift 2
  local off; off=$(log_offset)
  local res; res=$(execute_once "$(o "$tag")" "$q")
  local uuid="${res##* }"
  echo "  POST once: HTTP ${res%% *} uuid $uuid"
  python3 pr39/watch.py --uuid "$uuid" "$@"
  echo "  from Cruise Control's log and operation log:"
  oplog "$off"
}
reset() { ./pr1/run.sh reset >/dev/null 2>&1; warm >/dev/null; }
case "${1:-}" in
  1) hr; echo "[pr] 1  rebalance + queued disk rebalance, completes: one user task, two executions, nothing in between"; hr
     need; reset; disk_plan s1-before
     run s1 "rebalance?queue_rebalance_disk=true&dryrun=false&json=true"
     disk_plan s1-after ;;
  2) hr; echo "[pr] 2  stop during the rebalance: the queued disk rebalance is dropped"; hr
     need; reset
     run s2 "rebalance?queue_rebalance_disk=true&dryrun=false&replication_throttle=1048576&json=true" --stop-when inter
     disk_plan s2-after ;;
  3) hr; echo "[pr] 3  stop while the disk rebalance is queued (executor reserved, not yet executing): it does not start"; hr
     need; reset
     run s3 "rebalance?queue_rebalance_disk=true&dryrun=false&replication_throttle=2097152&json=true" --stop-when queued
     disk_plan s3-after ;;
  4) hr; echo "[pr] 4  nothing to move between brokers (goals=RackAwareGoal): the disk rebalance starts right away"; hr
     need; reset
     run s4 "rebalance?queue_rebalance_disk=true&dryrun=false&goals=RackAwareGoal&skip_hard_goal_check=true&json=true"
     disk_plan s4-after ;;
  6) hr; echo "[pr] 6  (experiment-all only) queued disk rebalance broker by broker, with a log dir throttle"; hr
     need; reset
     off=$(log_offset)
     run s6 "rebalance?queue_rebalance_disk=true&rebalance_disk_broker_by_broker=true&log_dir_throttle=31457280&dryrun=false&json=true"
     echo "  broker by broker (#1) and the log dir throttle (#26) in the disk phase:"
     log_since "$off" | grep -aE 'Executing intra-broker replica movements of broker|[Ll]og dir throttle|replica.alter.log.dirs.io.max.bytes.per.second' \
       | short | cut -c1-200 | sed 's/^/    /' | head -10 || true
     disk_plan s6-after ;;
  5) hr; echo "[pr] 5  validation: dryrun=true, rebalance_disk=true, and the proposals endpoint"; hr
     need
     for q in "rebalance?queue_rebalance_disk=true&dryrun=true&json=true" \
              "rebalance?queue_rebalance_disk=true&rebalance_disk=true&dryrun=false&json=true" \
              "proposals?queue_rebalance_disk=true&json=true"; do
       code=$(curl -sS -X POST -o /tmp/pr39.out -w '%{http_code}' "$CC/$q"); [ "${q%%\?*}" = proposals ] && code=$(curl -sS -o /tmp/pr39.out -w '%{http_code}' "$CC/$q")
       echo "  HTTP $code  ${q}"; python3 -c "import json; print('    ', json.load(open('/tmp/pr39.out')).get('errorMessage','')[:200])" 2>/dev/null || true
     done
     echo "  executor: $(exec_state)" ;;
  "")
    hr; echo "PR #39  Queue a disk rebalance after a rebalance        :9090 = $(cell)"; hr
    cat <<'TXT'
  1  queue, completes        rebalance + queued disk rebalance                          ~4 min  EXECUTES
  2  stop in phase 1         stop during the rebalance: disk rebalance dropped          ~4 min  EXECUTES
  3  stop while queued       stop once the executor is reserved for the disk phase      ~4 min  EXECUTES
  4  nothing between brokers goals=RackAwareGoal: disk rebalance starts right away      ~3 min  EXECUTES
  5  validation              dryrun=true / rebalance_disk=true / proposals -> 400       ~10 s
  6  broker by broker         (experiment-all) queued disk phase one broker at a time,   ~5 min  EXECUTES
                             throttled by log_dir_throttle: ./experiment-all/run.sh 65
  Each executing scenario resets the layout to START first (./pr1/run.sh reset).
TXT
    hr ;;
  *) echo "no such scenario: $1"; exit 1 ;;
esac
