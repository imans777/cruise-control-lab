#!/usr/bin/env bash
# See PR #13's replication throttle adjuster at work in the UI: one scenario, step by step.
#
#   ./experiment-all/ui-adjuster.sh       the steps
#   ./experiment-all/ui-adjuster.sh 2     run step 2
#
# The scenario (PR #13's s6, without its turn-off): ~65 MB `hot` replicas are piled onto the broker that already holds
# the most, then a rebalance moves them off throttled at 500 KB/s, one move per broker. A `hot` partition is written at
# ~500 KB/s, so a move at that rate stalls below what it needs; the adjuster raises the LEADER rate of the source broker
# and the FOLLOWER rate of the destination broker (to ~10 MB/s), and leaves the other broker low (at least 1 MB/s, the
# adjuster's minimum). In the UI (Executor page, auto-refresh 5s, "Throttles, Concurrency & Live Controls") the
# replication throttle then reads per broker. Lab run 2026-10-31: 3 moves, 194 MB, done in ~5 min.
#
# Needs :9090 started by ./experiment-all/ui-cc.sh (the adjuster runs every 12 s there; the shipped 6 min would make
# you wait). The adjuster is switched on for the scenario only (step 2) and off again at the end (step 4). Step 1 saves
# the placement and step 5 puts it back exactly, so whatever layout you had stays yours. Turn self-healing off for the
# run if it is on: a self-healing execution cannot start while this one runs.
cd "$(dirname "$0")/.."
. ./lib.sh
UI='http://localhost:8090/#/dev/dev/state/executor'
SAVED=reassign/ui-adjuster-before.json
EXCL="__.%2A%7Cbig%7Cidle%7Csolo%7Cburst%7Clagt"
REBALANCE="rebalance?dryrun=false&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=$EXCL&concurrent_partition_movements_per_broker=1&replication_throttle=512000&json=true"

# the replicas of every partition, from CC: {"topic-partition": [brokers]}
placement() { curl -sS -m 30 "$CC/kafka_cluster_state?json=true&verbose=true" | python3 -c '
import sys, json
d = json.load(sys.stdin)["KafkaPartitionState"]
print(json.dumps({"%s-%d" % (p["topic"], p["partition"]): p["replicas"] for k in d for p in d[k] if isinstance(p, dict)}, sort_keys=True))'; }
state() { curl -sS -m 10 "$CC/state?substates=executor&json=true" | python3 -c 'import sys,json; print(json.load(sys.stdin)["ExecutorState"]["state"])' 2>/dev/null || echo UNREACHABLE; }
admin() { echo "  POST admin?$1"; curl -sS -m 120 -X POST "$CC/admin?$1&json=true" | python3 -c 'import sys,json; d=json.load(sys.stdin); [print("    " + k + ": " + str(v).strip()) for k, v in d.items() if k != "version" and v not in (None, "", {})]'; }

step1() {
  echo "1  set up: save the placement, then pile hot replicas onto the broker that holds the most"
  [ "$(state)" = NO_TASK_IN_PROGRESS ] || { echo "  an execution is running ($(state)): stop it first (step 4)"; return 1; }
  if [ -f "$SAVED" ]; then
    echo "  keeping the placement saved by an earlier step 1 ($SAVED); step 5 restores it"
  else
    placement > "$SAVED"; echo "  placement saved to $SAVED (step 5 restores it)"
  fi
  local target
  target=$(placement | python3 -c 'import sys, json, collections; c = collections.Counter(b for r in json.load(sys.stdin).values() for b in r); print(c.most_common(1)[0][0])')
  python3 ./pr29/displace.py --target "$target"
  echo "  dry run of the step-2 request:"
  curl -sS -m 300 -X POST "$CC/${REBALANCE/dryrun=false/dryrun=true}" | python3 -c 'import sys,json; d=json.load(sys.stdin); s=d.get("summary", {}); print("    " + (d.get("errorMessage", "")[:300] or "%s inter-broker moves, %s MB" % (s.get("numReplicaMovements"), s.get("dataToMoveMB"))))'
}

step2() {
  echo "2  start: switch the throttle adjuster on, then execute the rebalance at 500 KB/s"
  admin "replication_throttle_adjustment=true"
  echo "  POST $REBALANCE"
  curl -sS -m 300 -X POST -o /dev/null -w '    HTTP %{http_code}\n' "$CC/$REBALANCE"
  echo "  now open $UI"
  echo "  (auto-refresh 5s, expand \"Throttles, Concurrency & Live Controls\"); the adjuster acts within ~1 minute."
  echo "  step 3 prints the same rates as Kafka holds them."
}

step3() {
  echo "3  watch: every 5 s, what /state reports next to the rates Kafka holds (Ctrl-C to stop watching)"
  while :; do
    python3 - "$CC" <<'PY'
import json, subprocess, sys, time, urllib.request
cc = sys.argv[1]
s = json.load(urllib.request.urlopen(cc + "/state?substates=executor&json=true", timeout=10))["ExecutorState"]
k = json.loads(subprocess.run(["./pr25/throttles.py", "--json"], capture_output=True, text=True).stdout or "{}").get("brokers", {})
mb = lambda v: "-" if v in (None, "") else "%.1fM" % (float(v) / 1048576)
by = s.get("ongoingReplicationThrottleByBroker") or {}
cells = []
for b in sorted(set(list(by) + list(k)), key=int):
    st = by.get(b) or {}
    kb = k.get(b) or {}
    cells.append("b%s state %s/%s kafka %s/%s" % (b, mb(st.get("leader")), mb(st.get("follower")),
                                                mb(kb.get("leader.replication.throttled.rate")), mb(kb.get("follower.replication.throttled.rate"))))
print(time.strftime("%H:%M:%S"), s["state"][:28].ljust(28), "base", mb(s.get("ongoingReplicationThrottle")), "|", " | ".join(cells) or "no broker throttled")
PY
    [ "$(state)" = NO_TASK_IN_PROGRESS ] && { echo "  the executor is idle"; break; }
    sleep 5
  done
}

step4() {
  echo "4  stop: stop the execution, then switch the throttle adjuster off again (the lab's configured value)"
  if [ "$(state)" != NO_TASK_IN_PROGRESS ]; then
    curl -sS -m 60 -X POST -o /dev/null -w '  POST stop_proposal_execution: HTTP %{http_code}\n' "$CC/stop_proposal_execution?json=true"
    for i in $(seq 1 60); do [ "$(state)" = NO_TASK_IN_PROGRESS ] && break; sleep 2; done
    echo "  executor: $(state)"
  fi
  admin "replication_throttle_adjustment=false"
  echo "  throttles left on the cluster (CC removes its own):"; ./pr25/throttles.py | sed 's/^/  /'
}

step5() {
  echo "5  restore: the placement step 1 saved (every partition the scenario moved), preferred leaders, no throttles"
  [ "$(state)" = NO_TASK_IN_PROGRESS ] || { echo "  an execution is running: stop it first (step 4)"; return 1; }
  [ -f "$SAVED" ] || { echo "  nothing saved: step 1 did not run"; return 1; }
  placement | python3 -c '
import sys, json
now, saved = json.load(sys.stdin), json.load(open(sys.argv[1]))
moved = [tp for tp in sorted(saved) if now.get(tp) != saved[tp]]
for tp in moved: print("  %s %s -> %s" % (tp, now.get(tp), saved[tp]))
part = lambda tp: {"topic": tp.rsplit("-", 1)[0], "partition": int(tp.rsplit("-", 1)[1])}
json.dump({"version": 1, "partitions": [dict(part(tp), replicas=saved[tp]) for tp in moved]}, open("reassign/ui-adjuster-restore.json", "w"))
json.dump({"partitions": [part(tp) for tp in moved]}, open("reassign/ui-adjuster-elect.json", "w"))
print("  %d partitions to restore" % len(moved))' "$SAVED"
  if grep -q '"partitions": \[\]' reassign/ui-adjuster-restore.json; then rm -f "$SAVED"; echo "  nothing to restore"; return 0; fi
  docker compose cp reassign/ui-adjuster-restore.json kafka1:/tmp/ui-adjuster-restore.json >/dev/null 2>&1
  docker compose cp reassign/ui-adjuster-elect.json kafka1:/tmp/ui-adjuster-elect.json >/dev/null 2>&1
  K kafka-reassign-partitions.sh --bootstrap-server kafka1:9092 --reassignment-json-file /tmp/ui-adjuster-restore.json --execute | tail -1
  local i out
  for i in $(seq 1 120); do
    out=$(K kafka-reassign-partitions.sh --bootstrap-server kafka1:9092 --reassignment-json-file /tmp/ui-adjuster-restore.json --verify 2>&1 || true)
    echo "$out" | grep -q 'is still in progress' || break
    sleep 5
  done
  echo "  $(echo "$out" | grep -c 'is completed') reassignments completed"
  K kafka-leader-election.sh --bootstrap-server kafka1:9092 --election-type PREFERRED --path-to-json-file /tmp/ui-adjuster-elect.json 2>&1 | tail -1 | sed 's/^/  /' || true
  ./pr25/throttles.py | sed 's/^/  /'
  rm -f "$SAVED"
}

case "${1:-}" in
  1) step1 ;; 2) step2 ;; 3) step3 ;; 4) step4 ;; 5) step5 ;;
  *) awk 'NR == 1 { next } /^#/ { sub(/^# ?/, ""); print; next } { exit }' "$0"
     cat <<TXT

  1  set up   save the placement, pile hot replicas onto the fullest broker (+ a dry run of step 2)
  2  start    adjuster on, rebalance at 500 KB/s, one move per broker
  3  watch    /state vs Kafka, every 5 s, until the executor is idle
  4  stop     stop the execution, adjuster off again
  5  restore  the placement step 1 saved, preferred leaders, no throttles

  executor now: $(state)
TXT
     ;;
esac
