#!/usr/bin/env bash
# PR #11 "Add OneReplicaPerPartitionMovementStrategy to move one replica per partition at a time"
#   https://github.com/imans777/cruise-control/pull/11      head cc150296, base b2bea48e
#
#   ./pr11/run.sh           the scenarios, numbered
#   ./pr11/run.sh N         scenario N on the PR, then on the base   (SIDES="pr" for one side)
#   ./pr11/run.sh all       prep, PR 1-10 (10 kills CC -> prdef), 11 on prdef, base 1-3,5-10, cleanup
#   ./pr11/run.sh prep      create the scratch topics (lab-pr11-a, -d, -m)
#   ./pr11/run.sh cleanup   delete every lab-pr11-* topic, clean throttles, back to START
#
# With the strategy, an inter-broker proposal that ADDS k >= 2 replicas runs as k sequential
# reassignments, one new replica each, the next step of a partition only after the previous one
# left IN_PROGRESS. On 3 brokers the only such proposal is an RF1 -> RF3 topic_configuration, so
# every execution is topic_configuration?topic=lab-pr11-<x>&replication_factor=3 with goals=
# RackAwareGoal (one valid window is enough; old replicas and leaders never move) and the lab's own
# topics excluded. Kafka's side is read from the host every second (pr11/watch.py): the PR must
# never show a partition adding two replicas at once; the base always does.
. "$(dirname "$0")/../lib.sh"
PRN=11; . "$LAB/prkit.sh"
SCR="python3 $PD/scratch.py"
EXCL='excluded_topics=%5E%28big%7Chot%7Cidle%29%24'
TC() { echo "topic_configuration?topic=$1&replication_factor=3&goals=RackAwareGoal&skip_hard_goal_check=true&$EXCL&json=true${2:+&$2}"; }
STRAT='replica_movement_strategies=OneReplicaPerPartitionMovementStrategy'

need() {
  [ "$(cell)" = "$1" ] && return 0
  ./pr11/cc.sh "$1" 2>&1 | { grep -E 'answering|FATAL|NEVER|default.replica' || true; } | sed 's/^/  /'
  [ "$(cell)" = "$1" ] || { echo "  FATAL: :9090 is not '$1'"; exit 1; }
}
nscratch() { K kafka-topics.sh --bootstrap-server kafka1:9092 --describe 2>/dev/null | grep -c 'Topic: lab-pr11-.*Partition:' || true; }
ready() { wait_model_ready $((NPARTS + $(nscratch))) 600 >/dev/null || { echo "  FATAL: model not ready"; exit 1; }; }
o() { mkdir -p "$D/$(cell)"; echo "$D/$(cell)/$1.json"; }
# preflight <topic-regex> <expected proposals>: the same request as a dry run must propose exactly that
preflight() {
  local code i
  for i in $(seq 1 20); do code=$(fetch "$(o "pre-$1")" "$(TC "$1" "dryrun=true&verbose=true")"); [ "$code" = 200 ] && break; sleep 15; done
  python3 - "$(o "pre-$1")" "$2" <<'PY'
import json, sys
d = json.load(open(sys.argv[1])); ps = d.get("proposals", [])
bad = [p for p in ps if not p["topicPartition"]["topic"].startswith("lab-pr11-")]
for p in sorted(ps, key=lambda p: (p["topicPartition"]["topic"], p["topicPartition"]["partition"])):
    print(f"    preflight {p['topicPartition']['topic']}-{p['topicPartition']['partition']}: {p['oldReplicas']} -> {p['newReplicas']}")
if bad or len(ps) != int(sys.argv[2]):
    print(f"    PREFLIGHT FAILED: {len(ps)} proposals (want {sys.argv[2]}), foreign: {bad}"); sys.exit(1)
PY
}
# execute <tag> <query> [watch args...]: POST once, then follow from Kafka's side until idle
execute() {
  local tag="$1" q="$2"; shift 2
  local c; c=$(cell)   # once: after a kill -9 (scenario 10) cell is "none"
  # a fresh CC has no dryrun=false task yet: grep finds nothing, and under pipefail that kills the script
  local before; before=$({ curl -s "$CC/user_tasks?json=true" || true; } | { grep -o 'dryrun=false' || true; } | wc -l | tr -d ' ')
  local off; off=$(log_offset)
  python3 pr11/watch.py --tag "$tag-$c" "$@" > "$D/watch-$tag-$c.txt" 2>&1 &
  local w=$!; sleep 3
  local res; res=$(execute_once "$(o "$tag")" "$q")
  echo "  POST once: HTTP ${res%% *} uuid ${res##* }"
  wait $w || true
  cat "$D/watch-$tag-$c.txt"
  echo "  dryrun=false tasks in /user_tasks: +$(( $({ curl -s "$CC/user_tasks?json=true" || true; } | { grep -o 'dryrun=false' || true; } | wc -l | tr -d ' ') - before ))"
  log_since "$off" | grep -aE 'Starting [0-9]+ inter-broker|Setting a rebalance throttle|Inter-broker partition movements (finished|stopped)|\[Deleted|\[Dead|\[Stopped|dead tasks|Killing execution' | short | cut -c1-260 | sed 's/^/    /' | sort -u -k2 | head -12 || true
  echo "  throttles after: $(python3 pr25/throttles.py | tr -s ' ' | tr '\n' ' ')"
}
header() { hr; echo "[$(cell)] PR #11 scenario $1"; hr; }

s1() {
  header "1  the strategy name through the REST parser: supported list, case, chain (nothing can execute)"
  local q
  for q in "rebalance?dryrun=false&replica_movement_strategies=NoSuchStrategy&excluded_topics=.*&json=true" \
           "$(TC lab-pr11-nomatch 'dryrun=false&replica_movement_strategies=NoSuchStrategy')" \
           "$(TC lab-pr11-nomatch "dryrun=false&$STRAT")" \
           "$(TC lab-pr11-nomatch 'dryrun=false&replica_movement_strategies=onereplicaperpartitionmovementstrategy')" \
           "$(TC lab-pr11-nomatch 'dryrun=false&replica_movement_strategies=PrioritizeLargeReplicaMovementStrategy,OneReplicaPerPartitionMovementStrategy')" \
           "$(TC lab-pr11-nomatch "dryrun=true&$STRAT")"; do
    local f; f=$(mktemp); local code; code=$(curl -sS -X POST -o "$f" -w '%{http_code}' "$CC/$q")
    echo "  HTTP $code  ${q:0:70}...  $(python3 -c 'import json,sys
try: print(json.load(open(sys.argv[1])).get("errorMessage","")[:230].replace("\n"," "))
except Exception: print(open(sys.argv[1]).read()[:200])' "$f")"
    rm -f "$f"
  done
  echo "  executor: $(exec_state); reassignments: $(reassignments | grep -c ': replicas:' || true)"
}
s2() {
  header "2  CONTROL: the dry-run plan for lab-pr11-a RF1->RF3, with and without the parameter"
  ready; preflight lab-pr11-a 3
  fetch "$(o s2-strat)" "$(TC lab-pr11-a "dryrun=true&verbose=true&$STRAT")" >/dev/null
  cmp -s <(python3 -c 'import json,sys; print(json.dumps(json.load(open(sys.argv[1]))["proposals"],sort_keys=True))' "$(o pre-lab-pr11-a)") \
         <(python3 -c 'import json,sys; print(json.dumps(json.load(open(sys.argv[1]))["proposals"],sort_keys=True))' "$(o s2-strat)") \
    && echo "  identical with the strategy parameter (never parsed in a dry run)" || echo "  DIFFERENT with the strategy parameter"
}
s3() {
  header "3  CORE: a throttled (8 MB/s) RF1->RF3 -- PR: one replica per partition at a time; base: both at once"
  ready; preflight lab-pr11-a 3 || return 1
  local extra="dryrun=false&replication_throttle=8388608"; [ "$(cell)" = base ] || extra="$extra&$STRAT"
  execute s3 "$(TC lab-pr11-a "$extra")" --topics 'lab-pr11-a'
  $SCR rf1 a >/dev/null; sleep 20
}
s4() {
  header "4  CONTROL: the PR build WITHOUT the parameter = base"
  [ "$(cell)" = base ] && { echo "  (the base arm IS scenario 3's base arm)"; return 0; }
  ready; preflight lab-pr11-a 3 || return 1
  execute s4 "$(TC lab-pr11-a "dryrun=false&replication_throttle=8388608")" --topics 'lab-pr11-a'
  $SCR rf1 a >/dev/null; sleep 20
}
s5() {
  header "5  CHAINED with PrioritizeLarge, C=1: 'large' now ranks STEPS, so a mixed plan's order flips"
  ready; preflight 'lab-pr11-%28a%7Cd%29' 6 || return 1
  local st="replica_movement_strategies=PrioritizeLargeReplicaMovementStrategy"; [ "$(cell)" = base ] || st="$st,OneReplicaPerPartitionMovementStrategy"
  local off0; off0=$(log_offset)
  execute s5 "$(TC 'lab-pr11-%28a%7Cd%29' "dryrun=false&$st&concurrent_partition_movements_per_broker=1&execution_progress_check_interval_ms=5000")" --topics 'lab-pr11-(a|d)' --timeout 1500
  echo "  dispatch order:"
  log_since "$off0" | grep -aoE 'Finished tasks: \[\{EXE_ID: [0-9]+, INTER_BROKER_REPLICA_ACTION, \{lab-pr11-[ad]-[0-9], oldLeader: [0-9], \[[0-9, ]+\] -> \[[0-9, ]+\]' | sed 's/.*{\(lab-pr11[^,]*\), oldLeader: [0-9], /    /' || true
  $SCR rf1 a >/dev/null; $SCR rf2 d >/dev/null; sleep 20
}
s6() {
  header "6  what it buys and costs: one unthrottled 500 MB partition [1] -> [1,2,3]"
  ready; preflight lab-pr11-m 1 || return 1
  local extra="dryrun=false"; [ "$(cell)" = base ] || extra="$extra&$STRAT"
  execute s6 "$(TC lab-pr11-m "$extra")" --topics 'lab-pr11-m'
  python3 - "$LAB/pr11/runs/watch-s6-$(cell).jsonl" <<'PY'
import json, sys
recs = [json.loads(l) for l in open(sys.argv[1])]
leader = max([v for r in recs for k, v in r["dirs"].items() if k.startswith("b1/") and "lab-pr11-m-0" in k] or [0])
first, done = {}, {}
for r in recs:
    for k, v in r["dirs"].items():
        if "lab-pr11-m-0" in k and not k.startswith("b1/"):
            first.setdefault(k, r["t"])
            if v >= 0.98 * leader and k not in done:
                done[k] = r["t"]
for k in sorted(first, key=first.get):
    print(f"    {k:46} appeared +{first[k]}s, complete +{done.get(k)}s   (leader {leader:.0f} MB)")
PY
  $SCR rf1 m >/dev/null; sleep 20
}
s7() {
  header "7  STOP during a step 2: PR keeps each partition at its last completed step; base rolls back to RF1"
  ready; preflight lab-pr11-a 3 || return 1
  local extra="dryrun=false&replication_throttle=8388608" on="adding2" after=5
  [ "$(cell)" = base ] || { extra="$extra&$STRAT"; on="step2"; after=2; }
  execute s7 "$(TC lab-pr11-a "$extra")" --topics 'lab-pr11-a' --on "$on" --after "$after" \
    --run "curl -sS -X POST -o /dev/null -w 'stop HTTP %{http_code}' '$CC/stop_proposal_execution?json=true'"
  $SCR status | grep lab-pr11-a
  echo "  recovery: the same request again, once"; sleep 20; ready
  fetch "$(o s7-recover-dry)" "$(TC lab-pr11-a "dryrun=true&verbose=true")" >/dev/null
  execute s7r "$(TC lab-pr11-a "$extra")" --topics 'lab-pr11-a'
  $SCR rf1 a >/dev/null; sleep 20
}
s8() {
  header "8  the topic DELETED while step 1 is in flight: does an ABORTED step still release its successor?"
  $SCR create del >/dev/null; ready; preflight lab-pr11-del 3 || return 1
  local extra="dryrun=false&replication_throttle=2097152"; [ "$(cell)" = base ] || extra="$extra&$STRAT"
  execute s8 "$(TC lab-pr11-del "$extra")" --topics 'lab-pr11-del' --on first-reassign --after 0 --run "python3 pr11/scratch.py delete del"
  echo "  aborted in /state: n/a once idle; the [Deleted] lines above are the record"
}
s9() {
  header "9  (optional, INTRUSIVE) the step-2 destination broker STOPS while step 1 runs"
  [ "${OPT:-0}" = 1 ] || { echo "  skipped (OPT=1 to run: stops kafka3 for ~2 min)"; return 0; }
  ready; preflight lab-pr11-m 1 || return 1
  K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type brokers --entity-name 2 --add-config follower.replication.throttled.rate=8388608 >/dev/null
  K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type topics --entity-name lab-pr11-m --add-config 'follower.replication.throttled.replicas=*' >/dev/null
  local extra="dryrun=false"; [ "$(cell)" = base ] || extra="$extra&$STRAT"
  echo "  INTRUSIVE: kafka3 is stopped 10 s after the first reassignment, started again after"
  execute s9 "$(TC lab-pr11-m "$extra")" --topics 'lab-pr11-m' --on first-reassign --after 10 --run "docker compose stop kafka3"
  docker compose start kafka3 >/dev/null; wait_for_brokers >/dev/null
  local i; for i in $(seq 1 60); do [ -z "$(K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --under-replicated-partitions 2>/dev/null)" ] && break; sleep 5; done
  ./elect.sh >/dev/null 2>&1 || true; python3 pr25/throttles.py clean >/dev/null; $SCR status | grep lab-pr11-m; $SCR rf1 m >/dev/null
}
s10() {
  header "10 kill -9 Cruise Control mid-step: Kafka finishes the in-flight step; the remaining steps never run"
  ready; preflight lab-pr11-a 3 || return 1
  local pid; pid=$(cc_pid); assert_cell "$(cell)"
  local extra="dryrun=false&replication_throttle=8388608"; [ "$(cell)" = base ] || extra="$extra&$STRAT"
  execute s10 "$(TC lab-pr11-a "$extra")" --topics 'lab-pr11-a' --on first-reassign --after 2 --run "kill -9 $pid"
  $SCR status | grep lab-pr11-a
  python3 pr25/throttles.py | sed 's/^/  left behind: /'; python3 pr25/throttles.py clean >/dev/null
}
s11() {
  header "11 default.replica.movement.strategies naming it: requests split by default; naming ANOTHER strategy does not"
  need prdef; ready; $SCR rf1 a >/dev/null; sleep 20; preflight lab-pr11-a 3 || return 1
  execute s11a "$(TC lab-pr11-a "dryrun=false&execution_progress_check_interval_ms=5000")" --topics 'lab-pr11-a'
  $SCR rf1 a >/dev/null; sleep 20; ready; preflight lab-pr11-a 3 || return 1
  execute s11b "$(TC lab-pr11-a "dryrun=false&replica_movement_strategies=PrioritizeLargeReplicaMovementStrategy")" --topics 'lab-pr11-a'
  $SCR rf1 a >/dev/null
}
prep() { hr; echo "prep: scratch topics"; $SCR create a; $SCR create d; $SCR create m; }
cleanup() { hr; echo "cleanup"; $SCR delete a d m del; python3 pr25/throttles.py clean >/dev/null; reset_lab; }
run_one() {
  local n="$1" sd
  for sd in ${SIDES:-pr base}; do
    [ "$n" = 11 ] && [ "$sd" = base ] && continue
    [ "$n" = 11 ] || need "$sd"; "s$n"
    if [ "$n" = 10 ] && [ "$sd" = pr ]; then python3 pr11/scratch.py rf1 a >/dev/null; fi
  done
}
usage() {
  cat <<TXT
PR #11 -- OneReplicaPerPartitionMovementStrategy   (head cc150296, base b2bea48e)
  :9090 is serving: $(cell)     switch: ./pr11/cc.sh pr|prdef|base     needs ./pr11/run.sh prep once
  Each scenario runs on the PR, then on the base (SIDES="pr" for one side).

   1  the strategy name through the REST parser (supported list, case, chain)         ~1 min/side
   2  CONTROL: dry-run plans identical, with and without the parameter                ~2 min/side
   3  CORE: throttled RF1->RF3 -- PR max|adding|=1, base 2                            ~5 min/side  EXECUTES
   4  CONTROL: the PR without the parameter == base                                   ~4 min       EXECUTES
   5  chained with PrioritizeLarge: steps ranked by their own size -> order flips      ~8 min/side  EXECUTES
   6  cost: one unthrottled 500 MB partition, destinations one after the other         ~3 min/side  EXECUTES
   7  STOP in a step 2: PR keeps [a,x]; base back to [a]; then the re-run              ~8 min/side  EXECUTES
   8  topic DELETED mid-step: ABORTED still releases the successor                     ~4 min/side  EXECUTES
   9  (OPT=1) step-2 destination broker stops mid-step 1                                ~6 min/side  KAFKA3
  10  kill -9 CC mid-step: Kafka finishes that step, the rest never run                ~4 min/side  KILL
  11  prdef: default.replica.movement.strategies names it (PR only)                    ~8 min       EXECUTES
  ./pr11/run.sh N | all | prep | cleanup
TXT
}
case "${1:-}" in
  [1-9]|10|11) run_one "$1" ;;
  all) prep
       need pr; for n in 1 2 3 4 5 6 7 8 9 10; do "s$n" || echo "  scenario $n FAILED"; done
       $SCR rf1 a >/dev/null; s11
       need base; for n in 1 2 3 5 6 7 8 9 10; do "s$n" || echo "  scenario $n FAILED"; done
       cleanup ;;
  prep) prep ;;
  cleanup) cleanup ;;
  *) usage ;;
esac
