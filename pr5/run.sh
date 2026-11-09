#!/usr/bin/env bash
# PR #5 "Allow decreasing topic replication factor with offline replicas or lagging followers"
#   https://github.com/imans777/cruise-control/pull/5      head be83a9ce, base b2bea48e
#
#   ./pr5/run.sh           the scenarios, numbered
#   ./pr5/run.sh N         scenario N on the base, then on the PR   (SIDES="pr" for one side)
#   ./pr5/run.sh all       prep, base 1-7 + 8's dry runs, PR 8 (dry runs + execution) + 1-7, clean
#   ./pr5/run.sh prep      create + seed the 11 lab-pr5-* topics
#   ./pr5/run.sh clean     delete them; throttles, disks, URPs, layout back to START
#
# The change, all on topic_configuration (replication_factor):
#   * the offline-replica pre-check no longer rejects a decrease that REMOVES every offline replica
#     (it still scans every topic, internal ones too -- see scenario 5);
#   * the decrease keeps, in order: online leader, online in-sync, online out-of-sync, offline
#     (base: the leader plus the first RF-1 others, wherever they sit);
#   * a proposal that adds no replica is neither throttled nor un-throttled (base set the rate on
#     every broker and then DELETED it, an operator's own rate included).
# Each side executes on its own copy of a topic (lab-pr5-<x>-base / -pr): an RF change cannot be undone.
. "$(dirname "$0")/../lib.sh"
PRN=5; . "$LAB/prkit.sh"
RF="python3 $PD/rf.py"
NP=$((NPARTS + 18))     # the 11 scratch topics add 18 partitions

need() {
  [ "$(cell)" = "$1" ] && return 0
  ./pr5/cc.sh "$1" 2>&1 | { grep -E 'answering|FATAL|NEVER' || true; } | sed 's/^/  /'
  [ "$(cell)" = "$1" ] || { echo "  FATAL: :9090 is not '$1'"; exit 1; }
}
warm5() { wait_model_ready "$NP" 900 >/dev/null || { echo "  FATAL: model not ready ($NP partitions)"; exit 1; }; }
healthy() { [ -z "$(K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --under-replicated-partitions 2>/dev/null)" ]; }
out() { mkdir -p "$D/$(cell)"; echo "$D/$(cell)/$1.json"; }
header() { hr; echo "[$(cell)] PR #5 scenario $1"; hr; }
thr_watch() { python3 pr25/throttles.py watch "$1" "$2" > "$2.txt" 2>&1 & echo $!; }

s1() {
  header "1  CONTROL: healthy decrease (RF3->2, RF3->1) and increase plans -- identical on both builds"
  warm5; modelok
  $RF dry "$(out s1a)" lab-pr5-ctl 2; python3 pr5/expect.py "$(out s1a)"
  $RF dry "$(out s1b)" idle 3
  $RF dry "$(out s1c)" lab-pr5-ctl 1; python3 pr5/expect.py "$(out s1c)"
}
s2() {
  header "2  CONTROL: error paths on a healthy cluster (identical)"
  $RF dry "$(out s2a)" lab-pr5-nosuch 2
  $RF dry "$(out s2b)" lab-pr5-ctl 3
  $RF dry "$(out s2c)" lab-pr5-ctl 4
}
s3() {
  header "3  a REMOVAL-ONLY execution with replication_throttle, and an operator's 3 MB/s broker rate"
  local s; s=$(cell); local t="lab-pr5-thr-$s"
  warm5; healthy || { echo "  FATAL: under-replicated partitions"; return 1; }
  echo "  planting the operator's rate (3 MB/s) on brokers 1-3 -- it throttles nothing (no topic lists replicas)"
  local b; for b in 1 2 3; do K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type brokers --entity-name $b \
    --add-config leader.replication.throttled.rate=3145728,follower.replication.throttled.rate=3145728 >/dev/null; done
  local roff off w; roff=$(python3 pr25/rpcs.py offset); off=$(log_offset); w=$(thr_watch 120 "$D/$s-s3-throttles.jsonl")
  $RF exec "$(out s3)" "$t" 2 "replication_throttle=10485760"
  local secs; secs=$(wait_idle 300) && echo "  idle after ${secs}s"
  kill $w 2>/dev/null || true
  echo "  throttle lines:"; log_since "$off" | grep -aE 'Setting a rebalance throttle|Skip setting a rebalance throttle|Removing replica movement throttles' | short | sort -u -k3 | head -4 | sed 's/^/    /' || true
  echo "  executor AdminClient config RPCs:"; python3 pr25/rpcs.py count "$roff" | grep -iE 'config' | sed 's/^/    /' || echo "    none"
  echo "  seen while executing: $(tail -1 "$D/$s-s3-throttles.jsonl.txt" 2>/dev/null)"
  echo "  after: $(python3 pr25/throttles.py | tr -s ' ' | tr '\n' ' ')"
  K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic "$t" | grep Partition: | sed 's/^/    /'
  python3 pr25/throttles.py clean >/dev/null
}
s4() {
  header "4  a MIXED batch (mix 3->2, inc 2->3, ~30 MB copy): data-moving proposals still throttled, the removal not"
  local s; s=$(cell); local off w; off=$(log_offset); w=$(thr_watch 150 "$D/$s-s4-throttles.jsonl")
  $RF exec "$(out s4)" --body "{\"2\":\"lab-pr5-mix-$s\",\"3\":\"lab-pr5-inc-$s\"}" "replication_throttle=2097152"
  local secs; secs=$(wait_idle 400) && echo "  idle after ${secs}s"
  kill $w 2>/dev/null || true
  echo "  topics that ever carried throttled.replicas: $(python3 -c 'import json,sys
seen=set()
for l in open(sys.argv[1]):
  try: seen |= set(json.loads(l).get("topics",{}).keys())
  except Exception: pass
print(sorted(seen))' "$D/$s-s4-throttles.jsonl" 2>/dev/null)"
  log_since "$off" | grep -aE 'Setting a rebalance throttle|Skip setting|Removing replica movement throttles from brokers in the cluster: \[1' | short | head -3 | sed 's/^/    /' || true
  python3 pr5/topics.py ls | { grep -E "mix-$s|inc-$s" || true; }; echo "  after: $(python3 pr25/throttles.py | tr -s ' ' | tr '\n' ' ')"
  python3 pr25/throttles.py clean >/dev/null
}
s5() {
  header "5  a DEAD broker (kafka3 paused ~3 min): the PR's own repro, the internal-topic trap, the wide request"
  echo "  INTRUSIVE: pausing kafka3 for ~3 minutes; unpaused at the end of this scenario"
  docker pause cclab-kafka3 >/dev/null
  local i; for i in $(seq 1 30); do
    get "$D/dry/kcs.json" "kafka_cluster_state?json=true" >/dev/null
    python3 -c 'import json,sys; d=json.load(open(sys.argv[1]))["KafkaBrokerState"]; sys.exit(0 if d.get("OfflineReplicaCountByBrokerId",{}).get("3",0)>0 else 1)' "$D/dry/kcs.json" && break
    sleep 5
  done
  echo "  CC sees broker 3 dead: $(python3 -c 'import json,sys; d=json.load(open(sys.argv[1]))["KafkaBrokerState"]; print(d.get("OfflineLogDirsByBrokerId"), d.get("OfflineReplicaCountByBrokerId"))' "$D/dry/kcs.json")"
  warm5
  $RF dry "$(out s5a)" lab-pr5-ctl 2
  $RF dry "$(out s5b)" lab-pr5-nosuch 2
  $RF dry "$(out s5c)" lab-pr5-ctl 3
  local body; body=$($RF wide 3 --no-internal); echo "  wide body without internal topics: $body"
  $RF dry "$(out s5d)" --body "$body"
  body=$($RF wide 3); echo "  wide body WITH internal topics: $body"
  $RF dry "$(out s5e)" --body "$body"
  python3 pr5/expect.py "$(out s5e)" --offline-brokers 3 | tail -25
  docker unpause cclab-kafka3 >/dev/null; wait_for_brokers >/dev/null
  for i in $(seq 1 60); do healthy && break; sleep 5; done; ./elect.sh >/dev/null 2>&1 || true
  echo "  kafka3 back; under-replicated: $(K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --under-replicated-partitions 2>/dev/null | grep -c Partition: || true)"
}
s6() {
  header "6  a LAGGING follower (online, out of ISR): which replica does the decrease drop? (dry run)"
  local s; s=$(cell)
  ./pr5/lag.sh "$s"
  warm5
  $RF dry "$(out s6)" "lab-pr5-lag-$s" 2
  python3 pr5/expect.py "$(out s6)"
}
s7() {
  header "7  the lagging follower, EXECUTED with replication_throttle=1 MB/s: does the decrease wait for it?"
  local s; s=$(cell); local t="lab-pr5-lag-$s" off w lifted=""; off=$(log_offset); w=$(thr_watch 400 "$D/$s-s7-throttles.jsonl")
  K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic "$t" | grep Partition: | sed 's/^/    before /'
  local t0; t0=$(date +%s)
  $RF exec "$(out s7)" "$t" 2 "replication_throttle=1048576"
  local i; for i in $(seq 1 80); do
    [ "$(exec_state)" = NO_TASK_IN_PROGRESS ] && break
    [ $((i % 4)) = 1 ] && echo "    +$(( $(date +%s) - t0 ))s exec=$(exec_state) reassigning=[$(reassignments | awk -F: '/: replicas:/{print $1}' | tr '\n' ' ')]"
    [ $(( $(date +%s) - t0 )) -ge 300 ] && [ -z "$lifted" ] && { echo "    300 s: lifting the quota (time box)"; python3 pr25/throttles.py clean >/dev/null; lifted=1; }
    sleep 5
  done
  echo "  POST -> idle: $(( $(date +%s) - t0 ))s"
  kill $w 2>/dev/null || true
  log_since "$off" | grep -aE 'Setting a rebalance throttle|Skip setting|Starting [0-9]+ inter-broker|Inter-broker partition movements finished' | short | sort -u -k3 | head -5 | sed 's/^/    /' || true
  K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic "$t" | grep Partition: | sed 's/^/    after /'
  echo "  operator's 0 quota after: $(python3 pr25/throttles.py | tr -s ' ' | tr '\n' ' ')"
  ./pr5/lag.sh off
}
s8_dry() {
  hr; echo "[$(cell)] PR #5 scenario 8 dry runs, with broker 1's d3 FAILED (only the 3 scratch replicas on it)"
  $RF dry "$(out s8-R0)" lab-pr5-nosuch 2
  $RF dry "$(out s8-R1)" lab-pr5-off 2
  $RF dry "$(out s8-R2)" --body '{"2":"lab-pr5-off","3":"lab-pr5-off2"}'
  $RF dry "$(out s8-R3)" --body '{"2":"lab-pr5-off","1":"lab-pr5-off2"}'
  python3 pr5/expect.py "$(out s8-R3)" --offline-replicas "lab-pr5-off-0@1,lab-pr5-off-1@1,lab-pr5-off2-0@1"
}
s8_fail() {
  hr; echo "  INTRUSIVE: evacuating broker 1's d3 to d4 (log-dir moves), then FAILING b1/d3"
  python3 pr5/evac.py save; python3 pr5/evac.py apply
  ./faildisk.sh 1 d3 | tail -2 | sed 's/^/  /'
  # a write makes broker 1 touch d3 now rather than at the next checkpoint
  K kafka-producer-perf-test.sh --topic lab-pr5-off --num-records 20 --record-size 1024 --throughput -1 --producer-props bootstrap.servers=kafka1:9092 acks=1 >/dev/null 2>&1 || true
  K kafka-producer-perf-test.sh --topic lab-pr5-off2 --num-records 20 --record-size 1024 --throughput -1 --producer-props bootstrap.servers=kafka1:9092 acks=1 >/dev/null 2>&1 || true
  local i; for i in $(seq 1 24); do ./faildisk.sh status 2>/dev/null | grep -q 'd3' && break; sleep 5; done
  ./faildisk.sh status | sed 's/^/  /' | head -8
}
s8_exec() {
  hr; echo "[$(cell)] PR #5 scenario 8 R4: EXECUTE the decrease that removes the broken-disk replicas"
  $RF exec "$(out s8-R4)" --body '{"2":"lab-pr5-off","1":"lab-pr5-off2"}' "replication_throttle=10485760"
  local secs; secs=$(wait_idle 300) && echo "  idle after ${secs}s"
  python3 pr5/topics.py ls | grep -E 'off'
  echo "  throttles after: $(python3 pr25/throttles.py | tr -s ' ' | tr '\n' ' ')"
  docker compose logs --since 3m kafka1 2>/dev/null | grep -E 'ERROR|WARN' | grep lab-pr5-off | head -4 | cut -c1-220 | sed 's/^/    kafka1: /' || true
  local c; c=$(fetch "$(out s8-fix)" "fix_offline_replicas?dryrun=true&json=true")
  echo "  fix_offline_replicas: HTTP $c $(head -c 200 "$(out s8-fix)")"
}
s8_restore() {
  hr; echo "  restore: give d3 back (restarts kafka1), move the evacuated replicas back"
  ./faildisk.sh restore | tail -2 | sed 's/^/  /'
  wait_for_brokers >/dev/null; python3 pr5/evac.py restore
  ls "$LAB/b1/d3" | grep lab-pr5 | sed 's/^/    left on b1\/d3: /' || true
  ./elect.sh >/dev/null 2>&1 || true
}
prep() { hr; echo "prep: the scratch topics"; python3 pr5/topics.py prep; python3 pr5/topics.py ls; }
clean() {
  hr; echo "clean: scratch topics, throttles, disks, layout"
  [ -s "$LAB/.failed-disks" ] && s8_restore
  python3 pr5/topics.py clean; python3 pr25/throttles.py clean >/dev/null; reset_lab
}
run_one() {
  local n="$1" sd
  for sd in ${SIDES:-base pr}; do
    need "$sd"
    if [ "$n" = 8 ]; then
      s8_fail; warm5; s8_dry; [ "$sd" = pr ] && s8_exec; s8_restore
    else "s$n"; fi
  done
}
usage() {
  cat <<TXT
PR #5 -- RF decrease with offline replicas or lagging followers   (head be83a9ce, base b2bea48e)
  :9090 is serving: $(cell)     switch: ./pr5/cc.sh base|pr     ($(python3 pr5/topics.py ls | wc -l | tr -d ' ') lab-pr5 partitions)
  Each scenario runs on the base, then on the PR (SIDES="pr" for one side). Needs ./pr5/run.sh prep once.

   1  CONTROL: healthy RF3->2, RF3->1, RF2->3 plans identical                         ~3 min/side
   2  CONTROL: error paths (no such topic, already RF3, RF4 > 3 brokers)              ~1 min/side
   3  removal-only execution + replication_throttle + an operator's broker rate         ~3/2 min    EXECUTES
   4  mixed batch: the copy is throttled, the removal-only topic never is              ~2 min/side  EXECUTES
   5  DEAD broker (kafka3 paused): the PR's repro, the internal-topic trap, wide body   ~5 min/side  PAUSE
   6  LAGGING follower (kafka2 paused 20 s + 0 quota): which replica is dropped?       ~4 min/side  PAUSE
   7  ... executed with replication_throttle: does the decrease wait for the laggard?  ~4/1 min    EXECUTES
   8  FAILED log dir (b1/d3): dry runs on both; the PR executes the decrease            ~15 min      DISK
  ./pr5/run.sh N | all | prep | clean
TXT
}
case "${1:-}" in
  [1-8]) run_one "$1" ;;
  all) prep
       need base; for n in 1 2 3 4 5 6 7; do "s$n" || echo "  scenario $n FAILED"; done
       s8_fail; warm5; s8_dry
       need pr; warm5; s8_dry; s8_exec; s8_restore
       for n in 1 2 3 4 5 6 7; do "s$n" || echo "  scenario $n FAILED"; done
       clean ;;
  prep) prep ;;
  clean) clean ;;
  *) usage ;;
esac
