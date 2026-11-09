#!/usr/bin/env bash
# PR #30 "Fix replication throttles hanging the executor or being left behind after executions"
#   https://github.com/imans777/cruise-control/pull/30      head ba74af5b, base fc85868e (fork main)
#
#   ./pr30/run.sh             the scenarios, numbered
#   ./pr30/run.sh N           run scenario N on the PR, then on the base   (SIDES="pr" for one side)
#   ./pr30/run.sh all         every scenario, PR side first (1-8, 11, 9, 10), then base (1-10)
#   ./pr30/run.sh prep        create + fill the scratch pair (lab-pr30-fast / lab-pr30-slow)
#   ./pr30/run.sh reset       delete the pair, clear what this PR set, back to the clean START
#
# What the PR changes (no REST/config change at all):
#   (1) the convergence hang: the read-back after removing a broker's rate now forgives a value
#       INHERITED from a lower-precedence source (a cluster-wide --entity-default), and its
#       backoff is capped at 30 s (10, 20, 30, 30 ... ~840 s in total) where base doubled forever;
#       every mismatching read logs a WARN "Attempt k/30 ...".
#   (2) leftovers: an in-memory record of every throttle it set (AppliedThrottles), removal that
#       tries every broker and topic before failing, a stop that lets in-progress moves reach the
#       rollback, and a sweep on every exit path + an idle sweeper for what had to be retained.
#   Not covered, by design: a crash (the record is in memory) -- scenario 10.
#
# Every scenario moves ONLY the scratch pair: topic_configuration?topic=lab-pr30-.*&
# replication_factor=3 adds a replica on broker 3 to each, two moves touching all three brokers.
# `fast` (5 records) finishes in the first progress check, so its clearThrottles runs while
# `slow` (~150 MB) still moves. slow carries a foreign 99:2 entry that must survive every clear.
. "$(dirname "$0")/../lib.sh"
PRN=30; . "$LAB/prkit.sh"
PAIR="python3 $PD/pair.py"
RACE="python3 $PD/race.py"
rpcs() { python3 "$LAB/pr25/rpcs.py" "$@"; }

REQ() {  # REQ <throttle B/s> <concurrency> [extra]
  echo "topic_configuration?topic=lab-pr30-.*&replication_factor=3&goals=RackAwareGoal&skip_hard_goal_check=true&dryrun=false&replication_throttle=$1&concurrent_partition_movements_per_broker=$2${3:-}&json=true"
}
side() { cell; }
need() {  # need <pr|base>
  [ "$(cell)" = "$1" ] && return 0
  ./pr30/cc.sh "$1" 2>&1 | { grep -E 'answering|FATAL|NEVER' || true; } | sed 's/^/  /'
  [ "$(cell)" = "$1" ] || { echo "  FATAL: :9090 is not '$1'"; exit 1; }
}
thr_line() {  # every throttle on the cluster, one line
  throttles --json | python3 -c 'import json,sys
d=json.load(sys.stdin)
b=" ".join("b%s=%s" % (k, v.get("leader.replication.throttled.rate", "-")) for k, v in sorted(d.get("brokers", {}).items())) or "none"
t=" ".join("%s:%s" % (k, ",".join(sorted(set(",".join(v.values()).split(","))))) for k, v in sorted(d.get("topics", {}).items())) or "none"
dd=" DEFAULT=%s" % d["broker_default"] if d.get("broker_default") else ""
print("rates[%s] replicas[%s]%s" % (b, t, dd))'
}
inflight_parts() { reassignments | awk -F: '/: replicas:/{print $1}' | tr '\n' ' '; }
pair_line() { $PAIR status | sed 's/^ *//' | tr '\n' ' '; }
CLEAN_THR="rates[none] replicas[lab-pr30-slow:99:2]"

# Gate G: this PR's CC on :9090, idle, nothing reassigning, only slow's marker set, and a dry
# run that proposes exactly the two pair moves [1,2] -> [1,2,3]. Retries while the model has
# no valid window yet (500 NotEnoughValidWindowsException right after a start).
gate() {
  local want="$1" i code
  need "$want"
  [ "$(exec_state)" = NO_TASK_IN_PROGRESS ] || { echo "  FATAL: executor $(exec_state)"; exit 1; }
  inflight && { echo "  FATAL: in flight: $(inflight_parts)"; exit 1; }
  [ "$(thr_line)" = "$CLEAN_THR" ] || { echo "  FATAL: throttles are not clean: $(thr_line)"; exit 1; }
  local q; q=$(REQ 1048576 10 | sed 's/dryrun=false/dryrun=true/')
  for i in $(seq 1 40); do
    code=$(fetch "$D/dry/gate.json" "$q")
    if [ "$code" = 200 ] && python3 - "$D/dry/gate.json" <<'PY'
import json, sys
d = json.load(open(sys.argv[1])); s = d["summary"]
ps = [p for p in d.get("proposals", []) if p]
ok = s.get("numReplicaMovements") == 2 and all(p["topicPartition"]["topic"].startswith("lab-pr30-") for p in ps) if ps else s.get("numReplicaMovements") == 2
sys.exit(0 if ok else 1)
PY
    then return 0; fi
    sleep 15
  done
  echo "  FATAL: the gate dry run never proposed exactly the 2 pair moves (last HTTP $code)"; exit 1
}
reset_pair() {
  [ -n "$(inflight_parts)" ] && $PAIR cancel >/dev/null
  $PAIR repin >/dev/null; $PAIR clean >/dev/null
  [ "$(thr_line)" = "$CLEAN_THR" ] || echo "  WARNING after reset-pair: $(thr_line)"
}
post() {  # post <tag> <query> -> prints and sets UUID
  local res; res=$(execute_once "$D/exec/$1.json" "$2")
  UUID=${res##* }; echo "  POST: HTTP ${res%% *} uuid $UUID"
}
helper_log() {  # the throttle helper's and executor's own lines since <offset>
  log_since "$1" | grep -aE 'Attempt [0-9]+/[0-9]+|Found [A-Z_]+ config|Skipping removal|Removing replica movement throttles|Removing leftover|Retaining the replication|Failed to remove|Setting (leader|follower)\.replication\.throttled\.rate|Setting a rebalance throttle|Finished tasks|movements stopped|User requested to stop|Executor got exception|were not applied|Executor will execute|Executor shutdown completed|Waiting for ongoing execution' \
    | short | cut -c1-330 | sed 's/^/    /' || true
}
idle_wait() {  # idle_wait <limit s>
  local secs; if secs=$(wait_idle "$1"); then echo "  idle after ${secs}s"; else echo "  STILL $(exec_state) after ${secs}s"; return 1; fi
}
header() { hr; echo "[$(cell)] PR #30 scenario $1"; hr; }

# ------------------------------------------------------------------ scenarios
s1() {
  header "1  an ordinary two-round throttled execution (4 MB/s, C=1): the PR's stale-read WARNs, and round 2's re-SET"
  local s; s=$(side); local off roff; off=$(log_offset); roff=$(rpcs offset)
  throttles watch 300 "$D/exec/s1-$s-throttles.jsonl" > "$D/exec/s1-$s-watch.txt" 2>&1 &
  local w=$!
  post "s1-$s" "$(REQ 4194304 1 '&replica_movement_strategies=PrioritizeSmallReplicaMovementStrategy')"
  idle_wait 600 || true
  kill $w 2>/dev/null || true
  echo "  end: $(thr_line)   $(pair_line)"
  echo "  WARN 'Attempt k/30': $(log_since "$off" | grep -ac 'Attempt [0-9]*/30')   DEBUG 'Found .. config': $(log_since "$off" | grep -ac 'Found [A-Z_]* config')"
  echo "  broker SET lines per round:"; log_since "$off" | grep -aE 'Setting leader.replication.throttled.rate|Executor will execute [1-9]|Finished tasks' | short | cut -c1-160 | sed 's/^/    /' || true
  echo "  broker rates seen WHILE executing: $(python3 -c 'import json,sys
seen={}
for l in open(sys.argv[1]):
  try: d=json.loads(l)
  except Exception: continue
  for b,v in (d.get("brokers") or {}).items(): seen.setdefault(b,set()).add(v.get("leader.replication.throttled.rate"))
print({b: sorted(x for x in v if x) for b,v in sorted(seen.items())} or "none")' "$D/exec/s1-$s-throttles.jsonl" 2>/dev/null)"
  rpcs timeline "$roff" > "$D/exec/s1-$s-timeline.txt" 2>&1 || true
  echo "  10 s gaps in the config read-backs: $(grep -cE '<-- (9\.[5-9]|10\.[0-9])s gap' "$D/exec/s1-$s-timeline.txt" || true)  (full: runs/exec/s1-$s-timeline.txt)"
  echo "  idle minute: "; local o2; o2=$(rpcs offset); sleep 60; rpcs count "$o2" | sed -n '1,6p' | sed 's/^/    /'
  reset_pair
}

s2() {
  header "2  the convergence hang: an operator's cluster-wide DEFAULT rate (2 MB/s) while CC clears its own 16 MB/s"
  local s; s=$(side); local off roff; off=$(log_offset); roff=$(rpcs offset)
  echo "  INTRUSIVE: setting a cluster-wide default replication throttle of 2 MB/s; removed at the end"
  throttles default 2097152 | tail -1 | sed 's/^/  /'
  post "s2-$s" "$(REQ 16777216 10)"
  RACE_LIMIT=300 $RACE "$off" mark 'Removing replica movement throttles from ([0-9]+ )?brokers in the cluster: \[1, 2, 3\]' || true
  local t0; t0=$(date +%s)
  if idle_wait 160; then :; else
    echo "  BUSY 160 s after the clear began:"
    get "$D/exec/s2-$s-state.json" "state?substates=executor&json=true" >/dev/null
    python3 -c 'import json,sys; e=json.load(open(sys.argv[1]))["ExecutorState"]; print("    ", {k: e.get(k) for k in ("state","numFinishedPartitionMovements","numTotalPartitionMovements")})' "$D/exec/s2-$s-state.json"
    kill -3 "$(cc_pid)"; sleep 2
    awk '/"ProposalExecutor/{f=1} f&&/^$/{exit} f' "$(cur_out)" | grep -E 'at com.linkedin|State:' | head -7 | sed 's/^/    /' || true
    echo "  $(thr_line)"
    echo "  removing the default now (T_off)"; throttles default off | tail -1 | sed 's/^/  /'
    idle_wait 400 || true
    echo "  T_off -> idle: $(( $(date +%s) - t0 - 160 ))s"
  fi
  echo "  helper lines:"; helper_log "$off" | grep -aE 'Attempt|Found|Skipping|Removing replica|Removing leftover|were not applied' | sed -n '1,14p' || true
  rpcs timeline "$roff" > "$D/exec/s2-$s-timeline.txt" 2>&1 || true
  echo "  end: $(thr_line)"
  throttles default off >/dev/null 2>&1 || true
  reset_pair
}

s3() {
  header "3  an INHERITED rate equal to the requested one (default 16 MB/s, request 16 MB/s): does CC delete a key it never set?"
  local s; s=$(side); local off roff; off=$(log_offset); roff=$(rpcs offset)
  echo "  INTRUSIVE: a cluster-wide default of 16 MB/s; removed at the end"
  throttles default 16777216 | tail -1 | sed 's/^/  /'
  post "s3-$s" "$(REQ 16777216 10)"
  RACE_LIMIT=300 $RACE "$off" mark 'Removing replica movement throttles from ([0-9]+ )?brokers in the cluster: \[1, 2, 3\]' || true
  idle_wait 60 || true
  echo "  BROKER IncrementalAlterConfigs since the POST:"; rpcs count "$roff" 2>/dev/null | grep -iE 'incrementalAlter|BROKER' | sed 's/^/    /' || true
  echo "  'Skipping removal' lines: $(log_since "$off" | grep -ac 'Skipping removal')"; helper_log "$off" | grep -a 'Skipping removal' | head -3 || true
  echo "  default while CC ran: $(thr_line)"
  throttles default off | tail -1 | sed 's/^/  /'; idle_wait 300 || true
  echo "  end: $(thr_line)"
  reset_pair
}

s4() {
  header "4  CONTROL: a stop that lands in the progress-check sleep (force_stop=true)"
  local s; s=$(side); local off; off=$(log_offset)
  post "s4-$s" "$(REQ 1048576 10)"
  RACE_LIMIT=300 $RACE "$off" stopforce+3 'Finished tasks: \[.*lab-pr30-fast-0' 'Executor will execute 0 task' || true
  idle_wait 120 || true
  echo "  stop/summary lines:"; helper_log "$off" | grep -aE 'Finished tasks|movements stopped|User requested' | tail -3 || true
  echo "  end: $(thr_line)   in flight [$(inflight_parts)]   $(pair_line)"
  reset_pair
}

s5() {
  header "5  the stop RACE: the stop lands while round 1's clearThrottles runs (fast done, slow moving)"
  local s; s=$(side); local off; off=$(log_offset)
  $PAIR marker fast on | sed 's/^/  /'   # fast's clear becomes a SET to 99:2: a ~10 s stale-read window on both builds
  post "s5-$s" "$(REQ 1048576 10)"
  RACE_LIMIT=300 $RACE "$off" stop 'Finished tasks: \[.*lab-pr30-fast-0' 'Removing replica movement throttles from ([0-9]+ )?brokers in the cluster: \[\]' || true
  echo "  lines after the stop:"; helper_log "$off" | grep -aE 'User requested|Executor will execute|Finished tasks|movements stopped|Attempt' | tail -6 || true
  idle_wait 120 || true
  echo "  at NO_TASK: in flight [$(inflight_parts)]  $(thr_line)  $(pair_line)"
  if [ -n "$(inflight_parts)" ]; then
    echo "  slow is STILL reassigning in Kafka with no execution; observing 60 s, then cancelling it"
    sleep 60; echo "  +60 s: in flight [$(inflight_parts)]  $(thr_line)"
    $PAIR cancel | sed 's/^/  /'; sleep 5
    echo "  after the cancel, nothing reassigning: $(thr_line)"
  fi
  $PAIR clean >/dev/null; $PAIR marker fast off >/dev/null
  reset_pair
}

kafka3_back() {  # start kafka3 and sample the throttles every 5 s for <secs>
  local secs="${1:-60}" i
  echo "  starting kafka3, sampling throttles every 5 s"
  docker compose start kafka3 >/dev/null 2>&1
  for i in $(seq 1 $((secs / 5))); do echo "    +$((i * 5))s $(thr_line)"; sleep 5; done
  wait_for_brokers >/dev/null || true; ./elect.sh >/dev/null 2>&1 || true
}
s6() {
  header "6  setThrottles fails HALFWAY: kafka3 goes down while the broker rates are being set"
  local s; s=$(side); local off roff; off=$(log_offset)
  echo "  INTRUSIVE: stopping kafka3 for ~2 min (RF2 partitions with a replica on 3 run under-replicated); started again here"
  post "s6-$s" "$(REQ 16777216 10)"
  RACE_LIMIT=120 $RACE "$off" kafka3 'Setting leader.replication.throttled.rate to 16777216 bytes/second for broker 1' || true
  idle_wait 180 || true
  echo "  broker-3 SET line before the stop (must be none): $(log_since "$off" | grep -ac 'bytes/second for broker 3')"
  helper_log "$off" | grep -aE 'exception|Removing leftover|Retaining|Failed' | head -5 || true
  echo "  at NO_TASK (broker 3 unreadable): $(thr_line)"
  roff=$(rpcs offset); sleep 30
  echo "  sweeper RPCs in 30 s with kafka3 down:"; rpcs count "$roff" --all 2>/dev/null | grep -E 'listPartitionReassignments|describeCluster' | sed 's/^/    /' || true
  local o2; o2=$(log_offset)
  kafka3_back 60
  echo "  after kafka3 returned:"; helper_log "$o2" | grep -aE 'Removing leftover|Retaining|Failed' | head -3 || true
  echo "  end: $(thr_line)"
  $PAIR clean >/dev/null; reset_pair
}

s7() {
  header "7  kafka3 goes down MID-MOVE: the clear fails at one broker; is the rest removed, and broker 3 swept on return?"
  local s; s=$(side); local off; off=$(log_offset)
  echo "  INTRUSIVE: stopping kafka3 for ~2 min; started again here"
  post "s7-$s" "$(REQ 1048576 10)"
  RACE_LIMIT=300 $RACE "$off" kafka3 'Finished tasks: \[.*lab-pr30-fast-0' 'Executor will execute 0 task' || true
  idle_wait 240 || true
  helper_log "$off" | grep -aE 'Killing execution|dead tasks|Failed to remove|exception|Retaining|Removing leftover|Removing replica' | head -8 || true
  echo "  at NO_TASK (broker 3 unreadable): $(thr_line)   $(pair_line)"
  local roff; roff=$(rpcs offset); sleep 60
  echo "  sweeper RPCs in 60 s with kafka3 down:"; rpcs count "$roff" --all 2>/dev/null | grep -E 'listPartitionReassignments|describeCluster' | sed 's/^/    /' || true
  local o2; o2=$(log_offset)
  kafka3_back 60
  echo "  after kafka3 returned:"; helper_log "$o2" | grep -aE 'Removing leftover|Retaining|Failed' | head -3 || true
  echo "  end: $(thr_line)"
  $PAIR clean >/dev/null; reset_pair
}

s8() {
  header "8  the backoff CAP and its WARN: an external writer keeps re-applying broker 1's rate while CC removes it"
  local s; s=$(side); local off roff; off=$(log_offset); roff=$(rpcs offset)
  echo "  INTRUSIVE: a writer re-applies broker 1's 16 MB/s replication rate every ~3 s for ~3 minutes"
  ./pr30/fighter.sh start 1 16777216
  post "s8-$s" "$(REQ 16777216 10)"
  RACE_LIMIT=300 $RACE "$off" mark 'Removing replica movement throttles from ([0-9]+ )?brokers in the cluster: \[1, 2, 3\]' || true
  local t_del; t_del=$(date +%s)
  sleep 160
  ./pr30/fighter.sh stop; ./pr30/fighter.sh restore 1
  local t_restore; t_restore=$(date +%s); echo "  operator restored at T_del+$((t_restore - t_del))s"
  idle_wait 420 || true
  echo "  idle at T_del+$(( $(date +%s) - t_del ))s (T_restore+$(( $(date +%s) - t_restore ))s)"
  echo "  the WARNs for broker 1 (time, attempt):"; log_since "$off" | grep -a "Attempt [0-9]*/30.*BROKER, name='1'" | short | awk '{print "    "$1, $3}' || true
  rpcs timeline "$roff" > "$D/exec/s8-$s-timeline.txt" 2>&1 || true
  echo "  config RPC gaps (s) >= 2 s:"; grep -oE '<-- [0-9.]+s gap' "$D/exec/s8-$s-timeline.txt" | awk '{print $2}' | tr '\n' ' ' | sed 's/^/    /'; echo
  echo "  end: $(thr_line)"
  reset_pair
}

s11() {
  header "11 PR-only, ~20 min: a broker rate that NEVER converges fails the execution after ~840 s; what is retained, swept, released"
  local s; s=$(side); [ "$s" = pr ] || { echo "  PR only"; return 0; }
  local off; off=$(log_offset)
  echo "  INTRUSIVE: a writer re-applies broker 1's 16 MB/s rate for ~17 minutes"
  ./pr30/fighter.sh start 1 16777216
  post "s11-$s" "$(REQ 16777216 10)"
  idle_wait 1300 || true
  echo "  timeline:"; log_since "$off" | grep -aE "Attempt 1/30.*name='1'|Attempt 30/30|Executor got exception|were not applied|Removing leftover|Attempt [0-9]/5|Retaining|Failed to remove|Execution (succeeded|failed)" | short | cut -c1-200 | sed 's/^/    /' | sed -n '1,14p' || true
  echo "  number of 'Attempt k/30' WARNs on broker 1: $(log_since "$off" | grep -ac "Attempt [0-9]*/30.*name='1'" || true)"
  echo "  at NO_TASK: in flight [$(inflight_parts)]  $(thr_line)"
  local o2; o2=$(log_offset)
  sleep 120; echo "  +120 s, fighter still on: $(thr_line)"; log_since "$o2" | grep -aE 'Removing leftover|Attempt [0-9]/5|Will retry' | short | tail -3 | sed 's/^/    /' || true
  ./pr30/fighter.sh stop
  o2=$(log_offset); sleep 90; echo "  fighter stopped +90 s: $(thr_line)"; log_since "$o2" | grep -a 'Removing leftover' | short | tail -2 | sed 's/^/    /' || true
  ./pr30/fighter.sh restore 1; reset_pair
}

s9() {
  header "9  graceful SIGTERM during the inter-broker phase: base's deadlock; does the PR roll back + unthrottle within 30 s?"
  local s; s=$(side); local off; off=$(log_offset)
  echo "  INTRUSIVE: SIGTERM on Cruise Control mid-execution; restarted on the same build after"
  post "s9-$s" "$(REQ 1048576 10)"
  RACE_LIMIT=300 $RACE "$off" mark 'Finished tasks: \[.*lab-pr30-fast-0' 'Executor will execute 0 task' || true
  sleep 3
  local pid; pid=$(cc_pid); local out; out=$(cur_out)
  local t0; t0=$(python3 -c 'import time;print(time.time())'); kill -TERM "$pid"; echo "  SIGTERM pid $pid"
  sleep 10; kill -3 "$pid" 2>/dev/null || true
  local i; for i in $(seq 1 900); do kill -0 "$pid" 2>/dev/null || break; sleep 0.1; done
  echo "  SIGTERM -> exit: $(python3 -c "import time;print(round(time.time()-$t0,1))") s"
  echo "  shutdown lines:"; grep -aE 'Shutting down|Shutdown executor|Waiting for ongoing|Finished tasks|Removing replica|movements stopped|Blocking new|shutdown completed|Attempt' "$out" | tail -10 | short | cut -c1-200 | sed 's/^/    /' || true
  echo "  ProposalExecutor in the dump:"; awk '/"ProposalExecutor/{f=1} f&&/^$/{exit} f' "$out" | grep -E 'State:|waiting to lock|at com.linkedin' | head -4 | sed 's/^/    /' || true
  echo "  after exit: in flight [$(inflight_parts)]  $(thr_line)  $(pair_line)"
  if [ -n "$(inflight_parts)" ]; then $PAIR cancel >/dev/null; sleep 5; echo "  after cancelling slow: $(thr_line)"; fi
  RESTART=1 ./pr30/cc.sh "$s" 2>&1 | { grep -E 'answering' || true; } | sed 's/^/  /'
  $PAIR clean >/dev/null; reset_pair
}

s10() {
  header "10 CONTROL, the crash gap: kill -9 mid-move leaves throttles on both builds; the PR's sweeper never looks"
  local s; s=$(side); local off; off=$(log_offset)
  echo "  INTRUSIVE: kill -9 on Cruise Control; restarted on the same build"
  post "s10-$s" "$(REQ 2097152 10)"
  RACE_LIMIT=300 $RACE "$off" mark 'Finished tasks: \[.*lab-pr30-fast-0' 'Executor will execute 0 task' || true
  sleep 3; cc_kill9
  echo "  (1) dead CC: in flight [$(inflight_parts)]  $(thr_line)"
  RESTART=1 ./pr30/cc.sh "$s" 2>&1 | { grep -E 'answering' || true; } | sed 's/^/  /'
  local o2; o2=$(log_offset); sleep 15
  echo "  (2) restarted +15 s: $(thr_line); sweeper lines: $(log_since "$o2" | grep -ac 'leftover\|Leftover')"
  local i; for i in $(seq 1 60); do inflight || break; sleep 5; done
  echo "  (3) Kafka finished slow: $(pair_line)  $(thr_line)"
  $PAIR clean >/dev/null; reset_pair
}

prep() {
  hr; echo "prep: the scratch pair"
  $PAIR create; $PAIR seed; $PAIR fill; $PAIR clean >/dev/null; $PAIR status
  echo "  pre-existing broker default (must be none): $(throttles --json | python3 -c 'import json,sys; print(json.load(sys.stdin).get("broker_default") or "none")')"
}
run_one() {  # run_one N [sides]
  local n="$1" sd
  for sd in ${SIDES:-pr base}; do
    [ "$n" = 11 ] && [ "$sd" = base ] && continue
    gate "$sd"; "s$n"
  done
}

usage() {
  cat <<TXT
PR #30 -- throttles that hang the executor or are left behind   (head ba74af5b, base fc85868e)
  :9090 is serving: $(cell)     switch: ./pr30/cc.sh pr|base     pair: $(pair_line)
  Each scenario runs on the PR, then on the base (SIDES="pr" or SIDES="base" for one).

   1  ordinary two-round throttled execution: same end; PR WARNs; round 2 re-SET        ~6 min/side
   2  operator's cluster-wide DEFAULT rate: base hangs in the clear, PR converges        ~4/9 min   DEFAULT
   3  inherited rate == requested: does CC delete a broker key it never set?             ~3/5 min   DEFAULT
   4  CONTROL: a stop in the progress-check sleep (force_stop=true)                      ~3 min/side
   5  the stop RACE: stop during round 1's clear -> base leaves slow moving + throttled   ~5 min/side
   6  kafka3 down while the rates are being SET: who cleans brokers 1, 2?                ~5 min/side KAFKA3
   7  kafka3 down MID-MOVE: one broker's removal fails -- the rest? broker 3 on return?   ~6 min/side KAFKA3
   8  the backoff cap + WARN: a writer keeps re-adding broker 1's rate                    ~5/8 min   WRITER
   9  SIGTERM mid-execution: base's 30 s deadlock; PR rolls back + unthrottles?          ~7 min/side SIGTERM
  10  CONTROL, the crash gap: kill -9 leaves throttles on BOTH                           ~6 min/side KILL
  11  PR only, ~20 min: broker 1's rate never converges -> fails at ~840 s; the sweep     ~20 min   WRITER

  ./pr30/run.sh prep        once: create + fill lab-pr30-fast / lab-pr30-slow
  ./pr30/run.sh N | all | reset
TXT
}

case "${1:-}" in
  [1-9]|10|11) run_one "$1" ;;
  all) for n in 1 2 3 4 5 6 7 8 11 9 10; do SIDES=pr run_one $n || echo "  scenario $n FAILED"; done
       for n in 1 2 3 4 5 6 7 8 9 10; do SIDES=base run_one $n || echo "  scenario $n FAILED"; done ;;
  prep) prep ;;
  reset) throttles default off >/dev/null 2>&1 || true; ./pr30/fighter.sh stop >/dev/null 2>&1 || true
         [ -n "$(inflight_parts)" ] && $PAIR cancel; $PAIR clean >/dev/null 2>&1 || true; $PAIR delete; reset_lab ;;
  *) usage ;;
esac
