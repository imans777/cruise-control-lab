#!/usr/bin/env bash
# PR #15 (persisted execution state, recovery after a restart) stacked on PR #30 (replication
# throttles that hang the executor or are left behind) -- does anything dangle across restarts?
#   https://github.com/imans777/cruise-control/pull/15   https://github.com/imans777/cruise-control/pull/30
#
#   ./pr15x30/run.sh            the scenarios, numbered
#   ./pr15x30/run.sh N          run scenario N on its stack cell (CELLS="p30" etc. for a reference build)
#   ./pr15x30/run.sh all        1-11 (12 is long: run it by itself)
#   ./pr15x30/run.sh prep       create + fill the scratch pair, if it is not there
#   ./pr15x30/run.sh clearstate delete the state files of the stack and of PR #15 alone
#   ./pr15x30/run.sh reset      delete the pair, clear what the scenarios set, back to the clean START
#
# Every scenario ends on the same check, printed as one VERDICT line once things have settled:
#   executor idle, no partition reassignment in flight, no replication throttle but slow's foreign
#   99:2 marker, and no state file for the next start to act on. Anything else is DANGLING.
#
# Same rig as ./pr30: only the scratch pair moves (topic_configuration?topic=lab-pr30-.*&
# replication_factor=3 gives each a replica on broker 3). `fast` is done at the first progress
# check, `slow` (~146 MB) is still moving -- every kill/TERM/broker-down lands in that window,
# fired by pr30/race.py on the executor's own log lines.
. "$(dirname "$0")/../lib.sh"
PRN=15x30; . "$LAB/prkit.sh"
export PRN
PAIR="python3 $LAB/pr30/pair.py"
RACE="python3 $LAB/pr30/race.py"
STACK=$BUILDS_DIR/cc-pr15x30
WIRED=$BUILDS_DIR/cc-pr15x30w
CUR=x

REQ() {  # REQ <throttle B/s> [concurrency]
  echo "topic_configuration?topic=lab-pr30-.*&replication_factor=3&goals=RackAwareGoal&skip_hard_goal_check=true&dryrun=false&replication_throttle=$1&concurrent_partition_movements_per_broker=${2:-10}&json=true"
}
# fast is done and round 2 has started with only slow left: slow is in flight in Kafka.
SLOW_MOVING=('Finished tasks: \[.*lab-pr30-fast-0' 'Executor will execute 0 task')

statef() {  # the state file a cell's build reads at startup
  case "$1" in
    x|xr) echo "$STACK/fileStore/executionState.json" ;;
    w|wr) if [ -n "${EA_REPO:-}" ] && [ "${EA_REPLACES:-}" = "$WIRED" ]; then echo "$EA_REPO/fileStore/executionState.json"; else echo "$WIRED/fileStore/executionState.json"; fi ;;   # experiment-all/run.sh swaps its build in
    p15|p15r) echo $BUILDS_DIR/cc-pr15/fileStore/executionState.json ;;
    *) echo none ;;
  esac
}
state_line() {
  local f; f=$(statef "$CUR")
  [ "$f" = none ] && { echo "state[n/a]"; return 0; }
  retained_line "$f"
  [ -f "$f" ] || { echo "state[none]"; return 0; }
  python3 - "$f" <<'PY'
import collections, json, sys
d = json.load(open(sys.argv[1]))
c = collections.Counter(t.get("state") for t in d.get("tasks", []) if t.get("type") == "INTER_BROKER_REPLICA_ACTION")
inp = [f"{t['topic']}-{t['partition']}" for t in d.get("tasks", []) if t.get("state") == "IN_PROGRESS"]
print("state[%s %s resume=%s inter{%s} in-progress=%s]" % (str(d.get("uuid", "?"))[:8], d.get("executorState"), d.get("resumeCount"),
      ",".join(f"{k}={v}" for k, v in sorted(c.items())), inp))
PY
}
retained_line() {  # the wired build's persisted record of throttles it could not remove yet (<state file>.throttles)
  [ -f "$1.throttles" ] || return 0
  python3 - "$1.throttles" <<'PY2'
import json, sys
d = json.load(open(sys.argv[1]))
print("retained[brokers=%s partitions=%s]" % (d.get("brokers"), ["%s-%s" % (p["topic"], p["partition"]) for p in d.get("proposals", [])]), end=" ")
PY2
}
thr_line() {  # every throttle on the cluster, one line
  throttles --json | python3 -c 'import json,sys
d=json.load(sys.stdin)
b=" ".join("b%s=%s" % (k, v.get("leader.replication.throttled.rate", "-")) for k, v in sorted(d.get("brokers", {}).items())) or "none"
t=" ".join("%s:%s" % (k, ",".join(sorted(set(",".join(v.values()).split(","))))) for k, v in sorted(d.get("topics", {}).items())) or "none"
dd=" DEFAULT=%s" % d["broker_default"] if d.get("broker_default") else ""
print("rates[%s] replicas[%s]%s" % (b, t, dd))'
}
CLEAN_THR="rates[none] replicas[lab-pr30-slow:99:2]"
inflight_parts() { reassignments | awk -F: '/: replicas:/{print $1}' | tr '\n' ' ' | sed 's/ $//'; }
pair_line() { $PAIR status | sed 's/^ *//; s/ throttle=.*//' | tr '\n' ' '; }
cluster() { echo "in flight [$(inflight_parts)]  $(thr_line)  $(state_line)"; }

need() {  # need <cell>: put it on :9090 (a fresh start only if it is not already serving)
  [ "$(cell)" = "$1" ] && return 0
  ./pr15x30/cc.sh "$1" 2>&1 | { grep -E 'answering|FATAL|NEVER' || true; } | sed 's/^/  /'
  [ "$(cell)" = "$1" ] || { echo "  FATAL: :9090 is not '$1'"; exit 1; }
}
restart() {  # restart <cell> on whatever state file is there -- the restart under test
  RESTART=1 KEEP_STATE=1 ./pr15x30/cc.sh "$1" 2>&1 | { grep -E 'answering|FATAL|NEVER' || true; } | sed 's/^/  /'
  [ "$(cell)" = "$1" ] || { echo "  FATAL: :9090 did not come back as '$1'"; exit 1; }
}
# The recovery's own lines, from THIS start's console (.out has every INFO line, and the
# OPERATION_LOG / LAB-EXECUTOR-* lines only reach the console).
recov() { python3 "$PD/recov.py" "$(cur_out)" "${1:-20}" || true; }  # recov [max lines]
post() {  # post <tag> <query> -> prints and sets UUID
  local res; res=$(execute_once "$D/exec/$1.json" "$2")
  UUID=${res##* }; echo "  POST: HTTP ${res%% *} uuid $UUID"
}
idle_wait() {  # idle_wait <limit s>
  local secs; if secs=$(wait_idle "$1"); then echo "  idle after ${secs}s"; else echo "  STILL $(exec_state) after ${secs}s"; return 1; fi
}
# recovered <limit s>: the cell's state file gone, the executor idle, nothing in flight.
recovered() {
  local f t0 dt; f=$(statef "$CUR"); t0=$(date +%s)
  while :; do
    dt=$(( $(date +%s) - t0 ))
    if { [ "$f" = none ] || [ ! -f "$f" ]; } && [ "$(exec_state)" = NO_TASK_IN_PROGRESS ] && ! inflight; then
      echo "  recovery over after ${dt}s"; return 0
    fi
    [ "$dt" -ge "$1" ] && { echo "  recovery NOT over after ${dt}s: executor $(exec_state), $(cluster)"; return 1; }
    sleep 3
  done
}
slow_done() {  # wait (<= <limit> s) until Kafka has nothing in flight
  local i; for i in $(seq 1 $(( ${1:-180} / 3 ))); do inflight || return 0; sleep 3; done; return 1
}
# THE check. settle <limit s>: poll until clean (or the limit), then one VERDICT line.
settle() {
  local t0 bad f; t0=$(date +%s); f=$(statef "$CUR")
  while :; do
    bad=""
    [ "$(exec_state)" = NO_TASK_IN_PROGRESS ] || bad="$bad executor=$(exec_state)"
    [ -z "$(inflight_parts)" ] || bad="$bad in-flight=[$(inflight_parts)]"
    [ "$(thr_line)" = "$CLEAN_THR" ] || bad="$bad throttles=$(thr_line)"
    { [ "$f" = none ] || [ ! -f "$f" ]; } || bad="$bad state-file=$(state_line)"
    { [ "$f" = none ] || [ ! -f "$f.throttles" ]; } || bad="$bad retained-file=$(retained_line "$f")"
    [ -z "$bad" ] && break
    [ $(( $(date +%s) - t0 )) -ge "${1:-60}" ] && break
    sleep 5
  done
  echo "  pair: $(pair_line)"
  if [ -z "$bad" ]; then echo "  VERDICT [$CUR] nothing dangling"; else echo "  VERDICT [$CUR] DANGLING:$bad"; fi
}
kill_mid_move() {  # kill_mid_move <tag> <rate>: POST, then kill -9 the moment slow is in flight
  post "$1" "$(REQ "$2")"
  RACE_LIMIT=300 $RACE "$POST_OFF" mark "${SLOW_MOVING[@]}" | sed 's/^/  /' || true
  sleep 3
  local f; f=$(statef "$CUR"); [ -f "$f" ] && cp "$f" "$D/exec/$1-state-at-kill.json"
  echo "  at the kill: $(state_line)"
  cc_kill9
  echo "  dead CC: $(cluster)"
}
kafka3_down() { echo "  INTRUSIVE: stopping kafka3 (started again in this scenario)"; docker compose stop kafka3 >/dev/null 2>&1; echo "  kafka3 stopped at $(date +%T)"; }
kafka3_back() {  # start kafka3 and sample the throttles every 10 s for <secs>
  local secs="${1:-60}" i
  echo "  starting kafka3 at $(date +%T), sampling the throttles every 10 s"
  docker compose start kafka3 >/dev/null 2>&1
  for i in $(seq 1 $((secs / 10))); do sleep 10; echo "    +$((i * 10))s $(thr_line)"; done
  wait_for_brokers >/dev/null || true; ./elect.sh >/dev/null 2>&1 || true
}
header() { hr; echo "[$CUR] PR #15 x #30 scenario $1"; hr; POST_OFF=$(log_offset); }

# ------------------------------------------------------------------ scenarios
s1() {
  header "1  CONTROL: an ordinary throttled execution -- the state file is written, then deleted; nothing left"
  local f vd; f=$(statef "$CUR"); vd="$D/exec/s1-$CUR-versions"; rm -rf "$vd"; mkdir -p "$vd"
  STATE_PATH="$f" python3 "$LAB/pr15/state.py" watch "$vd" 400 > /dev/null 2>&1 &
  local w=$!
  post "s1-$CUR" "$(REQ 4194304 1)"
  idle_wait 400 || true
  sleep 2; kill "$w" 2>/dev/null || true; wait "$w" 2>/dev/null || true
  echo "  state file versions (one per change):"
  STATE_PATH="$f" python3 "$LAB/pr15/state.py" table "$vd" | sed -n '1,14p' | cut -c1-200 | sed 's/^/  /' || true
  echo "  helper: $(log_since "$POST_OFF" | grep -ac 'Removing replica movement throttles') clears, $(log_since "$POST_OFF" | grep -ac 'Attempt [0-9]*/30') stale-read WARNs"
  settle 60
}

s2() {
  header "2  kill -9 mid-move, restart with resume OFF: #15's cleanup waits for slow, then removes what #30's in-memory record lost"
  kill_mid_move "s2-$CUR" 1048576
  restart "$CUR"
  recovered 400 || true
  echo "  recovery lines:"; recov
  settle 60
}

s3() {
  header "3  kill -9 mid-move, restart with resume ON: slow is ADOPTED, re-throttled (into #30's record) and finished"
  kill_mid_move "s3-$CUR" 1048576
  local o; o=$(log_offset)
  restart "$CUR"
  recovered 500 || true
  echo "  recovery lines:"; recov 18
  echo "  rate SETs after the restart: $(log_since "$o" | grep -ac 'Setting leader.replication.throttled.rate' || true) (the adopted move's rates were still in place)"
  settle 60
}

term_mid_move() {  # term_mid_move <tag> <rate>: POST, SIGTERM once slow is in flight, timed
  post "$1" "$(REQ "$2")"
  RACE_LIMIT=300 $RACE "$POST_OFF" mark "${SLOW_MOVING[@]}" | sed 's/^/  /' || true
  sleep 3
  echo "  at the SIGTERM: $(state_line)"
  local out; out=$(cur_out)
  cc_term
  echo "  shutdown lines:"; { grep -aE 'Shutdown executor|Waiting for ongoing|movements stopped|Removing replica movement|Retaining the persisted|Executor shutdown completed|Kafka Cruise Control shutdown completed|Attempt [0-9]+/' "$out" || true; } | tail -8 | cut -c1-200 | sed 's/^/    /'
  echo "  after exit: $(cluster)"
  echo "  pair: $(pair_line)"
}
s4() {
  header "4  SIGTERM mid-move, restart with resume OFF: #30 rolls back + unthrottles at shutdown, #15 keeps the file; the restart cleans up"
  term_mid_move "s4-$CUR" 1048576
  restart "$CUR"
  recovered 200 || true
  echo "  recovery lines:"; recov
  settle 60
}

s5() {
  header "5  SIGTERM mid-move, restart with resume ON: rolled back at shutdown, slow re-run after the restart"
  term_mid_move "s5-$CUR" 1048576
  restart "$CUR"
  recovered 500 || true
  echo "  recovery lines:"; recov 18
  settle 60
}

s6() {
  header "6  double crash: kill -9 mid-move, restart, kill -9 again DURING the cleanup's wait, restart again"
  kill_mid_move "s6-$CUR" 1048576
  local o; o=$(log_offset)
  restart "$CUR"
  RACE_LIMIT=120 $RACE "$o" kill9+2 'Waiting for [0-9]+ in-flight partition reassignment' | sed 's/^/  /' || true
  sleep 3; echo "  second crash: $(cluster)"
  restart "$CUR"
  recovered 400 || true
  echo "  recovery lines (2nd restart):"; recov
  settle 60
}

s7() {
  header "7  double crash with resume: kill -9 mid-move, restart (slow adopted), kill -9 again while the RESUMED execution runs"
  kill_mid_move "s7-$CUR" 1048576
  local o; o=$(log_offset)
  restart "$CUR"
  RACE_LIMIT=120 $RACE "$o" kill9+5 'Monitoring [0-9]+ adopted inter-broker' | sed 's/^/  /' || true
  sleep 3; echo "  second crash: $(cluster)"
  restart "$CUR"
  recovered 500 || true
  echo "  recovery lines (2nd restart):"; recov 18
  settle 60
}

s8() {
  header "8  an operator's cluster-wide DEFAULT rate at recovery: #15 alone wedges its startup cleanup forever; #30's fix?"
  kill_mid_move "s8-$CUR" 2097152
  echo "  INTRUSIVE: a cluster-wide default replication throttle of 2 MB/s (removed at the end)"
  throttles default 2097152 | tail -1 | sed 's/^/  /'
  restart "$CUR"
  recovered 400 || true
  echo "  recovery lines:"; recov 20
  echo "  the default, still the operator's: $(thr_line)"
  throttles default off >/dev/null 2>&1 || true
  settle 60
}

s9() {
  header "9  kafka3 down MID-MOVE: #30 retains broker 3's rate in memory; then kill -9 Cruise Control before kafka3 is back"
  post "s9-$CUR" "$(REQ 1048576)"
  echo "  INTRUSIVE: stopping kafka3 mid-move (started again in this scenario)"
  RACE_LIMIT=300 $RACE "$POST_OFF" kafka3 "${SLOW_MOVING[@]}" | sed 's/^/  /' || true
  idle_wait 300 || true
  log_since "$POST_OFF" | grep -aE 'Executor got exception|Failed to remove the|Retaining the replication|Removing leftover' | short | cut -c1-200 | head -5 | sed 's/^/    /' || true
  echo "  execution over, kafka3 down: $(cluster)"
  cc_kill9
  restart "$CUR"
  sleep 10; echo "  restarted:"; recov 4
  kafka3_back 60
  settle 30
}

s10() {
  header "10 kafka3 down MID-MOVE, broker 3 retained; then a GRACEFUL restart (a deploy: SIGTERM) before kafka3 is back"
  post "s10-$CUR" "$(REQ 1048576)"
  echo "  INTRUSIVE: stopping kafka3 mid-move (started again in this scenario)"
  RACE_LIMIT=300 $RACE "$POST_OFF" kafka3 "${SLOW_MOVING[@]}" | sed 's/^/  /' || true
  idle_wait 300 || true
  log_since "$POST_OFF" | grep -aE 'Retaining the replication' | short | cut -c1-200 | head -2 | sed 's/^/    /' || true
  echo "  execution over, kafka3 down: $(cluster)"
  cc_term
  restart "$CUR"
  sleep 10; echo "  restarted:"; recov 4
  kafka3_back 60
  settle 30
}

s11() {
  header "11 kill -9 mid-move; Kafka finishes slow; kafka3 is DOWN when Cruise Control restarts: what about broker 3's rate?"
  kill_mid_move "s11-$CUR" 2097152
  slow_done 180 && echo "  Kafka finished slow unsupervised: $(cluster)"
  kafka3_down
  restart "$CUR"
  recovered 200 || true
  echo "  recovery lines:"; recov
  echo "  after the recovery, kafka3 still down: $(cluster)"
  kafka3_back 60
  settle 30
}

s12() {
  header "12 LONG ~20 min: a writer keeps re-adding broker 1's rate during the recovery cleanup -- it gives up after ~14 min; who retries?"
  kill_mid_move "s12-$CUR" 4194304
  slow_done 120 && echo "  Kafka finished slow unsupervised: $(cluster)"
  echo "  INTRUSIVE: a writer re-applies broker 1's 4 MB/s rate every ~3 s (stopped and restored in this scenario)"
  ./pr30/fighter.sh start 1 4194304
  local o t0; o=$(log_offset); t0=$(date +%s)
  restart "$CUR"
  RACE_LIMIT=1100 $RACE "$o" mark 'Failed to clean up|interrupted execution is cleaned up' | sed 's/^/  /' || true
  echo "  the cleanup ended after $(( $(date +%s) - t0 ))s; executor $(exec_state); WARNs on broker 1: $(log_since "$o" | grep -ac "Attempt [0-9]*/30.*name='1'" || true)"
  echo "  recovery lines:"; recov 8
  ./pr30/fighter.sh stop
  sleep 60; echo "  writer stopped, +60 s: $(cluster)"
  echo "  (a rate left now is Cruise Control's only if its state or retained file still names broker 1 -- else the writer's)"
  settle 5
  echo "  restarting once more on whatever file is there:"
  restart "$CUR"
  recovered 200 || true
  echo "  recovery lines:"; recov 6
  settle 60
  # Only now the operator's restore, so the verdict above is Cruise Control's alone.
  ./pr30/fighter.sh restore 1 | sed 's/^/  /' || true
}

# ------------------------------------------------------------------ driver
clearstate() { rm -f "$STACK"/fileStore/executionState.json* "$WIRED"/fileStore/executionState.json* $BUILDS_DIR/cc-pr15/fileStore/executionState.json* ${EA_REPO:+"$EA_REPO"/fileStore/executionState.json*}; }
reset_pair() {  # between scenarios: the pair back at [1,2], only the 99:2 marker, no state file, all brokers up
  ./pr30/fighter.sh stop >/dev/null 2>&1 || true
  docker compose start kafka3 >/dev/null 2>&1 || true; wait_for_brokers >/dev/null || true
  throttles default off >/dev/null 2>&1 || true
  [ -n "$(inflight_parts)" ] && $PAIR cancel >/dev/null
  $PAIR repin >/dev/null; $PAIR clean >/dev/null
  clearstate
  # A pair replica dropped while kafka3 was down comes back as <tp>.<uuid>-stray; Kafka 3.7.2 never deletes it.
  local sd; for sd in $(stray_dirs); do rm -rf "${LAB:?}/$sd"; done
  [ "$(thr_line)" = "$CLEAN_THR" ] || echo "  WARNING after reset-pair: $(thr_line)"
}
# Gate: this cell on :9090, idle, nothing in flight, only the marker set, no state file, and a
# dry run that proposes exactly the two pair moves (retried while the model has no valid window).
gate() {
  local c="$1" i code
  CUR="$c"
  local f; f=$(statef "$c"); [ "$f" != none ] && { [ -f "$f" ] || [ -f "$f.throttles" ]; } && { echo "  FATAL: $f(.throttles) exists (./pr15x30/run.sh clearstate)"; exit 1; }
  need "$c"
  [ "$(exec_state)" = NO_TASK_IN_PROGRESS ] || { echo "  FATAL: executor $(exec_state)"; exit 1; }
  inflight && { echo "  FATAL: in flight: $(inflight_parts)"; exit 1; }
  [ "$(thr_line)" = "$CLEAN_THR" ] || { echo "  FATAL: throttles are not clean: $(thr_line)"; exit 1; }
  local q; q=$(REQ 1048576 | sed 's/dryrun=false/dryrun=true/')
  for i in $(seq 1 40); do
    code=$(fetch "$D/dry/gate.json" "$q")
    [ "$code" = 200 ] && python3 -c 'import json,sys; sys.exit(0 if json.load(open(sys.argv[1]))["summary"].get("numReplicaMovements") == 2 else 1)' "$D/dry/gate.json" && return 0
    sleep 15
  done
  echo "  FATAL: the gate dry run never proposed exactly the 2 pair moves (last HTTP $code)"; exit 1
}
default_cell() { case "$1" in 3|5|7) echo xr ;; *) echo x ;; esac; }
# CELLS=wired: the same scenario on the wired stack (w / wr in place of x / xr)
cells_for() {
  case "${CELLS:-}" in
    "") default_cell "$1" ;;
    wired) default_cell "$1" | sed 's/^x/w/' ;;
    both) echo "$(default_cell "$1") $(default_cell "$1" | sed 's/^x/w/')" ;;
    *) echo "$CELLS" ;;
  esac
}
run_one() {  # run_one N
  local n="$1" c
  for c in $(cells_for "$n"); do
    { gate "$c"; "s$n"; reset_pair; } 2>&1 | tee "$D/s$n-$c.log"
  done
}

usage() {
  cat <<TXT
PR #15 x PR #30 -- the stack lab/pr15x30 ($(git -C $STACK rev-parse --short=8 HEAD)): ba74af5b + #15's 5 commits + an Admin fixup
  :9090 is serving: $(cell)    switch: ./pr15x30/cc.sh x|xr|w|wr|p30|p15|p15r     pair: $(pair_line)
  Each scenario runs on the stack (x = resume off, xr = resume on). CELLS=wired runs it on the stack + wiring (w / wr),
  CELLS=both on both, CELLS="p30" or "p15" on one PR alone.
  Every one ends on VERDICT: nothing dangling | DANGLING: <what>.

   1  CONTROL: ordinary throttled execution; the state file comes and goes                 x   ~3 min
   2  kill -9 mid-move, restart (resume off): cleanup waits for slow, then unthrottles      x   ~5 min  KILL
   3  kill -9 mid-move, restart (resume on): slow adopted, re-throttled, finished           xr  ~5 min  KILL
   4  SIGTERM mid-move, restart (resume off): #30 rolls back at shutdown, #15 keeps file    x   ~4 min  TERM
   5  SIGTERM mid-move, restart (resume on): rolled back, then re-run after the restart     xr  ~6 min  TERM
   6  double crash: kill -9 again during the restart's cleanup wait                         x   ~5 min  KILL x2
   7  double crash with resume: kill -9 again while the resumed execution runs              xr  ~6 min  KILL x2
   8  operator's cluster-wide DEFAULT rate at recovery (#15 alone wedges here)              x   ~4 min  DEFAULT
   9  kafka3 down mid-move -> broker 3 retained in memory -> kill -9 before kafka3 is back   x   ~6 min  KAFKA3 KILL
  10  same, but a graceful restart (SIGTERM, a deploy) before kafka3 is back                x   ~6 min  KAFKA3 TERM
  11  kill -9; Kafka finishes slow; kafka3 DOWN at the restart: broker 3's rate?            x   ~5 min  KAFKA3 KILL
  12  LONG: a writer fights broker 1's rate during the recovery cleanup (gives up ~14 min)  x  ~20 min  WRITER KILL

  ./pr15x30/run.sh N | all | prep | clearstate | reset          e.g. CELLS=wired ./pr15x30/run.sh 9
TXT
}

case "${1:-}" in
  [1-9]|1[0-2]) run_one "$1" ;;
  all) for n in 1 2 3 4 5 6 7 8 9 10 11; do run_one $n || echo "  scenario $n FAILED"; done ;;
  prep) $PAIR status >/dev/null 2>&1 && $PAIR status || ./pr30/run.sh prep ;;
  clearstate) clearstate; echo "  state files cleared" ;;
  reset) reset_pair; $PAIR delete; reset_lab ;;
  *) usage ;;
esac
