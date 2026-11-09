# Shared helpers for the per-PR playgrounds built on 2026-10-26 (pr15 pr30 pr4 pr5 pr6
# pr11 pr18 pr20 pr24). Sourced, after lib.sh, by each pr<N>/cc.sh and pr<N>/run.sh:
#
#   . "$(dirname "$0")/../lib.sh"; PRN=15; . "$LAB/prkit.sh"
#
# Everything here is a lesson from HARNESS.md turned into a function, so that nine new
# drivers do not each re-learn it:
#   * Cruise Control is started fully detached (detach.py), one overlay file per cell,
#     and the stamp records the pid and the log it writes -- never trust a stamp alone;
#   * "which build answers :9090" is read from the PROCESS (lsof on its stdout), and a
#     capture refuses to run when the answer is not the cell it asked for;
#   * an execution is POSTed exactly once (re-POSTing the same URL starts a second one);
#   * an in-flight reassignment is detected by --list's idle SENTINEL, not by a guessed
#     busy format;
#   * the shared log is read by byte offset, never truncated (log4j holds it open).
# shellcheck disable=SC2034
: "${PRN:?set PRN=<pr number> before sourcing prkit.sh}"
PD="$LAB/pr$PRN"
D="$PD/runs"
mkdir -p "$D/logs" "$D/overlays" "$D/dry" "$D/exec"
STAMP="$LAB/cc/.running-pr$PRN"
# 18 = big 3 + hot 9 + idle 6, the partitions plan/placement.py builds. Scratch topics
# only add to the model, so this is a floor, which is what wait_model_ready wants.
NPARTS=$(python3 "$LAB/plan/placement.py" topics | awk '{s+=$2} END{print s+0}')

# `|| true`: pgrep exits 1 when nothing runs, and lib.sh's errexit + pipefail would kill
# the caller silently at the first `pid=$(cc_pid)` on an idle lab.
cc_pid() { { pgrep -f 'java.*KafkaCruiseControlMain' || true; } | head -1; }

# The .out file the live JVM writes its stdout to. Its path names the owner: a cell
# of this PR writes pr<N>/runs/logs/cc-<cell>.out, anything else is someone else's.
cc_out() {
  local pid; pid=$(cc_pid)
  [ -n "$pid" ] || { echo none; return; }
  lsof -p "$pid" -a -d 1 2>/dev/null | awk 'NR>1{print $NF}' | head -1
}

# Which of THIS PR's cells is serving :9090: the cell name, "none", or "other:<path>".
# Each START gets its own .out, cc-<cell>-<YYYYmmdd-HHMMSS>.out: detach.py opens with
# O_TRUNC, so a fixed name per cell would erase the previous start's lines -- and for a
# restart-recovery PR the previous start's last lines are the evidence.
cell() {
  local out; out=$(cc_out)
  case "$out" in
    none|"") echo none ;;
    "$D/logs/cc-"*.out) basename "$out" .out | sed -E 's/^cc-//; s/-[0-9]{8}-[0-9]{6}$//' ;;
    *) echo "other:$out" ;;
  esac
}
# The .out of the CURRENT start of this PR's Cruise Control (from the stamp, which
# cc_start writes only after the process answered).
cur_out() { awk -F'\t' '$1=="log"{print $2}' "$STAMP" 2>/dev/null; }

# Refuse to capture unless :9090 is this PR's <cell>. Labels are typed by hand; the
# process is the only thing that cannot be wrong about which build answered.
assert_cell() {
  local want="$1" have; have=$(cell)
  [ "$have" = "$want" ] && return 0
  echo "  FATAL: this capture needs cell '$want' but :9090 is '$have'. Nothing was captured."
  exit 1
}

# Stop whatever Cruise Control is running. SIGTERM first, so a clean shutdown is the
# default; after 45 s (a shutdown DURING an execution deadlocks for ~30 s on every build,
# HARNESS 'PR #15') it is SIGKILLed.
cc_stop() {
  local pid i; pid=$(cc_pid)
  [ -n "$pid" ] || return 0
  kill "$pid" 2>/dev/null || true
  for i in $(seq 1 45); do kill -0 "$pid" 2>/dev/null || break; sleep 1; done
  kill -0 "$pid" 2>/dev/null && { echo "  (still alive after 45 s: SIGKILL)"; kill -9 "$pid" 2>/dev/null || true; sleep 2; }
  # The bash wrapper (kafka-cruise-control-start.sh) can outlive the JVM by a moment.
  for i in $(seq 1 15); do pgrep -f KafkaCruiseControlMain >/dev/null || break; sleep 1; done
  return 0
}

# cc_term / cc_kill9 -- signal ONLY this PR's own JVM (its stdout must be under
# pr<N>/runs/logs), never `pkill -f`, and print how long it took to exit. A graceful
# shutdown during an inter-broker execution deadlocks for ~30 s on every build
# (Executor.shutdown holds the monitor the execution thread needs), so the time is data.
cc_term() {
  local pid c; pid=$(cc_pid); c=$(cell)
  [ -n "$pid" ] || { echo "  (no Cruise Control running)"; return 0; }
  case "$c" in none|other:*) echo "  FATAL: :9090 is '$c', not this PR's; not signalling it"; exit 1 ;; esac
  local t0 i; t0=$(python3 -c 'import time; print(time.time())')
  kill -TERM "$pid"
  for i in $(seq 1 1200); do kill -0 "$pid" 2>/dev/null || break; sleep 0.1; done
  if kill -0 "$pid" 2>/dev/null; then
    echo "  SIGTERM: still alive after 120 s -- SIGKILL"; kill -9 "$pid"; sleep 1
  else
    echo "  SIGTERM -> exit in $(python3 -c "import time; print(f'{time.time()-$t0:.1f}')") s"
  fi
  for i in $(seq 1 15); do pgrep -f KafkaCruiseControlMain >/dev/null || break; sleep 1; done
}
cc_kill9() {
  local pid c; pid=$(cc_pid); c=$(cell)
  [ -n "$pid" ] || { echo "  (no Cruise Control running)"; return 0; }
  case "$c" in none|other:*) echo "  FATAL: :9090 is '$c', not this PR's; not killing it"; exit 1 ;; esac
  kill -9 "$pid"; echo "  KILL -9 pid $pid ($c) at $(date +%T)"
  local i; for i in $(seq 1 15); do pgrep -f KafkaCruiseControlMain >/dev/null || break; sleep 1; done
}

# cc_start <cell> <repo> <overlay-file> [log4j-file]
# Starts <repo> with <overlay> appended to its own config, detached, and waits for :9090.
# Extra environment (CLASSPATH, JMX_PORT, ...) is passed through from the caller.
cc_start() {
  local c="$1" repo="$2" overlay="$3" log4j="${4:-$LAB/cc/log4j2-lab.properties}"
  # experiment-all/run.sh serves its own build in place of $repo (start-cc.sh's EA_REPO/EA_REPLACES): that one must be built.
  local built="$repo"; if [ -n "${EA_REPO:-}" ] && [ "${EA_REPLACES:-}" = "$repo" ]; then built="$EA_REPO"; fi
  ensure_build "$repo"   # builds it (or the experiment-all build serving in its place) if it is not there yet
  cc_stop
  rm -f "$STAMP"
  local out; out="$D/logs/cc-$c-$(date +%Y%m%d-%H%M%S).out"
  REPO="$repo" OVERLAY="$overlay" LOG4J="$log4j" python3 "$LAB/detach.py" "$out" "$LAB/start-cc.sh"
  echo "  starting cell '$c': $(basename "$repo") @ $(git -C "$repo" rev-parse --short=8 HEAD), overlay $(basename "$overlay")"
  local i up=0
  for i in $(seq 1 "${UP_LIMIT:-120}"); do
    sleep 2
    curl -sS -m 5 -o /dev/null "$CC/state?substates=executor" 2>/dev/null && { up=1; break; }
    grep -q '^FATAL' "$out" 2>/dev/null && break
    [ -z "$(cc_pid)" ] && [ "$i" -gt 5 ] && break   # the JVM died during startup
  done
  if [ "$up" != 1 ]; then
    echo "  :9090 NEVER CAME UP -- $out"
    # EXPECT_FAIL=1: the caller wants exactly this (an invalid config must fail fast).
    [ "${EXPECT_FAIL:-0}" = 1 ] && { cc_stop; return 0; }
    tail -15 "$out" | sed 's/^/  | /'; exit 1
  fi
  printf 'cell\t%s\nrepo\t%s\nsha\t%s\noverlay\t%s\nlog\t%s\npid\t%s\nstarted\t%s\n' \
    "$c" "$repo" "$(git -C "$repo" rev-parse --short=8 HEAD)" "$overlay" "$out" "$(cc_pid)" "$(date '+%F %T')" > "$STAMP"
  echo "  :9090 answering after $((i * 2)) s; pid $(cc_pid); owner check: $(cell)"
}

# ----------------------------------------------------------------- REST
# fetch <outfile> <query> -- DRY RUNS ONLY (it re-POSTs while 202). Prints the HTTP code.
fetch() {
  local out="$1" q="$2" code id i=0 h; h=$(mktemp)
  code=$(curl -sS -X POST -D "$h" -o "$out" -w '%{http_code}' "$CC/$q")
  id=$(awk 'tolower($1)=="user-task-id:"{print $2}' "$h" | tr -d '\r')
  while [ "$code" = "202" ] && [ $i -lt 120 ]; do
    sleep 3; i=$((i + 1))
    code=$(curl -sS -X POST -H "User-Task-ID: $id" -o "$out" -w '%{http_code}' "$CC/$q")
  done
  rm -f "$h"; echo "$code"
}
# get <outfile> <query> -- GET, polled while 202. Prints the HTTP code.
get() {
  local out="$1" q="$2" code id i=0 h; h=$(mktemp)
  code=$(curl -sS -D "$h" -o "$out" -w '%{http_code}' "$CC/$q")
  id=$(awk 'tolower($1)=="user-task-id:"{print $2}' "$h" | tr -d '\r')
  while [ "$code" = "202" ] && [ $i -lt 120 ]; do
    sleep 3; i=$((i + 1))
    code=$(curl -sS -H "User-Task-ID: $id" -o "$out" -w '%{http_code}' "$CC/$q")
  done
  rm -f "$h"; echo "$code"
}
# execute_once <outfile> <query> -> "<http code> <user-task-id>". Exactly ONE POST.
execute_once() {
  local out="$1" q="$2" code id h; h=$(mktemp)
  code=$(curl -sS -X POST -D "$h" -o "$out" -w '%{http_code}' "$CC/$q")
  id=$(awk 'tolower($1)=="user-task-id:"{print $2}' "$h" | tr -d '\r')
  rm -f "$h"; echo "$code $id"
}
exec_state() {
  # `|| true` on curl: lib.sh sets pipefail, so a refused connection would fail the
  # pipeline AFTER python already printed UNREACHABLE, and a fallback echo doubled it.
  { curl -sS -m 5 "$CC/state?substates=executor&json=true" 2>/dev/null || true; } \
    | python3 -c 'import json,sys
try: print(json.load(sys.stdin)["ExecutorState"]["state"])
except Exception: print("UNREACHABLE")'
}
# wait_idle <limit s> -- prints the elapsed seconds; non-zero if it timed out.
wait_idle() {
  local limit="${1:-600}" t0 st; t0=$(date +%s)
  while :; do
    st=$(exec_state)
    [ "$st" = NO_TASK_IN_PROGRESS ] && { echo "$(( $(date +%s) - t0 ))"; return 0; }
    [ $(( $(date +%s) - t0 )) -ge "$limit" ] && { echo "$(( $(date +%s) - t0 ))"; return 1; }
    sleep 2
  done
}
warm() { wait_model_ready "$NPARTS" "${1:-900}" >/dev/null || { echo "  FATAL: model not ready"; exit 1; }; }
modelok() {
  local i
  for i in $(seq 1 30); do
    ./modelcheck.sh 2>&1 | grep -q 'model agrees' && return 0
    sleep 20
  done
  echo "  FATAL: Cruise Control's model disagrees with the cluster (./modelcheck.sh); not trusting a plan."
  ./modelcheck.sh 2>&1 | tail -6 | sed 's/^/    /'
  exit 1
}

# ----------------------------------------------------------------- logs
CCLOG="$LAB/logs/kafkacruisecontrol.log"
log_offset() { wc -c < "$CCLOG" 2>/dev/null | tr -d ' '; }
log_since() { tail -c "+$(( ${1:-1} ))" "$CCLOG" 2>/dev/null || true; }
# Strip the "[2026-10-26 12:00:00,123] " prefix but keep the time.
short() { sed -E 's/^\[[0-9-]+ ([0-9:]+),[0-9]+\] /\1 /'; }

# ----------------------------------------------------------------- kafka
inflight() {  # 0 when Kafka reports at least one partition reassignment in flight
  local out; out=$(K kafka-reassign-partitions.sh --bootstrap-server kafka1:9092 --list 2>/dev/null || true)
  [ -n "$out" ] || return 1
  case "$out" in *"No partition reassignments found"*) return 1 ;; *) return 0 ;; esac
}
reassignments() { K kafka-reassign-partitions.sh --bootstrap-server kafka1:9092 --list 2>/dev/null || true; }
throttles() { python3 "$LAB/pr25/throttles.py" "$@"; }
# Leaders and replica lists of the lab's topics (+ any scratch topic of this PR), compact.
leaders() {
  K kafka-topics.sh --bootstrap-server kafka1:9092 --describe 2>/dev/null \
    | awk '/Partition:/{for(i=1;i<=NF;i++){if($i=="Topic:")t=$(i+1);if($i=="Partition:")p=$(i+1);if($i=="Leader:")l=$(i+1);if($i=="Replicas:")r=$(i+1);if($i=="Isr:")s=$(i+1)}; if (t !~ /^__/) printf "%s-%s L=%s R=%s ISR=%s\n",t,p,l,r,s}'
}
futures() {  # any replica Kafka still reports as a future (log-dir move parked or running)
  K kafka-log-dirs.sh --bootstrap-server kafka1:9092 --describe 2>/dev/null | tail -1 \
    | python3 -c 'import json,sys
d=json.load(sys.stdin)
for b in d["brokers"]:
  for ld in b["logDirs"]:
    for p in ld["partitions"]:
      if p.get("isFuture"): print("b%s %s %s %.0fMB" % (b["broker"], ld["logDir"], p["partition"], p["size"]/1048576))' 2>/dev/null || true
}
# Partitions whose replica LIST (order included -- the first is the preferred leader)
# differs from the designed one. check_placement only compares log dirs, and a
# demote_broker reorders replicas without moving any, so it needs its own check.
order_diff() {
  python3 - <(python3 "$LAB/plan/placement.py" topics) <(K kafka-topics.sh --bootstrap-server kafka1:9092 --describe 2>/dev/null) <<'PY'
import re, sys
want = {}
for line in open(sys.argv[1]):
    t, n, _, a = line.split()
    for p, reps in enumerate(a.split(",")):
        want[f"{t}-{p}"] = reps.replace(":", ",")
bad = []
for line in open(sys.argv[2]):
    m = re.search(r"Topic: (\S+)\s+Partition: (\d+)\s+Leader: \S+\s+Replicas: (\S+)", line)
    if m and f"{m.group(1)}-{m.group(2)}" in want and want[f"{m.group(1)}-{m.group(2)}"] != m.group(3):
        bad.append(f"{m.group(1)}-{m.group(2)}=[{m.group(3)}]")
print(" ".join(bad))
PY
}
reorder_to_start() {  # zero-data reassignment of every partition whose ORDER differs from the design
  local plan; plan=$(python3 - <(python3 "$LAB/plan/placement.py" topics) <(K kafka-topics.sh --bootstrap-server kafka1:9092 --describe 2>/dev/null) <<'PY'
import json, re, sys
want = {}
for line in open(sys.argv[1]):
    t, n, _, a = line.split()
    for p, reps in enumerate(a.split(",")):
        want[(t, p)] = [int(x) for x in reps.split(":")]
parts = []
for line in open(sys.argv[2]):
    m = re.search(r"Topic: (\S+)\s+Partition: (\d+)\s+Leader: \S+\s+Replicas: (\S+)", line)
    if m and (m.group(1), int(m.group(2))) in want:
        cur = [int(x) for x in m.group(3).split(",")]
        w = want[(m.group(1), int(m.group(2)))]
        if cur != w and sorted(cur) == sorted(w):
            parts.append({"topic": m.group(1), "partition": int(m.group(2)), "replicas": w})
print(json.dumps({"version": 1, "partitions": parts}))
PY
)
  [ "$(echo "$plan" | python3 -c 'import json,sys; print(len(json.load(sys.stdin)["partitions"]))')" = 0 ] && return 0
  echo "$plan" | docker compose exec -T kafka1 bash -c 'cat > /tmp/prkit-reorder.json'
  K kafka-reassign-partitions.sh --bootstrap-server kafka1:9092 --reassignment-json-file /tmp/prkit-reorder.json --execute 2>&1 | tail -1 | sed 's/^/    /'
  local i; for i in $(seq 1 30); do inflight || break; sleep 2; done
  ./elect.sh >/dev/null 2>&1 || true
}
scratch_topics() { K kafka-topics.sh --bootstrap-server kafka1:9092 --list 2>/dev/null | grep -E "^lab-pr$PRN-" || true; }

# ----------------------------------------------------------------- the clean baseline
# What every PR starts from and must leave behind (see HARNESS 'Per-PR playgrounds of
# 2026-10-26'). Prints one line per check and returns non-zero if any fails.
# Kafka 3.7 renames a replica it finds on a returning disk or broker but no longer owns to
# <tp>.<uuid>-stray and never deletes it. Only scratch topics' strays are ours to remove.
stray_dirs() { (cd "$LAB" && ls -d b*/d*/lab-pr*-stray 2>/dev/null) || true; }
baseline_report() {
  local bad=0 x
  x=$(docker ps --filter name=cclab-kafka --format '{{.Names}}' | wc -l | tr -d ' ')
  [ "$x" = 3 ] && echo "  ok   3 brokers up" || { echo "  BAD  only $x broker containers up"; bad=1; }
  x=$(exec_state)
  case "$x" in NO_TASK_IN_PROGRESS|UNREACHABLE) echo "  ok   executor $x" ;; *) echo "  BAD  executor $x"; bad=1 ;; esac
  inflight && { echo "  BAD  reassignments in flight:"; reassignments | sed 's/^/         /'; bad=1; } || echo "  ok   no reassignments"
  x=$(throttles --json | python3 -c 'import json,sys; d=json.load(sys.stdin); print(len(d.get("brokers",{}))+len(d.get("topics",{}))+(1 if d.get("broker_default") else 0))')
  [ "$x" = 0 ] && echo "  ok   no replication throttles" || { echo "  BAD  replication throttles set:"; throttles | sed 's/^/         /'; bad=1; }
  x=$(K kafka-configs.sh --bootstrap-server kafka1:9092 --describe --entity-type brokers 2>/dev/null | grep -c 'replica.alter.log.dirs.io.max.bytes.per.second=' || true)
  [ "$x" = 0 ] && echo "  ok   no log-dir throttle" || { echo "  BAD  log-dir throttle on $x broker(s)"; bad=1; }
  [ -s "$LAB/.failed-disks" ] && { echo "  BAD  failed disks: $(cat "$LAB/.failed-disks")"; bad=1; } || echo "  ok   no failed disks"
  x=$(futures); [ -z "$x" ] && echo "  ok   no future replicas" || { echo "  BAD  future replicas:"; echo "$x" | sed 's/^/         /'; bad=1; }
  x=$(scratch_topics); [ -z "$x" ] && echo "  ok   no lab-pr$PRN-* topics" || { echo "  BAD  scratch topics: $x"; bad=1; }
  x=$(stray_dirs); [ -z "$x" ] && echo "  ok   no lab-pr*-stray dirs" || { echo "  BAD  stray dirs: $x"; bad=1; }
  check_placement && echo "  ok   placement = designed START" || { echo "  BAD  placement differs from START (python3 plan/placement.py verify reassign/logdirs.json)"; bad=1; }
  x=$(order_diff); [ -z "$x" ] && echo "  ok   replica order = designed" || { echo "  BAD  replica order differs: $x"; bad=1; }
  x=$(leaders | awk '{split($2,l,"=");split($3,r,"=");split(r[2],a,","); if (l[2]!=a[1]) n++} END{print n+0}')
  [ "$x" = 0 ] && echo "  ok   preferred leaders" || { echo "  BAD  $x partition(s) not led by their preferred replica"; bad=1; }
  return $bad
}

# Put the lab back to the clean baseline. Each step only runs if its check says so,
# because the full START restore (topics.sh) restarts brokers when Kafka 3.7.2 leaves
# log-dir moves pending, and clear_retention_stall always restarts them.
reset_lab() {
  hr; echo "reset: back to the clean START baseline"
  local st; st=$(exec_state)
  if [ "$st" != NO_TASK_IN_PROGRESS ] && [ "$st" != UNREACHABLE ]; then
    echo "  executor is $st: stopping it"
    curl -sS -X POST -o /dev/null "$CC/stop_proposal_execution?stop_external_agent=true" || true
    wait_idle 300 >/dev/null || echo "  WARNING: executor still $(exec_state)"
  fi
  if inflight; then
    echo "  waiting up to 5 min for Kafka's in-flight reassignments to finish:"; reassignments | sed 's/^/    /'
    local i; for i in $(seq 1 60); do inflight || break; sleep 5; done
    inflight && echo "  WARNING: still in flight -- a 0 throttle? cleaning throttles unblocks it"
  fi
  throttles default off >/dev/null 2>&1 || true
  throttles clean | sed 's/^/  /'
  if K kafka-configs.sh --bootstrap-server kafka1:9092 --describe --entity-type brokers 2>/dev/null | grep -q 'replica.alter.log.dirs.io.max.bytes.per.second='; then
    ./throttle.sh 4 | tail -2 | sed 's/^/  /'
  fi
  [ -s "$LAB/.failed-disks" ] && ./faildisk.sh restore | tail -3 | sed 's/^/  /'
  local t; for t in $(scratch_topics); do
    echo "  deleting scratch topic $t"; K kafka-topics.sh --bootstrap-server kafka1:9092 --delete --topic "$t" >/dev/null 2>&1 || true
  done
  local sd; for sd in $(stray_dirs); do echo "  removing $sd"; rm -rf "${LAB:?}/$sd"; done
  # Order-only difference (a demotion reorders replicas, moves no data): put the designed order
  # back with ONE zero-data reassignment and re-elect -- no topics.sh, no broker restart.
  if check_placement && [ -z "$(futures)" ] && [ -n "$(order_diff)" ]; then
    echo "  only the replica ORDER differs: reorder-only reassignment, then elect"
    reorder_to_start
  fi
  if ! check_placement || [ -n "$(futures)" ] || [ -n "$(order_diff)" ]; then
    echo "  placement differs from START: ./topics.sh --no-prefill"
    ./topics.sh --no-prefill 2>&1 | grep -E 'placement OK|leadership OK|FATAL|MISMATCH|restart' | sed 's/^/    /'
    clear_retention_stall 2.0 | sed 's/^/    /'
  fi
  ./elect.sh >/dev/null 2>&1 || true
  hr; echo "  baseline now:"; baseline_report || true
}
