#!/usr/bin/env bash
# PR #13 "Adjust replication throttle dynamically based on broker network headroom"
# -- the scenarios, numbered.
#   https://github.com/imans777/cruise-control/pull/13
#
#   ./pr13/run.sh        list them
#   ./pr13/run.sh 1      run one
#   ./pr13/run.sh reset  clear every throttle, drop the `solo` topic, restore START
#
# The PR adds config keys only and acts from the ConcurrencyAdjuster thread while a
# THROTTLED inter-broker phase is running, so every scenario here is a real
# dryrun=false inter-broker rebalance started with replication_throttle, followed
# by ./pr13/watch.py. Which variant serves :9090 decides what a scenario means:
#   ./pr13/cc.sh on | off | lowcap
. "$(dirname "$0")/../lib.sh"
export PR=13
D="$LAB/pr13/runs"
mkdir -p "$D"/{dry,exec,logs}

# A request's excluded_topics REPLACES topics.excluded.from.partition.movement
# (GoalOptimizer#_defaultExcludedTopics is only the fallback), so the internal
# topics must be named here too -- without `__.*` scenario 5's plan moved a
# __CruiseControlMetrics replica.
EXCL="__.%2A%7Cbig%7Cidle%7Csolo%7Cburst%7Clagt%7Clab-pr.%2A"   # lab-pr.*: other PRs' scratch topics (lab-pr37-x/z gave a plan of empty moves)
GOALS="goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=$EXCL"

variant() { awk -F'\t' '$1=="variant"{print $2}' "$LAB/pr13/.running-variant" 2>/dev/null || echo none; }

# The stamp says what THIS cell started; the process says what is serving :9090.
# The lab is shared and every cc.sh pkills any session's CC (HARNESS.md).
need_variant() {  # need_variant <on|off|lowcap>
  local want="$1" have pid out
  have=$(variant)
  pid=$(pgrep -f 'java.*KafkaCruiseControlMain' | head -1)
  out=$(lsof -p "${pid:-0}" -a -d 1 2>/dev/null | awk 'NR>1{print $NF}')
  # 'diag' is the 'on' config on an instrumented build (logging only), and 'fix' is
  # 'diag' plus the lab-only HolderUtils fix -- both run every scenario that needs
  # 'on', and run_exec tags their artifacts with the variant so nothing is overwritten.
  if [ "$want" = on ] && { [ "$out" = "$LAB/pr13/runs/logs/cc-diag.out" ] || [ "$out" = "$LAB/pr13/runs/logs/cc-fix.out" ] \
                           || [ "$out" = "$LAB/pr13/runs/logs/cc-v2.out" ]; }; then return 0; fi
  if [ "$out" != "$LAB/pr13/runs/logs/cc-$want.out" ]; then
    echo "FATAL: :9090 is not PR #13's '$want' variant (stamp '$have', live stdout '${out:-none}')."
    echo "       Run: ./pr13/cc.sh $want"; exit 1
  fi
}

need_any_variant() {  # need_any_variant <variant>... -- the live CC must be one of them
  local pid out v
  pid=$(pgrep -f 'java.*KafkaCruiseControlMain' | head -1)
  out=$(lsof -p "${pid:-0}" -a -d 1 2>/dev/null | awk 'NR>1{print $NF}')
  for v in "$@"; do
    [ "$out" = "$LAB/pr13/runs/logs/cc-$v.out" ] && return 0
  done
  echo "FATAL: :9090 is not one of PR #13's variants '$*' (live stdout '${out:-none}')."
  echo "       Run: ./pr13/cc.sh $1"; exit 1
}

fetch() {  # fetch <outfile> <query> -- DRY RUNS ONLY; poll while 202, stop at 200
  local out="$1" q="$2" code id i=0
  code=$(curl -sS -X POST -D /tmp/pr13.h -o "$out" -w '%{http_code}' "$CC/$q")
  id=$(awk 'tolower($1)=="user-task-id:"{print $2}' /tmp/pr13.h | tr -d '\r')
  while [ "$code" = "202" ] && [ $i -lt 100 ]; do
    sleep 3; i=$((i + 1))
    code=$(curl -sS -X POST -H "User-Task-ID: $id" -o "$out" -w '%{http_code}' "$CC/$q")
  done
  echo "$code"
}

# POST an execution EXACTLY ONCE: re-POSTing the same URL after the task finishes
# starts a SECOND execution (measured; HARNESS.md).
execute_once() {  # execute_once <outfile> <query> -> "<status> <task-id>"
  local out="$1" q="$2" code id
  code=$(curl -sS -X POST -D /tmp/pr13e.h -o "$out" -w '%{http_code}' "$CC/$q")
  id=$(awk 'tolower($1)=="user-task-id:"{print $2}' /tmp/pr13e.h | tr -d '\r')
  echo "$code $id"
}

exec_state() {
  curl -sS -m 5 "$CC/state?substates=executor&json=true" 2>/dev/null \
    | python3 -c 'import json,sys
try: print(json.load(sys.stdin)["ExecutorState"]["state"])
except Exception: print("UNREACHABLE")' 2>/dev/null || echo UNREACHABLE
}

wait_idle() {  # wait_idle <limit s>
  local limit="${1:-300}" i
  for i in $(seq 1 "$limit"); do
    [ "$(exec_state)" = NO_TASK_IN_PROGRESS ] && return 0
    sleep 1
  done
  return 1
}

log_offset() { wc -c < "$LAB/logs/kafkacruisecontrol.log" 2>/dev/null | tr -d ' '; }
log_since() { tail -c "+$(( ${1:-1} ))" "$LAB/logs/kafkacruisecontrol.log" 2>/dev/null || true; }

reassignments() { K kafka-reassign-partitions.sh --bootstrap-server kafka1:9092 --list 2>/dev/null | sed 's/^/    /'; }

# A stopped inter-broker execution can leave its throttles behind (PR #30's subject),
# and a stalled reassignment can outlive the executor. Neither is this PR's finding,
# so put both straight back after any scenario that stops an execution.
after_stop_cleanup() {
  hr; echo "  after the stop -- reassignments still on the cluster:"; reassignments
  echo "  throttles left behind:"; ./pr25/throttles.py | sed 's/^/    /'
  ./pr25/throttles.py clean >/dev/null 2>&1 || true
  echo "  (cleaned)"
}

ensure_displaced() {  # ensure_displaced [min-moves]
  # `stacked` is replica-count symmetric, so without a displacement
  # ReplicaDistributionGoal answers NO-ACTION. big, idle and solo are excluded so
  # the only legal moves are ~65 MB `hot` replicas that each take ~500 KB/s of
  # produce -- the partitions whose write rate decides whether a throttle stalls.
  local want="${1:-2}" moves i
  wait_model_ready >/dev/null || true
  fetch "$D/dry/probe.txt" "rebalance?dryrun=true&$GOALS" >/dev/null
  moves=$(sed -n 's/^Optimization has \([0-9]*\) inter-broker replica.*/\1/p' "$D/dry/probe.txt" | sed -n '1,1p')
  if [ "${moves:-0}" -ge "$want" ] 2>/dev/null; then
    echo "  inter-broker plan available: $moves move(s)"; return 0
  fi
  echo "  only ${moves:-0} move(s) planned, want >= $want; displacing (pr29/displace.py hot:3 idle:2)"
  python3 "$LAB/pr29/displace.py" hot:3 idle:2 2>&1 | tail -3 | sed 's/^/    /' || exit 1
  for i in $(seq 1 20); do
    sleep 15
    fetch "$D/dry/probe.txt" "rebalance?dryrun=true&$GOALS" >/dev/null
    moves=$(sed -n 's/^Optimization has \([0-9]*\) inter-broker replica.*/\1/p' "$D/dry/probe.txt" | sed -n '1,1p')
    [ "${moves:-0}" -ge "$want" ] 2>/dev/null && { echo "  plan available after $((i*15))s: $moves move(s)"; return 0; }
  done
  echo "FATAL: the model never offered an inter-broker move (see HARNESS.md on the band)"; exit 1
}

# run_exec <tag> <throttle bytes|""> <watch args...>
run_exec() {
  local tag="$1-$(variant)" thr="$2"; shift 2
  local q="rebalance?dryrun=false&$GOALS&concurrent_partition_movements_per_broker=1${thr:+&replication_throttle=$thr}"
  echo "  throttles before (must be empty):"; ./pr25/throttles.py | sed 's/^/    /'
  echo "  request: $q"
  python3 -u "$LAB/pr13/watch.py" --label "$tag" "$@" > "$D/exec/$tag-timeline.txt" 2>&1 &
  local watcher=$!
  sleep 1
  local res; res=$(execute_once "$D/exec/$tag.body" "$q")
  echo "  POSTed once: HTTP ${res%% *}  user-task-id ${res##* }"
  sed -n 's/^\(Optimization has .*\)/  plan: \1/p' "$D/exec/$tag.body" | sed -n '1,1p'
  local rc=0; wait $watcher || rc=$?
  sed 's/^/  /' "$D/exec/$tag-timeline.txt"
  [ "$rc" = 2 ] && echo "  (watcher timed out with the execution still running)"
  echo "  saved: $D/exec/$tag-{timeline.txt,body}"
  return 0
}

s1() { # ---------------------------------------------------------------------
  need_variant on
  hr; echo "[$(variant)] 1  a STALLED move, started at 500 KB/s -- does the adjuster rescue it?"
  cat <<'TXT'
  The PR's headline claim. A `hot` partition takes ~500 KB/s of produce and sits at
  retention.bytes, so a replication throttle of 500 KB/s cannot finish its move:
  the new replica is truncated every time retention deletes a segment past it
  (HARNESS.md measured the floor at ~6 x W for C=1, i.e. ~3 MB/s here).
  The PR says the adjuster raises the throttle "at once" to (1 + 0.2) x W of the
  partitions being moved and the stall "clears without manual action at the next
  metric-based adjustment". Watch the rates per broker, the adjuster's lines, and
  the new replica's size on the host.
TXT
  ensure_displaced
  run_exec s1-stall-500k 512000 --timeout 900 --stop-after "${STOP_AFTER:-840}"
  after_stop_cleanup
}

s2() { # ---------------------------------------------------------------------
  need_variant on
  hr; echo "[$(variant)] 2  the same stall, started at 1 MB/s (the adjuster's own minimum)"
  cat <<'TXT'
  Same move, one parameter different: 1 MB/s is still below the floor (~3 MB/s),
  but ABOVE the PR's "needed throttle" (1.2 x 500 KB/s = 600 KB/s). So the "raise
  at once to the need" branch cannot fire and the ordinary additive increase
  (+10 MB/s per metric check) is what runs. Compare when the stall clears with 1.
TXT
  ensure_displaced
  run_exec s2-stall-1m 1048576 --timeout 900 --stop-after "${STOP_AFTER:-840}"
  after_stop_cleanup
}

s3() { # ---------------------------------------------------------------------
  need_variant off
  hr; echo "[$(variant)] 3  control: the 500 KB/s stall with the adjuster OFF"
  cat <<'TXT'
  What scenarios 1 and 2 are measured against: the same build and overlay with
  concurrency.adjuster.replication.throttle.enabled=false. The move is expected to
  stall indefinitely -- the executor has no timeout on an inter-broker replica
  movement -- so the watcher stops the execution at 300 s.
TXT
  ensure_displaced
  run_exec s3-control-off 512000 --timeout 400 --stop-after 300
  after_stop_cleanup
}

s4() { # ---------------------------------------------------------------------
  need_any_variant v2 v2lowcap
  hr; echo "[$(variant)] 4  an execution WITHOUT replication_throttle starts each broker at its network headroom"
  cat <<'TXT'
  With the adjuster enabled, an execution started with neither replication_throttle nor
  default.replication.throttle starts each broker at its headroom (0.8 x capacity -
  traffic the throttle does not limit, bounded by min/max) and is adjusted from there.
  Expected on v2 (100000/200000 KB/s declared): ~75 MB/s follower, ~150 MB/s leader per
  broker; on v2lowcap (12000 KB/s): a few MB/s. The INFO line "No replication throttle
  was requested" gives the starting rates; the watcher shows them on the brokers.
TXT
  ensure_displaced
  local loff; loff=$(log_offset)
  run_exec s4-nothrottle "" --timeout 900 --stop-after "${STOP_AFTER:-600}"
  hr; echo "  what the executor and the adjuster logged:"
  log_since "$loff" | grep -E 'No replication throttle was requested|Concurrency adjuster changed' \
    | sed -E 's/^\[([^]]*)\] [A-Z]+ /    \1  /; s/ \(com\.linkedin[^)]*\)$//' | sed -n '1,20p'
  after_stop_cleanup
}

extra_topic() {  # extra_topic create|delete <name> [replica-assignment] [min.insync.replicas]
  local op="$1" name="$2" assignment="${3:-}" minisr="${4:-1}"
  if [ "$op" = create ]; then
    K kafka-topics.sh --bootstrap-server kafka1:9092 --create --if-not-exists --topic "$name" \
      --replica-assignment "$assignment" --config retention.bytes=67108864 --config segment.bytes=8388608 \
      --config min.insync.replicas="$minisr" 2>&1 | sed 's/^/    /'
  else
    K kafka-topics.sh --bootstrap-server kafka1:9092 --delete --topic "$name" --if-exists 2>&1 | sed 's/^/    /'
  fi
}

produce() {  # produce <topic> <records/s of 10 KB> <seconds> -- runs in the foreground
  local topic="$1" rate="$2" secs="$3"
  docker compose exec -T kafka1 /opt/kafka/bin/kafka-producer-perf-test.sh --topic "$topic" \
    --num-records $(( rate * secs )) --record-size 10240 --throughput "$rate" \
    --producer-props bootstrap.servers=kafka1:9092 acks=1 linger.ms=5 2>&1 | tail -1
}

adjuster_timeline() {  # adjuster_timeline <log offset> -- changes, brake reasons and fallbacks, with times
  log_since "$1" | grep -E 'Concurrency adjuster changed|was over the acceptable limit|Replication throttle adjustment uses the last valid|Skip replication throttle adjustment|No replication throttle was requested' \
    | sed -E 's/^\[2026-[0-9-]+ ([0-9:]+),[0-9]+\] [A-Z]+ /    \1  /; s/ \(com\.linkedin[^)]*\)$//; s/based on network headroom and the throttle needed by the write rate of moving partitions/based on headroom+need/'
}

s7() { # ---------------------------------------------------------------------
  need_variant v2lowcap
  hr; echo "[$(variant)] 7  client traffic RISES mid-execution -- the throttle must drop at once (the network wins)"
  cat <<'TXT'
  Every broker is declared at 12000 KB/s, so the headroom is a few MB/s. A throttled
  rebalance starts at 1 MB/s and the adjuster raises it to the headroom. Then a burst
  producer adds ~4 MB/s of real client traffic (acks=1, RF=2, no consumers) for a while:
  the throttles must come DOWN within one adjuster run (12 s here, 72 s by default) of
  the metrics showing it -- not one metric-based check later -- and go back UP at the
  metric-based checks after the burst ends.
TXT
  ensure_displaced
  echo "  creating 'burst' (3 partitions, RF=2, one leader per broker):"
  extra_topic create burst 1:2,2:3,3:1
  local loff; loff=$(log_offset)
  (
    sleep "${BURST_AT:-150}"
    echo "burst START $(date +%H:%M:%S)"
    produce burst 400 "${BURST_SECS:-180}"
    echo "burst END   $(date +%H:%M:%S)"
  ) > "$D/exec/s7-burst.log" 2>&1 &
  local burster=$!
  run_exec s7-network-wins 1048576 --timeout 1200 --stop-after "${STOP_AFTER:-720}"
  wait $burster 2>/dev/null || true
  hr; echo "  the burst:"; sed 's/^/    /' "$D/exec/s7-burst.log"
  echo "  the adjuster, in time order:"
  adjuster_timeline "$loff"
  echo "  non-throttled traffic of broker 1 as the adjuster saw it (KB/s in/out), every ~30 s:"
  log_since "$loff" | grep 'Replication throttle adjustment for broker 1 (' \
    | sed -E 's/^\[2026-[0-9-]+ ([0-9:]+),[0-9]+\].*\((metric-based check|decrease only)\).*non-throttled traffic in\/out ([0-9.]+)\/([0-9.]+) KB.*leader throttle ([0-9]+) -> ([0-9]+), follower throttle ([0-9]+) -> ([0-9]+).*/    \1  \2  in \3  out \4  L \5->\6  F \7->\8/' \
    | awk 'NR % 3 == 1' | cut -c1-140
  after_stop_cleanup
  echo "  deleting 'burst':"; extra_topic delete burst
}

s8() { # ---------------------------------------------------------------------
  need_variant v2limit
  hr; echo "[$(variant)] 8  a broker over a concurrency adjuster limit -- the stress brake"
  cat <<'TXT'
  The produce-local-time limit is at its 10 ms minimum and this cluster's
  BROKER_PRODUCE_LOCAL_TIME_MS_999TH peaks at 61-99 ms, i.e. real broker metrics are
  over the limit. Both throttles of such a broker must be halved at each metric-based
  check (not at every run), down to the 1 MB/s minimum, and the over-limit values logged.
TXT
  ensure_displaced
  local loff; loff=$(log_offset)
  run_exec s8-limit 6291456 --timeout 900 --stop-after "${STOP_AFTER:-360}"
  hr; echo "  the adjuster, in time order:"
  adjuster_timeline "$loff" | sed -n '1,40p'
  after_stop_cleanup
}

s9() { # ---------------------------------------------------------------------
  need_any_variant v2 v2lowcap
  hr; echo "[$(variant)] 9  a follower that really falls behind -- the MinISR brake"
  cat <<'TXT'
  'lagt' (3 partitions, RF=2, all led by broker 2 and followed by broker 3, default
  min.insync.replicas=1) takes ~7.8 MB/s of produce. During a throttled rebalance at
  6 MB/s, broker 3's CPU is cut to 0.05 core: its followers fall behind (measured: out of
  the ISR ~35 s later, while broker 3 stays registered), Kafka shrinks
  their ISR to the leader alone -- AtMinISR with an out-of-sync replica that is still
  online -- and the brake must halve the throttles of the brokers hosting such
  partitions, at every adjuster run. When broker 3 gets its CPU back and its followers
  rejoin the ISR, the brake must stop. The ISR of 'lagt' is sampled alongside.
TXT
  # 'lagt' first: its replicas count for ReplicaDistributionGoal, so the plan must be taken with it in place (the first run created
  # it after the probe and the execution then had 0 moves).
  echo "  creating 'lagt':"
  # experiment-all/minisr: LAGT_MINISR=2 makes it UnderMinISR; LAGT_ASSIGN=2:3:1,2:3:1,2:3:1 (RF 3) with it AtMinISR again
  extra_topic create lagt "${LAGT_ASSIGN:-2:3,2:3,2:3}" "${LAGT_MINISR:-1}"
  ensure_displaced
  produce lagt 800 "${LAG_SECS:-600}" > "$D/exec/s9-produce.log" 2>&1 &
  local producer=$!
  local loff; loff=$(log_offset)
  (
    for i in $(seq 1 90); do
      printf '%s  ' "$(date +%H:%M:%S)"
      K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic lagt 2>/dev/null \
        | awk '/Partition:/ {for (i=1;i<=NF;i++) if ($i=="Isr:") printf "p%s isr %s  ", $4, $(i+1)} END {print ""}'
      sleep 8
    done
  ) > "$D/exec/s9-isr.log" 2>&1 &
  local sampler=$!
  # PRESTARVE=1 (2026-11-08, experiment-all/minisr): on the lighter lab (0.6 cpu brokers) the moves are done before broker 3's
  # followers drop out (~50 s after the cut). So cut first, and POST once lagt's ISR has shrunk: the brake then holds every
  # movement to or from broker 3 from its first check. Give STARVE_SECS room for that (e.g. 240).
  [ -n "${PRESTARVE:-}" ] && STARVE_AT=0
  (
    sleep "${STARVE_AT:-90}"
    echo "starve START $(date +%H:%M:%S)"; docker update --cpus "${STARVE_CPUS:-0.05}" cclab-kafka3 >/dev/null
    sleep "${STARVE_SECS:-180}"
    docker update --cpus "${KAFKA_CPUS:-0.6}" cclab-kafka3 >/dev/null; echo "starve END   $(date +%H:%M:%S)"
  ) > "$D/exec/s9-starve.log" 2>&1 &
  local starver=$!
  if [ -n "${PRESTARVE:-}" ] && [ -n "${PRESTARVE_WAIT:-}" ]; then
    # At RF == min ISR the ISR flaps (a shrink below min ISR freezes the high watermark, so the slow follower rejoins within a
    # second): polling for it can miss it for minutes. Wait a fixed time instead.
    echo "  broker 3 cut to ${STARVE_CPUS:-0.05} core; POSTing in ${PRESTARVE_WAIT}s"; sleep "$PRESTARVE_WAIT"
  elif [ -n "${PRESTARVE:-}" ]; then
    echo -n "  broker 3 cut to ${STARVE_CPUS:-0.05} core; waiting for it to drop out of lagt's ISR "
    for i in $(seq 1 36); do
      K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic lagt 2>/dev/null \
        | awk '/Partition:/ {for (k=1;k<=NF;k++) if ($k=="Isr:") print $(k+1)}' | grep -qv 3 && { echo " after $((i*5))s"; break; }
      printf .; sleep 5
    done
  fi
  run_exec s9-minisr 6291456 --timeout 1200 --stop-after "${STOP_AFTER:-540}"
  wait $starver 2>/dev/null || true
  docker update --cpus "${KAFKA_CPUS:-0.6}" cclab-kafka3 >/dev/null
  kill $sampler 2>/dev/null || true
  hr; echo "  broker 3 CPU:"; sed 's/^/    /' "$D/exec/s9-starve.log"
  echo "  ISR of 'lagt' over time:"; sed 's/^/    /' "$D/exec/s9-isr.log" | awk 'NR % 2 == 1' | sed -n '1,40p'
  echo "  the adjuster, in time order:"
  adjuster_timeline "$loff" | sed -n '1,50p'
  kill $producer 2>/dev/null || true
  docker compose exec -T kafka1 pkill -f ProducerPerformance >/dev/null 2>&1 || true
  after_stop_cleanup
  echo "  deleting 'lagt':"; extra_topic delete lagt
}

s10() { # --------------------------------------------------------------------
  need_variant v2slowwin
  hr; echo "[$(variant)] 10  production-like metric windows -- a check landing in an empty window"
  cat <<'TXT'
  30 s samples into 60 s windows: for part of every window the current window has no
  sample yet. Before the fallback, the adjuster skipped such a check entirely; now it
  must use the broker's last valid metrics (from within one window) and decide. The
  stalled move at 500 KB/s must be rescued at the first metric-based check, and the log
  must show the fallback being used.
TXT
  ensure_displaced
  local loff; loff=$(log_offset)
  run_exec s10-slowwin 512000 --timeout 900 --stop-after "${STOP_AFTER:-420}"
  hr; echo "  the adjuster, in time order:"
  adjuster_timeline "$loff" | sed -n '1,40p'
  echo "  counts: fallback used $(log_since "$loff" | grep -c 'uses the last valid metrics' || true), skipped for missing metrics $(log_since "$loff" | grep -c 'Skip replication throttle adjustment' || true)"
  echo "  executor outcome:"; log_since "$loff" | grep -E 'Execution (succeeded|failed)|Executor got exception' | sed -E 's/^\[2026-[0-9-]+ ([0-9:]+),[0-9]+\] [A-Z]+ /    \1  /' | cut -c1-200 || true
  after_stop_cleanup
}

s11() { # --------------------------------------------------------------------
  need_variant v2
  hr; echo "[$(variant)] 11  a broker misses sampling rounds -- the last-valid-metrics fallback"
  cat <<'TXT'
  Cruise Control rolls to a new metric window only when a sample for it arrives, and all
  brokers' samples come in one batch, so a broker's current window is empty only when THAT
  broker missed the sampling round. Here broker 3 is paused for 7 s (below its 9 s session
  timeout, so it stays registered) three times during a stalled-move execution: the
  adjuster must use broker 3's last valid metrics instead of skipping it, and keep
  adjusting the other brokers.
TXT
  ensure_displaced
  local loff; loff=$(log_offset)
  (
    for at in 50 80 110 140; do
      sleep 30
      echo "pause   $(date +%H:%M:%S)"; docker pause cclab-kafka3 >/dev/null
      sleep 7
      docker unpause cclab-kafka3 >/dev/null; echo "unpause $(date +%H:%M:%S)"
    done
  ) > "$D/exec/s11-pause.log" 2>&1 &
  local pauser=$!
  run_exec s11-missing 512000 --timeout 900 --stop-after "${STOP_AFTER:-300}"
  wait $pauser 2>/dev/null || true
  docker unpause cclab-kafka3 >/dev/null 2>&1 || true
  docker start cclab-kafka3 >/dev/null 2>&1 || true
  hr; echo "  broker 3 pauses:"; sed 's/^/    /' "$D/exec/s11-pause.log"
  echo "  the adjuster, in time order:"
  adjuster_timeline "$loff" | sed -n '1,40p'
  echo "  counts: fallback used $(log_since "$loff" | grep -c 'uses the last valid metrics' || true), skipped for missing metrics $(log_since "$loff" | grep -c 'Skip replication throttle adjustment' || true)"
  echo "  executor outcome:"; log_since "$loff" | grep -E 'Execution (succeeded|failed)|Executor got exception' | sed -E 's/^\[2026-[0-9-]+ ([0-9:]+),[0-9]+\] [A-Z]+ /    \1  /' | cut -c1-200 || true
  after_stop_cleanup
}

s12() { # --------------------------------------------------------------------
  need_variant v2
  hr; echo "[$(variant)] 12  a broker DIES during the execution -- the adjuster must keep working for the others"
  cat <<'TXT'
  Broker 3 is stopped 60 s into a stalled-move execution and started again 90 s later.
  While it is gone: its metrics stop (the adjuster uses its last valid metrics for up to
  one window, then skips it), its configs cannot be described or altered (the batched
  update must skip it with a warning instead of failing the whole batch), and its
  replicas are offline (the MinISR brake must ignore those partitions). Brokers 1 and 2
  must keep being adjusted throughout, and nothing may be left behind at the end.
TXT
  ensure_displaced
  local loff; loff=$(log_offset)
  (
    sleep "${DOWN_AT:-60}"
    echo "stop  $(date +%H:%M:%S)"; docker stop cclab-kafka3 >/dev/null
    sleep "${DOWN_SECS:-90}"
    docker start cclab-kafka3 >/dev/null; echo "start $(date +%H:%M:%S)"
  ) > "$D/exec/s12-down.log" 2>&1 &
  local downer=$!
  run_exec s12-broker-down 512000 --timeout 900 --stop-after "${STOP_AFTER:-420}"
  wait $downer 2>/dev/null || true
  docker start cclab-kafka3 >/dev/null 2>&1 || true
  wait_for_brokers >/dev/null || true
  hr; echo "  broker 3:"; sed 's/^/    /' "$D/exec/s12-down.log"
  echo "  the adjuster, in time order:"
  adjuster_timeline "$loff" | sed -n '1,40p'
  echo "  batch warnings and adjuster exceptions:"
  # `|| true`: grep finding nothing is the GOOD outcome here, and under errexit it aborted the first run before its cleanup.
  { log_since "$loff" | grep -E 'Skip updating the replication throttle|Failed to update the replication throttle|Received exception when trying to adjust' \
    | sed -E 's/^\[2026-[0-9-]+ ([0-9:]+),[0-9]+\] [A-Z]+ /    \1  /; s/ \(com\.linkedin[^)]*\)$//' | sed -n '1,10p'; } || echo "    (none)"
  echo "  counts: fallback used $(log_since "$loff" | grep -c 'uses the last valid metrics' || true), skipped for missing metrics $(log_since "$loff" | grep -c 'Skip replication throttle adjustment' || true)"
  echo "  executor outcome:"; log_since "$loff" | grep -E 'Execution (succeeded|failed)|Executor got exception' | sed -E 's/^\[2026-[0-9-]+ ([0-9:]+),[0-9]+\] [A-Z]+ /    \1  /' | cut -c1-200 || true
  after_stop_cleanup
}

s13() { # --------------------------------------------------------------------
  need_variant v2limit
  hr; echo "[$(variant)] 13  a stalled move while the stress brake is tripped -- the floor and the escalation"
  cat <<'TXT'
  Every broker is over the (10 ms) produce-time limit at every check, and the move starts
  at 500 KB/s, which stalls a `hot` partition (~500 KB/s of writes). Expected:
   - the first check over the limit does not halve (debounce); the second does, but never
     below the throttle the in-flight move needs;
   - the throttles the move goes through are raised to its need (2 x write rate) at once;
   - 2 x write rate is not enough here, so after two runs without progress its need doubles
     ("made no progress ... raised from ... to ..."), until the move completes.
  Before these changes the brake took every broker to 1 MB/s and the move stalled forever.
TXT
  ensure_displaced
  local loff; loff=$(log_offset)
  run_exec s13-floor-escalation 512000 --timeout 1200 --stop-after "${STOP_AFTER:-720}"
  hr; echo "  the adjuster, in time order:"
  { adjuster_timeline "$loff"; log_since "$loff" | grep -E 'made no progress|need a (leader|follower) replication throttle' \
      | sed -E 's/^\[2026-[0-9-]+ ([0-9:]+),[0-9]+\] [A-Z]+ /    \1  /; s/ \(com\.linkedin[^)]*\)$//'; } | sort | sed -n '1,60p' || true
  echo "  escalations: $(log_since "$loff" | grep -c 'made no progress' || true)"
  after_stop_cleanup
}

s14() { # --------------------------------------------------------------------
  need_variant v2hetero
  hr; echo "[$(variant)] 14  a mixed-NIC cluster -- the step scales with each broker's capacity"
  cat <<'TXT'
  Brokers 1 and 2 are declared at 10 Gbps (1250000 KB/s), broker 3 at 1 Gbps (125000 KB/s).
  At each metric-based check, a direction with moves in flight rises by 5% of that broker's
  capacity (~61 MB/s on 10 Gbps) or the configured 10 MB/s, whichever is larger (10 MB/s on
  1 Gbps), towards its own headroom (~973 MB/s vs ~95 MB/s).
TXT
  ensure_displaced
  local loff; loff=$(log_offset)
  run_exec s14-hetero 6291456 --timeout 1200 --stop-after "${STOP_AFTER:-480}"
  hr; echo "  the adjuster, in time order:"
  adjuster_timeline "$loff" | sed -n '1,40p'
  after_stop_cleanup
}

solo_topic() {  # solo_topic create|delete
  if [ "$1" = create ]; then
    K kafka-topics.sh --bootstrap-server kafka1:9092 --create --if-not-exists --topic solo \
      --replica-assignment 1,2,3 --config retention.bytes=1048576 2>&1 | sed 's/^/    /'
    # One record per partition: a topic that never saw a byte is invisible to the
    # monitor (HARNESS.md); not needed for the MinISR check, but keeps it ordinary.
    printf 'a\nb\nc\n' | docker compose exec -T kafka1 /opt/kafka/bin/kafka-console-producer.sh \
      --bootstrap-server kafka1:9092 --topic solo >/dev/null 2>&1 || true
    K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic solo 2>/dev/null | sed -n '2,4p' | sed 's/^/    /'
  else
    K kafka-topics.sh --bootstrap-server kafka1:9092 --delete --topic solo --if-exists 2>&1 | sed 's/^/    /'
  fi
}

s5() { # ---------------------------------------------------------------------
  need_variant on
  hr; echo "[$(variant)] 5  an RF=1 topic on the cluster -- the MinISR brake, which is ON by default"
  cat <<'TXT'
  An RF=1 partition with the default min.insync.replicas=1 has ISR == minISR, i.e.
  it is "AtMinISR" by definition (Kafka's own AtMinIsrPartitionCount counts it),
  and it has no offline replica. The PR's MinISR brake, on by default with the
  adjuster, halves both throttles of every broker hosting such a partition at EVERY
  adjuster run (here every 12 s; by default every 72 s) down to the 1 MB/s minimum,
  and only a metric check can raise them again.
  So: create `solo`, RF=1, one partition on each broker, and run an ordinary
  throttled rebalance at 6 MB/s -- a rate this cluster moves `hot` replicas at
  without trouble (PR #17's runs) -- and see where the throttle ends up.
TXT
  echo "  creating the RF=1 topic 'solo' (one partition per broker, min.insync.replicas default 1):"
  solo_topic create
  ensure_displaced
  run_exec s5-rf1-brake 6291456 --timeout 900 --stop-after "${STOP_AFTER:-600}"
  after_stop_cleanup
  echo "  deleting 'solo':"; solo_topic delete
}

s6() { # ---------------------------------------------------------------------
  need_variant on
  hr; echo "[$(variant)] 6  turn the adjuster OFF mid-execution -- do the throttles freeze at their last values?"
  cat <<'TXT'
  The question from the PR #13 thread: an operator sees bad behaviour and wants the
  adjuster off, with each broker's throttle left where it is. With the fix, that is
  POST admin?replication_throttle_adjustment=false. Sequence: a stalled move at
  500 KB/s; as soon as the adjuster logs its first change, turn it off; then watch:
  no further "changed the replication throttle" line may appear, and every later
  round of the SAME execution must re-apply the frozen per-broker rates (brokers the
  adjuster never touched keep the execution's own 500 KB/s). The adjuster is turned
  back on at the end, since the switch is global and outlives the execution.
TXT
  ensure_displaced
  local loff; loff=$(log_offset)
  python3 -u "$LAB/pr13/watch.py" --label s6-disable --timeout 600 --stop-after "${STOP_AFTER:-420}" \
    > "$D/exec/s6-disable-$(variant)-timeline.txt" 2>&1 &
  local watcher=$!
  sleep 1
  local res; res=$(execute_once "$D/exec/s6-disable.body" "rebalance?dryrun=false&$GOALS&concurrent_partition_movements_per_broker=1&replication_throttle=512000")
  echo "  POSTed once: HTTP ${res%% *}  user-task-id ${res##* }"
  local i
  for i in $(seq 1 240); do
    log_since "$loff" | grep -q 'Concurrency adjuster changed the replication throttle' && break
    sleep 1
  done
  echo "  first adjuster change after ${i}s:"
  log_since "$loff" | grep 'Concurrency adjuster changed the replication throttle' | sed -E 's/^\[([^]]*)\].*broker ([0-9]+) .*\((leader: [0-9]+ -> [0-9]+, follower: [0-9]+ -> [0-9]+) bytes\/sec\)\./    \1  b\2  \3/'
  local boff; boff=$(log_offset)
  echo "  turning the adjuster OFF:"
  local t0; t0=$(python3 -c 'import time; print(time.time())')
  curl -sS -X POST "$CC/admin?replication_throttle_adjustment=false" | sed 's/^/    /'; printf '\n'
  echo "  (the request returned after $(python3 -c "import time; print(round(time.time() - $t0, 1))") s -- it waits for a broker update in flight)"
  echo "  adjuster lines written WHILE the request waited (an update already in flight completing -- allowed):"
  log_since "$boff" | grep -E 'Concurrency adjuster changed' \
    | sed -E 's/^\[([^]]*)\] [A-Z]+ /    \1  /; s/ \(com\.linkedin[^)]*\)$//' || true
  # From here on, nothing may change: the offset is taken AFTER the request returned.
  local doff; doff=$(log_offset)
  wait $watcher 2>/dev/null || true
  sed 's/^/  /' "$D/exec/s6-disable-$(variant)-timeline.txt"
  hr; echo "  adjuster lines AFTER the disable (any 'changed' line here is a failure):"
  log_since "$doff" | grep -E 'Concurrency adjuster changed|Replication throttle adjustment (was disabled|is modified)' \
    | sed -E 's/^\[([^]]*)\] [A-Z]+ /    \1  /; s/ \(com\.linkedin[^)]*\)$//' || true
  after_stop_cleanup
  echo "  turning the adjuster back ON (the switch is global):"
  curl -sS -X POST "$CC/admin?replication_throttle_adjustment=true" | sed 's/^/    /'; printf '\n'
}

sample_throttles() {  # sample_throttles <seconds> <every> -- per-broker rates from /state (ongoingReplicationThrottleByBroker)
  local secs="$1" every="$2" i
  for i in $(seq 1 $(( secs / every ))); do
    printf '%s  ' "$(date +%H:%M:%S)"
    curl -sS -m 5 "$CC/state?substates=executor&json=true" 2>/dev/null | python3 -c '
import sys, json
try:
    d = json.load(sys.stdin)["ExecutorState"]
except Exception:
    print("n/a"); sys.exit(0)
t = d.get("ongoingReplicationThrottleByBroker") or {}
print("  ".join("b%s L %.1f F %.1f MB/s" % (b, v["leader"] / 1048576, v["follower"] / 1048576) for b, v in sorted(t.items())) or d.get("state"))'
    sleep "$every"
  done
}

s15() { # --------------------------------------------------------------------
  need_any_variant v2
  hr; echo "[$(variant)] 15  a KEPT follower of a moving partition falls out of the ISR -- the 1 MiB/s trap"
  cat <<'TXT'
  'lagt' (3 partitions, RF=2, led by broker 2, followed by broker 3, min.insync.replicas=1, 1 GB retention) takes ~7.8 MB/s of
  produce. A rebalance of 'lagt' alone moves one partition [2,3] -> [1,3]: broker 3's replica is KEPT, and
  throttled like the new ones (CC lists old + new replicas). Broker 3's CPU is cut to 0.05 core for STARVE_SECS: its replicas fall
  out of the ISR, each partition is AtMinISR with an out-of-sync replica, and the MinISR brake fires. Before the fix it halved broker
  3's FOLLOWER throttle to the 1 MiB/s minimum too (its replicas were not "being added", so they needed nothing): they cannot catch
  up until the movements end. After it, broker 3 keeps its follower throttle -- at least what its replicas need to catch up -- and
  they rejoin the ISR soon after the CPU is back. Compare the build serving :9090 (EA_REPO) on both.
TXT
  echo "  creating 'lagt' (1 GB retention per partition):"
  K kafka-topics.sh --bootstrap-server kafka1:9092 --create --if-not-exists --topic lagt --replica-assignment "${LAGT_ASSIGN:-2:3,2:3,2:3}" \
    --config retention.bytes=1073741824 --config segment.bytes=16777216 --config min.insync.replicas=1 2>&1 | sed 's/^/    /'
  # The producer runs inside kafka1's container: a small heap, or it pushes the container over its memory limit (OOM, 2026-11-01).
  docker compose exec -T -e KAFKA_HEAP_OPTS="-Xmx96m" kafka1 /opt/kafka/bin/kafka-producer-perf-test.sh --topic lagt \
    --num-records $(( 800 * ${LAG_SECS:-1500} )) --record-size 10240 --throughput 800 \
    --producer-props bootstrap.servers=kafka1:9092 acks=1 linger.ms=5 buffer.memory=16777216 > "$D/exec/s15-produce.log" 2>&1 &
  local producer=$!
  # LAGW=1: a second, busy topic 'lagw' on [2,3] that does not move, so that a paused broker 3 stays behind on it (alive, catching
  # up) after it is back -- the case of a broker behind on partitions that are not moving (fix 3).
  local wproducer=""
  if [ -n "${LAGW:-}" ]; then
    K kafka-topics.sh --bootstrap-server kafka1:9092 --create --if-not-exists --topic lagw --replica-assignment 2:3,2:3,2:3 \
      --config retention.bytes=1073741824 --config segment.bytes=16777216 --config min.insync.replicas=1 2>&1 | sed 's/^/    /'
    docker compose exec -T -e KAFKA_HEAP_OPTS="-Xmx96m" kafka1 /opt/kafka/bin/kafka-producer-perf-test.sh --topic lagw \
      --num-records $(( 800 * ${LAG_SECS:-1500} )) --record-size 10240 --throughput 800 \
      --producer-props bootstrap.servers=kafka1:9092 acks=1 linger.ms=5 buffer.memory=16777216 > "$D/exec/s15-produce-lagw.log" 2>&1 &
    wproducer=$!
  fi
  echo "  pre-filling 'lagt' for ${PREFILL:-300}s (~$(( ${PREFILL:-300} * 78 / 30 )) MB per partition)"; sleep "${PREFILL:-300}"
  wait_model_ready >/dev/null || true
  # Only 'lagt' may move: its 6 replicas on brokers 2 and 3 leave broker 1 short for ReplicaDistributionGoal (1.02), so replicas
  # move from brokers 2 and 3 to broker 1 -- one moved off broker 2 keeps broker 3's replica, as a follower while it runs.
  local plan="rebalance?goals=ReplicaDistributionGoal&skip_hard_goal_check=true&included_topics=lagt&verbose=true${DEST:+&destination_broker_ids=$DEST}"
  fetch "$D/dry/s15-plan.txt" "$plan&dryrun=true" >/dev/null
  echo "  plan:"; grep -E '^Optimization has' "$D/dry/s15-plan.txt" | sed 's/^/    /'
  python3 -c 'import re, sys; [print("    " + m.group(0)) for m in re.finditer(r"\{lagt-\d+[^}]{0,120}\}", open(sys.argv[1]).read())]' \
    "$D/dry/s15-plan.txt" || true
  if [ -n "${DRY_ONLY:-}" ]; then kill $producer 2>/dev/null; docker compose exec -T kafka1 pkill -f ProducerPerformance >/dev/null 2>&1; extra_topic delete lagt; return 0; fi
  local loff; loff=$(log_offset)
  (
    for i in $(seq 1 200); do
      printf '%s  ' "$(date +%H:%M:%S)"
      K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic "lagt${LAGW:+|lagw}" 2>/dev/null \
        | awk '/Partition:/ {for (i=1;i<=NF;i++) { if ($i=="Replicas:" && $(i-1)!="Adding" && $(i-1)!="Removing") r=$(i+1); if ($i=="Isr:") s=$(i+1) } printf "p%s %s isr %s  ", $4, r, s} END {print ""}'
      sleep 5
    done
  ) > "$D/exec/s15-isr.log" 2>&1 &
  local sampler=$!
  sample_throttles 1000 5 > "$D/exec/s15-throttles.log" 2>&1 &
  local tsampler=$!
  # Which replicas of 'lagt' are listed: CC used to list the kept follower (broker 3) as a follower throttled replica too.
  ( for i in $(seq 1 100); do printf '%s  ' "$(date +%H:%M:%S)"; throttled_lists lagt; sleep 10; done ) > "$D/exec/s15-lists.log" 2>&1 &
  local lsampler=$!
  # STARVE_WHEN_MOVING=1 waits for the inter-broker phase (throttles set) before STARVE_AT; STARVE_MODE=pause freezes broker 3
  # (docker pause) instead of cutting its CPU, so that it surely falls out of the ISR (2026-11-03: 0.05 core no longer did).
  (
    if [ -n "${STARVE_WHEN_MOVING:-}" ]; then
      for i in $(seq 1 300); do [ "$(exec_state)" = INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS ] && break; sleep 2; done
    fi
    sleep "${STARVE_AT:-0}"
    if [ "${STARVE_MODE:-cpu}" = throttle ]; then
      # Keep broker 3 alive but behind on 'lagw' (LAGW=1): a 1 MiB/s follower throttle on it, by hand, for STARVE_SECS.
      echo "throttle START $(date +%H:%M:%S) (broker 3 follower 1 MiB/s on lagw)"
      K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type brokers --entity-name 3 \
        --add-config 'follower.replication.throttled.rate=1048576' >/dev/null
      K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type topics --entity-name lagw \
        --add-config 'follower.replication.throttled.replicas=[0:3,1:3,2:3]' >/dev/null
      # An in-sync follower keeps up at every fetch, so the throttle never blocks it: open a gap first, with a pause shorter than
      # broker.session.timeout.ms (9 s) so that broker 3 is not fenced.
      docker pause cclab-kafka3 >/dev/null; sleep 7; docker unpause cclab-kafka3 >/dev/null
      sleep "${STARVE_SECS:-70}"
      K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type topics --entity-name lagw \
        --delete-config 'follower.replication.throttled.replicas' >/dev/null
      K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type brokers --entity-name 3 \
        --delete-config 'follower.replication.throttled.rate' >/dev/null
      echo "throttle END   $(date +%H:%M:%S)"
    elif [ "${STARVE_MODE:-cpu}" = pause ]; then
      echo "pause START $(date +%H:%M:%S) (broker ${STARVE_BROKER:-3})"; docker pause cclab-kafka${STARVE_BROKER:-3} >/dev/null
      sleep "${STARVE_SECS:-70}"
      docker unpause cclab-kafka${STARVE_BROKER:-3} >/dev/null; echo "pause END   $(date +%H:%M:%S)"
    else
      echo "starve START $(date +%H:%M:%S)"; docker update --cpus "${STARVE_CPUS:-0.05}" cclab-kafka3 >/dev/null
      sleep "${STARVE_SECS:-70}"
      docker update --cpus "${KAFKA_CPUS:-0.6}" cclab-kafka3 >/dev/null; echo "starve END   $(date +%H:%M:%S)"
    fi
  ) > "$D/exec/s15-starve.log" 2>&1 &
  # Broker 3 falls out of the ISR ~35 s into the starvation: start the movements once it is out, so they run while it catches up.
  echo "  starving broker 3 now; POST in ${POST_DELAY:-45}s"; sleep "${POST_DELAY:-45}"
  local starver=$!
  local tag="s15-keptfollower-$(variant)-$(git -C "${EA_REPO:-$BUILDS_DIR/cc-pr13-v2}" rev-parse --short=8 HEAD 2>/dev/null)"
  local q="rebalance?goals=ReplicaDistributionGoal&skip_hard_goal_check=true&included_topics=lagt&dryrun=false&concurrent_partition_movements_per_broker=${CONC:-3}&replication_throttle=${THR:-6291456}${DEST:+&destination_broker_ids=$DEST}"
  echo "  request: $q"
  python3 -u "$LAB/pr13/watch.py" --label "$tag" --timeout 1500 > "$D/exec/$tag-timeline.txt" 2>&1 &
  local watcher=$!
  sleep 1
  local res; res=$(execute_once "$D/exec/$tag.body" "$q")
  echo "  POSTed once: HTTP ${res%% *}  user-task-id ${res##* }"
  wait $watcher || true
  wait $starver 2>/dev/null || true
  docker update --cpus "${KAFKA_CPUS:-0.6}" cclab-kafka3 >/dev/null; docker unpause cclab-kafka${STARVE_BROKER:-3} >/dev/null 2>&1 || true
  sleep 20
  kill $sampler $tsampler $lsampler 2>/dev/null || true
  sed 's/^/  /' "$D/exec/$tag-timeline.txt" | tail -8
  echo "  'lagt' throttled replicas over time (leader | follower):"; sed 's/^/    /' "$D/exec/s15-lists.log" | uniq -f1 | sed -n '1,20p'
  cp "$D/exec/s15-lists.log" "$D/exec/$tag-lists.log"
  hr; echo "  broker 3 CPU:"; sed 's/^/    /' "$D/exec/s15-starve.log"
  echo "  'lagt' replicas and ISR over time:"; sed 's/^/    /' "$D/exec/s15-isr.log" | awk 'NR % 2 == 1' | sed -n '1,60p'
  echo "  broker throttles (from /state) over time:"; sed 's/^/    /' "$D/exec/s15-throttles.log" | awk 'NR % 2 == 1' | sed -n '1,60p'
  echo "  the adjuster, in time order:"; adjuster_timeline "$loff" | sed -n '1,60p' || true
  echo "  movements held back:"; log_since "$loff" | grep -E 'starting no new inter-broker|can start again' | sed -E 's/^\[2026-[0-9-]+ ([0-9:]+),[0-9]+\] [A-Z]+ /    \1  /' | cut -c1-220 | sed -n '1,10p' || true
  echo "  progress reports:"; log_since "$loff" | grep -E 'made no progress' | sed -E 's/^\[2026-[0-9-]+ ([0-9:]+),[0-9]+\] [A-Z]+ /    \1  /' | cut -c1-260 | sed -n '1,20p' || true
  cp "$D/exec/s15-isr.log" "$D/exec/$tag-isr.log"; cp "$D/exec/s15-throttles.log" "$D/exec/$tag-throttles.log"
  kill $producer 2>/dev/null || true
  docker compose exec -T kafka1 pkill -f ProducerPerformance >/dev/null 2>&1 || true
  after_stop_cleanup
  echo "  deleting 'lagt':"; extra_topic delete lagt
  if [ -n "${LAGW:-}" ]; then kill $wproducer 2>/dev/null || true; echo "  deleting 'lagw':"; extra_topic delete lagw; fi
}

throttled_lists() {  # throttled_lists <topic> -- "L <leader list> | F <follower list>" of a topic's dynamic configs
  K kafka-configs.sh --bootstrap-server kafka1:9092 --describe --entity-type topics --entity-name "$1" 2>/dev/null | python3 -c '
import sys, re
s = sys.stdin.read()
l = re.search(r"leader.replication.throttled.replicas=([^,\s]*(?:,[0-9]+:[0-9]+)*)", s)
f = re.search(r"follower.replication.throttled.replicas=([^,\s]*(?:,[0-9]+:[0-9]+)*)", s)
print("L %s | F %s" % (l.group(1) if l else "-", f.group(1) if f else "-"))'
}

broker_rates() {  # broker_rates <id> -- the throttled rates set on the broker itself
  K kafka-configs.sh --bootstrap-server kafka1:9092 --describe --entity-type brokers --entity-name "$1" 2>/dev/null \
    | grep -oE '(leader|follower)\.replication\.throttled\.rate=[0-9]+' | sort -u | tr '\n' ' '; echo
}

s17() { # --------------------------------------------------------------------
  need_any_variant v2 v2clear
  hr; echo "[$(variant)] 17  stale replication throttles before an execution (clear.replication.throttles.before.execution)"
  cat <<'TXT'
  Throttles no execution of this CC recorded -- left by a crash, an older version or another tool -- are set by hand right before
  an execution: topic 'stale' (not moved) lists partition 0 on both throttled-replica lists, and broker 3 gets 1 MiB/s rates. The
  execution moves the 3 partitions of a small topic 'clr' (all on brokers 2 and 3, so ReplicaDistributionGoal moves some to broker 1),
  without a replication_throttle. With v2clear the executor removes both stale throttles before its first task and logs what it
  removed; with v2 (the default, false) the 'stale' lists survive the execution. (Broker 3 takes part in the moves, so the adjuster
  sets and removes its own rate there either way; the log line tells whether the stale rate was cleared first.) Put back at the end.
TXT
  echo "  creating 'clr' (3 partitions on [2,3]) and writing a trickle for ${PREFILL:-240}s, so that the model covers it:"
  extra_topic create clr 2:3,2:3,2:3
  docker compose exec -T -e KAFKA_HEAP_OPTS="-Xmx64m" kafka1 /opt/kafka/bin/kafka-producer-perf-test.sh --topic clr \
    --num-records $(( 50 * ${PREFILL:-240} )) --record-size 1024 --throughput 50 \
    --producer-props bootstrap.servers=kafka1:9092 acks=1 > "$D/exec/s17-produce.log" 2>&1
  wait_model_ready >/dev/null || true
  local plan="rebalance?goals=ReplicaDistributionGoal&skip_hard_goal_check=true&included_topics=clr&verbose=true"
  fetch "$D/dry/s17-plan.txt" "$plan&dryrun=true" >/dev/null
  echo "  plan:"; grep -E '^Optimization has' "$D/dry/s17-plan.txt" | sed 's/^/    /'
  echo "  creating 'stale' and the stale throttles:"
  extra_topic create stale 1:2
  K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type topics --entity-name stale \
    --add-config 'leader.replication.throttled.replicas=[0:1,0:2],follower.replication.throttled.replicas=[0:1,0:2]' >/dev/null
  K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type brokers --entity-name 3 \
    --add-config 'leader.replication.throttled.rate=1048576,follower.replication.throttled.rate=1048576' >/dev/null
  echo "  before: stale $(throttled_lists stale); broker 3: $(broker_rates 3)"
  local loff; loff=$(log_offset)
  local q="$plan&dryrun=false"
  echo "  request: $q"
  local res; res=$(execute_once "$D/exec/s17-$(variant).body" "$q")
  echo "  POSTed once: HTTP ${res%% *}  user-task-id ${res##* }"
  sleep 5; wait_idle 600 || echo "  (still executing after 600 s)"
  echo "  after:  stale $(throttled_lists stale); broker 3: $(broker_rates 3)"
  echo "  clr now: $(K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic clr 2>/dev/null | awk '/Partition:/{for(i=1;i<=NF;i++) if($i=="Replicas:") printf "p%s %s  ", $4, $(i+1)} END{print ""}')"
  echo "  CC log:"; log_since "$loff" | grep -E 'Removed the replication throttles found|Failed to remove the replication throttles|Starting [0-9]+ inter-broker|Executor got exception|already satisfied|Execution (finished|failed)' \
    | sed -E 's/^\[2026-[0-9-]+ ([0-9:]+),[0-9]+\] [A-Z]+ /    \1  /' | cut -c1-300 | sed -n '1,10p' || true
  hr; echo "  putting it back: stale throttles off, 'stale' and 'clr' deleted"
  K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type brokers --entity-name 3 \
    --delete-config 'leader.replication.throttled.rate,follower.replication.throttled.rate' >/dev/null 2>&1 || true
  extra_topic delete stale; extra_topic delete clr
  echo "  throttles left:"; ./pr25/throttles.py | sed 's/^/    /'
}

s16() { # --------------------------------------------------------------------
  need_any_variant v2lowcap
  hr; echo "[$(variant)] 16  no replication_throttle: start at 0.2 of the headroom, admit against the throttle, slow start"
  cat <<'TXT'
  Every broker declared at NW 12000 KB/s (headroom a few MB/s). A throttle-aware rebalance WITHOUT replication_throttle and with
  concurrent_partition_movements_per_broker=4: each broker must start at 0.2 of its headroom (log line), the strategy must admit
  only what fits in that throttle (the `hot` moves need ~1 MB/s each -- 2 x W), the throttles must double at metric-based checks
  while the movements fill them (slow start), and every movement must finish.
TXT
  ensure_displaced 2
  local loff; loff=$(log_offset)
  sample_throttles 900 5 > "$D/exec/s16-throttles.log" 2>&1 &
  local tsampler=$!
  local tag="s16-start-$(variant)-$(git -C "${EA_REPO:-$BUILDS_DIR/cc-pr13-v2}" rev-parse --short=8 HEAD 2>/dev/null)"
  local q="rebalance?dryrun=false&$GOALS&concurrent_partition_movements_per_broker=4&replica_movement_strategies=ThrottleAwareReplicaMovementStrategy"
  echo "  request: $q"
  python3 -u "$LAB/pr13/watch.py" --label "$tag" --timeout 1200 > "$D/exec/$tag-timeline.txt" 2>&1 &
  local watcher=$!
  sleep 1
  local res; res=$(execute_once "$D/exec/$tag.body" "$q")
  echo "  POSTed once: HTTP ${res%% *}  user-task-id ${res##* }"
  sed -n 's/^\(Optimization has .*\)/  plan: \1/p' "$D/exec/$tag.body" | sed -n '1,1p'
  wait $watcher || true
  kill $tsampler 2>/dev/null || true
  sed 's/^/  /' "$D/exec/$tag-timeline.txt" | tail -12
  hr; echo "  start:"; log_since "$loff" | grep -E 'No replication throttle was requested' | sed -E 's/^\[2026-[0-9-]+ ([0-9:]+),[0-9]+\] [A-Z]+ /    \1  /' | cut -c1-300 || true
  echo "  admissions (tasks started per round):"; log_since "$loff" | grep -E 'Executor will execute [0-9]+ task' | sed -E 's/^\[2026-[0-9-]+ ([0-9:]+),[0-9]+\].*execute ([0-9]+) task.*/    \1  \2/' | sed -n '1,30p' || true
  echo "  broker throttles (from /state) over time:"; sed 's/^/    /' "$D/exec/s16-throttles.log" | awk 'NR % 3 == 1' | sed -n '1,50p'
  echo "  the adjuster, in time order:"; adjuster_timeline "$loff" | sed -n '1,50p' || true
  cp "$D/exec/s16-throttles.log" "$D/exec/$tag-throttles.log"
  after_stop_cleanup
}

reset_all() {
  hr; echo "reset: clear every throttle, drop 'solo', restore the designed START layout"
  ./pr25/throttles.py clean 2>&1 | tail -3 | sed 's/^/  /' || true
  solo_topic delete >/dev/null 2>&1 || true
  extra_topic delete burst >/dev/null 2>&1 || true
  extra_topic delete lagt >/dev/null 2>&1 || true
  docker update --cpus "${KAFKA_CPUS:-0.6}" cclab-kafka3 >/dev/null 2>&1 || true
  docker unpause cclab-kafka3 >/dev/null 2>&1 || true
  ./topics.sh --no-prefill 2>&1 | tail -6 | sed 's/^/    /'
  ./elect.sh 2>&1 | tail -2 | sed 's/^/    /'
  clear_retention_stall 1.6 2>&1 | tail -2 | sed 's/^/    /' || true
  hr; echo "throttles now:"; ./pr25/throttles.py | sed 's/^/  /'
}

usage() {
  cat <<TXT
PR #13 -- the concurrency adjuster adjusts the replication throttle. Variant on :9090: $(variant)

  ./pr13/cc.sh on | off | diag | fix | lowcap     pick the build+config first
     diag = PR + logging of every adjuster input; fix = diag + the HolderUtils fix (README.md)

  1  a STALLED move started at 500 KB/s -- does the adjuster rescue it?      [on]
  2  the same stall started at 1 MB/s (above the PR's "need", still a stall)  [on]
  3  control: the 500 KB/s stall with the adjuster OFF                        [off]
  4  an execution WITHOUT replication_throttle starts at the headroom   [v2|v2lowcap]
  5  an RF=1 topic on the cluster -- the default-on MinISR brake              [on]
  6  turn the adjuster OFF mid-execution: throttles freeze at last values   [v2]
  7  client traffic rises mid-execution: the throttle drops at once      [v2lowcap]
  8  a broker over a concurrency adjuster limit: the stress brake         [v2limit]
  9  a follower that really falls behind: the MinISR brake         [v2|v2lowcap]
 10  production-like metric windows: the last-valid-metrics fallback    [v2slowwin]
 11  a broker misses sampling rounds: the last-valid-metrics fallback          [v2]
 12  a broker dies mid-execution: the adjuster keeps working for the others   [v2]
 13  a stalled move under a tripped stress brake: need floor + escalation  [v2limit]
 14  a mixed-NIC cluster (10 + 1 Gbps): the step scales with capacity     [v2hetero]
 15  a KEPT follower of a moving partition falls out of the ISR (1 MiB/s trap)  [v2]
 16  no throttle: 0.2 x headroom start, admission against it, slow start [v2lowcap]
 17  stale throttles before an execution (moves 'clr'): cleared with v2clear, kept with v2 [v2 | v2clear]

  reset   clear every throttle, drop 'solo', restore the designed START layout
TXT
}

case "${1:-}" in
  1) s1 ;; 2) s2 ;; 3) s3 ;; 4) s4 ;; 5) s5 ;; 6) s6 ;; 7) s7 ;; 8) s8 ;; 9) s9 ;; 10) s10 ;; 11) s11 ;; 12) s12 ;; 13) s13 ;; 14) s14 ;; 15) s15 ;; 16) s16 ;; 17) s17 ;;
  reset) reset_all ;;
  *) usage ;;
esac
