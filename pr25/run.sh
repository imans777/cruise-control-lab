#!/usr/bin/env bash
# PR #25 "Batch AdminClient config RPCs in ReplicationThrottleHelper" -- the
# scenarios, numbered.
#   https://github.com/imans777/cruise-control/pull/25
#
#   ./pr25/run.sh        list them
#   ./pr25/run.sh 1      run one
#   ./pr25/run.sh reset  delete the thr-* topics, clear every throttle, restore
#                        the designed START layout
#
# PR #25 only runs on the INTER-broker path: Executor builds the
# ReplicationThrottleHelper inside interBrokerMoveReplicas() and
# intraBrokerMoveReplicas() never touches it. And it only runs when throttling is
# ON, which on this lab means an explicit replication_throttle on the request. So
# every scenario here is a real dryrun=false inter-broker rebalance -- there is no
# dry run that reaches this code at all.
#
# Which build answers :9090 decides what a scenario MEANS, and every scenario runs
# on both sides:  ./pr25/cc.sh pr | base
. "$(dirname "$0")/../lib.sh"
export PR=25
D="$LAB/pr25/runs"
mkdir -p "$D"/{dry,exec,logs}

# 16 MB/s. The value is deliberately HIGH: PR #25 changes the config path, not the
# data path, so the only thing the number has to do is let the moves finish. The
# floor below which a throttled move NEVER finishes is throttle >= 6 x C x W
# (HARNESS.md, measured) -- with C=3 concurrent moves of a `hot` partition at
# W=500 KB/s that is 9 MB/s, so 4 or 8 would risk the truncation sawtooth and a
# scenario that hangs for a reason that has nothing to do with this PR.
THROTTLE=16777216

side() {  # which build is serving :9090
  local repo; repo=$(cut -f1 "$LAB/cc/.running-build" 2>/dev/null || echo none)
  case "$(basename "$repo")" in
    cc-pr25)       echo pr ;;
    cc-base)       echo base ;;
    cc-pr30)       echo pr30 ;;
    cc-pr30-base)  echo pr30base ;;
    cc-pr15)       echo pr15 ;;
    *)       echo "other:$(basename "$repo")" ;;
  esac
}

need_side() {  # need_side <pr|base|any>
  local want="$1" have; have=$(side)
  [ "$want" = any ] && return 0
  [ "$have" = "$want" ] && return 0
  echo "FATAL: :9090 is serving '$have', this scenario needs '$want'."
  echo "       Run: ./pr25/cc.sh $want"
  exit 1
}

fetch() {  # fetch <outfile> <query> -- DRY RUNS ONLY; poll while 202, stop at 200
  local out="$1" q="$2" code id i=0
  code=$(curl -sS -X POST -D /tmp/pr25.h -o "$out" -w '%{http_code}' "$CC/$q")
  id=$(awk 'tolower($1)=="user-task-id:"{print $2}' /tmp/pr25.h | tr -d '\r')
  while [ "$code" = "202" ] && [ $i -lt 100 ]; do
    sleep 3; i=$((i + 1))
    code=$(curl -sS -X POST -H "User-Task-ID: $id" -o "$out" -w '%{http_code}' "$CC/$q")
  done
  echo "$code"
}

# POST an execution EXACTLY ONCE. Re-POSTing the same URL after the task finishes
# starts a SECOND execution (measured; HARNESS.md).
execute_once() {  # execute_once <outfile> <query> -> "<status> <task-id>"
  local out="$1" q="$2" code id
  code=$(curl -sS -X POST -D /tmp/pr25e.h -o "$out" -w '%{http_code}' "$CC/$q")
  id=$(awk 'tolower($1)=="user-task-id:"{print $2}' /tmp/pr25e.h | tr -d '\r')
  echo "$code $id"
}

exec_state() {
  curl -sS -m 5 "$CC/state?substates=executor&json=true" 2>/dev/null \
    | python3 -c 'import json,sys
try: print(json.load(sys.stdin)["ExecutorState"]["state"])
except Exception: print("UNREACHABLE")' 2>/dev/null || echo UNREACHABLE
}

wait_exec_done() {  # wait_exec_done <limit s> -> prints the elapsed time
  local limit="${1:-600}" t0 st
  t0=$(date +%s)
  while :; do
    st=$(exec_state)
    [ "$st" = NO_TASK_IN_PROGRESS ] && { echo "$(( $(date +%s) - t0 ))"; return 0; }
    if [ $(( $(date +%s) - t0 )) -ge "$limit" ]; then
      echo "$(( $(date +%s) - t0 ))"; return 1
    fi
    sleep 3
  done
}

log_offset() { wc -c < "$LAB/logs/kafkacruisecontrol.log" 2>/dev/null | tr -d ' '; }
log_since() {  # log_since <offset> -- never truncate a log4j-held file (HARNESS.md)
  tail -c "+$(( ${1:-1} ))" "$LAB/logs/kafkacruisecontrol.log" 2>/dev/null || true
}

# The throttle helper's own account of what it did, which is the other half of the
# ledger: the RPC count says how many calls, these lines say what was in them.
throttle_log() {  # throttle_log <offset>
  log_since "$1" | grep -E 'rebalance throttle|throttled replicas on|throttle rate on|Throttle setup complete|Removing replica movement throttles|Removing (leader|follower) throttle|Setting (leader|follower)\.replication|resolves from|Skipping config verification|Failed to verify|were not applied|does not exist' || true
}

at_start_layout() {
  local out; out=$(./status.sh 2>&1) || true
  printf '%s\n' "$out" | grep -q 'placement OK'
}

# Is there anything for ReplicaDistributionGoal to do across brokers?
replica_counts() { python3 "$LAB/pr25/topics.py" status | sed -n 's/^  replicas per broker: //p'; }

ensure_displaced() {
  # The inter-broker imbalance scenarios 1, 3, 4 need. `stacked` is replica-count
  # symmetric by design, so without this the goal answers NO-ACTION and the
  # throttle path is never entered at all.
  local code moves
  code=$(fetch "$D/dry/probe.txt" "rebalance?dryrun=true&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big")
  moves=$(sed -n 's/^Optimization has \([0-9]*\) inter-broker replica.*/\1/p' "$D/dry/probe.txt" | sed -n '1,1p')
  if [ "${moves:-0}" -gt 0 ] 2>/dev/null; then
    echo "  the cluster is already unbalanced across brokers: $moves move(s) planned"
    return 0
  fi
  echo "  no inter-broker moves available; displacing (pr29/displace.py, hot:3 idle:2)"
  echo "  replica counts now: $(replica_counts)"
  python3 "$LAB/pr29/displace.py" hot:3 idle:2 || exit 1
  echo "  waiting for Cruise Control's model to see them"
  local i
  for i in $(seq 1 20); do
    sleep 15
    code=$(fetch "$D/dry/probe.txt" "rebalance?dryrun=true&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big")
    moves=$(sed -n 's/^Optimization has \([0-9]*\) inter-broker replica.*/\1/p' "$D/dry/probe.txt" | sed -n '1,1p')
    [ "${moves:-0}" -gt 0 ] 2>/dev/null && { echo "  plan available: $moves move(s)"; return 0; }
  done
  echo "FATAL: the model never offered an inter-broker move."
  echo "       replica counts: $(replica_counts)"
  echo "       ReplicaDistributionGoal's band is mean x replica.count.balance.threshold"
  echo "       (the overlay sets 1.02); if the counts are already inside it the goal"
  echo "       answers NO-ACTION and there is nothing for the throttle path to do."
  echo "       ./pr25/topics.py create 8 && ./pr25/topics.py repin  forces a skew."
  exit 1
}

# The body of every scenario: throttles must start clean, then POST once, sample
# the cluster's throttle configs WHILE it runs (zero-byte moves finish inside one
# progress tick, so the end state alone cannot show they were ever applied), and
# report the ledger, the helper's own log and the end state.
#   run_exec <tag> <query> <watch s> <exec limit s>
run_exec() {
  # The side goes in the tag: both sides of an A/B write the same filenames
  # otherwise, and the second run overwrites the first run's ledger and samples.
  local tag="$1-$(side)" q="$2" watch="${3:-120}" limit="${4:-900}"
  hr
  echo "  throttle configs before (must be empty, or the measurement is not of this run):"
  ./pr25/throttles.py | sed 's/^/  /'
  local roff loff
  roff=$(./pr25/rpcs.py offset); loff=$(log_offset)
  echo "  request: $q"
  ./pr25/throttles.py watch "$watch" "$D/exec/$tag-throttles.jsonl" > "$D/exec/$tag-watch.txt" 2>&1 &
  local sampler=$!
  local res; res=$(execute_once "$D/exec/$tag.body" "$q")
  echo "  POSTed once: HTTP ${res%% *}  user-task-id ${res##* }"
  # Do NOT say "returned to NO_TASK_IN_PROGRESS" unconditionally: scenario 3's base
  # side times out with the executor still IN_PROGRESS, and that line read as if it
  # had finished.
  local secs
  if secs=$(wait_exec_done "$limit"); then
    echo "  executor returned to NO_TASK_IN_PROGRESS after ${secs}s"
  else
    echo "  TIMED OUT after ${secs}s -- the executor is STILL $(exec_state)"
  fi
  wait $sampler 2>/dev/null || true
  hr
  echo "  AdminClient ledger for this execution:"
  ./pr25/rpcs.py count "$roff" --save "$D/exec/$tag-ledger.log" | sed 's/^/  /'
  hr
  echo "  what ReplicationThrottleHelper said it did:"
  throttle_log "$loff" | sed -E 's/^\[[^]]*\] /    /' | sed -n '1,40p'
  hr
  echo "  throttles seen WHILE executing: $(sed 's/^  //' "$D/exec/$tag-watch.txt" | tail -1)"
  echo "  throttle configs after:"
  ./pr25/throttles.py | sed 's/^/  /'
  echo "  saved: $D/exec/$tag-{ledger.log,throttles.jsonl,body}"
}

s1() {  # ---------------------------------------------------------------------
  need_side any
  hr; echo "[$(side)] 1  the throttle RPC ledger of ONE ordinary inter-broker rebalance"
  cat <<'TXT'
  The baseline case, and the equivalence check: a handful of replicas over two
  topics (`hot` and `idle`), throttled, executed for real. What it has to show is
  that both builds write the SAME configs to the SAME entities and remove all of
  them -- the batching is only worth having if the end state is identical. The
  ledger here is small by construction (2 topics, 3 brokers); scenario 2 is the
  one that scales it.
TXT
  ensure_displaced
  run_exec s1-small "rebalance?dryrun=false&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big&replication_throttle=$THROTTLE&concurrent_partition_movements_per_broker=10" 150 900
}

s2() {  # ---------------------------------------------------------------------
  need_side any
  hr; echo "[$(side)] 2  the same, with 48 topics in ONE round -- the batching claim"
  cat <<'TXT'
  48 one-partition RF=2 topics, zero bytes each, all on brokers 1 and 2 (see
  pr25/topics.py). Broker 3 is then ~48 replicas short of ReplicaDistributionGoal's
  band, so the goal moves about a third of them to broker 3 -- one TOPIC per move,
  which is what the throttle helper pays per-resource RPCs for.

  concurrent_partition_movements_per_broker is set high on purpose so that every
  move lands in ONE executor round: setThrottles()/clearThrottles() are called once
  per round, so a serialized execution would pay the old per-topic cost in small
  instalments and hide the difference. `hot`, `big` and `idle` are excluded, so the
  ONLY thing that moves is zero-byte topics and the data path contributes nothing.
TXT
  python3 "$LAB/pr25/topics.py" create 48 || exit 1
  # Repin, so running this twice (or on the other side of the A/B) means the same
  # thing: after an execution a third of them sit on broker 3 and the imbalance
  # the goal is supposed to fix is gone.
  python3 "$LAB/pr25/topics.py" repin || exit 1
  # Seed them: with no traffic at all they never become valid partitions, so the
  # analyzer cannot see the replicas and there is no plan to execute (measured).
  python3 "$LAB/pr25/topics.py" seed || exit 1
  echo "  waiting for Cruise Control's model to see the new topics"
  local want i moves code
  want=$(( $(python3 plan/placement.py topics | awk '{s+=$2} END{print s+0}') + 48 ))
  wait_model_ready "$want" 600 || exit 1
  for i in $(seq 1 20); do
    code=$(fetch "$D/dry/s2.txt" "rebalance?dryrun=true&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big%7Chot%7Cidle")
    moves=$(sed -n 's/^Optimization has \([0-9]*\) inter-broker replica.*/\1/p' "$D/dry/s2.txt" | sed -n '1,1p')
    [ "${moves:-0}" -gt 0 ] 2>/dev/null && break
    sleep 15
  done
  echo "  plan: ${moves:-0} inter-broker move(s) of zero-byte topics"
  [ "${moves:-0}" -gt 0 ] 2>/dev/null || { echo "FATAL: no plan; the model has not sampled thr-* yet."; exit 1; }
  # 2400s, not the 900 the other scenarios use: on the BASE build every topic is
  # verified on its own, and a verification that does not pass first time sleeps
  # 10s before the next read -- with ~30 topics in the batch that is minutes, and
  # it is paid twice (set, then clear). Timing out here would hide the finding
  # instead of measuring it.
  run_exec s2-scale "rebalance?dryrun=false&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big%7Chot%7Cidle&replication_throttle=$THROTTLE&concurrent_partition_movements_per_broker=60" 300 2400
  hr
  echo "  the thr-* topics are LEFT IN PLACE for a same-side comparison or the other"
  echo "  side of the A/B. ./pr25/run.sh reset deletes them."
}

s3() {  # ---------------------------------------------------------------------
  need_side any
  hr; echo "[$(side)] 3  a CLUSTER-WIDE default replication throttle: can the clear converge?"
  cat <<'TXT'
  The scenario this PR's two verification commits are about, and the only one here
  that is a bug rather than a cost.

  An operator sets one cluster-wide cap instead of per-broker ones:
      kafka-configs --entity-type brokers --entity-default \
          --add-config leader.replication.throttled.rate=2097152,follower...=2097152
  Cruise Control then writes its own per-broker rate, and on completion DELETEs it.
  After that delete the key does NOT disappear -- describeConfigs returns it again
  with source DYNAMIC_DEFAULT_BROKER_CONFIG and the default's value. The base
  build's configsEqual() only forgives an inherited value when the source is
  STATIC_BROKER_CONFIG, so it compares 2097152 against the expected null, decides
  the config was not applied, and retries.

  The retry is the damage: CruiseControlMetricsUtils.retry(fn, 30) backs off
  5s x 2^n with NO cap (maxSleepMs = -1), so the sleeps are 10s, 20s, 40s, 80s,
  160s ... over 30 attempts. The executor thread is inside clearThrottles() for
  all of it, holding the execution open. PR #25 adds the two inherited sources to
  the forgiven set (so it converges at once) AND caps the sleep at 30s.

  This scenario therefore MEASURES TIME TO CLEAR and is bounded: on the base side
  it is not expected to finish, so it stops after S3_LIMIT and reports what state
  the cluster and the executor were left in.
TXT
  local LIMIT="${S3_LIMIT:-420}"
  ensure_displaced
  echo "  setting the cluster-wide default to 2 MB/s (removed again at the end of this scenario)"
  ./pr25/throttles.py default 2097152 | sed 's/^/  /'
  run_exec s3-default "rebalance?dryrun=false&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big&replication_throttle=$THROTTLE&concurrent_partition_movements_per_broker=10" 150 "$LIMIT"
  hr
  echo "  executor state now: $(exec_state)"
  echo "  removing the cluster-wide default again"
  ./pr25/throttles.py default off | sed 's/^/  /'
  echo "  NOTE: if the executor is still busy, it is parked in clearThrottles()."
  echo "        ./pr25/run.sh reset stops Cruise Control and clears what is left."
}

s4() {  # ---------------------------------------------------------------------
  need_side any
  hr; echo "[$(side)] 4  pre-existing throttle configs: a wildcard and a foreign replica"
  cat <<'TXT'
  The rewrite moved the read-modify-write of leader/follower.replication.throttled.
  replicas out of a per-topic method and into a batch, so the merge semantics are
  worth re-checking against a cluster rather than only against mocks:

    topic `hot`  gets 0:1 by hand   -- a replica NOT in the proposal, which must
                                       still be there afterwards
    topic `idle` gets *   by hand   -- the wildcard, which the helper must never
                                       rewrite or remove

  Both builds should leave `hot` with exactly 0:1 and `idle` with exactly * once the
  execution has cleared its own entries.
TXT
  ensure_displaced
  echo "  planting the pre-existing configs"
  K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type topics --entity-name hot \
    --add-config 'leader.replication.throttled.replicas=0:1,follower.replication.throttled.replicas=0:1' >/dev/null
  K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type topics --entity-name idle \
    --add-config 'leader.replication.throttled.replicas=*,follower.replication.throttled.replicas=*' >/dev/null
  ./pr25/throttles.py | sed 's/^/  /'
  local roff loff; roff=$(./pr25/rpcs.py offset); loff=$(log_offset)
  local res; res=$(execute_once "$D/exec/s4.body" "rebalance?dryrun=false&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big&replication_throttle=$THROTTLE&concurrent_partition_movements_per_broker=10")
  echo "  POSTed once: HTTP ${res%% *}"
  local secs; secs=$(wait_exec_done 900) || true
  echo "  done after ${secs}s"
  hr
  echo "  AdminClient ledger:"; ./pr25/rpcs.py count "$roff" --save "$D/exec/s4-ledger.log" | sed 's/^/  /'
  echo "  helper log:"; throttle_log "$loff" | sed -E 's/^\[[^]]*\] /    /' | sed -n '1,25p'
  hr
  echo "  throttle configs after (want: hot=0:1 and idle=* , nothing else):"
  ./pr25/throttles.py | sed 's/^/  /'
  hr
  echo "  removing the planted configs"
  K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type topics --entity-name hot \
    --delete-config 'leader.replication.throttled.replicas,follower.replication.throttled.replicas' >/dev/null
  K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type topics --entity-name idle \
    --delete-config 'leader.replication.throttled.replicas,follower.replication.throttled.replicas' >/dev/null
  ./pr25/throttles.py | sed 's/^/  /'
}

s5() {  # ---------------------------------------------------------------------
  need_side any
  hr; echo "[$(side)] 5  a participating topic DELETED mid-execution"
  cat <<'TXT'
  Both builds special-case a topic that disappears while its throttles are being
  written or cleared, but they resolve it differently: the base build asks
  topicExists() -- one listTopics -- PER failing topic, the PR fetches the topic
  list ONCE per batch and reuses it. With many topics gone at once that is the
  difference between N listTopics calls and one, and the ledger can see it.

  This runs the 48-topic scenario SERIALIZED (concurrency 1, so about one move per
  5 s tick) and deletes the first few topics that have already moved while the
  execution is still going. Those topics are in clearThrottles()'s completed
  proposals, so the helper will try to read and alter configs of topics that no
  longer exist.
TXT
  python3 "$LAB/pr25/topics.py" create 48 || exit 1
  python3 "$LAB/pr25/topics.py" repin || exit 1
  python3 "$LAB/pr25/topics.py" seed || exit 1
  local want; want=$(( $(python3 plan/placement.py topics | awk '{s+=$2} END{print s+0}') + 48 ))
  wait_model_ready "$want" 600 || exit 1
  local roff loff; roff=$(./pr25/rpcs.py offset); loff=$(log_offset)
  local res; res=$(execute_once "$D/exec/s5.body" "rebalance?dryrun=false&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big%7Chot%7Cidle&replication_throttle=$THROTTLE&concurrent_partition_movements_per_broker=1")
  echo "  POSTed once: HTTP ${res%% *}"
  echo "  letting a few rounds complete, then deleting topics that already moved"
  sleep 45
  local moved
  moved=$(log_since "$loff" | sed -n 's/.*Setting throttled replicas on .*//p' >/dev/null; \
          python3 "$LAB/pr25/topics.py" status | sed -n '1,1p')
  echo "  $moved"
  # Delete three of them. Which ones is not important: what matters is that they
  # are gone while the executor still holds proposals that name them.
  K kafka-topics.sh --bootstrap-server kafka1:9092 --delete --topic 'thr-0[0-2]' >/dev/null 2>&1 || true
  echo "  deleted thr-00..thr-02 (regex delete) while the execution is running"
  local secs; secs=$(wait_exec_done 900) || echo "  WARNING: still executing after ${secs}s"
  echo "  executor returned to NO_TASK_IN_PROGRESS after ${secs}s"
  hr
  echo "  AdminClient ledger -- listTopics is the column that matters:"
  ./pr25/rpcs.py count "$roff" --save "$D/exec/s5-ledger.log" | sed 's/^/  /'
  echo "  helper log:"; throttle_log "$loff" | sed -E 's/^\[[^]]*\] /    /' | sed -n '1,30p'
  hr
  echo "  throttle configs after (nothing should be left on the surviving topics):"
  ./pr25/throttles.py | sed 's/^/  /'
}

s6() {  # ---------------------------------------------------------------------
  need_side any
  hr; echo "[$(side)] 6  a broker DOWN when the throttles are cleared"
  cat <<'TXT'
  INTRUSIVE: this stops the kafka3 container mid-execution and starts it again
  afterwards. Everything is RF>=2 so nothing is lost, but the cluster is
  under-replicated for a minute or two.

  clearThrottles() reads each participating broker's config before it can delete
  the rate, and the dead-broker set is computed ONCE, when the helper is built at
  the start of interBrokerMoveReplicas(). So a broker that dies DURING the
  execution is still in the participating set and its config read fails.

  The two builds fail differently, and neither is clean:

    base: clearThrottles() is a sequential per-broker LOOP. It clears the brokers
          it reaches, then the read for the dead one throws out of the method --
          so the remaining brokers AND EVERY TOPIC are left throttled, and the
          execution is marked failed. Loud, and leaves the most behind.
    PR:   per-broker futures, so only the dead broker is skipped ("Failed to read
          configs for broker N ... Skipping throttle removal for it") and every
          other broker and every topic IS cleared. Leaves the least behind, and
          says nothing: the execution reports success and that broker keeps its
          throttle until someone removes it by hand.

  What to read afterwards is ./pr25/throttles.py, not the log. The in-flight move
  may also die with the broker -- that is expected and does not change what this
  scenario measures, because clearThrottles() runs when the round ends either way.
TXT
  ensure_displaced
  local roff loff; roff=$(./pr25/rpcs.py offset); loff=$(log_offset)
  echo "  throttles before:"; ./pr25/throttles.py | sed 's/^/  /'
  # Concurrency 1 so the execution takes several rounds and there is a window.
  local res; res=$(execute_once "$D/exec/s6-$(side).body" "rebalance?dryrun=false&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big&replication_throttle=$THROTTLE&concurrent_partition_movements_per_broker=1")
  echo "  POSTed once: HTTP ${res%% *}"
  # Wait until the throttles are actually ON before killing the broker: killing it
  # before setThrottles has written anything measures nothing.
  local i on=0
  for i in $(seq 1 30); do
    if [ "$(./pr25/throttles.py --json | python3 -c 'import json,sys; print(len(json.load(sys.stdin)["brokers"]))')" -ge 3 ]; then on=1; break; fi
    sleep 2
  done
  if [ "$on" = 0 ]; then
    echo "  FATAL: the throttles never appeared, so there is nothing to fail to clear."
    exit 1
  fi
  echo "  all three brokers throttled -- stopping kafka3 NOW"
  docker compose stop kafka3 >/dev/null 2>&1
  echo "  kafka3 stopped at $(date +%H:%M:%S)"
  local secs
  if secs=$(wait_exec_done "${S6_LIMIT:-420}"); then
    echo "  executor returned to NO_TASK_IN_PROGRESS after ${secs}s"
  else
    echo "  TIMED OUT after ${secs}s -- the executor is STILL $(exec_state)"
  fi
  hr
  echo "  THE ANSWER -- what is left on the cluster with broker 3 still down:"
  ./pr25/throttles.py | sed 's/^/    /'
  hr
  echo "  helper log:"; throttle_log "$loff" | sed -E 's/^\[[^]]*\] /    /' | sed -n '1,30p'
  echo "  ledger:"; ./pr25/rpcs.py count "$roff" --save "$D/exec/s6-$(side)-ledger.log" | sed 's/^/  /'
  hr
  echo "  starting kafka3 again"
  docker compose start kafka3 >/dev/null 2>&1
  wait_for_brokers >/dev/null && echo "  all three brokers back"
  ./elect.sh >/dev/null 2>&1 || true
  echo "  throttles after the broker is back (Cruise Control does NOT retry a clear):"
  ./pr25/throttles.py | sed 's/^/    /'
  hr
  echo "  NOTE: whatever is left above is left by the BUILD, not by the lab."
  echo "        ./pr25/run.sh reset clears it."
}

s7() {  # ---------------------------------------------------------------------
  need_side any
  hr; echo "[$(side)] 7  KILL Cruise Control mid-execution: are the throttles left dangling?"
  cat <<'TXT'
  INTRUSIVE, and the kill is deliberately ungraceful: `pkill -9` on
  KafkaCruiseControlMain while an inter-broker execution is throttled and moving.
  Kafka carries the in-flight reassignments to completion on its own; Cruise
  Control comes back with no execution in progress.

  This is the one case PR #30 says it does NOT cover. Its sweeper is driven by
  ReplicationThrottleHelper.AppliedThrottles -- two ConcurrentHashMap key sets
  constructed fresh in the Executor constructor -- and
  removeLeftoverReplicationThrottles() opens with

      if (_appliedReplicationThrottles.isEmpty()) { return; }

  so a restarted process has nothing recorded and sweeps nothing. The PR body says
  as much: "Not in this PR: throttles left behind by a crash or forced restart (the
  record is in memory)."

  Three questions, in order:
    1. after the kill,    are the throttles still on the cluster?
    2. after the restart, does anything remove them?
    3. after a NEW execution that completes normally, are they gone?

  The interesting half is (3): a new execution deletes the whole broker-rate KEY for
  every broker it participates in, so stale RATES get cleaned up incidentally -- but
  it strips only the `partition:broker` strings its own proposals name out of each
  topic's throttled.replicas, so entries for OTHER partitions survive. A stale
  throttled.replicas list is dormant while no rate is set and re-arms the moment any
  rate appears again, including an operator's cluster-wide default.
TXT
  local SLOW_THROTTLE="${S7_THROTTLE:-4194304}"   # 4 MB/s, above the 3 MB/s floor at C=1
  ensure_displaced
  echo "  throttles before (must be empty):"; ./pr25/throttles.py | sed 's/^/    /'
  local loff; loff=$(log_offset)
  echo "  POSTing a SERIALIZED, slowly-throttled execution so there is time to kill it"
  local res; res=$(execute_once "$D/exec/s7-$(side).body" "rebalance?dryrun=false&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big%7Cidle&replication_throttle=$SLOW_THROTTLE&concurrent_partition_movements_per_broker=1")
  echo "  HTTP ${res%% *}  user-task-id ${res##* }"

  # WHEN to kill matters, and the first version of this got it wrong. It killed as
  # soon as throttle configs appeared on the cluster -- but setThrottles WRITES the
  # configs and then verifies them through the 10 s backoff, so that moment is
  # BEFORE Executor submits any reassignment to Kafka and before
  # checkpointExecutionState() records the tasks as in progress. The result was a
  # crash with throttles set, no movement in flight, and a persisted state still
  # reading INITIALIZING_PROPOSAL_EXECUTION with every task PENDING. A valid case,
  # but not the interesting one.
  #
  # S7_KILL_ON=inflight (the default) waits until KAFKA actually reports a partition
  # reassignment in flight, so the crash happens mid-movement and the movement
  # finishes while Cruise Control is down -- which is the case the recovery path has
  # to handle. S7_KILL_ON=throttles keeps the old behaviour.
  local i on=0
  if [ "${S7_KILL_ON:-inflight}" = inflight ]; then
    # Detect by the SENTINEL, not by a guessed field name: --list prints
    # "No partition reassignments found." when idle, and otherwise
    # "Current partition reassignments:" followed by "<topic>-<partition>: replicas: ...".
    # Grepping for 'topic:' matched neither and silently never fired.
    local out
    for i in $(seq 1 120); do
      out=$(K kafka-reassign-partitions.sh --bootstrap-server kafka1:9092 --list 2>/dev/null || true)
      if [ -n "$out" ]; then
        case "$out" in
          *"No partition reassignments found"*) : ;;
          *) on=1; break ;;
        esac
      fi
      sleep 1
    done
    [ "$on" = 1 ] || { echo "  FATAL: no reassignment ever went in flight; nothing to interrupt mid-movement."; exit 1; }
    echo "  a reassignment is IN FLIGHT in Kafka; state = $(exec_state)"
    K kafka-reassign-partitions.sh --bootstrap-server kafka1:9092 --list 2>/dev/null | sed -n '1,3p' | sed 's/^/    /'
  else
    for i in $(seq 1 40); do
      if [ "$(./pr25/throttles.py --json | python3 -c 'import json,sys; d=json.load(sys.stdin); print(len(d["brokers"]) + len(d["topics"]))')" -ge 4 ]; then on=1; break; fi
      sleep 2
    done
    [ "$on" = 1 ] || { echo "  FATAL: throttles never appeared; nothing to leave dangling."; exit 1; }
    echo "  throttles are on (tasks may not be submitted yet); state = $(exec_state)"
  fi
  ./pr25/throttles.py | sed 's/^/    /'
  hr
  echo "  KILL -9 on Cruise Control now ($(date +%H:%M:%S))"
  pkill -9 -f KafkaCruiseControlMain
  sleep 3
  pgrep -f KafkaCruiseControlMain >/dev/null && echo "    WARNING: still alive" || echo "    Cruise Control is gone"
  echo "  (1) throttles on the cluster with NO Cruise Control running:"
  ./pr25/throttles.py | sed 's/^/    '/
  echo "  Kafka's view -- reassignments still in flight:"
  K kafka-reassign-partitions.sh --bootstrap-server kafka1:9092 --list 2>/dev/null | sed 's/^/    /' | sed -n '1,6p'

  hr
  echo "  restarting Cruise Control on the same build, then waiting 3 progress-check"
  echo "  intervals (the PR #30 sweeper runs once per interval while idle)"
  # Use side(), which already maps every known worktree. The previous version
  # re-derived the side with its own sed over .running-build and had no case for
  # pr15/pr30base, so it called `cc.sh cc-pr15`, hit cc.sh FATAL with the output
  # suppressed, and NEVER RESTARTED Cruise Control -- which made PR #15 look like
  # it had failed to recover when it had simply never been asked to.
  local restart_side; restart_side=$(side)
  echo "  restarting on side: $restart_side"
  ./pr25/cc.sh "$restart_side" 2>&1 | tail -4 | sed "s/^/    /"
  sleep 20
  echo "  (2) throttles after the restart + sweeper window:"
  ./pr25/throttles.py | sed 's/^/    /'
  echo "  executor: $(exec_state)"
  # `|| true`: grep exits 1 when it matches nothing, and with lib.sh's pipefail +
  # errexit that KILLS the script -- which it did, right after answer (2), on the
  # first run of this scenario. "No match" is the expected answer here.
  { /usr/bin/grep -E "leftover|Leftover" "$LAB/logs/kafkacruisecontrol.log" || true; } \
    | tail -3 | sed -E 's/^\[[^]]*\] /    /'
  echo "  (nothing above = the build never even looked for leftovers)"

  hr
  echo "  now a NEW execution, allowed to finish normally"
  wait_model_ready "$(python3 plan/placement.py topics | awk '{s+=$2} END{print s+0}')" 600 || true
  ensure_displaced
  local res2; res2=$(execute_once "$D/exec/s7b-$(side).body" "rebalance?dryrun=false&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big%7Cidle&replication_throttle=$THROTTLE&concurrent_partition_movements_per_broker=10")
  echo "  HTTP ${res2%% *}"
  local secs
  if secs=$(wait_exec_done 900); then echo "  finished after ${secs}s"; else echo "  TIMED OUT after ${secs}s, still $(exec_state)"; fi
  sleep 10
  hr
  echo "  (3) throttles after a NEW, successful execution:"
  ./pr25/throttles.py | sed 's/^/    /'
  hr
  echo "  helper log for the whole scenario:"
  throttle_log "$loff" | sed -E 's/^\[[^]]*\] /    /' | sed -n '1,20p'
  hr
  echo "  Anything still listed under (3) is dangling throttle left by the BUILD."
  echo "  ./pr25/run.sh reset clears it."
}

prep() {  # -------------------------------------------------------------------
  # The inverse of `reset`: leave the cluster UNBALANCED across brokers with a real
  # plan available, so a throttled execution can be run by hand and watched.
  #
  # This exists because "prepare an unbalanced cluster" was three commands plus a
  # wait, and the wait is the part that matters: asked too early the goal prices a
  # displaced 60 MB replica at 0 MB (the stale PARTITION_SIZE quirk), the moves
  # finish inside one progress tick, and there is nothing to see.
  hr; echo "prep: leave the cluster unbalanced, with a plan ready to execute"
  echo "  1/3 clearing any leftover throttle config, including a cluster-wide default"
  local snap; snap=$(./pr25/throttles.py)
  printf '%s\n' "$snap" | sed 's/^/      /'
  if printf '%s\n' "$snap" | grep -q 'CLUSTER DEFAULT'; then
    echo "      ^ a cluster-wide default was set; removing it (put it back with"
    echo "        ./pr25/throttles.py default <bytes/s> if it was deliberate)"
  fi
  ./pr25/throttles.py default off >/dev/null 2>&1 || true
  ./pr25/throttles.py clean | sed -n '/after:/,$p' | sed 's/^/      /'
  python3 "$LAB/pr25/topics.py" delete | sed 's/^/      /'

  echo "  2/3 displacing replicas onto whichever broker is short of the most"
  local before; before=$(replica_counts)
  if at_start_layout; then
    python3 "$LAB/pr29/displace.py" hot:3 idle:2 2>&1 | sed -n 's/^  \(replica counts after\|target broker\).*/      &/p;s/^  \([a-z]*-[0-9]*:\).*/      &/p'
  else
    echo "      the cluster is NOT at the START layout; displacing on top of what is there"
    python3 "$LAB/pr29/displace.py" hot:3 idle:2 >/dev/null 2>&1 || true
  fi
  echo "      counts: $before  ->  $(replica_counts)"

  echo "  3/3 waiting until Cruise Control's model agrees and the plan is real"
  local i ok m mb
  for i in $(seq 1 ${PREP_ATTEMPTS:-24}); do
    sleep 15
    ok=$(./modelcheck.sh -q >/dev/null 2>&1 && echo yes || echo no)
    # `idle` is excluded, not just `big`. ReplicaDistributionGoal balances replica
    # COUNT, and a zero-byte `idle` replica fixes the count as well as a 60 MB `hot`
    # one -- so with only `big` excluded it answered 5 moves / **0 MB** and the
    # execution finished in seconds having moved nothing. Excluding `idle` leaves
    # `hot` as the only legal move: same 5 moves, 266 MB.
    local code; code=$(fetch "$D/dry/prep.txt" "rebalance?dryrun=true&verbose=true&goals=ReplicaDistributionGoal&skip_hard_goal_check=true&excluded_topics=big%7Cidle")
    m=$(sed -n 's/^Optimization has \([0-9]*\) inter-broker replica.*/\1/p' "$D/dry/prep.txt" | head -1)
    mb=$(sed -n 's/^Optimization has [0-9]* inter-broker replica(\([0-9]*\) MB).*/\1/p' "$D/dry/prep.txt" | head -1)
    echo "      attempt $i: modelcheck=$ok  plan=${m:-0} moves / ${mb:-0} MB"
    # 40 MB, not 100. The bar exists to reject a 0 MB plan -- the goal balances
    # replica COUNT and will happily pick zero-byte replicas -- NOT to guarantee a
    # long execution. 100 was unreachable on a cluster whose `hot` replicas had just
    # been trimmed back toward retention.bytes: the plan SHRANK on every attempt
    # (76 -> 73 -> 69 MB) and prep would have failed for no good reason.
    if [ "$ok" = yes ] && [ "${m:-0}" -gt 0 ] 2>/dev/null && [ "${mb:-0}" -ge "${PREP_MIN_MB:-40}" ] 2>/dev/null; then break; fi
  done
  hr
  if [ "${m:-0}" -le 0 ] 2>/dev/null; then
    echo "  FATAL: no inter-broker plan. Replica counts: $(replica_counts)"
    echo "         ReplicaDistributionGoal's band is mean x replica.count.balance.threshold"
    echo "         (this overlay sets 1.02). ./modelcheck.sh shows which partitions read 0."
    echo "         If the plan is non-zero but under the bar, PREP_MIN_MB=20 ./pr25/run.sh prep"
    exit 1
  fi
  echo "  READY -- ${m} inter-broker move(s), ${mb} MB, on build $(side):"
  /usr/bin/grep -oE "\{(hot|idle|big)-[0-9]+, oldLeader[^}]*\}" "$D/dry/prep.txt" | sed 's/^/      /' | sed -n '1,10p'
  hr
  cat <<TXT
  To execute it and watch the throttle path, in one terminal:

      off=\$(./pr25/rpcs.py offset)        # mark the ledger FIRST
      curl -s -X POST "$CC/rebalance?dryrun=false&goals=ReplicaDistributionGoal\
&skip_hard_goal_check=true&excluded_topics=big%7Cidle&replication_throttle=$THROTTLE\
&concurrent_partition_movements_per_broker=10"
      ./pr25/rpcs.py timeline "\$off"      # every config RPC; a 10.0s gap is one backoff
      ./pr25/rpcs.py count "\$off"         # the totals

  and in another, to see the throttles while they exist (they are gone by the end):

      ./pr25/throttles.py watch 150 /tmp/throttles.jsonl

  For a SLOWER execution you can watch by eye, serialize it and drop the throttle --
  but not below the floor: throttle >= 6 x C x W, and `hot` produces W = 500 KB/s per
  partition, so C=1 means anything above ~3 MB/s is safe and below it the move never
  finishes (HARNESS.md). 6 MB/s with concurrency 1 takes 266 MB to a couple of minutes:

      ...&replication_throttle=6291456&concurrent_partition_movements_per_broker=1

  ./pr25/run.sh prep   does this again;  ./pr25/run.sh reset   puts it all back.
TXT
}

reset_all() {  # -------------------------------------------------------------
  hr; echo "reset: lab back to the designed START layout"
  echo "  1/4 deleting the thr-* topics (plan/placement.py does not know them, so"
  echo "      a leftover one makes every layout check read MISMATCH)"
  python3 "$LAB/pr25/topics.py" delete | sed 's/^/      /'
  echo "  2/4 clearing every replication throttle, including the cluster default"
  ./pr25/throttles.py default off >/dev/null 2>&1 || true
  ./pr25/throttles.py clean | sed 's/^/      /'
  echo "  3/4 re-pinning every replica to its designed log dir"
  docker compose restart >/dev/null 2>&1
  wait_for_brokers >/dev/null || exit 1
  ./topics.sh --no-prefill 2>&1 | grep -E 'placement OK|leadership OK|FATAL|MISMATCH' | sed 's/^/      /'
  clear_retention_stall 2.0 | sed 's/^/      /'
  echo "  4/4 preferred leaders, then the state"
  ./elect.sh >/dev/null 2>&1 || true
  ./status.sh 2>&1 | sed -n '/placement vs/,$p' | sed 's/^/      /'
  ./pr25/throttles.py | sed 's/^/      /'
}

usage() {
  cat <<TXT
PR #25 -- Batch AdminClient config RPCs in ReplicationThrottleHelper
  https://github.com/imans777/cruise-control/pull/25

  :9090 is serving:  $(side)      switch with ./pr25/cc.sh pr | base
  throttle used:     $THROTTLE bytes/s (16 MB/s -- high on purpose, see the header)

Every scenario is a REAL execution: the throttle helper is only reached from
interBrokerMoveReplicas(), and only when replication_throttle is set, so no dry
run touches this code.

  1 [both]  one ordinary inter-broker rebalance: the ledger, and that both
            builds write and remove exactly the same configs
  2 [both]  the same with 48 zero-byte topics in ONE round -- the batching claim
  3 [both]  a CLUSTER-WIDE default replication throttle: does the clear converge?
            (the bug: base cannot, and backs off 10s, 20s, 40s, 80s ... uncapped)
  4 [both]  pre-existing configs: a wildcard and a foreign replica must survive
  5 [both]  a participating topic DELETED mid-execution: how many listTopics?
  6 [both]  a broker DOWN at clear time: is anything cleared at all?  INTRUSIVE
  7 [both]  KILL Cruise Control mid-execution -- are throttles left dangling, and
            does a later successful execution clean them up?   INTRUSIVE
  prep      leave the cluster UNBALANCED with a plan ready to execute by hand
  reset     delete thr-*, clear every throttle, restore the START layout

  ./pr25/run.sh N          run one
  S3_LIMIT=600 ./pr25/run.sh 3   give the base side longer to not converge
TXT
}

case "${1:-}" in
  1) s1 ;; 2) s2 ;; 3) s3 ;; 4) s4 ;; 5) s5 ;; 6) s6 ;; 7) s7 ;;
  prep) prep ;;
  reset) reset_all ;;
  *) usage ;;
esac
