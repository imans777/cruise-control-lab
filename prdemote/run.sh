#!/usr/bin/env bash
# Demoting a DISK whose leaders have lagging followers -- experiment-all 0f8bfdd8 (./prdemote/cc.sh ea).
#
#   ./prdemote/run.sh       the menu
#   ./prdemote/run.sh N     run item N on experiment-all (cell ea)
#   CELL=pr18isr ./prdemote/run.sh N   the same on fork PR #18 + "only to in-sync replicas" ($BUILDS_DIR/cc-pr18-isr)
#   CELL=ea18 ./prdemote/run.sh N      the same on experiment-all 9aa7e46d (#18 inside; $BUILDS_DIR/cc-ea-lab-9aa7e46d)
#
# The disk is b1:d3. lab-prdemote-urp (RF 3) puts five replicas on it:
#   p0 (1)  leader, 2 followers in ISR          replicas [1,2,3]  isr {1,2,3}
#   p1 (2)  leader, 1 follower in ISR           replicas [1,2,3]  isr {1,2}    the in-sync follower is NEXT in the list
#   p2 (2b) leader, 1 follower in ISR           replicas [1,3,2]  isr {1,2}    the in-sync follower is LAST in the list
#   p3 (3)  leader, no follower in ISR          replicas [1,2,3]  isr {1}
#   p4 (4)  follower                            replicas [2,1,3]  isr {1,2,3}  leader 2
# b1:d3 also holds big-1 (follower, already last) and the idle lab-pr37-* scratch partitions; they show as "(other topic)".
#
# How the followers are kept out of the ISR: follower.replication.throttled.rate=0 on brokers 2 and 3, and
# follower.replication.throttled.replicas lists ONLY the lagging replicas (1:3, 2:3, 3:3, 3:2). A 0 quota blocks a
# lagging replica completely, but only while the broker's follower quota sensor reads > 0, so a second topic,
# lab-prdemote-pace (2 partitions led by b1 on d1, followers on 3 and 2, a 20 KB/s trickle), keeps in-sync throttled
# bytes flowing on both brokers. Followers with zero fetch lag can keep fetching. Demotions move no data, so CC never touches these
# throttles (ReplicationThrottleHelper ignores proposals without data movement).
. "$(dirname "$0")/../lib.sh"
PRN=demote; . "$LAB/prkit.sh"
T=lab-prdemote-urp; P=lab-prdemote-pace; DIR=/var/lib/kafka/d3; TRICKLE=cclab-prdemote-trickle
Q="demote_broker?brokerid_and_logdirs=1-$DIR"
SNAP="$D/start-snap.json"

menu() {
  cat <<'EOM'
  1  BUILD the scenario on b1:d3                              ~4 min  INTRUSIVE (kafka3, then kafka2, paused 20 s each)
  2  show the scenario: replicas, ISR, leader, sizes          ~10 s
  3  dry run: default flags (skip_urp_demotion=true, exclude_follower_demotion=true)
  4  dry run: skip_urp_demotion=false
  5  dry run: exclude_follower_demotion=false
  6  dry run: both false
  7  EXECUTE item 3 (default flags)                           ~1 min
  8  EXECUTE item 4 (skip_urp_demotion=false)                 ~4 min  (Kafka refuses elections to a lagging replica;
                                                                       CC waits leader.movement.timeout.ms = 3 min)
  9  let the lagging followers catch up (remove their throttle) and show the ISR
 10  undo a demotion: replica order + leaders back to the state after item 1
 11  CLEAN: undo, delete both scratch topics, stop the trickle, remove the broker quotas
 12  dry runs: excluded_topics / included_topics on the disk demotion, and both together (400)   (#18 builds only)
EOM
}

CELL="${CELL:-ea}"   # CELL=pr18isr ./prdemote/run.sh N  runs item N on fork PR #18's "only to in-sync replicas" build
need_cell() {
  [ "$(cell)" = "$CELL" ] || ./prdemote/cc.sh "$CELL" | sed 's/^/  /'
  [ "$(cell)" = "$CELL" ] || { echo "  FATAL: :9090 is not the '$CELL' cell"; exit 1; }
}
header() { hr; echo "[$(cell)] demote b1:d3 -- item $1"; hr; }
isr_has() {  # isr_has <topic> <partition> <broker> -- 0 when <broker> is in that partition's ISR
  K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --topic "$1" 2>/dev/null \
    | awk -v p="$2" -v b="$3" '$3=="Partition:" && $4==p {n=split($10,a,","); for(i=1;i<=n;i++) if(a[i]==b) f=1} END{exit f?0:1}'
}
wait_isr() {  # wait_isr <broker> <topic:partition>... -- until <broker> is back in every listed ISR (<= 120 s)
  local b="$1"; shift; local i x ok
  for i in $(seq 1 60); do
    ok=1; for x in "$@"; do isr_has "${x%%:*}" "${x##*:}" "$b" || ok=0; done
    [ "$ok" = 1 ] && return 0; sleep 2
  done
  echo "  FATAL: broker $b did not rejoin the ISR of $*"; exit 1
}
followers() {  # followers <topic> <list> -- set that topic's follower throttled-replica list
  K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type topics --entity-name "$1" \
    --add-config "follower.replication.throttled.replicas=[$2]" >/dev/null
}
dry() {  # dry <tag> <extra query>
  need_cell
  local f="$D/dry/$1.json" code
  code=$(fetch "$f" "$Q$2&dryrun=true&verbose=true&json=true")
  echo "  POST $Q$2&dryrun=true  -> HTTP $code"
  python3 prdemote/show.py "$f"
  [ -f "$SNAP" ] || return 0
  # The oracle's --pattern = the topics the request excludes: excluded_topics as is, included_topics as its complement.
  local pat; pat=$(python3 -c 'import sys, urllib.parse as u
q = u.parse_qs(sys.argv[1].lstrip("&"))
print(q["excluded_topics"][0] if "excluded_topics" in q else "(?!(%s)$).*" % q["included_topics"][0] if "included_topics" in q else "NONE")' "$2")
  local exp=(--broker 1 --logdir "$DIR" --pattern "$pat")
  case "$2" in *skip_urp_demotion=false*) exp+=(--no-skip-urp) ;; esac
  case "$2" in *exclude_follower_demotion=false*) exp+=(--follower-demotion) ;; esac
  case "$CELL" in pr18isr|ea18) exp+=(--isr) ;; esac
  python3 pr18/snap.py save "$D/dry/$1-snap.json" >/dev/null
  echo "  oracle (pr18/expect.py: demoted replica to the end, URPs skipped unless --no-skip-urp, followers only on request):"
  python3 pr18/expect.py "$D/dry/$1-snap.json" "$f" "${exp[@]}" | tail -2 | sed 's/^/  /' || true
}
execute() {  # execute <tag> <extra query>
  need_cell
  [ "$(exec_state)" = NO_TASK_IN_PROGRESS ] || { echo "  FATAL: executor is $(exec_state)"; exit 1; }
  local f="$D/exec/$1.json" off r t0
  off=$(log_offset); t0=$(date +%s)
  r=$(execute_once "$f" "$Q$2&dryrun=false&json=true")
  echo "  POST $Q$2&dryrun=false -> HTTP ${r%% *} (user task ${r##* })"
  sleep 5
  echo "  waiting for the executor ..."
  wait_idle 900 >/dev/null || echo "  executor still busy after 900 s"
  echo "  done after $(( $(date +%s) - t0 )) s. Executor lines:"
  log_since "$off" | { grep -E 'Executor|Leader|leader|DEAD|dead|PREFERRED|Execution|Task' || true; } \
    | { grep -vE 'GET /|state\?' || true; } | short | cut -c1-240 | tail -25 | sed 's/^/    /'
  get "$f.task" "user_tasks?user_task_ids=${r##* }&json=true" >/dev/null
  python3 -c 'import json,sys; t=json.load(open(sys.argv[1]))["userTasks"]; print("  user task status:", t[0]["Status"] if t else "?")' "$f.task" || true
  python3 prdemote/show.py
}

s1() {
  header "1  BUILD"
  [ "$(exec_state)" != UNREACHABLE ] || need_cell
  [ "$(exec_state)" = NO_TASK_IN_PROGRESS ] || { echo "  FATAL: executor is $(exec_state)"; exit 1; }
  [ -z "$(scratch_topics)" ] || { echo "  FATAL: scratch topics exist ($(scratch_topics | tr '\n' ' ')) -- run item 11 first"; exit 1; }
  [ -z "$(K kafka-topics.sh --bootstrap-server kafka1:9092 --describe --under-replicated-partitions 2>/dev/null)" ] \
    || { echo "  FATAL: the cluster has under-replicated partitions already"; exit 1; }
  [ "$(python3 pr25/throttles.py --json | python3 -c 'import json,sys; print(len(json.load(sys.stdin)["brokers"]))')" = 0 ] \
    || { echo "  FATAL: a broker throttle rate is set already: $(python3 pr25/throttles.py)"; exit 1; }

  echo "  1. topics: $T (5 x RF3) and $P (2 x RF2, led by b1)"
  K kafka-topics.sh --bootstrap-server kafka1:9092 --create --topic "$T" --replica-assignment 1:2:3,1:2:3,1:3:2,1:2:3,2:1:3 \
    --config retention.bytes=33554432 --config segment.bytes=8388608 >/dev/null
  K kafka-topics.sh --bootstrap-server kafka1:9092 --create --topic "$P" --replica-assignment 1:3,1:2 \
    --config retention.bytes=33554432 --config segment.bytes=8388608 >/dev/null
  sleep 3
  echo "  2. pin b1's replicas while empty: $T on d3, $P on d1"
  python3 - "$T" "$P" > "$D/pin.json" <<'PY'
import json, sys
t, p = sys.argv[1], sys.argv[2]
reps = {0: [1, 2, 3], 1: [1, 2, 3], 2: [1, 3, 2], 3: [1, 2, 3], 4: [2, 1, 3]}
parts = [{"topic": t, "partition": i, "replicas": r, "log_dirs": ["/var/lib/kafka/d3" if b == 1 else "any" for b in r]} for i, r in reps.items()]
parts += [{"topic": p, "partition": i, "replicas": r, "log_dirs": ["/var/lib/kafka/d1" if b == 1 else "any" for b in r]} for i, r in {0: [1, 3], 1: [1, 2]}.items()]
print(json.dumps({"version": 1, "partitions": parts}))
PY
  docker compose cp "$D/pin.json" kafka1:/tmp/prdemote-pin.json >/dev/null
  K kafka-reassign-partitions.sh --bootstrap-server kafka1:9092 --reassignment-json-file /tmp/prdemote-pin.json --execute >/dev/null
  local i; for i in $(seq 1 30); do [ -z "$(futures)" ] && ! inflight && break; sleep 2; done
  [ -z "$(futures)" ] || { echo "  FATAL: a future replica is parked: $(futures)"; exit 1; }

  echo "  3. follower quota 0 on brokers 2 and 3; $T throttles ONLY the replicas that must lag: 1:3 2:3 3:3 3:2"
  for b in 2 3; do K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type brokers --entity-name $b \
    --add-config follower.replication.throttled.rate=0 >/dev/null; done
  followers "$T" "1:3,2:3,3:3,3:2"

  echo "  4. burst: ~70 MB into $T over ~70 s (acks=1), and a 20 KB/s trickle into $P (container $TRICKLE)"
  docker compose exec -T -d kafka1 /opt/kafka/bin/kafka-producer-perf-test.sh --topic "$T" --num-records 7000 \
    --record-size 10240 --throughput 100 --producer-props bootstrap.servers=kafka1:9092 acks=1
  docker rm -f "$TRICKLE" >/dev/null 2>&1 || true
  docker run -d --cpus 0.2 --memory 300m --name "$TRICKLE" --network "$NET" --log-opt max-size=5m --log-opt max-file=1 "$IMG" \
    /opt/kafka/bin/kafka-producer-perf-test.sh --topic "$P" --num-records 1000000000 --record-size 10240 --throughput 2 \
    --producer-props bootstrap.servers="$BS_INT" acks=1 >/dev/null
  sleep 8
  echo "  5. INTRUSIVE: kafka3 paused 20 s (fenced after 9 s, dropped from every ISR)"
  docker pause cclab-kafka3 >/dev/null; sleep 20; docker unpause cclab-kafka3 >/dev/null
  wait_for_brokers >/dev/null
  wait_isr 3 "$T:0" "$T:4" "$P:0"
  followers "$P" "0:3"
  echo "     broker 3 back in the ISR of $T-0, $T-4, $P-0; $P-0's replica on 3 now keeps broker 3's quota sensor busy"
  echo "  6. INTRUSIVE: kafka2 paused 20 s"
  docker pause cclab-kafka2 >/dev/null; sleep 20; docker unpause cclab-kafka2 >/dev/null
  wait_for_brokers >/dev/null
  wait_isr 2 "$T:0" "$T:1" "$T:2" "$T:4" "$P:1"
  followers "$P" "0:3,1:2"
  echo "     broker 2 back in the ISR of $T-0/1/2/4 and $P-1"
  echo "  7. waiting for the burst to end, then the preferred leaders"
  for i in $(seq 1 60); do docker compose exec -T kafka1 pgrep -f "topic $T" >/dev/null 2>&1 || break; sleep 2; done
  ./elect.sh >/dev/null 2>&1 || true
  K kafka-leader-election.sh --bootstrap-server kafka1:9092 --election-type preferred --topic "$T" --partition 4 >/dev/null 2>&1 || true
  echo "  8. are the lagging replicas really frozen? sizes now and 30 s later:"
  python3 prdemote/show.py | sed 's/^/  /'; sleep 30; python3 prdemote/show.py | sed 's/^/  /'
  python3 pr18/snap.py save "$SNAP" | sed 's/^/  /'
  echo "  BUILT. Expected: p0 isr [1,2,3], p1 [1,2], p2 [1,2], p3 [1], p4 [1,2,3] leader 2; lagging sizes flat."
}
s2() { header "2  show"; python3 prdemote/show.py; }
s3() { header "3  dry run, default flags"; dry default ""; }
s4() { header "4  dry run, skip_urp_demotion=false"; dry noskipurp "&skip_urp_demotion=false"; }
s5() { header "5  dry run, exclude_follower_demotion=false"; dry followers "&exclude_follower_demotion=false"; }
s6() { header "6  dry run, both false"; dry both "&skip_urp_demotion=false&exclude_follower_demotion=false"; }
s7() { header "7  EXECUTE, default flags"; execute default ""; }
s8() { header "8  EXECUTE, skip_urp_demotion=false"; execute noskipurp "&skip_urp_demotion=false"; }
s9() {
  header "9  let the lagging followers catch up"
  K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type topics --entity-name "$T" \
    --delete-config follower.replication.throttled.replicas
  local i; for i in $(seq 1 60); do
    isr_has "$T" 1 3 && isr_has "$T" 2 3 && isr_has "$T" 3 2 && isr_has "$T" 3 3 && break; sleep 2
  done
  echo "  caught up after ~$((i * 2)) s"; python3 prdemote/show.py
}
s10() {
  header "10  undo the demotion"
  [ -f "$SNAP" ] || { echo "  no $SNAP: build first (item 1)"; exit 1; }
  [ "$(exec_state)" = NO_TASK_IN_PROGRESS ] || { echo "  FATAL: executor is $(exec_state)"; exit 1; }
  python3 pr18/snap.py restore "$SNAP" | sed 's/^/  /' || true
  python3 prdemote/show.py
}
s11() {
  header "11  CLEAN"
  [ "$(exec_state)" = NO_TASK_IN_PROGRESS ] || [ "$(exec_state)" = UNREACHABLE ] || { echo "  FATAL: executor is $(exec_state)"; exit 1; }
  [ -f "$SNAP" ] && { python3 pr18/snap.py restore "$SNAP" >/dev/null 2>&1 || true; echo "  order + leaders restored"; }
  docker rm -f "$TRICKLE" >/dev/null 2>&1 || true
  local t; for t in $(scratch_topics); do K kafka-topics.sh --bootstrap-server kafka1:9092 --delete --topic "$t" >/dev/null; echo "  deleted $t"; done
  local b; for b in 2 3; do
    if K kafka-configs.sh --bootstrap-server kafka1:9092 --describe --entity-type brokers --entity-name $b | grep -q follower.replication.throttled.rate; then
      K kafka-configs.sh --bootstrap-server kafka1:9092 --alter --entity-type brokers --entity-name $b --delete-config follower.replication.throttled.rate
    fi
  done
  rm -f "$SNAP"
  sleep 5; ./elect.sh >/dev/null 2>&1 || true
  echo "  throttles now:"; python3 pr25/throttles.py | sed 's/^/  /'
}

s12() {
  header "12  dry runs: topic filters on the disk demotion (skip_urp_demotion=false)"
  dry excluded "&skip_urp_demotion=false&excluded_topics=lab-pr37-.%2A"
  dry included "&skip_urp_demotion=false&included_topics=lab-prdemote-urp"
  need_cell
  local code; code=$(fetch "$D/dry/both.json" "$Q&dryrun=true&json=true&excluded_topics=big&included_topics=hot")
  echo "  both excluded_topics and included_topics -> HTTP $code: $(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("errorMessage","")[:160])' "$D/dry/both.json" 2>/dev/null || true)"
}

case "${1:-}" in
  "") menu ;;
  [1-9]|10|11|12) "s$1" ;;
  *) menu; exit 1 ;;
esac
