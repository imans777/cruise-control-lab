#!/usr/bin/env bash
# PR #18 "Honor excluded_topics in demote_broker requests"
#   https://github.com/imans777/cruise-control/pull/18      head 15977e0f, base b2bea48e
#
#   ./pr18/run.sh          the scenarios, numbered
#   ./pr18/run.sh N        scenario N on the PR, then on the base   (SIDES="pr" for one side)
#   ./pr18/run.sh all      PR 1-9, PR two-step 10, base 1-6 + 9
#
# demote_broker gains excluded_topics: partitions of matching topics keep their leader on the
# demoted broker (or disk) and their replica order. On the base any request carrying the parameter
# is a 400 "Unrecognized endpoint parameters". The semantics that are NOT new but now reachable:
# the requested pattern REPLACES topics.excluded.from.partition.movement (__.*), it is a FULL match,
# and the PR honours exclusion only when the parameter is PRESENT -- so an empty or non-matching
# pattern demotes everything, internal topics included.
# Every dry run is checked against pr18/expect.py, which predicts the proposals from a snapshot
# taken seconds before. Demotions move no data; the only executions (7, 8) are restored exactly.
. "$(dirname "$0")/../lib.sh"
PRN=18; . "$LAB/prkit.sh"
need() {
  [ "$(cell)" = "$1" ] && return 0
  ./pr18/cc.sh "$1" 2>&1 | { grep -E 'answering|FATAL|NEVER' || true; } | sed 's/^/  /'
  [ "$(cell)" = "$1" ] || { echo "  FATAL: :9090 is not '$1'"; exit 1; }
}
o() { mkdir -p "$D/$(cell)"; echo "$D/$(cell)/$1.json"; }
snap() { python3 pr18/snap.py save "$(o "$1")" >/dev/null; echo "$(o "$1")"; }
dry() {  # dry <tag> <query> -- one demote dry run, its code and error
  summ "$1" "$(fetch "$(o "$1")" "$2&dryrun=true&verbose=true&json=true")"
}
summ() {  # summ <tag> <http code> -- one line: proposals, excluded topics, goal statuses, or the error
  printf '  %-26s HTTP %s  %s\n' "$1" "$2" "$(python3 -c 'import json,sys
try:
  d=json.load(open(sys.argv[1]))
  print(d["errorMessage"][:200].replace("\n"," ") if "errorMessage" in d else "%d proposals, excluded %s, %s" % (len(d["proposals"]), sorted(d["summary"]["excludedTopics"]), [g["status"] for g in d["goalSummary"]]))
except Exception as e: print(open(sys.argv[1]).read()[:160])' "$(o "$1")")"
}
check() {  # check <tag> <snap> <expect.py args...> -- only where the answer is a plan
  local f; f=$(o "$1"); shift; local s="$1"; shift
  python3 -c 'import json,sys; sys.exit(0 if "proposals" in json.load(open(sys.argv[1])) else 1)' "$f" 2>/dev/null || return 0
  python3 pr18/expect.py "$s" "$f" "$@" | tail -3 | sed 's/^/  /' || true
}
ready18() { wait_model_ready "$NPARTS" 600 >/dev/null || exit 1; ./elect.sh >/dev/null 2>&1 || true; }
header() { hr; echo "[$(cell)] PR #18 scenario $1"; hr; }

s1() {
  header "1  excluded_topics accepted and honoured on a broker demotion (dry run)"
  ready18; local s; s=$(snap s1-snap)
  dry s1-hot "demote_broker?brokerid=1&excluded_topics=hot"; check s1-hot "$s" --broker 1 --pattern hot
}
s2() {
  header "2  CONTROL: a demotion WITHOUT excluded_topics -- identical on both builds"
  ready18; local s; s=$(snap s2-snap)
  dry s2-full "demote_broker?brokerid=1"; check s2-full "$s" --broker 1 --pattern NONE
}
s3() {
  header "3  regex semantics: replaces __.*, full match, multi-topic, empty, non-matching, everything, case"
  ready18; local s; s=$(snap s3-snap)
  dry s3a-hot-internal "demote_broker?brokerid=1&excluded_topics=hot%7C__.%2A"; check s3a-hot-internal "$s" --broker 1 --pattern 'hot|__.*'
  dry s3b-hot-idle-big "demote_broker?brokerid=1&excluded_topics=hot%7Cidle%7Cbig"; check s3b-hot-idle-big "$s" --broker 1 --pattern 'hot|idle|big'
  dry s3c-ho "demote_broker?brokerid=1&excluded_topics=ho"; check s3c-ho "$s" --broker 1 --pattern ho
  dry s3d-nosuch "demote_broker?brokerid=1&excluded_topics=nosuchtopic"; check s3d-nosuch "$s" --broker 1 --pattern nosuchtopic
  dry s3e-empty "demote_broker?brokerid=1&excluded_topics="; check s3e-empty "$s" --broker 1 --pattern '(?!)'
  dry s3f-all "demote_broker?brokerid=1&excluded_topics=.%2A"; check s3f-all "$s" --broker 1 --pattern '.*'
  dry s3g-noskipurp "demote_broker?brokerid=1&skip_urp_demotion=false&excluded_topics=hot"; check s3g-noskipurp "$s" --broker 1 --pattern hot --no-skip-urp
  dry s3h-UPPER "demote_broker?brokerid=1&EXCLUDED_TOPICS=hot"; check s3h-UPPER "$s" --broker 1 --pattern hot
}
s4() {
  header "4  follower reorders (exclude_follower_demotion=false) with and without excluded_topics=big"
  ready18; local s; s=$(snap s4-snap)
  dry s4a-followers "demote_broker?brokerid=1&exclude_follower_demotion=false"; check s4a-followers "$s" --broker 1 --pattern NONE --follower-demotion
  dry s4b-followers-big "demote_broker?brokerid=1&exclude_follower_demotion=false&excluded_topics=big"; check s4b-followers-big "$s" --broker 1 --pattern big --follower-demotion
}
s5() {
  header "5  DISK-level demotion (brokerid_and_logdirs) honours excluded_topics, followers too"
  ready18; local s; s=$(snap s5-snap); local d
  for d in d1 d2 d3 d4; do
    local tops; tops=$(python3 -c 'import json,sys; s=json.load(open(sys.argv[1])); print(sorted({k.split("@")[0].rsplit("-",1)[0] for k,v in s["dirs"].items() if k.endswith("@1") and v.endswith(sys.argv[2])}))' "$s" "/$d")
    echo "  b1/$d holds topics $tops"
    dry "s5-$d" "demote_broker?brokerid_and_logdirs=1-/var/lib/kafka/$d"; check "s5-$d" "$s" --broker 1 --logdir "/var/lib/kafka/$d" --pattern NONE
    local first; first=$(echo "$tops" | python3 -c 'import ast,sys; t=[x for x in ast.literal_eval(sys.stdin.read()) if not x.startswith("__")]; print(t[0] if t else "")')
    if [ -n "$first" ]; then
      dry "s5-$d-ex-$first" "demote_broker?brokerid_and_logdirs=1-/var/lib/kafka/$d&excluded_topics=$first"; check "s5-$d-ex-$first" "$s" --broker 1 --logdir "/var/lib/kafka/$d" --pattern "$first"
    fi
  done
  dry s5-d1-followers "demote_broker?brokerid_and_logdirs=1-/var/lib/kafka/d1&exclude_follower_demotion=false"; check s5-d1-followers "$s" --broker 1 --logdir /var/lib/kafka/d1 --pattern NONE --follower-demotion
  dry s5-d1-followers-big "demote_broker?brokerid_and_logdirs=1-/var/lib/kafka/d1&exclude_follower_demotion=false&excluded_topics=big"; check s5-d1-followers-big "$s" --broker 1 --logdir /var/lib/kafka/d1 --pattern big --follower-demotion
}
s6() {
  header "6  error paths through REST with excluded_topics (bad regex, no target, bad logdir)"
  dry s6a-badregex "demote_broker?brokerid=1&excluded_topics=%28"
  dry s6a-control "rebalance?excluded_topics=%28"
  dry s6b-notarget "demote_broker?excluded_topics=hot"
  dry s6c-badlogdir "demote_broker?brokerid_and_logdirs=1-/var/lib/kafka/d9&excluded_topics=.%2A"
  dry s6c-control "demote_broker?brokerid_and_logdirs=1-/var/lib/kafka/d9"
  echo "  executor: $(exec_state)"
}
s7() {
  header "7  EXECUTE with EVERY topic excluded: no execution starts, no demotion recorded (PR only)"
  [ "$(cell)" = pr ] || { local r; r=$(execute_once "$(o s7)" "demote_broker?brokerid=1&excluded_topics=.%2A&dryrun=false&json=true"); echo "  base: HTTP ${r%% *}"; return 0; }
  ready18; local s; s=$(snap s7-before); local off; off=$(log_offset)
  local r; r=$(execute_once "$(o s7)" "demote_broker?brokerid=1&excluded_topics=.%2A&dryrun=false&reason=lab-pr18-s7&verbose=true&json=true")
  echo "  POST once: HTTP ${r%% *} uuid ${r##* }"
  local i st; for i in $(seq 1 10); do st=$(exec_state); [ "$st" != NO_TASK_IN_PROGRESS ] && echo "    executor $st"; sleep 1; done
  log_since "$off" | grep -aE "already satisfied|Starting executing balancing" | short | sed 's/^/    /' || true
  echo "  recentlyDemotedBrokers: $(curl -s "$CC/state?substates=executor&json=true" | python3 -c 'import json,sys; print(json.load(sys.stdin)["ExecutorState"].get("recentlyDemotedBrokers","<absent>"))')"
  python3 pr18/snap.py diff "$s" | tail -1
}
s8() {
  header "8  EXECUTE a PARTIAL demotion (excluded hot|__.*, follower demotion on): Kafka changes only the rest (PR only)"
  [ "$(cell)" = pr ] || { echo "  base cannot produce a partial demotion (400, scenario 1)"; return 0; }
  echo "  INTRUSIVE: moves leadership of broker 1's non-hot, non-internal partitions; zero data; restored at the end"
  ready18; local s; s=$(snap s8-before)
  dry s8-dry "demote_broker?brokerid=1&excluded_topics=hot%7C__.%2A&exclude_follower_demotion=false"; check s8-dry "$s" --broker 1 --pattern 'hot|__.*' --follower-demotion
  local off; off=$(log_offset)
  local r; r=$(execute_once "$(o s8-exec)" "demote_broker?brokerid=1&excluded_topics=hot%7C__.%2A&exclude_follower_demotion=false&dryrun=false&reason=lab-pr18-s8&json=true")
  echo "  POST once: HTTP ${r%% *}"; sleep 3; local secs; secs=$(wait_idle 300) && echo "  idle after ${secs}s"
  local a; a=$(snap s8-after); python3 pr18/snap.py diff "$s" "$a"
  echo "  future dirs: $(ls -d "$LAB"/b*/d*/*-future 2>/dev/null | wc -l | tr -d ' ')"
  log_since "$off" | grep -aE 'Starting [0-9]+ (inter-broker|leadership)|MB have been moved' | short | tail -3 | sed 's/^/    /' || true
  echo "  waiting 75 s (> Kafka's 60 s auto leader rebalance)"; sleep 75
  local a2; a2=$(snap s8-after75); python3 pr18/snap.py diff "$a" "$a2" | tail -1
  echo "  recentlyDemotedBrokers: $(curl -s "$CC/state?substates=executor&json=true" | python3 -c 'import json,sys; print(json.load(sys.stdin)["ExecutorState"].get("recentlyDemotedBrokers","<absent>"))')"
  dry s8-demote2-excl-recent "demote_broker?brokerid=2&exclude_recently_demoted_brokers=true"
  dry s8-demote2 "demote_broker?brokerid=2"
  echo "  restore:"; python3 pr18/snap.py restore "$s" | tail -2
}
s9() {
  header "9  CONTROL: rebalance?goals=PreferredLeaderElectionGoal still ignores excluded_topics (both builds)"
  ready18; local s; s=$(snap s9-before)
  # make idle-0 and big-0 non-preferred (reorder only, leader stays) -- a 60 s window before Kafka re-elects
  python3 - <<'PY' | docker compose exec -T kafka1 bash -c 'cat > /tmp/pr18-unprefer.json'
import json, re, subprocess
out = subprocess.run(["docker", "compose", "exec", "-T", "kafka1", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka1:9092",
                      "--describe", "--topic", "idle|big"], capture_output=True, text=True).stdout
parts = []
for m in re.finditer(r"Topic: (idle|big)\s+Partition: 0\s+Leader: \S+\s+Replicas: (\S+)", out):
    r = [int(x) for x in m.group(2).split(",")]
    parts.append({"topic": m.group(1), "partition": 0, "replicas": r[1:] + r[:1]})
print(json.dumps({"version": 1, "partitions": parts}))
PY
  K kafka-reassign-partitions.sh --bootstrap-server kafka1:9092 --reassignment-json-file /tmp/pr18-unprefer.json --execute >/dev/null 2>&1
  sleep 12
  dry s9-A-excluded "rebalance?goals=PreferredLeaderElectionGoal&skip_hard_goal_check=true&excluded_topics=idle%7Cbig" &
  dry s9-B-plain "rebalance?goals=PreferredLeaderElectionGoal&skip_hard_goal_check=true"; wait
  python3 -c 'import json,sys
for f in sys.argv[1:]:
  d=json.load(open(f)); print("   ", f.rsplit("/",1)[1], sorted("%s-%s" % (p["topicPartition"]["topic"], p["topicPartition"]["partition"]) for p in d.get("proposals",[]) if p["topicPartition"]["topic"] in ("idle","big")))' "$(o s9-A-excluded)" "$(o s9-B-plain)" || true
  python3 pr18/snap.py restore "$s" | tail -1
}
s10() {
  header "10 two-step verification carries excluded_topics through the purgatory"
  local two="${1:-prtwo}"; need "$two"; ready18
  local f; f=$(o s10-submit); curl -sS -X POST -o "$f" "$CC/demote_broker?brokerid=1&excluded_topics=hot%7C__.%2A&dryrun=true&verbose=true&json=true"
  echo "  submit: $(head -c 300 "$f")"
  local id; id=$(python3 -c 'import json,sys
try: print(json.load(open(sys.argv[1]))["RequestInfo"][0]["Id"])
except Exception: print("")' "$f")
  [ -n "$id" ] || return 0
  curl -sS -X POST -o "$(o s10-approve)" "$CC/review?approve=$id&reason=lab-pr18-s10&json=true"
  # review_id must be the ONLY parameter (ParameterUtils.reviewId); the stored request supplies the rest
  local s; s=$(snap s10-snap)
  summ s10-result "$(fetch "$(o s10-result)" "demote_broker?review_id=$id")"; check s10-result "$s" --broker 1 --pattern 'hot|__.*'
  local code; code=$(curl -sS -X POST -o "$(o s10-mixed)" -w '%{http_code}' "$CC/demote_broker?review_id=$id&excluded_topics=idle")
  echo "  review_id + another parameter: HTTP $code $(head -c 200 "$(o s10-mixed)")"
}
run_one() {
  local n="$1" sd
  for sd in ${SIDES:-pr base}; do
    if [ "$n" = 10 ]; then s10 "${sd}two"; else need "$sd"; "s$n"; fi
  done
}
usage() {
  cat <<TXT
PR #18 -- excluded_topics on demote_broker   (head 15977e0f, base b2bea48e)
  :9090 is serving: $(cell)     switch: ./pr18/cc.sh pr|base|prtwo|basetwo
  Each scenario runs on the PR, then on the base (SIDES="pr" for one). Every plan is checked by pr18/expect.py.

   1  accepted and honoured (base: 400)                                            ~2 min/side
   2  CONTROL: without the parameter -- identical                                  ~1 min/side
   3  regex: replaces __.*, full match, empty, everything, case                    ~3 min/side
   4  follower reorders with and without excluded_topics                           ~1 min/side
   5  disk-level demotion honours it                                               ~3 min/side
   6  error paths (bad regex, no target, bad logdir)                               ~1 min/side
   7  EXECUTE with everything excluded: nothing runs, no history (PR)              ~2 min       EXECUTES
   8  EXECUTE a partial demotion; Kafka's auto rebalance; demotion history (PR)     ~5 min       EXECUTES
   9  CONTROL: rebalance with PreferredLeaderElectionGoal ignores it on both        ~2 min/side
  10  two-step verification carries it through the purgatory                       ~3 min/side
  ./pr18/run.sh N | all
TXT
}
case "${1:-}" in
  [1-9]|10) run_one "$1" ;;
  all) need pr;   for n in 1 2 3 4 5 6 7 8 9; do "s$n" || echo "  scenario $n FAILED"; done
       s10 prtwo
       need base; for n in 1 2 3 4 5 6 9; do "s$n" || echo "  scenario $n FAILED"; done
       s10 basetwo; need base; reset_lab ;;
  *) usage ;;
esac
