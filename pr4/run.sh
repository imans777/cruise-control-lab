#!/usr/bin/env bash
# PR #4 "Honor destination_broker_ids in replica swaps"
#   https://github.com/imans777/cruise-control/pull/4      head a9ae012e, base b2bea48e
#
#   ./pr4/run.sh           the scenarios, numbered
#   ./pr4/run.sh N         scenario N on the PR, then on the base     (SIDES="pr" for one side)
#   ./pr4/run.sh all       prep, every scenario on both sides, cleanup (4.5 min measured)
#   ./pr4/run.sh prep      freeze the load, plan the skew, create the two scratch topics
#   ./pr4/run.sh cleanup   delete the scratch topics, put the load back
#
# The change: GoalUtils.eligibleReplicasForSwap now returns nothing when destination_broker_ids
# is set and either end of a swap is unlisted. Swaps are the resource distribution goals' FALLBACK,
# so the cluster is built (pr4/skew.py) so that the ONLY DiskUsageDistributionGoal fix is a swap of
# lab-pr4-a (broker 1) with lab-pr4-b (broker 2). Then:
#   no destination / {1,2,3} / {1,2}  -> the swap, on both builds (the premise: run FIRST)
#   {3}                                -> base swaps anyway (replicas land on 1 and 2); PR: nothing
#
# INTRUSIVE: the producers and consumer groups are stopped for the whole run (sizes must not
# drift by more than the 60 MB margins) and put back on exit, including on Ctrl-C.
. "$(dirname "$0")/../lib.sh"
PRN=4; . "$LAB/prkit.sh"
EXCL='excluded_topics=%5E%28%3F%21lab-pr4-%29.%2A'           # ^(?!lab-pr4-).*  : only the scratch topics move
G="goals=DiskUsageDistributionGoal"

LOAD_STOPPED_BY_US=0
restore_load() {
  [ "$LOAD_STOPPED_BY_US" = 1 ] || return 0
  LOAD_STOPPED_BY_US=0; hr; echo "putting the producers and consumer groups back"
  ./load.sh >/dev/null 2>&1 && echo "  load restored ($(docker ps --format '{{.Names}}' | grep -c 'cclab-\(prod\|cons\)-') containers)" || echo "  WARNING: ./load.sh failed -- run it by hand"
}
freeze() {
  if docker ps --format '{{.Names}}' | grep -q 'cclab-prod-'; then
    echo "  INTRUSIVE: stopping the producers and consumer groups (sizes must not drift); they come back on exit"
    LOAD_STOPPED_BY_US=1; trap restore_load EXIT INT TERM
    ./stop-load.sh | sed 's/^/  /'
  fi
  python3 pr10/sizes.py wait 2>&1 | tail -1 | sed 's/^/  /' || true
}
need() {
  [ "$(cell)" = "$1" ] && return 0
  ./pr4/cc.sh "$1" 2>&1 | { grep -E 'answering|FATAL|NEVER' || true; } | sed 's/^/  /'
  [ "$(cell)" = "$1" ] || { echo "  FATAL: :9090 is not '$1'"; exit 1; }
  echo "  warming up (6-8 min with NoopSampleStore)"; wait_model_ready $((NPARTS + 2)) 900 >/dev/null || exit 1; modelok
  python3 pr4/skew.py verify | sed 's/^/  /' || { echo "  FATAL: the skew does not hold in the model -- not a finding, re-plan"; exit 1; }
}
ask() {  # ask <tag> <GET|POST> <query> [dest] [expect] -- capture, classify, count swap lines
  local tag="$1" m="$2" q="$3" dest="${4:-}" exp="${5:-}" off code out
  out="$D/$(cell)/$tag.json"; mkdir -p "$D/$(cell)"
  assert_cell "$(cell)"
  off=$(log_offset)
  if [ "$m" = GET ]; then code=$(get "$out" "$q"); else code=$(fetch "$out" "$q"); fi
  local swaps; swaps=$(log_since "$off" | grep -a 'Trying to apply legit and self-satisfied swap' | grep -c ', SWAP)' || true)
  echo "  [$(cell)] $tag  HTTP $code  inter-broker swaps tried: $swaps"
  python3 pr4/stray.py "$out" --dest "$dest" ${exp:+--expect $exp} | sed 's/^/    /' || true
}
header() { hr; echo "[$(cell)] PR #4 scenario $1"; hr; }

s1() {
  header "1  PREMISE control: the 1<->2 swap still happens with no destination, with {1,2,3}, with {1,2}"
  ask s1-none GET "proposals?$G&$EXCL&json=true&verbose=true" "" clean
  ask s1-123  GET "proposals?$G&$EXCL&destination_broker_ids=1,2,3&json=true&verbose=true" "1,2,3" clean
  ask s1-12   GET "proposals?$G&$EXCL&destination_broker_ids=1,2&json=true&verbose=true" "1,2" clean
}
s2() {
  header "2  HEADLINE: GET /proposals, DiskUsageDistributionGoal, destination_broker_ids=3"
  local t; for t in 1 2 3; do ask "s2-t$t" GET "proposals?$G&destination_broker_ids=3&$EXCL&json=true&verbose=true" 3; done
}
s3() {
  header "3  half-listed sets: {1,3} (partner unlisted), {2,3} and {2} (source unlisted)"
  local d; for d in 1,3 2,3 2; do ask "s3-${d/,/}" GET "proposals?$G&destination_broker_ids=$d&$EXCL&json=true&verbose=true" "$d"; done
}
s4() {
  header "4  the same through POST /rebalance dryrun=true (RebalanceRunnable), dest=3 and the {1,2} control"
  ask s4-3  POST "rebalance?dryrun=true&$G&skip_hard_goal_check=true&destination_broker_ids=3&$EXCL&json=true&verbose=true" 3
  ask s4-12 POST "rebalance?dryrun=true&$G&skip_hard_goal_check=true&destination_broker_ids=1,2&$EXCL&json=true&verbose=true" 1,2 clean
}
s5() {
  header "5  residual gap: goals=KafkaAssignerDiskUsageDistributionGoal + destination_broker_ids=3, kafka_assigner NOT set"
  ask s5-assigner GET "proposals?goals=KafkaAssignerDiskUsageDistributionGoal&destination_broker_ids=3&$EXCL&json=true&verbose=true" 3
  local code; code=$(get "$D/$(cell)/s5-assignermode.json" "proposals?kafka_assigner=true&destination_broker_ids=3&json=true")
  echo "  kafka_assigner=true + destination_broker_ids: HTTP $code $(head -c 220 "$D/$(cell)/s5-assignermode.json")"
}
s6() {
  header "6  realistic: DEFAULT goals, every topic movable, destination_broker_ids=3 (3 trials) + no-destination control"
  local t; for t in 1 2 3; do ask "s6-dest3-t$t" POST "rebalance?dryrun=true&destination_broker_ids=3&json=true&verbose=true" 3; done
  for t in 1 2; do ask "s6-none-t$t" POST "rebalance?dryrun=true&ignore_proposal_cache=true&json=true&verbose=true" ""; done
}
s7() {
  header "7  CONTROL: rebalance_disk=true with destination_broker_ids=3 (the intra-broker path is not touched)"
  local t; for t in 1 2; do ask "s7-t$t" POST "rebalance?dryrun=true&rebalance_disk=true&destination_broker_ids=3&json=true&verbose=true" ""; done
}
s8() {
  header "8  REST error paths for destination_broker_ids (identical on both builds)"
  local q n=0
  for q in "GET proposals?destination_broker_ids=99&ignore_proposal_cache=true&json=true" \
           "GET proposals?destination_broker_ids=abc&json=true" \
           "GET proposals?destination_broker_ids=&json=true" \
           "POST remove_broker?brokerid=1&destination_broker_ids=1&dryrun=true&json=true" \
           "POST remove_broker?brokerid=1&destination_broker_ids=3&dryrun=true&json=true" \
           "POST rebalance?$G&destination_broker_ids=3&dryrun=true&json=true"; do
    n=$((n + 1)); local m=${q%% *} u=${q#* } out="$D/$(cell)/s8-$n.json" code
    if [ "$m" = GET ]; then code=$(get "$out" "$u"); else code=$(fetch "$out" "$u"); fi
    echo "  ($n) $m ${u%%&json*}  -> HTTP $code  $(python3 -c 'import json,sys
try: print(json.load(open(sys.argv[1])).get("errorMessage","")[:170].replace("\n"," "))
except Exception: print(open(sys.argv[1]).read()[:170])' "$out")"
  done
}
s9() {
  header "9  EXECUTE the headline: POST /rebalance dryrun=false, dest=3, isolated goal, scratch topics only"
  local s; s=$(cell)
  ask s9-guard POST "rebalance?dryrun=true&$G&skip_hard_goal_check=true&destination_broker_ids=3&$EXCL&json=true&verbose=true" 3
  local n; n=$(python3 -c 'import json,sys; print(len(json.load(open(sys.argv[1]))["proposals"]))' "$D/$s/s9-guard.json")
  if [ "$s" = pr ] && [ "$n" != 0 ]; then echo "  REFUSED: the PR guard dry run is not empty"; return 1; fi
  if [ "$s" = base ] && [ "$n" != 2 ]; then echo "  REFUSED: the base guard dry run is not exactly the a/b swap"; return 1; fi
  echo "  before: $(leaders | grep lab-pr4 | tr '\n' ' ')"
  local res; res=$(execute_once "$D/$s/s9-exec.json" "rebalance?dryrun=false&$G&skip_hard_goal_check=true&destination_broker_ids=3&$EXCL&json=true&verbose=true")
  echo "  POST once: HTTP ${res%% *}"; sleep 3
  local secs; secs=$(wait_idle 600) && echo "  executor idle after ${secs}s (state now $(exec_state))"
  echo "  after:  $(leaders | grep lab-pr4 | tr '\n' ' ')"
  python3 pr4/skew.py status | sed 's/^/  /'
}
s10() {
  header "10 static: the spec, the docs and the test-only part (no Cruise Control)"
  local sha t
  for sha in b2bea48e a9ae012e; do
    for t in rebalance proposals removeBroker; do
      echo "  $sha $t.yaml destination_broker_ids items: $(git -C $BUILDS_DIR/cruise-control-main show "$sha:cruise-control/src/main/resources/yaml/endpoints/$t.yaml" 2>/dev/null \
        | grep -A8 'name: destination_broker_ids' | grep -E 'type|format' | tr -s ' ' | tr '\n' ' ' || echo '?')"
    done
    echo "  $sha REST-APIs.md row: $(git -C $BUILDS_DIR/cruise-control-main show "$sha:docs/wiki/User Guide/REST-APIs.md" | grep -m3 'destination_broker_ids' | tr -s ' ' | cut -c1-150 | tr '\n' '|')"
  done
  git -C $BUILDS_DIR/cruise-control-main diff --stat b2bea48e a9ae012e | sed 's/^/  /'
}

# ---- 11-16: TIERED brokers. Broker 1 is "1G", brokers 2-3 "10G" (pr4/tiers.py), hot is on all three,
# only hot may move, destination_broker_ids = the 10G brokers. The load RUNS (network is the resource).
EXCL_HOT='excluded_topics=%5E%28%3F%21hot%24%29.%2A'          # ^(?!hot$).*  : only hot moves
NETG="goals=NetworkInboundCapacityGoal,NetworkOutboundCapacityGoal,NetworkInboundUsageDistributionGoal,NetworkOutboundUsageDistributionGoal"
tiers() {
  hr; echo "tiers: load running, swap scratch topics gone, broker 1 = 1G and brokers 2-3 = 10G"
  if ! docker ps --format '{{.Names}}' | grep -q 'cclab-prod-'; then echo "  starting the load (the tiers are about network)"; ./load.sh >/dev/null 2>&1; fi
  if [ -n "$(K kafka-topics.sh --bootstrap-server kafka1:9092 --list 2>/dev/null | grep '^lab-pr4-' || true)" ]; then
    echo "  deleting lab-pr4-a/b (scenarios 1-9 recreate them)"; python3 pr4/skew.py delete | sed 's/^/  /'
  fi
  if [ ! -f pr4/capacity-tiers.json ] || [ "${REPLAN:-0}" = 1 ]; then python3 pr4/tiers.py plan | sed 's/^/  /'; fi
  python3 pr4/tiers.py status | tail -1 | sed 's/^/  /'
}
need_tiers() {  # gates on the model even when the cell is already serving: it may have JUST started
  if [ "$(cell)" != "$1" ]; then
    ./pr4/cc.sh "$1" 2>&1 | { grep -E 'answering|FATAL|NEVER' || true; } | sed 's/^/  /'
    [ "$(cell)" = "$1" ] || { echo "  FATAL: :9090 is not '$1'"; exit 1; }
  fi
  python3 plan/model_ready.py "$NPARTS" >/dev/null 2>&1 || echo "  warming up (~2 min with the load running)"
  wait_model_ready "$NPARTS" 900 >/dev/null || exit 1; modelok
  python3 pr4/tiers.py verify | sed 's/^/  /' || { echo "  FATAL: the tiers do not hold in the model -- REPLAN=1 ./pr4/run.sh tiers"; exit 1; }
}
tiers_ask() {  # tiers_ask <tag> <GET|POST> <query> [dest] -- capture, count swap lines, judge the plan
  local tag="$1" m="$2" q="$3" dest="${4:-}" off code out swaps
  out="$D/$(cell)/$tag.json"; mkdir -p "$D/$(cell)"
  assert_cell "$(cell)"
  off=$(log_offset)
  if [ "$m" = GET ]; then code=$(get "$out" "$q"); else code=$(fetch "$out" "$q"); fi
  swaps=$(log_since "$off" | grep -a 'Trying to apply legit and self-satisfied swap' | grep -c ', SWAP)' || true)
  echo "  [$(cell)] $tag  HTTP $code  inter-broker swaps tried: $swaps"
  python3 pr4/tiers.py check "$out" --dest "$dest" | sed 's/^/    /' || true
}
s11() {
  header "11 YOUR SCENARIO: default goals, only hot movable, destination_broker_ids=2,3 (the 10G brokers), 2 trials"
  local t; for t in 1 2; do tiers_ask "s11-t$t" POST "rebalance?dryrun=true&destination_broker_ids=2,3&$EXCL_HOT&json=true&verbose=true" 2,3; done
}
s12() {
  header "12 CONTROL: the same with NO destination_broker_ids -- what Cruise Control does unconstrained"
  tiers_ask s12-none POST "rebalance?dryrun=true&$EXCL_HOT&json=true&verbose=true" ""
}
s13() {
  header "13 network goals ONLY (no replica-count goals), destination_broker_ids=2,3"
  tiers_ask s13-net POST "rebalance?dryrun=true&$NETG&skip_hard_goal_check=true&destination_broker_ids=2,3&$EXCL_HOT&json=true&verbose=true" 2,3
}
s14() {
  header "14 remove_broker 1 -> 2,3: the endpoint that DOES empty a broker (excluded_topics does not protect its replicas)"
  tiers_ask s14-remove POST "remove_broker?brokerid=1&destination_broker_ids=2,3&dryrun=true&$EXCL_HOT&json=true&verbose=true" 2,3
}
s15() {
  header "15 demote_broker 1: leadership only -- replicas stay, so hot still replicates into the 1G broker"
  tiers_ask s15-demote POST "demote_broker?brokerid=1&dryrun=true&json=true&verbose=true" ""
}
s16() {
  header "16 EXECUTE scenario 11 (dryrun=false), guarded: the dry run must touch only hot and add nothing to broker 1"
  local s; s=$(cell)
  tiers_ask s16-guard POST "rebalance?dryrun=true&destination_broker_ids=2,3&$EXCL_HOT&json=true&verbose=true" 2,3
  python3 - "$D/$s/s16-guard.json" <<'PY' || { echo "  REFUSED: the guard dry run touches another topic or adds a replica to broker 1"; return 1; }
import json, sys
p = json.load(open(sys.argv[1]))["proposals"]
sys.exit(0 if p and all(x["topicPartition"]["topic"] == "hot" and 1 not in set(x["newReplicas"]) - set(x["oldReplicas"]) for x in p) else 1)
PY
  echo "  before:"; python3 pr4/tiers.py status | tail -1 | sed 's/^/    /'
  local res; res=$(execute_once "$D/$s/s16-exec.json" "rebalance?dryrun=false&destination_broker_ids=2,3&$EXCL_HOT&json=true&verbose=true")
  echo "  POST once: HTTP ${res%% *}"; sleep 3
  local secs; secs=$(wait_idle 900) && echo "  executor idle after ${secs}s (state now $(exec_state))"
  echo "  after:"; python3 pr4/tiers.py status | sed 's/^/    /'
  echo "  NOTE: hot is no longer in its START placement -- ./pr4/run.sh cleanup puts it back"
}

prep() {
  hr; echo "prep: freeze the load, plan the skew, create lab-pr4-a / lab-pr4-b"
  freeze
  if [ -z "$(K kafka-topics.sh --bootstrap-server kafka1:9092 --list 2>/dev/null | grep '^lab-pr4-' || true)" ]; then
    python3 pr4/skew.py plan | sed 's/^/  /'
    python3 pr4/skew.py create | sed 's/^/  /'
  else
    echo "  scratch topics exist; keeping them and the capacity file"; python3 pr4/skew.py status | sed 's/^/  /'
  fi
}
cleanup() {
  hr; echo "cleanup: delete the scratch topics, put the load back"
  if [ -n "$(K kafka-topics.sh --bootstrap-server kafka1:9092 --list 2>/dev/null | grep '^lab-pr4-' || true)" ]; then
    python3 pr4/skew.py delete | sed 's/^/  /'
  fi
  if docker ps --format '{{.Names}}' | grep -q 'cclab-prod-'; then :; else LOAD_STOPPED_BY_US=1; restore_load; fi
  reset_lab
}
run_one() {
  local n="$1" sd
  [ "$n" = 10 ] && { s10; return; }
  if [ "$n" -ge 11 ]; then
    tiers; for sd in ${SIDES:-pr base}; do need_tiers "tiers-$sd"; "s$n"; done; return
  fi
  prep
  for sd in ${SIDES:-pr base}; do need "$sd"; "s$n"; done
}
usage() {
  cat <<TXT
PR #4 -- honor destination_broker_ids in replica swaps   (head a9ae012e, base b2bea48e)
  :9090 is serving: $(cell)     switch: ./pr4/cc.sh pr|base
  Each scenario runs on the PR, then on the base (SIDES="pr" for one). Load is FROZEN while it runs.

   1  PREMISE: the a<->b swap happens with no dest, {1,2,3}, {1,2} -- both builds        ~3 min/side
   2  HEADLINE: /proposals dest=3: base swaps onto 1 and 2; PR proposes nothing           ~2 min/side
   3  half-listed {1,3} {2,3} {2}: base strays, PR nothing                                ~2 min/side
   4  the same via POST /rebalance dryrun=true                                            ~2 min/side
   5  residual gap: goals=KafkaAssignerDiskUsageDistributionGoal ignores dest on BOTH       ~1 min/side
   6  realistic: default goals, every topic movable, dest=3                                ~5 min/side
   7  CONTROL: rebalance_disk=true + dest=3 (intra path untouched)                         ~2 min/side
   8  REST error paths (identical)                                                         ~2 min/side
   9  EXECUTE dest=3: base moves replicas onto 1 and 2; PR executes nothing                ~3 min/side  EXECUTES
  10  static: spec types, docs row, test-only diff                                         ~1 min

  TIERED brokers -- broker 1 "1G", brokers 2-3 "10G", hot on all three; load RUNS; dest = 2,3:
  11  YOUR SCENARIO: default goals, only hot movable -- what is left on the 1G broker?     ~3 min/side
  12  CONTROL: the same without destination_broker_ids                                    ~1 min/side
  13  network goals only (no replica-count goals) -- how far network alone drains it       ~1 min/side
  14  remove_broker 1 -> 2,3: the endpoint that empties a broker (all topics)              ~1 min/side
  15  demote_broker 1: leadership off the 1G broker, replicas stay                         ~1 min/side
  16  EXECUTE 11 (guarded: only hot, nothing added to broker 1)                            ~3 min/side  EXECUTES

  ./pr4/run.sh N | all | prep | tiers | cleanup
TXT
}
case "${1:-}" in
  [1-9]|1[0-6]) run_one "$1" ;;
  tiers) tiers ;;
  all) s10; prep
       need pr;   for n in 1 2 3 4 5 6 7 8 9; do "s$n" || echo "  scenario $n FAILED"; done
       need base; for n in 1 2 3 4 5 6 7 8 9; do "s$n" || echo "  scenario $n FAILED"; done
       cleanup ;;
  prep) prep; trap - EXIT; echo "  NOTE: the load stays STOPPED until ./pr4/run.sh cleanup" ;;
  cleanup) cleanup ;;
  *) usage ;;
esac
