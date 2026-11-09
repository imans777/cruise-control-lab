#!/usr/bin/env bash
# PR #6 "Add included_topics parameter as an alternative to excluded_topics"
#   https://github.com/imans777/cruise-control/pull/6      head bf58b2c7, base b2bea48e
#
#   ./pr6/run.sh           the scenarios, numbered
#   ./pr6/run.sh N         scenario N on the base, then on the PR   (SIDES="pr" for one side)
#   ./pr6/run.sh all       prep, base 1-8 + 10 + 9 (disk failed), PR 9 + restore, PR 1-8 + 10
#   ./pr6/run.sh prep      the 12 scratch topics (puts broker 3 below the replica band)
#   ./pr6/run.sh cleanup   delete them, back to the clean START
#
# included_topics=<regex> means "only these topics may move": Cruise Control excludes every OTHER
# model topic, overriding topics.excluded.from.partition.movement. On the base build any request
# carrying it is an immediate 400 "Unrecognized endpoint parameters", so the A/B is: the PR's
# included_topics=P against base's equivalent excluded_topics=^(?!(P)$).* -- the same set must come
# out, by a different road. Every request is a fresh HTTP session (pr6/req.py), so no repeated
# request is answered from another's user task.
. "$(dirname "$0")/../lib.sh"
PRN=6; . "$LAB/prkit.sh"
NP=$((NPARTS + 12))
need() {
  [ "$(cell)" = "$1" ] && return 0
  ./pr6/cc.sh "$1" 2>&1 | { grep -E 'answering|FATAL|NEVER' || true; } | sed 's/^/  /'
  [ "$(cell)" = "$1" ] || { echo "  FATAL: :9090 is not '$1'"; exit 1; }
}
warm6() { wait_model_ready "$NP" 900 >/dev/null || { echo "  FATAL: model not ready"; exit 1; }; }
o() { mkdir -p "$D/$(cell)"; echo "$D/$(cell)/$1.json"; }
R() { local f; f=$(o "$1"); shift; python3 pr6/req.py "$f" "$@" || true; python3 pr6/plan.py show "$f"; }
# W <id> <METHOD> <endpoint> <P> [more params]: included_topics=P on the PR, the workaround on base
W() {
  local id="$1" m="$2" ep="$3" p="$4"; shift 4
  if [ "$(cell)" = pr ]; then R "$id" "$m" "$ep" "included_topics=$p" "$@"
  else R "$id-workaround" "$m" "$ep" "excluded_topics=^(?!($p)\$).*" "$@"; fi
}
header() { hr; echo "[$(cell)] PR #6 scenario $1"; hr; }

s1() {
  header "1  which endpoints ACCEPT included_topics (base: every one is a 400)"
  warm6
  R s1a GET proposals included_topics=hot verbose=true
  R s1b POST rebalance dryrun=true included_topics=hot verbose=true
  R s1c POST add_broker brokerid=3 dryrun=true included_topics=hot verbose=true
  local off; off=$(wc -c < "$(cur_out)" | tr -d " ")
  R s1d POST remove_broker brokerid=3 dryrun=true included_topics=hot
  tail -c "+$off" "$(cur_out)" | grep -a 'Optimization options' | cut -c1-260 | sed 's/^/    INFO: /' || true
  R s1e POST fix_offline_replicas dryrun=true included_topics=hot
  R s1f POST topic_configuration topic=lab-pr6-t01 replication_factor=3 dryrun=true included_topics=hot verbose=true
  R s1f2 POST topic_configuration topic=lab-pr6-t01 replication_factor=3 dryrun=true included_topics=lab-pr6-t01 verbose=true
  R s1g POST rebalance dryrun=true rebalance_disk=true included_topics=hot verbose=true
  echo "  controls -- still rejected on both:"
  R s1h POST remove_disks brokerid_and_logdirs=1-/var/lib/kafka/d4 dryrun=true included_topics=hot
  R s1i POST remove_disks brokerid_and_logdirs=1-/var/lib/kafka/d4 dryrun=true excluded_topics=hot
  R s1j POST demote_broker brokerid=1 dryrun=true included_topics=hot
  R s1k GET load included_topics=hot
  R s1l POST rebalance dryrun=true include_topics=hot
}
s2() {
  header "2  validation through REST: exclusivity, empty, bad regex, name case, duplicates, whitespace"
  R s2-1 POST rebalance dryrun=true included_topics=hot excluded_topics=big
  R s2-2 GET proposals included_topics=hot excluded_topics=big
  R s2-3 POST rebalance dryrun=true INCLUDED_TOPICS=hot Excluded_Topics=big
  R s2-4 POST rebalance dryrun=true included_topics=hot excluded_topics=
  R s2-5 POST rebalance dryrun=true included_topics=
  RAW='rebalance?dryrun=true&json=true&included_topics' python3 pr6/req.py "$(o s2-5b)" POST || true; python3 pr6/plan.py show "$(o s2-5b)"
  R s2-6 POST rebalance dryrun=true 'included_topics=('
  R s2-7 POST rebalance dryrun=true 'excluded_topics=('
  R s2-8 POST rebalance dryrun=true excluded_topics=
  R s2-9 POST rebalance dryrun=true included_topics=hot 'excluded_topics=('
  R s2-10 POST rebalance dryrun=true INCLUDED_TOPICS=hot
  RAW='rebalance?dryrun=true&json=true&included_topics=hot&included_topics=idle' python3 pr6/req.py "$(o s2-11a)" POST || true; python3 pr6/plan.py show "$(o s2-11a)"
  RAW='rebalance?dryrun=true&json=true&excluded_topics=hot&excluded_topics=idle' python3 pr6/req.py "$(o s2-11b)" POST || true; python3 pr6/plan.py show "$(o s2-11b)"
  R s2-12 POST rebalance dryrun=true 'included_topics= '
  if [ "$(cell)" = pr ]; then
    R s2-13 POST rebalance dryrun=false included_topics=hot excluded_topics=big
    echo "    executor after the dryrun=false 400: $(exec_state)"
  fi
}
s3() {
  header "3  regex semantics (full match, case-sensitive) and precedence over topics.excluded.from.partition.movement"
  warm6
  R s3-plain GET proposals verbose=true
  local p i=0
  for p in hot ho 'ho.*' HOT '(?i)HOT' 'hot|idle' 'lab-pr6-t0[1-4]' 'lab-pr6-.*' nosuchtopic '.*' __CruiseControlMetrics; do
    i=$((i + 1)); echo "  P = $p"
    W "s3-$i" GET proposals "$p" verbose=true
    [ "$(cell)" = pr ] && R "s3-$i-workaround" GET proposals "excluded_topics=^(?!($p)\$).*" verbose=true
    sleep 2
  done
}
s4() {
  header "4  the proposal cache: an included request is computed fresh and leaves the cache unpoisoned"
  warm6
  R s4-1a GET proposals verbose=true
  R s4-1b GET proposals verbose=true
  W s4-2 GET proposals idle verbose=true
  W s4-3 POST rebalance idle dryrun=true verbose=true
  R s4-5 GET proposals verbose=true
  echo "  plain-request excludedTopics before and after: $(python3 pr6/plan.py excluded "$(o s4-1a)") / $(python3 pr6/plan.py excluded "$(o s4-5)")"
}
s5() {
  header "5  CONTROL: requests WITHOUT included_topics behave the same on both builds"
  warm6; modelok
  R s5a GET proposals verbose=true
  R s5b POST rebalance dryrun=true verbose=true
  R s5c POST rebalance dryrun=true verbose=true 'excluded_topics=lab-pr6-.*|__.*'
  R s5d POST rebalance dryrun=true excluded_topics=
  R s5e POST demote_broker brokerid=2 dryrun=true verbose=true
  R s5f POST rebalance dryrun=true rebalance_disk=true verbose=true
}
s6() {
  header "6  plan restriction on a REAL imbalance (broker 3 below the band): replica AND leadership moves"
  warm6; python3 pr6/scratch.py status
  R s6a POST rebalance dryrun=true verbose=true
  W s6b POST rebalance 'lab-pr6-t0[1-4]' dryrun=true verbose=true; python3 pr6/plan.py assert-allowed "$(ls -t "$D/$(cell)"/s6b*.json | head -1)" 'lab-pr6-t0[1-4]' || true
  W s6c POST rebalance hot dryrun=true verbose=true;               python3 pr6/plan.py assert-allowed "$(ls -t "$D/$(cell)"/s6c*.json | head -1)" hot || true
  W s6d POST rebalance hot dryrun=true verbose=true destination_broker_ids=3
  W s6e POST add_broker 'lab-pr6-t0[1-4]' brokerid=3 dryrun=true verbose=true
}
s7() {
  header "7  JBOD: a rebalance_disk=true intra-broker plan restricted to the included topics"
  warm6; modelok
  R s7a POST rebalance dryrun=true rebalance_disk=true verbose=true
  local p; for p in hot big __consumer_offsets; do W "s7-$p" POST rebalance "$p" dryrun=true rebalance_disk=true verbose=true; done
}
s8() {
  header "8  remove_broker error paths: the included-RF check, precedence, the Tips text"
  local off; off=$(wc -c < "$(cur_out)" | tr -d " ")
  R s8a POST remove_broker brokerid=3 dryrun=true
  local p; for p in hot big '.*' lab-pr6-none; do W "s8-$p" POST remove_broker "$p" brokerid=3 dryrun=true; done
  tail -c "+$off" "$(cur_out)" | grep -a 'Optimization options' | sed -E 's/.*excludedTopics=\[([^]]*)\].*/\1/' | awk -F, '{print "    INFO excludedTopics count: " NF}' || true
}
pick_disk() {  # a log dir holding only RF<=2 non-internal replicas
  K kafka-log-dirs.sh --bootstrap-server kafka1:9092 --describe 2>/dev/null | tail -1 | python3 -c '
import json,sys,subprocess
d=json.load(sys.stdin)
for b in d["brokers"]:
  for l in b["logDirs"]:
    ps=[p["partition"] for p in l["partitions"]]
    if ps and not any(p.startswith(("__","big-")) for p in ps):
      print(b["broker"], l["logDir"].rsplit("/",1)[1], " ".join(sorted(ps))); sys.exit(0)'
}
s9_fail() {
  local pick; pick=$(pick_disk); [ -n "$pick" ] || { echo "  FATAL: no RF2-only disk"; return 1; }
  set -- $pick; S9B=$1; S9D=$2; shift 2
  echo "  INTRUSIVE: failing b$S9B/$S9D (holds: $*); faildisk.sh restore restarts broker $S9B"
  ./faildisk.sh "$S9B" "$S9D" | tail -1 | sed 's/^/  /'
  local i; for i in $(seq 1 30); do
    get "$D/dry/kcs.json" "kafka_cluster_state?json=true" >/dev/null 2>&1 || true
    python3 -c 'import json,sys; d=json.load(open(sys.argv[1]))["KafkaBrokerState"]; sys.exit(0 if any(v>0 for v in d.get("OfflineReplicaCountByBrokerId",{}).values()) else 1)' "$D/dry/kcs.json" 2>/dev/null && break
    sleep 5
  done
  echo "  CC sees: $(python3 -c 'import json,sys; d=json.load(open(sys.argv[1]))["KafkaBrokerState"]; print(d.get("OfflineReplicaCountByBrokerId"), d.get("OfflineLogDirsByBrokerId"))' "$D/dry/kcs.json")"
}
s9() {
  header "9  a FAILED log dir: offline replicas of NON-included topics are still relocated"
  warm6
  W s9a POST fix_offline_replicas lab-pr6-none dryrun=true verbose=true
  R s9a-excl POST fix_offline_replicas dryrun=true verbose=true 'excluded_topics=.*'
  W s9b POST fix_offline_replicas idle dryrun=true verbose=true
  R s9c POST fix_offline_replicas dryrun=true verbose=true
  W s9d POST rebalance lab-pr6-none dryrun=true verbose=true
}
s9_restore() { ./faildisk.sh restore | tail -2 | sed 's/^/  /'; wait_for_brokers >/dev/null; ./elect.sh >/dev/null 2>&1 || true; }
s10() {
  header "10 EXECUTE a rebalance with included_topics: only the included scratch partitions change in Kafka"
  warm6; modelok
  python3 pr6/snapshot.py save "before-$(cell)"
  if [ "$(cell)" = pr ]; then
    R s10-dry POST rebalance dryrun=true verbose=true 'included_topics=lab-pr6-t0[1-6]'
    local n; n=$(python3 -c 'import json,sys; print(len(json.load(open(sys.argv[1])).get("proposals",[])))' "$(o s10-dry)")
    [ "$n" -ge 1 ] || { echo "  premise failed: no proposal on t01..t06"; return 1; }
    python3 pr6/plan.py assert-allowed "$(o s10-dry)" 'lab-pr6-t0[1-6]' || return 1
  fi
  local res; res=$(execute_once "$(o s10-exec)" "rebalance?dryrun=false&json=true&reason=lab-pr6-s10&included_topics=lab-pr6-t0%5B1-6%5D")
  echo "  POST once: HTTP ${res%% *} $(head -c 160 "$(o s10-exec)")"
  sleep 3; local secs; secs=$(wait_idle 600) && echo "  idle after ${secs}s"
  python3 pr6/snapshot.py save "after-$(cell)"; python3 pr6/snapshot.py diff "before-$(cell)" "after-$(cell)"
}
prep() { hr; echo "prep: 12 scratch topics on brokers 1,2"; python3 pr6/scratch.py create; }
cleanup() { hr; echo "cleanup"; [ -s "$LAB/.failed-disks" ] && s9_restore; python3 pr6/scratch.py delete; reset_lab; }
run_one() {
  local n="$1" sd
  for sd in ${SIDES:-base pr}; do
    need "$sd"
    if [ "$n" = 9 ]; then s9_fail; s9; s9_restore; else "s$n"; fi
  done
}
usage() {
  cat <<TXT
PR #6 -- included_topics, the inverse of excluded_topics   (head bf58b2c7, base b2bea48e)
  :9090 is serving: $(cell)     switch: ./pr6/cc.sh base|pr
  Each scenario runs on the base, then the PR (SIDES="pr" for one). Needs ./pr6/run.sh prep once.
  On the base every included_topics request is a 400; it runs excluded_topics=^(?!(P)\$).* instead.

   1  which endpoints accept it; remove_disks/demote/load still reject it            ~4 min/side
   2  validation: exclusive with excluded_topics, empty, bad regex, case, dupes       ~2 min/side
   3  regex semantics + precedence over the default __.* exclusion, vs the workaround   ~4 min/side
   4  proposal cache: included requests computed fresh, cache not poisoned            ~2 min/side
   5  CONTROL: requests without it are unchanged                                      ~3 min/side
   6  restriction on a real imbalance: replica AND leadership moves, dest ids         ~3 min/side
   7  JBOD rebalance_disk restricted to the included topics                           ~3 min/side
   8  remove_broker errors: the included-RF check, precedence, Tips text              ~2 min/side
   9  FAILED log dir: non-included offline replicas still relocated                   ~12 min      DISK
  10  EXECUTE rebalance?included_topics=lab-pr6-t0[1-6]: only those move (base: 400)  ~4 min/side  EXECUTES
  ./pr6/run.sh N | all | prep | cleanup
TXT
}
case "${1:-}" in
  [1-9]|10) run_one "$1" ;;
  all) prep
       need base; for n in 1 2 3 4 5 6 7 8 10; do "s$n" || echo "  scenario $n FAILED"; done
       s9_fail; s9; need pr; s9; s9_restore
       for n in 1 2 3 4 5 6 7 8 10; do "s$n" || echo "  scenario $n FAILED"; done
       cleanup ;;
  prep) prep ;;
  cleanup) cleanup ;;
  *) usage ;;
esac
